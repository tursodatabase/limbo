use crate::ast;
use crate::ops::{
    sink::SendRow,
    slot::{CountRow, Counter, SkipRow},
    Scope, Target, Vals,
};
use crate::{
    vdbe::{builder::ProgramBuilder, insn::Insn, BranchOffset},
    Result,
};

use super::{
    emitter::{LimitCtx, Resolver},
    expr::{
        expr_type::{type_of, TypeEnv},
        translate_expr, translate_expr_no_constant_opt, NoConstantOptReason,
    },
    expr_context::ExprContext,
    plan::{Distinctness, QueryDestination, ResultSetColumn, SelectPlan, TableReferences},
};

/// Emits the bytecode for:
/// - all result columns
/// - result row (or if a subquery, yields to the parent query)
/// - limit
#[allow(clippy::too_many_arguments)]
pub fn emit_select_result(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &SelectPlan,
    label_on_limit_reached: Option<BranchOffset>,
    offset_jump_to: Option<BranchOffset>,
    reg_nonagg_emit_once_flag: Option<usize>,
    reg_offset: Option<usize>,
    reg_result_cols_start: usize,
    limit_ctx: Option<LimitCtx>,
) -> Result<()> {
    let label_after_row = program.allocate_label();
    if let Distinctness::DistinctOnRowsInOrder { keys, registers } = &plan.distinctness {
        let registers = registers
            .as_ref()
            .expect("DISTINCT ON registers are allocated before the rows are read");
        let mut key_collations = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            translate_expr(
                program,
                Some(&plan.table_references),
                key,
                registers.reg_key_start + i,
                resolver,
            )?;
            key_collations.push(
                ExprContext::new(Some(&plan.table_references), resolver).expr_collation(key)?,
            );
        }
        registers.emit_skip_unless_first_row_of_group(program, key_collations, label_after_row);
    }

    let has_distinct = matches!(plan.distinctness, Distinctness::Distinct { .. });
    if !has_distinct {
        if let (Some(jump_to), Some(_)) = (offset_jump_to, label_on_limit_reached) {
            emit_offset(program, jump_to, reg_offset);
        }
    }

    let start_reg = reg_result_cols_start;

    // For compound selects (UNION, UNION ALL, etc.), multiple subselects may share the same
    // result column registers. If constants are moved to the init section, they can be
    // overwritten by subsequent subselects before being used.
    //
    // We conservatively disable constant optimization for EphemeralIndex, CoroutineYield,
    // and EphemeralTable destinations because these are used in compound select contexts
    // and CTE materialization. This is slightly over-broad (e.g., simple INSERT INTO ...
    // SELECT with no UNION doesn't need this), but we lack context here to distinguish
    // compound vs non-compound cases.
    let disable_constant_opt = matches!(
        plan.query_destination,
        QueryDestination::EphemeralIndex { .. }
            | QueryDestination::CoroutineYield { .. }
            | QueryDestination::EphemeralTable { .. }
            | QueryDestination::RecursiveCteQueue { .. }
    );

    // The binder makes each EXISTS result column NULL unless it holds a window
    // call. SQLite codes no column for SRT_Exists, so do not code these NULLs.
    // A DISTINCT key reads every column register, so it keeps them.
    let skip_null_columns = !has_distinct
        && matches!(
            plan.query_destination,
            QueryDestination::ExistsSubqueryResult { .. }
        );
    for (i, rc) in plan.result_columns.iter().enumerate().filter(|(_, rc)| {
        if skip_null_columns && matches!(rc.expr, ast::Expr::Literal(ast::Literal::Null)) {
            return false;
        }
        // For aggregate queries, we handle columns differently; example: select id, first_name, sum(age) from users limit 1;
        // 1. Columns with aggregates (e.g., sum(age)) are computed in each iteration of aggregation
        // 2. Non-aggregate columns (e.g., id, first_name) are only computed once in the first iteration
        // This filter ensures we only emit expressions for non aggregate columns once,
        // preserving previously calculated values while updating aggregate results
        // For all other queries where reg_nonagg_emit_once_flag is none we do nothing.
        reg_nonagg_emit_once_flag.is_some() && rc.contains_aggregates
            || reg_nonagg_emit_once_flag.is_none()
    }) {
        let reg = start_reg + i;
        if disable_constant_opt {
            translate_expr_no_constant_opt(
                program,
                Some(&plan.table_references),
                &rc.expr,
                reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        } else {
            translate_expr(
                program,
                Some(&plan.table_references),
                &rc.expr,
                reg,
                resolver,
            )?;
        }
    }

    // Emit ArrayDecode for result columns that produce array blobs.
    // Array values are stored as record-format blobs internally; decode
    // them to JSON text for user-facing display.
    emit_array_decode_for_results(
        program,
        &plan.result_columns,
        &plan.table_references,
        start_reg,
        resolver,
    )?;

    // Handle SELECT DISTINCT deduplication
    if let Distinctness::Distinct { ctx, .. } = &plan.distinctness {
        let distinct_ctx = ctx.as_ref().expect("distinct context must exist");
        let num_regs = plan.result_columns.len();
        distinct_ctx.emit_deduplication_insns(program, num_regs, start_reg);
    }

    if has_distinct {
        if let (Some(jump_to), Some(_)) = (offset_jump_to, label_on_limit_reached) {
            emit_offset(program, jump_to, reg_offset);
        }
    }

    emit_result_row_and_limit(program, plan, start_reg, limit_ctx, label_on_limit_reached)?;
    program.preassign_label_to_next_insn(label_after_row);
    Ok(())
}

/// Emits bytecode to send column values to a destination.
/// This is the core "emit to destination" logic shared by both regular SELECT emission
/// and compound SELECT (UNION/INTERSECT/EXCEPT) final output.
///
/// Parameters:
/// - `start_reg`: First register containing column values
/// - `num_columns`: Number of columns to emit
/// - `destination`: Where to send the columns (ResultRow, EphemeralIndex, etc.)
pub fn emit_columns_to_destination(
    program: &mut ProgramBuilder,
    destination: &QueryDestination,
    start_reg: usize,
    num_columns: usize,
) -> Result<()> {
    Scope::new(program).run(SendRow {
        row: Vals::seam_from_registers(start_reg, num_columns),
        to: destination,
    });
    Ok(())
}

/// Emits the bytecode for:
/// - result row (or if a subquery, yields to the parent query)
/// - limit
pub fn emit_result_row_and_limit(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    result_columns_start_reg: usize,
    limit_ctx: Option<LimitCtx>,
    label_on_limit_reached: Option<BranchOffset>,
) -> Result<()> {
    emit_columns_to_destination(
        program,
        &plan.query_destination,
        result_columns_start_reg,
        plan.result_columns.len(),
    )?;

    if plan.limit.is_some() {
        if label_on_limit_reached.is_none() {
            return Ok(());
        }
        let limit_ctx = limit_ctx.expect("limit_ctx must be Some if plan.limit is Some");

        Scope::new(program).run(CountRow {
            left_to_give: limit_ctx.counter(),
            at_zero: Target::seam_from_label(label_on_limit_reached.unwrap()),
        });
    }
    Ok(())
}

pub fn emit_offset(program: &mut ProgramBuilder, jump_to: BranchOffset, reg_offset: Option<usize>) {
    let Some(reg_offset) = &reg_offset else {
        return;
    };
    Scope::new(program).run(SkipRow {
        left_to_skip: Counter::seam_from_register(*reg_offset),
        to: Target::seam_from_label(jump_to),
    });
}

/// Emit ArrayDecode for result columns that produce array record blobs.
/// Array values are stored as record-format blobs internally; this converts
/// them to JSON text for user-facing display, just before ResultRow.
pub(crate) fn emit_array_decode_for_results(
    program: &mut ProgramBuilder,
    result_columns: &[ResultSetColumn],
    table_references: &TableReferences,
    start_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if program.flags.reads_stored_values() {
        return Ok(());
    }
    let env = TypeEnv::new(Some(table_references), resolver);
    for (i, rc) in result_columns.iter().enumerate() {
        let ty = type_of(&rc.expr, &env);
        if ty.is_array() {
            program.emit_insn(Insn::ArrayDecode {
                reg: start_reg + i,
                element_output: ty.element_output(resolver.schema()),
            });
        }
    }
    Ok(())
}

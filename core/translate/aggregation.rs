use crate::alloc::TursoVecExt;
use crate::ast;

pub use crate::ops::aggregate::AggArgumentSource;
use crate::{
    function::AggFunc,
    ops::{
        aggregate::{AggregateFinal, AggregateRowStep, BestRow, Duplicate},
        state::{Counter, SkipOffsetRow, SkipWhenTrue},
        subroutine::{Call, Sub},
        Opens, Scope, Target, Val, Vals,
    },
    schema::Table,
    translate::collate::CollationSeq,
    util::exprs_are_equivalent,
    vdbe::{builder::ProgramBuilder, insn::Insn},
    Result,
};

use super::{
    emitter::{OperationMode, Resolver, TranslateCtx},
    expr::{
        translate_condition_expr, translate_expr_no_constant_opt, walk_expr, ConditionMetadata,
        NoConstantOptReason, WalkControl,
    },
    expression_index::selected_expression_index,
    plan::{
        Aggregate, Distinctness, EvalAt, NonFromClauseSubquery, SelectPlan, SubqueryEvalPhase,
        SubqueryOrigin, SubqueryState, TableReferences,
    },
    result_row::emit_select_result,
    subquery::{columns_read_by_subqueries, emit_non_from_clause_subqueries_for_phase},
};

/// Emits the bytecode for processing an aggregate without a GROUP BY clause.
/// This is called when the main query execution loop has finished processing,
/// and we can now materialize the aggregate results.
pub fn emit_ungrouped_aggregation<'a>(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx<'a>,
    plan: &'a SelectPlan,
    output_subqueries: &mut [NonFromClauseSubquery],
) -> Result<()> {
    let agg_start_reg = t_ctx.reg_agg_start.unwrap();

    for (i, agg) in plan.aggregates.iter().enumerate() {
        let agg_result_reg = agg_start_reg + i;
        emit_aggregate_final(
            program,
            &plan.table_references,
            agg,
            agg_result_reg,
            &t_ctx.resolver,
        )?;
    }
    // we now have the agg results in (agg_start_reg..agg_start_reg + aggregates.len() - 1)
    // we need to call translate_expr on each result column, but replace the expr with a register copy in case any part of the
    // result column expression matches a) a group by column or b) an aggregation result.
    for (i, agg) in plan.aggregates.iter().enumerate() {
        t_ctx.resolver.cache_aggregate_reg(
            std::borrow::Cow::Borrowed(&agg.original_expr),
            agg_start_reg + i,
        );
    }
    t_ctx.resolver.enable_expr_to_reg_cache();

    // Subqueries that read an aggregate this query computes need the
    // aggregate's finalized register, so they must be emitted now — after
    // AggFinal and the cache population above, and before the result row that
    // reads them.
    emit_non_from_clause_subqueries_for_phase(
        program,
        &t_ctx.resolver,
        output_subqueries,
        &plan.join_order,
        Some(&plan.table_references),
        SubqueryEvalPhase::UngroupedAggregateOutput,
        |_| true,
    )?;

    // Allocate a label for the end (used by both HAVING and OFFSET to skip row emission)
    let end_label = program.allocate_label();

    // Handle HAVING clause without GROUP BY for ungrouped aggregation
    if let Some(group_by) = &plan.group_by {
        if group_by.exprs.is_empty() {
            if let Some(having) = &group_by.having {
                for expr in having.iter() {
                    let if_true_target = program.allocate_label();
                    translate_condition_expr(
                        program,
                        &plan.table_references,
                        expr,
                        ConditionMetadata {
                            jump_if_condition_is_true: false,
                            jump_target_when_false: end_label,
                            jump_target_when_true: if_true_target,
                            // treat null result as false
                            jump_target_when_null: end_label,
                        },
                        &t_ctx.resolver,
                    )?;
                    program.preassign_label_to_next_insn(if_true_target);
                }
            }
        }
    }

    // Handle OFFSET for ungrouped aggregates: if offset > 0, skip the single
    // row. The offset is decremented because the arms of a compound SELECT
    // share it, so the rows of the later arms must see that this row was skipped.
    if let Some(offset_reg) = t_ctx.reg_offset {
        Scope::new(program).run(SkipOffsetRow {
            offset: Counter::seam_from_register(offset_reg),
            to: Target::seam_from_label(end_label),
        });
    }

    // If the loop never ran (once-flag is still 0), we need to evaluate non-aggregate columns now.
    // This ensures literals return their values and column references return NULL (since no
    // rows matched). The once-flag mechanism normally evaluates non-agg columns on first
    // iteration, but if there were no iterations, we must do it here.
    //
    // We must emit NullRow for all table cursors first, because after a WHERE-filter
    // jump-out the cursor may still be positioned on a valid (but non-matching) row.
    // Without NullRow, Column instructions would read stale data from that row instead
    // of returning NULL.
    if let Some(once_flag) = t_ctx.reg_nonagg_emit_once_flag {
        // If once-flag is non-zero (loop ran at least once), skip evaluation
        let loop_read_a_row = SkipWhenTrue(Val::seam_from_register(once_flag));
        Scope::new(program).run(loop_read_a_row.over(|cx| -> Result<()> {
            let program = cx.seam_program();
            // Set all table cursors to NullRow so that Column instructions return NULL
            // instead of leaking stale values from the last scanned (but non-matching) row.
            // Also null out coroutine output registers for CTEs/subqueries.
            for table_ref in plan.table_references.joined_tables() {
                let (table_cursor_id, index_cursor_id) =
                    table_ref.resolve_cursors(program, OperationMode::SELECT)?;
                for cursor_id in [table_cursor_id, index_cursor_id].into_iter().flatten() {
                    program.emit_insn(Insn::NullRow { cursor_id });
                }
                if let Table::FromClauseSubquery(subquery) = &table_ref.table {
                    if let Some(start_reg) = subquery.result_columns_start_reg {
                        let num_cols = subquery.columns.len();
                        if num_cols > 0 {
                            program.emit_insn(Insn::Null {
                                dest: start_reg,
                                dest_end: if num_cols > 1 {
                                    Some(start_reg + num_cols - 1)
                                } else {
                                    None
                                },
                            });
                        }
                    }
                }
            }
            // A result column subquery that runs inside the loop last ran for a
            // row that never reached the aggregate. Run it again so that it reads
            // the NULL row too.
            for subquery in output_subqueries.iter() {
                if let SubqueryState::Evaluated {
                    evaluated_at: EvalAt::Loop(_),
                    subroutine: Some(subroutine),
                    ..
                } = &subquery.state
                {
                    if subquery.origin == SubqueryOrigin::SelectList {
                        Scope::new(program).run(Call(Sub::seam_from_stored(*subroutine)));
                    }
                }
            }
            // Evaluate non-aggregate columns now (with cursor in invalid state, columns return NULL)
            // Must use no_constant_opt to prevent constant hoisting which would place the label
            // after the hoisted constants, causing infinite loops in compound selects.
            let col_start = t_ctx.reg_result_cols_start.unwrap();
            for (i, rc) in plan.result_columns.iter().enumerate() {
                if !rc.contains_aggregates {
                    translate_expr_no_constant_opt(
                        program,
                        Some(&plan.table_references),
                        &rc.expr,
                        col_start + i,
                        &t_ctx.resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                }
            }
            Ok(())
        }))?;
    }

    // Emit the result row (if we didn't skip it due to HAVING or OFFSET).
    // The row counts against the LIMIT, which the arms of a compound SELECT share.
    emit_select_result(
        program,
        &t_ctx.resolver,
        plan,
        Some(end_label),
        None,
        t_ctx.reg_nonagg_emit_once_flag,
        None, // we've already handled offset
        t_ctx.reg_result_cols_start.unwrap(),
        t_ctx.limit_ctx,
    )?;

    // Resolve the SELECT DISTINCT label if present
    // When a duplicate is found by the Found instruction, jump here to skip emitting the row
    if let Distinctness::Distinct { ctx, .. } = &plan.distinctness {
        let distinct_ctx = ctx.as_ref().expect("distinct context must exist");
        program.preassign_label_to_next_insn(distinct_ctx.label_on_conflict);
    }

    program.preassign_label_to_next_insn(end_label);

    Ok(())
}

/// The columns of `plan`'s own tables that an aggregate query without GROUP BY
/// reads after its loop: in result columns that contain an aggregate, in
/// HAVING, and in the subqueries that run after the loop. They take their
/// values from the row that `BareColumnRowCheck` chooses.
/// Columns of an outer query are left out: the outer row does not change while
/// this loop runs, so they are read directly, also when no row reaches the
/// aggregates.
pub fn columns_read_after_ungrouped_aggregation(plan: &SelectPlan) -> Result<Vec<ast::Expr>> {
    let mut columns: Vec<ast::Expr> = Vec::new();
    let mut add_column = |column: &ast::Expr| {
        if !columns.iter().any(|c| exprs_are_equivalent(c, column)) {
            columns.push(column.clone());
        }
    };
    for column in columns_read_by_subqueries(plan, SubqueryEvalPhase::UngroupedAggregateOutput) {
        add_column(&column);
    }
    let having = plan
        .group_by
        .iter()
        .flat_map(|group_by| group_by.having.iter().flatten());
    for expr in plan
        .result_columns
        .iter()
        .filter(|rc| rc.contains_aggregates)
        .map(|rc| &rc.expr)
        .chain(having)
    {
        walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
            match expr {
                _ if plan.aggregates.iter().any(|a| a.original_expr == *expr) => {
                    Ok(WalkControl::SkipChildren)
                }
                // After the loop the expression is read from the saved
                // register, not from the index cursor, which no longer points
                // at the row. Its columns may not be readable at all when the
                // index covers the query and the table cursor is not open.
                _ if selected_expression_index(expr, &plan.table_references).is_some() => {
                    add_column(expr);
                    Ok(WalkControl::SkipChildren)
                }
                ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } => {
                    if plan
                        .table_references
                        .find_joined_table_by_internal_id(*table)
                        .is_some()
                    {
                        add_column(expr);
                    }
                    Ok(WalkControl::SkipChildren)
                }
                _ => Ok(WalkControl::Continue),
            }
        })?;
    }
    Ok(columns)
}

/// The register that an aggregate loop tests to decide whether it reads the
/// bare columns, the columns used outside aggregate functions, from the
/// current row. As in SQLite's updateAccumulator() (select.c), a query with a
/// min() or max() reads them from each row that sets a new minimum or
/// maximum, and other queries read them from the first row of the group.
pub struct BareColumnRowCheck {
    /// The flag that is 0 on the first row of the group and 1 afterwards.
    first_row_done_flag: usize,
    /// The register that the min() and max() steps write
    /// (`AggStepData::minmax_keeps_best_reg`), or None without a min() or max().
    minmax_keeps_best_reg: Option<usize>,
    /// Whether each min() and max() with a FILTER starts with the register
    /// set to `first_row_done_flag`, so that the first row is read also when
    /// the filters skip every step. As in SQLite, a query with GROUP BY always
    /// does this, and a query without GROUP BY only when every min() and max()
    /// has a FILTER: otherwise an unfiltered one steps on the first row.
    copy_first_row_flag: bool,
}

impl BareColumnRowCheck {
    pub fn new(
        program: &mut ProgramBuilder,
        aggregates: &[Aggregate],
        first_row_done_flag: usize,
        grouped: bool,
    ) -> Self {
        let mut minmax = aggregates
            .iter()
            .filter(|agg| matches!(agg.func, AggFunc::Min | AggFunc::Max))
            .peekable();
        let minmax_keeps_best_reg = minmax.peek().is_some().then(|| program.alloc_register());
        Self {
            first_row_done_flag,
            minmax_keeps_best_reg,
            copy_first_row_flag: grouped || minmax.all(|agg| agg.filter_expr.is_some()),
        }
    }

    /// Emits what comes before the FILTER of `agg` and returns the register to
    /// pass to its step.
    pub fn emit_before_step(&self, program: &mut ProgramBuilder, agg: &Aggregate) -> Option<usize> {
        let reg = self
            .minmax_keeps_best_reg
            .filter(|_| matches!(agg.func, AggFunc::Min | AggFunc::Max))?;
        if self.copy_first_row_flag && agg.filter_expr.is_some() {
            program.emit_insn(Insn::Copy {
                src_reg: self.first_row_done_flag,
                dst_reg: reg,
                extra_amount: 0,
            });
        }
        Some(reg)
    }

    /// The register that is not 0 when the current row is not read.
    pub fn skip_reg(&self) -> usize {
        self.minmax_keeps_best_reg
            .unwrap_or(self.first_row_done_flag)
    }
}

impl<'a> AggArgumentSource<'a> {
    /// The arguments of `aggregate` are in the registers from
    /// `src_reg_start`, which hand-written code filled.
    pub fn new_from_registers(src_reg_start: usize, aggregate: &'a Aggregate) -> Self {
        Self::Register {
            args: Vals::seam_from_registers(src_reg_start, aggregate.args.len()),
            aggregate,
        }
    }
}

/// The step of `aggregate` for the current row, for hand-written code that
/// owns the accumulator register. See [`AggregateRowStep`].
pub fn emit_aggregate_step(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    aggregate: &Aggregate,
    source: AggArgumentSource,
    target_register: usize,
    resolver: &Resolver,
    minmax_keeps_best_reg: Option<usize>,
) -> Result<usize> {
    Scope::new(program).run(AggregateRowStep {
        tables,
        aggregate,
        args: source,
        into: Val::seam_from_register(target_register),
        resolver,
        best_row: BestRow::Given(minmax_keeps_best_reg.map(Val::seam_from_register)),
        filter: None,
        duplicate: Duplicate::PlacedBySite,
    })?;
    Ok(target_register)
}

/// The final value of `aggregate`, for hand-written code that owns the
/// accumulator register. See [`AggregateFinal`].
pub fn emit_aggregate_final(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    aggregate: &Aggregate,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    Scope::new(program).run(AggregateFinal {
        tables,
        aggregate,
        into: Val::seam_from_register(target_register),
        resolver,
    })
}

pub(crate) fn open_aggregate_sorter(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    resolver: &Resolver,
    aggregate: &Aggregate,
) -> Result<()> {
    let mut data = super::order_by::sorter_open_data(
        aggregate
            .order_cursor
            .expect("ordered aggregate cursor must exist"),
        aggregate.order_by().iter().map(|term| {
            (
                term.expr.as_ref(),
                term.order.unwrap_or(ast::SortOrder::Asc),
                term.nulls,
            )
        }),
        tables,
        resolver,
    )?;
    data.order_collations_nulls.try_push((
        if aggregate.distinct_uses_order_key() {
            ast::SortOrder::Desc
        } else {
            ast::SortOrder::Asc
        },
        CollationSeq::BINARY,
        None,
    ))?;
    data.columns = aggregate.order_by().len() + 1 + 2 * aggregate.args.len();
    program.emit_insn(Insn::SorterOpen {
        data: Box::new(data),
    });
    Ok(())
}

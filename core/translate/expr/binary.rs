use super::*;
use crate::ops::{
    function_call::{CallFunctionOnValues, Computed},
    operator::{
        ApplyOperator, Comparison, JumpWhen, Nulls, Relation, Test, TruthOf, TwoValueOperator,
        WhenUnknown,
    },
    target::Target,
    Scope, Val,
};
use std::borrow::Cow;

#[allow(clippy::too_many_arguments)]
pub(super) fn binary_expr_shared(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    e1: &ast::Expr,
    e2: &ast::Expr,
    op: &ast::Operator,
    target_register: usize,
    resolver: &Resolver,
    emit_mode: BinaryEmitMode,
) -> Result<usize> {
    let lhs_arity = expr_vector_size(e1)?;
    let rhs_arity = expr_vector_size(e2)?;
    if lhs_arity != rhs_arity {
        crate::bail_parse_error!("row value misused");
    }

    if lhs_arity == 1 {
        emit_binary_expr_scalar(
            program,
            referenced_tables,
            e1,
            e2,
            op,
            target_register,
            resolver,
            emit_mode,
        )?;
        return Ok(target_register);
    }

    emit_row_valued_binary_expr(
        program,
        referenced_tables,
        e1,
        e2,
        op,
        lhs_arity,
        target_register,
        resolver,
        emit_mode,
    )
}

/// Row-valued comparisons are rare, so they get their own function that is
/// never inlined, to keep their stack slots out of the frame of
/// [binary_expr_shared()], which is on the stack at every level of a chain
/// like `a + b + c`.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn emit_row_valued_binary_expr(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    e1: &ast::Expr,
    e2: &ast::Expr,
    op: &ast::Operator,
    lhs_arity: usize,
    target_register: usize,
    resolver: &Resolver,
    emit_mode: BinaryEmitMode,
) -> Result<usize> {
    if !supports_row_value_binary_comparison(op) {
        crate::bail_parse_error!("row value misused");
    }

    let lhs_reg = program.alloc_registers(lhs_arity);
    let rhs_reg = program.alloc_registers(lhs_arity);
    translate_compared_pair(
        program,
        referenced_tables,
        e1,
        e2,
        lhs_reg,
        rhs_reg,
        resolver,
    )?;

    emit_binary_expr_row_valued(
        program,
        op,
        lhs_reg,
        rhs_reg,
        lhs_arity,
        target_register,
        e1,
        e2,
        referenced_tables,
        resolver,
    )?;

    if let BinaryEmitMode::Condition(metadata) = emit_mode {
        emit_cond_jump(program, metadata, target_register);
    }
    Ok(target_register)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_binary_expr_scalar(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    e1: &ast::Expr,
    e2: &ast::Expr,
    op: &ast::Operator,
    target_register: usize,
    resolver: &Resolver,
    emit_mode: BinaryEmitMode,
) -> Result<usize> {
    // Equivalent expressions are reusable only when each occurrence is deterministic.
    if exprs_are_equivalent(e1, e2)
        && !expr_contains_nondeterministic_scalar_function(e1, resolver)?
    {
        let shared_reg = resolve_expr(program, referenced_tables, e1, resolver)?;

        match emit_mode {
            BinaryEmitMode::Value => emit_binary_insn(
                program,
                op,
                shared_reg,
                shared_reg,
                target_register,
                e1,
                e2,
                referenced_tables,
                resolver,
            )?,
            BinaryEmitMode::Condition(metadata) => emit_binary_condition_insn(
                program,
                op,
                shared_reg,
                shared_reg,
                target_register,
                e1,
                e2,
                referenced_tables,
                metadata,
                resolver,
            )?,
        }
        Ok(target_register)
    } else {
        let (e1_reg, e2_reg) = if op.is_comparison() {
            (
                resolve_compared_value(program, referenced_tables, e1, e2, resolver)?,
                resolve_compared_value(program, referenced_tables, e2, e1, resolver)?,
            )
        } else {
            (
                resolve_expr(program, referenced_tables, e1, resolver)?,
                resolve_expr(program, referenced_tables, e2, resolver)?,
            )
        };

        match emit_mode {
            BinaryEmitMode::Value => emit_binary_insn(
                program,
                op,
                e1_reg,
                e2_reg,
                target_register,
                e1,
                e2,
                referenced_tables,
                resolver,
            )?,
            BinaryEmitMode::Condition(metadata) => emit_binary_condition_insn(
                program,
                op,
                e1_reg,
                e2_reg,
                target_register,
                e1,
                e2,
                referenced_tables,
                metadata,
                resolver,
            )?,
        }
        Ok(target_register)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_binary_expr_row_valued(
    program: &mut ProgramBuilder,
    op: &ast::Operator,
    lhs_start: usize,
    rhs_start: usize,
    arity: usize,
    target_register: usize,
    lhs_expr: &Expr,
    rhs_expr: &Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<()> {
    let metadata = ExprContext::new(referenced_tables, resolver);
    let mut emit_eq = |result_reg: usize, null_eq: bool| -> Result<()> {
        let null_seen_reg = if null_eq {
            None
        } else {
            let reg = program.alloc_register();
            program.emit_insn(Insn::Integer {
                value: 0,
                dest: reg,
            });
            Some(reg)
        };

        let done_label = program.allocate_label();
        for i in 0..arity {
            let next_label = program.allocate_label();
            let (affinity, collation) =
                row_component_affinity_collation(lhs_expr, rhs_expr, i, &metadata)?;
            Scope::new(program).run(JumpWhen {
                comparison: Comparison {
                    relation: Relation::Eq,
                    lhs: Val::seam_from_register(lhs_start + i),
                    rhs: Val::seam_from_register(rhs_start + i),
                    affinity,
                    collation,
                    nulls: if null_eq {
                        Nulls::Equal
                    } else {
                        Nulls::Unknown
                    },
                },
                target: Target::seam_from_label(next_label),
                when_unknown: WhenUnknown::FallThrough,
            });
            if null_eq {
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: result_reg,
                });
                program.emit_insn(Insn::Goto {
                    target_pc: done_label,
                });
            } else {
                let mark_null_label = program.allocate_label();
                program.emit_insn(Insn::IsNull {
                    reg: lhs_start + i,
                    target_pc: mark_null_label,
                });
                program.emit_insn(Insn::IsNull {
                    reg: rhs_start + i,
                    target_pc: mark_null_label,
                });
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: result_reg,
                });
                program.emit_insn(Insn::Goto {
                    target_pc: done_label,
                });
                program.preassign_label_to_next_insn(mark_null_label);
                program.emit_insn(Insn::Integer {
                    value: 1,
                    dest: null_seen_reg.expect("null tracking register must exist"),
                });
            }
            program.preassign_label_to_next_insn(next_label);
        }
        program.emit_insn(Insn::Integer {
            value: 1,
            dest: result_reg,
        });
        if !null_eq {
            let finish_label = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg: null_seen_reg.expect("null tracking register must exist"),
                target_pc: finish_label,
                jump_if_null: true,
            });
            program.emit_insn(Insn::Null {
                dest: result_reg,
                dest_end: None,
            });
            program.preassign_label_to_next_insn(finish_label);
        }
        program.preassign_label_to_next_insn(done_label);
        Ok(())
    };

    let emit_order =
        |program: &mut ProgramBuilder, ordering: Relation, include_eq: bool| -> Result<()> {
            let done_label = program.allocate_label();
            let null_result_label = program.allocate_label();
            for i in 0..arity {
                let next_cmp_label = program.allocate_label();
                let (aff, collation) =
                    row_component_affinity_collation(lhs_expr, rhs_expr, i, &metadata)?;
                let lhs = lhs_start + i;
                let rhs = rhs_start + i;
                program.emit_insn(Insn::IsNull {
                    reg: lhs,
                    target_pc: null_result_label,
                });
                program.emit_insn(Insn::IsNull {
                    reg: rhs,
                    target_pc: null_result_label,
                });
                let equal = Comparison {
                    relation: Relation::Eq,
                    lhs: Val::seam_from_register(lhs),
                    rhs: Val::seam_from_register(rhs),
                    affinity: aff,
                    collation,
                    nulls: Nulls::Unknown,
                };
                Scope::new(program).run(JumpWhen {
                    comparison: equal.clone(),
                    target: Target::seam_from_label(next_cmp_label),
                    when_unknown: WhenUnknown::FallThrough,
                });
                let true_label = program.allocate_label();
                Scope::new(program).run(JumpWhen {
                    comparison: Comparison {
                        relation: ordering,
                        ..equal
                    },
                    target: Target::seam_from_label(true_label),
                    when_unknown: WhenUnknown::FallThrough,
                });
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: target_register,
                });
                program.emit_insn(Insn::Goto {
                    target_pc: done_label,
                });
                program.preassign_label_to_next_insn(true_label);
                program.emit_insn(Insn::Integer {
                    value: 1,
                    dest: target_register,
                });
                program.emit_insn(Insn::Goto {
                    target_pc: done_label,
                });
                program.preassign_label_to_next_insn(next_cmp_label);
            }
            program.emit_insn(Insn::Integer {
                value: if include_eq { 1 } else { 0 },
                dest: target_register,
            });
            program.emit_insn(Insn::Goto {
                target_pc: done_label,
            });
            program.preassign_label_to_next_insn(null_result_label);
            program.emit_insn(Insn::Null {
                dest: target_register,
                dest_end: None,
            });
            program.preassign_label_to_next_insn(done_label);
            Ok(())
        };

    match op {
        ast::Operator::Equals => emit_eq(target_register, false)?,
        ast::Operator::NotEquals => {
            emit_eq(target_register, false)?;
            invert_boolean_register(program, target_register);
        }
        ast::Operator::Is => emit_eq(target_register, true)?,
        ast::Operator::IsNot => {
            emit_eq(target_register, true)?;
            invert_boolean_register(program, target_register);
        }
        ast::Operator::Less => emit_order(program, Relation::Lt, false)?,
        ast::Operator::LessEquals => emit_order(program, Relation::Lt, true)?,
        ast::Operator::Greater => emit_order(program, Relation::Gt, false)?,
        ast::Operator::GreaterEquals => emit_order(program, Relation::Gt, true)?,
        _ => crate::bail_parse_error!("row value misused"),
    }
    Ok(())
}

pub(super) fn invert_boolean_register(program: &mut ProgramBuilder, target_register: usize) {
    program.emit_insn(Insn::Not {
        reg: target_register,
        dest: target_register,
    });
}

pub(super) fn row_component_affinity_collation(
    lhs_expr: &Expr,
    rhs_expr: &Expr,
    idx: usize,
    metadata: &ExprContext<'_, '_>,
) -> Result<(Affinity, CollationSeq)> {
    let lhs_for_cmp = row_value_component_expr(lhs_expr, idx)?;
    let rhs_for_cmp = row_value_component_expr(rhs_expr, idx)?;
    Ok((
        comparison_affinity(&*lhs_for_cmp, &*rhs_for_cmp, metadata),
        comparison_collation(&lhs_for_cmp, &rhs_for_cmp, metadata)?,
    ))
}

/// Component `idx` of a row value: an element of `(a, b)`, or one column of a
/// row subquery's result, so each component compares with its own type. A
/// subquery column does not bring its text collation. Any other expression
/// stands for itself.
pub(crate) fn row_value_component_expr(expr: &Expr, idx: usize) -> Result<Cow<'_, Expr>> {
    match unwrap_parens(expr)? {
        Expr::Parenthesized(exprs) if exprs.len() > 1 => {
            Ok(exprs.get(idx).map_or(Cow::Borrowed(expr), |component| {
                Cow::Borrowed(component.as_ref())
            }))
        }
        Expr::SubqueryResult {
            subquery_id,
            lhs: None,
            not_in,
            query_type:
                ast::SubqueryType::RowValue {
                    result_reg_start,
                    num_regs,
                    column,
                    row_count_reg,
                },
        } if *num_regs > 1 && idx < *num_regs => Ok(Cow::Owned(Expr::SubqueryResult {
            subquery_id: *subquery_id,
            lhs: None,
            not_in: *not_in,
            query_type: ast::SubqueryType::RowValue {
                result_reg_start: *result_reg_start,
                num_regs: 1,
                column: column + idx,
                row_count_reg: *row_count_reg,
            },
        })),
        _ => Ok(Cow::Borrowed(expr)),
    }
}

/// Writes the `len` components of the row value `expr` into the registers
/// starting at `start_reg`. Each component is translated as one value, so a
/// row value nested inside another is "row value misused", as in SQLite.
pub(super) fn translate_row_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &Expr,
    len: usize,
    start_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    for idx in 0..len {
        let component = row_value_component_expr(expr, idx)?;
        translate_expr(
            program,
            referenced_tables,
            &component,
            start_reg + idx,
            resolver,
        )?;
    }
    Ok(())
}

/// The number of components [row_value_component_expr] splits `expr` into.
/// As in SQLite's `sqlite3ExprVectorSize`, only `(a, b)` and a planned row
/// subquery have more than one; every other expression is one value.
pub(crate) fn row_value_len(expr: &Expr) -> Result<usize> {
    Ok(match unwrap_parens(expr)? {
        Expr::Parenthesized(exprs) => exprs.len(),
        Expr::SubqueryResult { query_type, .. } => match query_type {
            ast::SubqueryType::RowValue { num_regs, .. } => *num_regs,
            ast::SubqueryType::Exists { .. } | ast::SubqueryType::In { .. } => 1,
        },
        // Its width is known once it is planned, when the expression holding
        // it is checked again.
        Expr::Subquery(_) => 1,
        Expr::Between { .. }
        | Expr::Binary(..)
        | Expr::Case { .. }
        | Expr::Cast { .. }
        | Expr::Collate(..)
        | Expr::Column { .. }
        | Expr::Default
        | Expr::DoublyQualified(..)
        | Expr::Exists(_)
        | Expr::FieldAccess { .. }
        | Expr::FunctionCall { .. }
        | Expr::FunctionCallStar { .. }
        | Expr::Id(_)
        | Expr::InList { .. }
        | Expr::InSelect { .. }
        | Expr::InTable { .. }
        | Expr::IsNull(_)
        | Expr::Like { .. }
        | Expr::Literal(_)
        | Expr::MergedColumn(_)
        | Expr::Name(_)
        | Expr::NotNull(_)
        | Expr::Qualified(..)
        | Expr::Raise(..)
        | Expr::Register { .. }
        | Expr::AggregateOfEnclosingQuery { .. }
        | Expr::RowId { .. }
        | Expr::Unary(..)
        | Expr::Variable(_) => 1,
        Expr::Array { .. } | Expr::Subscript { .. } => {
            unreachable!("Array and Subscript are desugared into function calls by the parser")
        }
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_binary_insn(
    program: &mut ProgramBuilder,
    op: &ast::Operator,
    lhs: usize,
    rhs: usize,
    target_register: usize,
    lhs_expr: &Expr,
    rhs_expr: &Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<()> {
    // The caller chose the registers of the operands and of the result.
    let lhs_value = Val::seam_from_register(lhs);
    let rhs_value = Val::seam_from_register(rhs);
    let into = Val::seam_from_register(target_register);
    let metadata = ExprContext::new(referenced_tables, resolver);
    let mut affinity = Affinity::Blob;
    if op.is_comparison() {
        affinity = comparison_affinity(lhs_expr, rhs_expr, &metadata);
    }
    let collation = || comparison_collation(lhs_expr, rhs_expr, &metadata);

    if let Some((relation, nulls)) = Relation::of(op) {
        Scope::new(program).run(TruthOf {
            test: Test::Holds(Comparison {
                relation,
                lhs: lhs_value,
                rhs: rhs_value,
                affinity,
                collation: collation()?,
                nulls,
            }),
            into,
        });
        return Ok(());
    }
    if let Some(operator) = TwoValueOperator::of(op) {
        Scope::new(program).run(ApplyOperator {
            operator,
            lhs: lhs_value,
            rhs: rhs_value,
            into,
        });
        return Ok(());
    }

    match op {
        #[cfg(feature = "json")]
        op @ (ast::Operator::ArrowRight | ast::Operator::ArrowRightShift) => {
            let json_func = match op {
                ast::Operator::ArrowRight => JsonFunc::JsonArrowExtract,
                ast::Operator::ArrowRightShift => JsonFunc::JsonArrowShiftExtract,
                _ => unreachable!(),
            };
            emit_binary_function(program, Func::Json(json_func), lhs_value, rhs_value, into)
        }
        ast::Operator::Concat => {
            if is_array(lhs_expr, referenced_tables, resolver)
                || is_array(rhs_expr, referenced_tables, resolver)
            {
                program.emit_insn(Insn::ArrayConcat {
                    lhs,
                    rhs,
                    dest: target_register,
                });
            } else {
                program.emit_insn(Insn::Concat {
                    lhs,
                    rhs,
                    dest: target_register,
                });
            }
        }
        ast::Operator::ArrayContains | ast::Operator::ArrayOverlap => {
            let func = containment_func(op, lhs_expr, rhs_expr, referenced_tables, resolver)?;
            emit_binary_function(program, func, lhs_value, rhs_value, into);
        }
        other_unimplemented => todo!("{:?}", other_unimplemented),
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_binary_condition_insn(
    program: &mut ProgramBuilder,
    op: &ast::Operator,
    lhs: usize,
    rhs: usize,
    target_register: usize,
    lhs_expr: &Expr,
    rhs_expr: &Expr,
    referenced_tables: Option<&TableReferences>,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    // The caller chose the registers of the operands and of the result.
    let lhs_value = Val::seam_from_register(lhs);
    let rhs_value = Val::seam_from_register(rhs);
    let into = Val::seam_from_register(target_register);
    let metadata = ExprContext::new(referenced_tables, resolver);
    let mut affinity = Affinity::Blob;
    if op.is_comparison() {
        affinity = comparison_affinity(lhs_expr, rhs_expr, &metadata);
    }
    let collation = || comparison_collation(lhs_expr, rhs_expr, &metadata);

    let opposite_op = match op {
        ast::Operator::NotEquals => ast::Operator::Equals,
        ast::Operator::Equals => ast::Operator::NotEquals,
        ast::Operator::Less => ast::Operator::GreaterEquals,
        ast::Operator::LessEquals => ast::Operator::Greater,
        ast::Operator::Greater => ast::Operator::LessEquals,
        ast::Operator::GreaterEquals => ast::Operator::Less,
        ast::Operator::Is => ast::Operator::IsNot,
        ast::Operator::IsNot => ast::Operator::Is,
        other => *other,
    };

    // For conditional jumps we need to use the opposite comparison operator
    // when we intend to jump if the condition is false. Jumping when the condition is false
    // is the common case, e.g.:
    // WHERE x=1 turns into "jump if x != 1".
    // However, in e.g. "WHERE x=1 OR y=2" we want to jump if the condition is true
    // when evaluating "x=1", because we are jumping over the "y=2" condition, and if the condition
    // is false we move on to the "y=2" condition without jumping.
    let op_to_use = if condition_metadata.jump_if_condition_is_true {
        *op
    } else {
        opposite_op
    };

    let target_pc = if condition_metadata.jump_if_condition_is_true {
        condition_metadata.jump_target_when_true
    } else {
        condition_metadata.jump_target_when_false
    };
    // An unknown comparison jumps when the NULL target is the jump target.
    // When the jump is on true, this is for example a CHECK constraint in
    // integrity_check. When the jump is on false, this is the three-valued
    // logic of SQL.
    let when_unknown = if condition_metadata.jump_target_when_null == target_pc {
        WhenUnknown::Jump
    } else {
        WhenUnknown::FallThrough
    };

    // For conditional jumps that don't have a clear "opposite op" (e.g. x+y), we check whether the result is nonzero/nonnull
    // (or zero/null) depending on the condition metadata.
    let eval_result = |program: &mut ProgramBuilder, result_reg: usize| {
        if condition_metadata.jump_if_condition_is_true {
            program.emit_insn(Insn::If {
                reg: result_reg,
                target_pc,
                jump_if_null: false,
            });
        } else {
            program.emit_insn(Insn::IfNot {
                reg: result_reg,
                target_pc,
                jump_if_null: true,
            });
        }
    };

    if let Some((relation, nulls)) = Relation::of(&op_to_use) {
        Scope::new(program).run(JumpWhen {
            comparison: Comparison {
                relation,
                lhs: lhs_value,
                rhs: rhs_value,
                affinity,
                collation: collation()?,
                nulls,
            },
            target: Target::seam_from_label(target_pc),
            when_unknown,
        });
        return Ok(());
    }
    if let Some(operator) = TwoValueOperator::of(&op_to_use) {
        Scope::new(program).run(ApplyOperator {
            operator,
            lhs: lhs_value,
            rhs: rhs_value,
            into,
        });
        eval_result(program, target_register);
        return Ok(());
    }

    match op_to_use {
        #[cfg(feature = "json")]
        op @ (ast::Operator::ArrowRight | ast::Operator::ArrowRightShift) => {
            let json_func = match op {
                ast::Operator::ArrowRight => JsonFunc::JsonArrowExtract,
                ast::Operator::ArrowRightShift => JsonFunc::JsonArrowShiftExtract,
                _ => unreachable!(),
            };
            emit_binary_function(program, Func::Json(json_func), lhs_value, rhs_value, into);
            eval_result(program, target_register);
        }
        ast::Operator::Concat => {
            if is_array(lhs_expr, referenced_tables, resolver)
                || is_array(rhs_expr, referenced_tables, resolver)
            {
                program.emit_insn(Insn::ArrayConcat {
                    lhs,
                    rhs,
                    dest: target_register,
                });
            } else {
                program.emit_insn(Insn::Concat {
                    lhs,
                    rhs,
                    dest: target_register,
                });
            }
            eval_result(program, target_register);
        }
        ast::Operator::ArrayContains | ast::Operator::ArrayOverlap => {
            let func = containment_func(op, lhs_expr, rhs_expr, referenced_tables, resolver)?;
            emit_binary_function(program, func, lhs_value, rhs_value, into);
            eval_result(program, target_register);
        }
        other_unimplemented => todo!("{:?}", other_unimplemented),
    }

    Ok(())
}

/// The function that runs `lhs @> rhs` or `lhs && rhs`. When neither operand
/// of `@>` is an array, the function of the dialect runs it, if the dialect
/// has one: PostgreSQL's `@>` also compares jsonb values. The types of the
/// operands are known only here, not when the statement is parsed.
///
/// FIXME(pg-catalog): This chooses between the pg_operator entries `anyarray @> anyarray` and `jsonb @> jsonb` from whether an operand is an array, because the AST does not carry PostgreSQL types. A lookup in pg_operator by the types of both operands, in an expression tree that carries PostgreSQL types, replaces this.
fn containment_func(
    op: &ast::Operator,
    lhs_expr: &Expr,
    rhs_expr: &Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Func> {
    if matches!(op, ast::Operator::ArrayContains)
        && !is_array(lhs_expr, referenced_tables, resolver)
        && !is_array(rhs_expr, referenced_tables, resolver)
    {
        if let Some(name) = resolver.catalog.dialect.json_contains_function() {
            let func = resolver.resolve_function(name, 2)?;
            return Ok(func.unwrap_or_else(|| {
                panic!("the dialect gives {name}() for @>, but no function has that name")
            }));
        }
    }
    resolver.require_custom_types("Array features")?;
    Ok(Func::Scalar(match op {
        ast::Operator::ArrayContains => ScalarFunc::ArrayContainsAll,
        ast::Operator::ArrayOverlap => ScalarFunc::ArrayOverlap,
        _ => unreachable!("only @> and && run an array function"),
    }))
}

/// Whether `expr` is an array, or a value of a type whose values are arrays,
/// such as int2vector.
fn is_array(expr: &Expr, referenced_tables: Option<&TableReferences>, resolver: &Resolver) -> bool {
    array_valued_type(
        type_of(expr, &TypeEnv::new(referenced_tables, resolver)),
        resolver.schema(),
    )
    .is_array()
}

/// Calls `func` on the two operands of a binary operator. The operands are in
/// registers that [resolve_expr()] chose.
fn emit_binary_function(program: &mut ProgramBuilder, func: Func, lhs: Val, rhs: Val, into: Val) {
    Scope::new(program).run(CallFunctionOnValues::new(
        func,
        Computed::TwoValues(lhs, rhs),
        into,
    ));
}

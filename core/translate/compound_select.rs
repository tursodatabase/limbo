use crate::alloc::{TursoTryWithCapacityExt, TursoVecExt};
use crate::ast::{CompoundOperator, Expr};
use crate::ops::{
    state::{
        Counter, DeclareCounter, EndSkip, InitLimit, InitOffset, LimitOfOffset, NullLimit, Skip,
        SkipWhenLimitIsZero,
    },
    temp_store::{
        ForwardRows, ForwardSortedRows, OnEmpty, OpenTempIndex, Rows, SortRows, TempIndex,
    },
    Opens, Scope, Vals,
};
use crate::schema::ident::Ident;
use crate::schema::{Index, IndexColumn};
use crate::sync::Arc;
use crate::translate::collate::{compound_column_collation, CollationSeq};
use crate::translate::emitter::{
    select::{emit_materialized_build_inputs, emit_query},
    LimitCtx, Resolver, TranslateCtx,
};
use crate::translate::eqp::{EqpCompoundOp, EqpDetail};
use crate::translate::plan::{
    CompoundOrderByKey, EvalAt, Plan, QueryDestination, ResultSetColumn, SelectPlan, SubqueryOrigin,
};
use crate::translate::subquery::emit_non_from_clause_subqueries_for_eval_at;
use crate::vdbe::builder::ProgramBuilder;
use crate::{emit_explain, LimboError};
use tracing::instrument;

use tracing::Level;

/// Emits bytecode for a compound SELECT statement (UNION, INTERSECT, EXCEPT, UNION ALL).
/// Returns the result column start register when in coroutine mode (for CTE subqueries),
/// or None for top-level queries.
///
/// This function is on the stack one time for each level of nested compound
/// subqueries. The work before and after the emission of the SELECTs is in
/// functions that are not inlined, so that their values are not in this frame
/// while the SELECTs are emitted.
#[instrument(skip_all, level = Level::DEBUG)]
pub fn emit_program_for_compound_select(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &mut Plan,
) -> crate::Result<Option<usize>> {
    let emission = prepare_compound_select(program, resolver, plan)?;
    let Plan::CompoundSelect {
        left, right_most, ..
    } = plan
    else {
        unreachable!()
    };

    program.with_scoped_result_cols_start(|program| {
        emit_compound_select(
            program,
            left,
            right_most,
            &emission.limit,
            &emission.offset,
            &emission.right_most_ctx.resolver,
            &emission.collations,
            emission.limit_ctx,
            emission.offset_reg,
            emission.reg_result_cols_start,
        )
    })?;
    finish_compound_select(program, plan, emission)
}

/// The values that [emit_program_for_compound_select] makes before it emits
/// the SELECTs of a compound query, and reads after them.
struct CompoundSelectEmission<'a> {
    order_by: Option<Vec<CompoundOrderByKey>>,
    limit: Option<Box<Expr>>,
    offset: Option<Box<Expr>>,
    right_most_ctx: Box<TranslateCtx<'a>>,
    limit_ctx: Option<LimitCtx>,
    offset_reg: Option<usize>,
    /// The destination of the compound query. With ORDER BY, the SELECTs
    /// write to a collection index, and the sorted rows go to this
    /// destination.
    real_query_destination: QueryDestination,
    num_result_cols: usize,
    collations: Vec<CollationSeq>,
    /// The index that collects the rows of a compound query with ORDER BY.
    collection: Option<TempIndex>,
    reg_result_cols_start: Option<usize>,
    leftmost_result_columns: Vec<ResultSetColumn>,
}

/// Prepares the emission of the SELECTs of a compound query: the LIMIT and
/// OFFSET counters, the destination of the SELECTs, and the result registers.
#[inline(never)]
fn prepare_compound_select<'a>(
    program: &mut ProgramBuilder,
    resolver: &Resolver<'a>,
    plan: &mut Plan,
) -> crate::Result<Box<CompoundSelectEmission<'a>>> {
    let Plan::CompoundSelect {
        left,
        right_most,
        limit,
        offset,
        order_by,
    } = plan
    else {
        crate::bail_parse_error!("expected compound select plan");
    };
    let has_order_by = order_by.is_some();
    let order_by_owned = order_by.clone();
    let limit_owned = limit.clone();
    let offset_owned = offset.clone();
    let right_most_ctx = TranslateCtx::new_boxed(
        program,
        resolver.fork_with_expr_cache(),
        right_most.table_references.joined_tables().len(),
        false,
    );

    emit_non_from_clause_subqueries_for_eval_at(
        program,
        &right_most_ctx.resolver,
        &mut right_most.non_from_clause_subqueries,
        &[],
        None,
        EvalAt::BeforeLoop,
        |subquery| matches!(subquery.origin, SubqueryOrigin::SelectLimitOffset),
    )?;

    // Each subselect shares the same limit_ctx and offset, because the LIMIT, OFFSET applies to
    // the entire compound select, not just a single subselect.
    // When ORDER BY is present, LIMIT/OFFSET apply to the final sorted output, not intermediate results.
    let limit_ctx = if has_order_by {
        None
    } else {
        limit_owned
            .as_ref()
            .map(|limit| {
                let reg = program.alloc_register();
                Scope::new(program).run(InitLimit {
                    counter: Counter::seam_from_register(reg),
                    expr: limit,
                    resolver: &right_most_ctx.resolver,
                })?;
                Ok::<_, LimboError>(LimitCtx::new_shared(reg))
            })
            .transpose()?
    };
    let offset_reg = if has_order_by {
        None
    } else {
        offset_owned
            .as_ref()
            .map(|offset_expr| {
                let reg = program.alloc_register();
                Scope::new(program).run(InitOffset {
                    counter: Counter::seam_from_register(reg),
                    expr: offset_expr,
                    resolver: &right_most_ctx.resolver,
                    limit: LimitOfOffset::Required(limit_counter(limit_ctx)),
                })?;

                Ok::<_, LimboError>(reg)
            })
            .transpose()?
    };

    let real_query_destination = right_most.query_destination.clone();
    let num_result_cols = right_most.result_columns.len();
    let collations = compound_collations(left, right_most, resolver)?;

    // When ORDER BY is present, redirect compound output to a collection index,
    // then sort and emit to the real destination afterwards.
    let (query_destination, collection) = if has_order_by {
        let collection = create_collection_index(program, right_most, &collations)?;
        let dest = collection.destination(None, Rows::Inserted);
        (dest, Some(collection))
    } else {
        (real_query_destination.clone(), None)
    };

    // Allocate registers for result columns when we need to hold values before emitting.
    let reg_result_cols_start = match &query_destination {
        QueryDestination::CoroutineYield { .. }
        | QueryDestination::EphemeralTable { .. }
        | QueryDestination::RecursiveCteQueue { .. }
        | QueryDestination::EphemeralIndex { .. } => Some(program.alloc_registers(num_result_cols)),
        QueryDestination::ResultRows
        | QueryDestination::ExistsSubqueryResult { .. }
        | QueryDestination::RowValueSubqueryResult { .. } => None,
        other => {
            return Err(LimboError::InternalError(format!(
                "Unexpected query destination: {other:?} for compound select"
            )));
        }
    };

    emit_explain!(program, true, EqpDetail::Compound);

    // The compound query's result columns are the leftmost subselect's result columns
    // (per SQLite semantics). Save them so we can install them on `program` after
    // `emit_compound_select` finishes — emission of nested subqueries (e.g. IN-subqueries)
    // calls `emit_program_for_select`, which clobbers `program.result_columns`.
    let leftmost_result_columns = left[0].0.result_columns.clone();

    // These must also be set because we make the decision to start a transaction based on whether
    // any tables are actually touched by the query. Previously this only used the rightmost subselect's
    // table references, but that breaks down with e.g. "SELECT * FROM t UNION VALUES(1)" where VALUES(1)
    // does not have any table references and we would erroneously not start a transaction.
    for (plan, _) in left.iter() {
        program
            .table_references
            .extend(plan.table_references.clone());
    }
    program
        .table_references
        .extend(right_most.table_references.clone());

    // When ORDER BY is present, update all subselect destinations in the Plan
    // to write to the collection index instead of ResultRows.
    if has_order_by {
        set_select_plan_destination(plan, &query_destination);
    }
    Ok(Box::new(CompoundSelectEmission {
        order_by: order_by_owned,
        limit: limit_owned,
        offset: offset_owned,
        right_most_ctx,
        limit_ctx,
        offset_reg,
        real_query_destination,
        num_result_cols,
        collations,
        collection,
        reg_result_cols_start,
        leftmost_result_columns,
    }))
}

/// Sorts the rows of a compound query that has ORDER BY, and sets the result
/// columns of the program, after the SELECTs of the query are emitted.
#[inline(never)]
fn finish_compound_select(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    emission: Box<CompoundSelectEmission>,
) -> crate::Result<Option<usize>> {
    let CompoundSelectEmission {
        order_by: order_by_owned,
        limit: limit_owned,
        offset: offset_owned,
        right_most_ctx,
        real_query_destination,
        num_result_cols,
        collection,
        reg_result_cols_start,
        leftmost_result_columns,
        ..
    } = *emission;
    program.pop_current_parent_explain();

    // Install the compound query's result columns. Emission of nested subqueries above may
    // have overwritten `program.result_columns` (each `emit_program_for_select` call sets
    // it to the inner plan's result columns). Restore to the leftmost subselect's columns
    // so `column_count`/column metadata reflect the compound query, and so that the
    // ORDER BY emitter below sees the correct columns.
    program.result_columns = leftmost_result_columns;

    // When ORDER BY is present, sort the collected results and emit to the real destination.
    if let (Some(order_by), Some(collection)) = (order_by_owned, collection) {
        let result_reg = emit_compound_order_by(
            program,
            &order_by,
            &collection,
            num_result_cols,
            limit_owned.as_deref(),
            offset_owned.as_deref(),
            &real_query_destination,
            &right_most_ctx,
        )?;
        program.reg_result_cols_start = result_reg;
    } else {
        program.reg_result_cols_start = reg_result_cols_start;
    }

    // Emission redirects subplan destinations to internal collection/dedupe
    // indexes. The compound plan's externally visible destination is
    // right_most's, and callers read it after emission (e.g. the scan opener
    // locating a coroutine's yield register), so put the real one back.
    let Plan::CompoundSelect { right_most, .. } = plan else {
        unreachable!()
    };
    right_most.query_destination = real_query_destination;

    Ok(program.reg_result_cols_start)
}

/// What a compound operator emits after the term on its right.
enum CompoundArmRows {
    /// UNION ALL: the right term writes its rows to the destination of the operator.
    UnionAll,
    /// UNION or EXCEPT: both terms write to `index`. `destination` is
    /// where the rows of the index go afterwards, or None when the index is the
    /// destination of the operator itself.
    Dedupe {
        index: TempIndex,
        destination: Option<QueryDestination>,
    },
    /// INTERSECT: the left terms write to the index `left`, the right term
    /// to the index `right`, and the rows found in both go to `destination`.
    Intersect {
        left: TempIndex,
        right: TempIndex,
        destination: QueryDestination,
    },
}

/// A compound operator whose right term is emitted after all the terms on its left.
struct CompoundArm {
    op: EqpCompoundOp,
    /// The bytecode of the operator, which does not run when the LIMIT is 0.
    end: Skip,
    /// The LIMIT and OFFSET that apply to the rows of the operator.
    limit_ctx: Option<LimitCtx>,
    offset_reg: Option<usize>,
    rows: CompoundArmRows,
}

// Emits bytecode for a compound SELECT statement. The first term is emitted first, and it can
// read a subquery that is itself a compound SELECT. A recursion with one call per term would emit
// that subquery below one stack frame per term of this compound, so the depth of the stack would
// be the sum of the term counts of the nested compounds. Thus a first loop sets the destinations
// of the operators from the last to the first, the first term is emitted, and a second loop emits
// the right term of each operator from the first to the last.
#[allow(clippy::too_many_arguments)]
fn emit_compound_select(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    resolver: &Resolver,
    collations: &[CollationSeq],
    mut limit_ctx: Option<LimitCtx>,
    mut offset_reg: Option<usize>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    let arms = prepare_compound_arms(
        program,
        left,
        right_most,
        collations,
        &mut limit_ctx,
        &mut offset_reg,
    )?;

    let first_term = match left.first_mut() {
        Some((first_term, _)) => first_term,
        None => &mut *right_most,
    };
    let first_term_end = SkipWhenLimitIsZero {
        limit: limit_counter(limit_ctx),
        null: NullLimit::Runs,
    };
    Scope::new(program).run(first_term_end.over(|cx| {
        emit_compound_term(
            cx.seam_program(),
            first_term,
            EqpCompoundOp::LeftMost,
            limit,
            offset,
            resolver,
            limit_ctx,
            offset_reg,
            reg_result_cols_start,
        )
    }))?;

    emit_compound_right_terms(
        program,
        left,
        right_most,
        arms,
        limit,
        offset,
        resolver,
        reg_result_cols_start,
    )?;

    Ok(())
}

/// Sets the destinations of the operators of a compound SELECT, from the last
/// to the first, and makes the arm of each operator.
///
/// [emit_compound_select] is on the stack one time for each level of nested
/// compound SELECTs. This function is not inlined, so that its values are not
/// in that frame while the first term is emitted.
#[inline(never)]
fn prepare_compound_arms(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    collations: &[CollationSeq],
    limit_ctx: &mut Option<LimitCtx>,
    offset_reg: &mut Option<usize>,
) -> crate::Result<crate::alloc::Vec<CompoundArm>> {
    let mut arms = crate::alloc::Vec::try_with_capacity_ext(left.len())?;
    for term_idx in (1..=left.len()).rev() {
        let end = Scope::new(program).run(SkipWhenLimitIsZero {
            limit: limit_counter(*limit_ctx),
            null: NullLimit::Runs,
        });
        let (terms_before, terms_after) = left.split_at_mut(term_idx);
        let (plan, operator) = &mut terms_before[term_idx - 1];
        let right = match terms_after.first_mut() {
            Some((right, _)) => right,
            None => &mut *right_most,
        };
        let (op, rows) = match operator {
            CompoundOperator::UnionAll => {
                if matches!(
                    right.query_destination,
                    QueryDestination::EphemeralIndex { .. }
                        | QueryDestination::CoroutineYield { .. }
                        | QueryDestination::EphemeralTable { .. }
                        | QueryDestination::RecursiveCteQueue { .. }
                ) {
                    plan.query_destination = right.query_destination.clone();
                }
                (EqpCompoundOp::UnionAll, CompoundArmRows::UnionAll)
            }
            CompoundOperator::Union => {
                let union_destination = right.query_destination.clone();
                let affinity_str = match &union_destination {
                    QueryDestination::EphemeralIndex { affinity_str, .. } => affinity_str.clone(),
                    _ => None,
                };
                let reused_index = destination_index_for_dedupe(
                    &union_destination,
                    collations,
                    limit_ctx.is_some() || offset_reg.is_some(),
                );
                let new_dedupe_index = reused_index.is_none();
                let index = match reused_index {
                    Some(index) => index,
                    None => create_dedupe_index(program, right, collations)?,
                };
                for term in [&mut *plan, &mut *right] {
                    term.query_destination =
                        index.destination(affinity_str.clone(), Rows::Inserted);
                }
                let rows = CompoundArmRows::Dedupe {
                    index,
                    destination: new_dedupe_index.then_some(union_destination),
                };
                (EqpCompoundOp::Union, rows)
            }
            CompoundOperator::Intersect => {
                // For nested compound selects (e.g., A INTERSECT B UNION C), the outer UNION
                // sets right.query_destination to its dedupe_index. We need to capture
                // this BEFORE we overwrite it with our own indexes for the intersection.
                let intersect_destination = right.query_destination.clone();

                let left_index = create_dedupe_index(program, right, collations)?;
                plan.query_destination = left_index.destination(None, Rows::Inserted);

                let right_index = create_dedupe_index(program, right, collations)?;
                right.query_destination = right_index.destination(None, Rows::Inserted);
                let rows = CompoundArmRows::Intersect {
                    left: left_index,
                    right: right_index,
                    destination: intersect_destination,
                };
                (EqpCompoundOp::Intersect, rows)
            }
            CompoundOperator::Except => {
                let except_destination = right.query_destination.clone();
                let reused_index = destination_index_for_dedupe(
                    &except_destination,
                    collations,
                    limit_ctx.is_some() || offset_reg.is_some(),
                );
                let new_index = reused_index.is_none();
                let index = match reused_index {
                    Some(index) => index,
                    None => create_dedupe_index(program, right, collations)?,
                };
                plan.query_destination = index.destination(None, Rows::Inserted);
                right.query_destination = index.destination(None, Rows::Deleted);
                let rows = CompoundArmRows::Dedupe {
                    index,
                    destination: new_index.then_some(except_destination),
                };
                (EqpCompoundOp::Except, rows)
            }
        };
        arms.try_push(CompoundArm {
            op,
            end,
            limit_ctx: *limit_ctx,
            offset_reg: *offset_reg,
            rows,
        })?;
        // Only UNION ALL passes its LIMIT and OFFSET to the terms on its left. The other
        // operators apply them when they read their rows from their index.
        if op != EqpCompoundOp::UnionAll {
            *limit_ctx = None;
            *offset_reg = None;
        }
    }

    Ok(arms)
}

/// Emits the right term of each operator of a compound SELECT, from the first
/// to the last. This function is not inlined, so that its values are not in
/// the frame of [emit_compound_select] while the first term is emitted.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn emit_compound_right_terms(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    arms: crate::alloc::Vec<CompoundArm>,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    resolver: &Resolver,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    for (term_idx, arm) in (1..).zip(arms.into_iter().rev()) {
        let right = match left.get_mut(term_idx) {
            Some((right, _)) => right,
            None => &mut *right_most,
        };
        match arm.rows {
            CompoundArmRows::UnionAll => {
                let next_select = SkipWhenLimitIsZero {
                    limit: limit_counter(arm.limit_ctx),
                    null: NullLimit::Skips,
                };
                Scope::new(program).run(next_select.over(|cx| {
                    emit_compound_term(
                        cx.seam_program(),
                        right,
                        arm.op,
                        limit,
                        offset,
                        resolver,
                        arm.limit_ctx,
                        arm.offset_reg,
                        reg_result_cols_start,
                    )
                }))?;
            }
            CompoundArmRows::Dedupe { index, destination } => {
                emit_compound_term(
                    program,
                    right,
                    arm.op,
                    limit,
                    offset,
                    resolver,
                    None,
                    None,
                    reg_result_cols_start,
                )?;
                if let Some(destination) = destination {
                    Scope::new(program).run(ForwardRows {
                        from: &index,
                        only_in: None,
                        offset: arm.offset_reg.map(Counter::seam_from_register),
                        limit: limit_counter(arm.limit_ctx),
                        row: shared_row(reg_result_cols_start, &index),
                        to: &destination,
                        on_empty: OnEmpty::ToAdvance,
                    })?;
                }
            }
            CompoundArmRows::Intersect {
                left,
                right: right_index,
                destination,
            } => {
                emit_compound_term(
                    program,
                    right,
                    arm.op,
                    limit,
                    offset,
                    resolver,
                    None,
                    None,
                    reg_result_cols_start,
                )?;
                Scope::new(program).run(ForwardRows {
                    from: &left,
                    only_in: Some(&right_index),
                    offset: arm.offset_reg.map(Counter::seam_from_register),
                    limit: limit_counter(arm.limit_ctx),
                    row: shared_row(reg_result_cols_start, &left),
                    to: &destination,
                    on_empty: OnEmpty::ToEnd,
                })?;
            }
        }
        Scope::new(program).run(EndSkip(arm.end));
    }

    Ok(())
}

/// The registers that each term of the compound puts its rows in, when a
/// parent query reads them in place, as the row of a loop over `index`.
fn shared_row(reg_result_cols_start: Option<usize>, index: &TempIndex) -> Option<Vals> {
    reg_result_cols_start.map(|start| Vals::seam_from_registers(start, index.index().columns.len()))
}

/// The LIMIT counter of `limit_ctx`, for the operations. `LimitCtx` holds
/// the register because the code that emits a term reads it.
fn limit_counter(limit_ctx: Option<LimitCtx>) -> Option<Counter> {
    limit_ctx.map(|limit_ctx| Counter::seam_from_register(limit_ctx.reg_limit))
}

/// Emits the query of one term of a compound SELECT. `limit_ctx` and `offset_reg` are the
/// LIMIT and OFFSET of the compound when the term applies them itself.
#[allow(clippy::too_many_arguments)]
fn emit_compound_term(
    program: &mut ProgramBuilder,
    term: &mut SelectPlan,
    op: EqpCompoundOp,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    resolver: &Resolver,
    limit_ctx: Option<LimitCtx>,
    offset_reg: Option<usize>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    let mut term_ctx = prepare_compound_term(
        program,
        term,
        op,
        limit,
        offset,
        resolver,
        limit_ctx,
        offset_reg,
        reg_result_cols_start,
    )?;
    emit_query(program, term, &mut term_ctx)?;
    program.pop_current_parent_explain();
    Ok(())
}

/// Makes the context to emit one term of a compound SELECT, and emits what
/// comes before its query.
///
/// [emit_compound_term] is on the stack one time for each level of nested
/// compound SELECTs. This function is not inlined, so that the forked
/// [Resolver] and the other values that it makes are not in that frame while
/// the term is emitted.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn prepare_compound_term<'a>(
    program: &mut ProgramBuilder,
    term: &mut SelectPlan,
    op: EqpCompoundOp,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    resolver: &Resolver<'a>,
    limit_ctx: Option<LimitCtx>,
    offset_reg: Option<usize>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<Box<TranslateCtx<'a>>> {
    let mut term_ctx = TranslateCtx::new_boxed(
        program,
        resolver.fork_with_expr_cache(),
        term.table_references.joined_tables().len(),
        false,
    );
    term_ctx.reg_result_cols_start = reg_result_cols_start;
    if let Some(limit_ctx) = limit_ctx {
        term_ctx.limit_ctx = Some(limit_ctx);
        term.limit.clone_from(limit);
    }
    if offset_reg.is_some() {
        term.offset.clone_from(offset);
        term_ctx.reg_offset = offset_reg;
    }
    emit_explain!(
        program,
        true,
        EqpDetail::CompoundArm {
            op,
            temp_btree: !matches!(op, EqpCompoundOp::UnionAll | EqpCompoundOp::LeftMost),
        }
    );
    term_ctx.materialized_build_inputs =
        emit_materialized_build_inputs(program, &term_ctx.resolver, term)?;
    Ok(term_ctx)
}

/// Returns the destination's index when the compound can remove duplicates in it
/// directly: the index of an enclosing UNION or EXCEPT of the same compound, or the
/// ephemeral index of an IN whose key collations are the compound's. An index that
/// compares with other collations would merge or keep the wrong rows. An operator with a
/// LIMIT or OFFSET never writes into the destination's index, because it applies them while
/// it reads its rows from its own index into the destination.
fn destination_index_for_dedupe(
    destination: &QueryDestination,
    collations: &[CollationSeq],
    has_limit_or_offset: bool,
) -> Option<TempIndex> {
    if has_limit_or_offset {
        return None;
    }
    TempIndex::seam_from_destination(destination).filter(|index| {
        let index = index.index();
        !index.has_rowid
            && index
                .columns
                .iter()
                .map(|c| &c.collation)
                .eq(collations.iter())
    })
}

// Creates an ephemeral index that will be used to deduplicate the results of any sub-selects
fn create_dedupe_index(
    program: &mut ProgramBuilder,
    right_select: &SelectPlan,
    collations: &[CollationSeq],
) -> crate::Result<TempIndex> {
    let mut dedupe_columns =
        crate::alloc::Vec::try_with_capacity_ext(right_select.result_columns.len())?;
    for (i, c) in right_select.result_columns.iter().enumerate() {
        let name = c
            .name(&right_select.table_references)
            .map(|n| n.to_string())
            .unwrap_or_default();
        dedupe_columns.try_push(IndexColumn::new(name, i, collations[i].clone()))?;
    }

    let dedupe_index = Arc::new(Index {
        columns: dedupe_columns,
        name: Ident::new("compound_dedupe".to_string()),
        root_page: 0,
        ephemeral: true,
        table_name: String::new(),
        unique: false,
        has_rowid: false,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
    });
    Ok(Scope::new(program).run(OpenTempIndex(dedupe_index)))
}

/// Sets where a SELECT plan writes its rows, including each query in a compound SELECT.
pub(crate) fn set_select_plan_destination(plan: &mut Plan, destination: &QueryDestination) {
    match plan {
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (subplan, _) in left.iter_mut() {
                subplan.query_destination = destination.clone();
            }
            right_most.query_destination = destination.clone();
        }
        Plan::Select(select_plan) => {
            select_plan.query_destination = destination.clone();
        }
        Plan::RecursiveCte(plan) => plan.query_destination = destination.clone(),
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("only SELECT plans have query destinations")
        }
    }
}

/// Creates an ephemeral index for collecting all compound select results.
/// Uses `has_rowid=true` to allow duplicate entries (needed for UNION ALL).
fn create_collection_index(
    program: &mut ProgramBuilder,
    right_select: &SelectPlan,
    collations: &[CollationSeq],
) -> crate::Result<TempIndex> {
    let mut columns = crate::alloc::Vec::try_with_capacity_ext(right_select.result_columns.len())?;
    for (i, c) in right_select.result_columns.iter().enumerate() {
        let name = c
            .name(&right_select.table_references)
            .map(|n| n.to_string())
            .unwrap_or_default();
        columns.try_push(IndexColumn::new(name, i, collations[i].clone()))?;
    }

    let index = Arc::new(Index {
        columns,
        name: Ident::new("compound_collection".to_string()),
        root_page: 0,
        ephemeral: true,
        table_name: String::new(),
        unique: false,
        has_rowid: true, // Allow duplicates for UNION ALL
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
    });
    Ok(Scope::new(program).run(OpenTempIndex(index)))
}

/// The collation of each compound result column. Every ephemeral index of the
/// compound, including those of nested arms, uses it, as SQLite's
/// multiSelectCollSeq does.
fn compound_collations(
    left: &[(SelectPlan, CompoundOperator)],
    right_most: &SelectPlan,
    resolver: &Resolver,
) -> crate::Result<Vec<CollationSeq>> {
    let arms: Vec<&SelectPlan> = left
        .iter()
        .map(|(select, _)| select)
        .chain([right_most])
        .collect();
    (0..right_most.result_columns.len())
        .map(|column| compound_column_collation(&arms, column, resolver))
        .collect()
}

/// Emits bytecode for sorting compound select results and outputting them.
/// Reads from the collection index, inserts into a Sorter with ORDER BY keys,
/// then reads sorted rows and emits to the real destination with LIMIT/OFFSET.
#[allow(clippy::too_many_arguments)]
fn emit_compound_order_by(
    program: &mut ProgramBuilder,
    order_by: &[CompoundOrderByKey],
    collection: &TempIndex,
    num_result_cols: usize,
    limit: Option<&Expr>,
    offset: Option<&Expr>,
    real_destination: &QueryDestination,
    right_most_ctx: &TranslateCtx,
) -> crate::Result<Option<usize>> {
    let mut cx = Scope::new(program);
    let sorted_rows = cx.run(SortRows {
        from: collection,
        order_by,
        result_columns: num_result_cols,
    })?;

    // The LIMIT and OFFSET count the sorted rows.
    let limit = limit
        .map(|limit_expr| {
            let counter = cx.run(DeclareCounter);
            cx.run(InitLimit {
                counter,
                expr: limit_expr,
                resolver: &right_most_ctx.resolver,
            })?;
            Ok::<_, LimboError>(counter)
        })
        .transpose()?;
    let offset = offset
        .map(|offset_expr| {
            let counter = cx.run(DeclareCounter);
            cx.run(InitOffset {
                counter,
                expr: offset_expr,
                resolver: &right_most_ctx.resolver,
                limit: LimitOfOffset::IfAny(limit),
            })?;
            Ok::<_, LimboError>(counter)
        })
        .transpose()?;

    // The caller reads the result of the compound query in these registers.
    let result_start_reg = program.alloc_registers(num_result_cols);
    Scope::new(program).run(ForwardSortedRows {
        rows: sorted_rows,
        offset,
        limit,
        row: Vals::seam_from_registers(result_start_reg, num_result_cols),
        to: real_destination,
    })?;

    Ok(Some(result_start_reg))
}

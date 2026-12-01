use super::emitter::{emit_program, TranslateCtx};
use super::expr_context::ExprContext;
use super::plan::{
    Distinctness, InSeekSource, JoinOrderMember, NamedWindowBound, NamedWindowDef, Operation,
    OuterQueryReference, QueryDestination, Search, TableReferences, Window,
};
use crate::ast::ResultColumn;
use crate::ast::SortOrder;
use crate::ast::{self, CompoundSelect, Expr};
use crate::dialect::SortTermMatching;
use crate::schema::{Column, Table};
use crate::stack::trace_stack;
use crate::sync::Arc;
use crate::translate::collate::{compound_order_by_collation, CollationSeq, TextCollation};
use crate::translate::emitter::{OperationMode, Resolver};
use crate::translate::expand::{expand_select, CteScope};
use crate::translate::expr::expr_type::select_column_type;
use crate::translate::expr::{
    bind_and_rewrite_expr, bind_names_and_subqueries, column_reference_name,
    expr_contains_function_that_changes_within_statement, expr_vector_size,
    skip_parens_and_collate, walk_expr, walk_expr_mut, BindScope, WalkControl,
};
use crate::translate::group_by::compute_group_by_sort_order;
use crate::translate::insert::expr_contains_subquery;
use crate::translate::optimizer::{optimize_plan, Optimizable};
use crate::translate::plan::SubqueryOrigin;
use crate::translate::plan::{
    resolve_unqualified_column, GroupBy, Plan, ResultSetColumn, SelectPlan, SubqueryState,
    WhereTerm,
};
use crate::translate::planner::{
    append_vtab_predicates_to_where_clause, bind_join_conditions,
    break_predicate_at_and_boundaries, parse_limit, parse_where,
    resolve_window_and_aggregate_functions,
};
use crate::translate::result_row::emit_select_result;
use crate::translate::subquery::{
    plan_bound_subqueries, plan_subqueries_from_select_plan, plan_subqueries_from_values,
};
use crate::translate::window::plan_windows;
use crate::util::{exprs_are_equivalent, exprs_are_equivalent_as_written, normalize_ident};
use crate::vdbe::builder::ProgramBuilderOpts;
use crate::vdbe::insn::Insn;
use crate::{vdbe::builder::ProgramBuilder, Result};
use std::borrow::Cow;

#[turso_macros::trace_stack]
pub fn translate_select(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<usize> {
    let (num_result_cols, _) = translate_select_with_source(
        select,
        resolver,
        program,
        query_destination,
        connection,
        None,
    )?;
    Ok(num_result_cols)
}

/// [translate_select] for the rows of `INSERT INTO t VALUES (...), (...)`. An
/// INSERT converts each row to its target column, so a bare VALUES source does
/// not need one type for the rows of a column, whatever WITH clause it carries.
/// `value_columns` has the column that each value of a row is written to.
pub fn translate_insert_source_select(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    value_columns: &[Option<&Column>],
) -> Result<(usize, Vec<crate::dialect::CastSource>)> {
    translate_select_with_source(
        select,
        resolver,
        program,
        query_destination,
        connection,
        Some(value_columns),
    )
}

#[turso_macros::trace_stack]
fn translate_select_with_source(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    insert_value_columns: Option<&[Option<&Column>]>,
) -> Result<(usize, Vec<crate::dialect::CastSource>)> {
    let mut plan = prepare_select_plan_from_arms(
        select.body.select,
        select.body.compounds,
        select.with,
        select.order_by,
        select.limit,
        resolver,
        program,
        &[],
        None,
        query_destination,
        connection,
        insert_value_columns.is_some(),
    )?;
    if program.trigger.is_some() {
        if let Some(virtual_table) = plan_first_virtual_table_name(&plan) {
            crate::bail_parse_error!("unsafe use of virtual table \"{}\"", virtual_table);
        }
    }
    let sources = match insert_value_columns {
        Some(value_columns) => insert_value_sources(&mut plan, value_columns, resolver)?,
        None => Vec::new(),
    };
    let num_result_cols = emit_select_plan(plan, resolver, program, connection)?;
    Ok((num_result_cols, sources))
}

/// The source type of each value of the rows that `plan` gives an INSERT.
/// The rows of a VALUES list can differ in type, so each of their values is
/// converted here to its column in `value_columns`, and has no source type
/// left.
fn insert_value_sources(
    plan: &mut Plan,
    value_columns: &[Option<&Column>],
    resolver: &Resolver,
) -> Result<Vec<crate::dialect::CastSource>> {
    if let Plan::Select(select) = plan {
        if !select.values.is_empty() {
            cast_values_rows_to_columns(select, value_columns, resolver)?;
            return Ok(vec![
                crate::dialect::CastSource::Unnamed;
                select.result_columns.len()
            ]);
        }
    }
    let (_, types) = crate::translate::plan::query_output_columns(
        plan,
        None,
        crate::translate::plan::OutputColumnNames::AsWritten,
        resolver,
    )?;
    Ok(types
        .into_iter()
        .map(|ty| crate::translate::expr::expr_type::dialect_cast_source(ty, resolver.schema()))
        .collect())
}

fn cast_values_rows_to_columns(
    select: &mut SelectPlan,
    value_columns: &[Option<&Column>],
    resolver: &Resolver,
) -> Result<()> {
    let env =
        crate::translate::expr::expr_type::TypeEnv::new(Some(&select.table_references), resolver);
    for row in &mut select.values {
        for (value, column) in row.iter_mut().zip(value_columns) {
            let Some(column) = column else {
                continue;
            };
            let source = || {
                crate::translate::expr::expr_type::cast_source_of(value, &env, resolver.schema())
            };
            let converted = crate::translate::emitter::new_values::assignment_cast(
                value, &source, column, resolver,
            )?;
            if let Some(converted) = converted {
                **value = converted;
            }
        }
    }
    Ok(())
}

/// Optimize and emit bytecode for an already-prepared select plan.
#[turso_macros::trace_stack]
pub fn emit_select_plan(
    mut plan: Plan,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<usize> {
    optimize_plan(program, &mut plan, resolver, connection)?;
    let num_result_cols;
    let opts = match &plan {
        Plan::Select(select) => {
            num_result_cols = select.result_columns.len();
            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_simple_select(select),
                approx_num_insns: estimate_num_instructions_for_simple_select(select),
                approx_num_labels: estimate_num_labels_for_simple_select(select),
            }
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            // Compound Selects must return the same number of columns
            num_result_cols = right_most.result_columns.len();

            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| count_required_cursors_for_simple_select(plan))
                        .sum::<usize>(),
                approx_num_insns: estimate_num_instructions_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| estimate_num_instructions_for_simple_select(plan))
                        .sum::<usize>(),
                approx_num_labels: estimate_num_labels_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| estimate_num_labels_for_simple_select(plan))
                        .sum::<usize>(),
            }
        }
        Plan::RecursiveCte(recursive_cte) => {
            num_result_cols = recursive_cte.initial_query.select_result_columns().len();
            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_plan(&plan),
                approx_num_insns: estimate_num_instructions_for_plan(&plan),
                approx_num_labels: estimate_num_labels_for_plan(&plan),
            }
        }
        _ => crate::bail_parse_error!("emit_select_plan called with non-SELECT plan"),
    };

    program.extend(&opts);
    emit_program(connection, resolver, program, plan)?;
    Ok(num_result_cols)
}

fn plan_first_virtual_table_name(plan: &Plan) -> Option<String> {
    match plan {
        Plan::Select(select_plan) => select_plan_first_virtual_table_name(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => select_plan_first_virtual_table_name(right_most).or_else(|| {
            left.iter()
                .find_map(|(plan, _)| select_plan_first_virtual_table_name(plan))
        }),
        Plan::RecursiveCte(recursive_cte) => {
            plan_first_virtual_table_name(&recursive_cte.initial_query)
                .or_else(|| plan_first_virtual_table_name(&recursive_cte.recursive_query))
        }
        Plan::Delete(_) | Plan::Update(_) => None,
    }
}

fn select_plan_first_virtual_table_name(select_plan: &SelectPlan) -> Option<String> {
    for joined_table in select_plan.joined_tables() {
        match &joined_table.table {
            Table::Virtual(virtual_table) if !virtual_table.innocuous => {
                return Some(virtual_table.name.clone());
            }
            Table::FromClauseSubquery(from_clause_subquery) => {
                if let Some(name) = plan_first_virtual_table_name(&from_clause_subquery.plan) {
                    return Some(name);
                }
            }
            _ => {}
        }
    }
    for subquery in &select_plan.non_from_clause_subqueries {
        if let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state {
            if let Plan::Select(plan) = plan.as_ref() {
                if let Some(name) = select_plan_first_virtual_table_name(plan) {
                    return Some(name);
                }
            }
        }
    }
    None
}

/// Plans `select`. `enclosing` is the scope of the clause that contains
/// `select`, or `None` for a statement or a view, which cannot name anything
/// outside itself.
pub fn prepare_select_plan(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    enclosing: Option<&BindScope>,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    prepare_select_plan_from_arms(
        select.body.select,
        select.body.compounds,
        select.with,
        select.order_by,
        select.limit,
        resolver,
        program,
        outer_query_refs,
        enclosing,
        query_destination,
        connection,
        false,
    )
}

/// Plans a first SELECT arm followed by zero or more compound arms.
///
/// Accepting the arms directly lets recursive CTE planning divide a stored
/// SELECT without allocating temporary compound-arm vectors.
#[allow(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub(crate) fn prepare_select_plan_from_arms(
    first_arm: ast::OneSelect,
    compound_arms: impl IntoIterator<Item = CompoundSelect, IntoIter: ExactSizeIterator>,
    with: Option<ast::With>,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    enclosing: Option<&BindScope>,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    is_insert_source: bool,
) -> Result<Plan> {
    let _nested_query = resolver.enter_nested_query()?;
    // Like SQLite's With.pOuter, the CTEs of `with` are found before the CTEs
    // of the enclosing queries.
    let enclosing_ctes = enclosing.and_then(|scope| scope.ctes);
    let cte_scope = with
        .map(|with| CteScope::new(with, enclosing_ctes, outer_query_refs, program))
        .transpose()?;
    let scope = BindScope {
        parent: enclosing,
        ctes: cte_scope.as_ref().or(enclosing_ctes),
        ..BindScope::default()
    };
    // The length tells whether there are compound arms. A peek would keep a
    // copy of the next arm in this frame and in the frame of
    // prepare_compound_select_plan while the arms are planned.
    let compound_arms = compound_arms.into_iter();
    if compound_arms.len() == 0 {
        return Ok(Plan::Select(prepare_one_select_plan(
            first_arm,
            resolver,
            program,
            limit,
            order_by,
            &scope,
            outer_query_refs,
            query_destination,
            connection,
            is_insert_source,
        )?));
    }
    let first = prepare_first_compound_arm(
        first_arm,
        resolver,
        program,
        &scope,
        outer_query_refs,
        &query_destination,
        connection,
    )?;
    prepare_compound_select_plan(
        first,
        compound_arms,
        &scope,
        order_by,
        limit,
        resolver,
        program,
        outer_query_refs,
        query_destination,
        connection,
    )
}

/// Plans the first arm of a compound SELECT. The arm can hold the nested FROM
/// subqueries. This function is not inlined, so that the copy of the query
/// destination is not in the frame of [prepare_select_plan_from_arms] while
/// the arm is planned.
#[inline(never)]
fn prepare_first_compound_arm(
    first_arm: ast::OneSelect,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: &QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Box<SelectPlan>> {
    prepare_one_select_plan(
        first_arm,
        resolver,
        program,
        None,
        vec![],
        scope,
        outer_query_refs,
        query_destination.clone(),
        connection,
        false,
    )
}

/// Plans a compound SELECT: the plan of its first arm and the compound arms
/// after it.
///
/// This function is not inlined, so that the values of the compound plan are
/// not in the stack frame of [prepare_select_plan_from_arms].
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn prepare_compound_select_plan(
    first: Box<SelectPlan>,
    compound_arms: impl ExactSizeIterator<Item = CompoundSelect>,
    scope: &BindScope,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let mut last = first;
    let mut left = Vec::with_capacity(compound_arms.len());
    for CompoundSelect {
        select: compound_select,
        operator,
    } in compound_arms
    {
        push_compound_arm(&mut left, last, operator);
        last = prepare_one_select_plan(
            compound_select,
            resolver,
            program,
            None,
            vec![],
            scope,
            outer_query_refs,
            query_destination.clone(),
            connection,
            false,
        )?;
    }

    finish_compound_select_plan(
        left, last, order_by, limit, scope, resolver, program, connection,
    )
}

/// Adds a planned arm of a compound SELECT to the arms on the left. This
/// function is not inlined, so that the [SelectPlan] that it moves out of the
/// [Box] is not in the frame of [prepare_compound_select_plan] while the
/// next arm is planned.
#[inline(never)]
fn push_compound_arm(
    left: &mut Vec<(SelectPlan, ast::CompoundOperator)>,
    arm: Box<SelectPlan>,
    operator: ast::CompoundOperator,
) {
    left.push((*arm, operator));
}

/// Makes the plan of a compound SELECT from its planned arms. Then plans its
/// LIMIT, OFFSET and ORDER BY.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn finish_compound_select_plan(
    left: Vec<(SelectPlan, ast::CompoundOperator)>,
    mut last: Box<SelectPlan>,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    scope: &BindScope,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let right_most_num_result_columns = last.result_columns.len();
    for (plan, operator) in &left {
        if plan.result_columns.len() != right_most_num_result_columns {
            crate::bail_parse_error!(
                "SELECTs to the left and right of {} do not have the same number of result columns",
                operator
            );
        }
    }
    // The rightmost arm evaluates the subqueries of the LIMIT and OFFSET of
    // the compound.
    let subqueries = std::cell::RefCell::new(Vec::new());
    let scope = BindScope {
        subqueries: Some(&subqueries),
        ..*scope
    };
    let (mut limit, mut offset) = limit.map_or(Ok((None, None)), |limit| {
        parse_limit(limit, &scope, resolver, program, connection)
    })?;
    plan_bound_subqueries(
        program,
        limit.iter_mut().chain(offset.iter_mut()).map(|e| &mut **e),
        &mut subqueries.take(),
        &mut last.non_from_clause_subqueries,
        &mut last.table_references,
        resolver,
    )?;

    // ORDER BY names can come from any arm of a compound SELECT.
    let all_plans: Vec<&SelectPlan> = left
        .iter()
        .map(|(plan, _)| plan)
        .chain(std::iter::once(&*last))
        .collect();
    let order_by = resolve_compound_order_by(&order_by, &all_plans, resolver)?;

    Ok(Plan::CompoundSelect {
        left,
        right_most: last,
        limit,
        offset,
        order_by,
    })
}

#[allow(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
fn prepare_one_select_plan(
    select: ast::OneSelect,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    is_insert_source: bool,
) -> Result<Box<SelectPlan>> {
    match select {
        ast::OneSelect::Select {
            columns,
            from,
            where_clause,
            group_by,
            distinctness,
            window_clause,
        } => {
            let mut head = prepare_select_head(
                columns,
                where_clause,
                group_by,
                distinctness,
                window_clause,
                limit,
                order_by,
                query_destination,
                outer_query_refs,
            );
            head.columns = expand_select(
                std::mem::take(&mut head.columns),
                from,
                scope,
                &mut head.table_references,
                &mut head.where_predicates,
                &mut head.vtab_predicates,
                resolver,
                program,
                connection,
            )?;

            finish_select_plan(head, scope, resolver, program, connection)
        }
        ast::OneSelect::Values(values) => prepare_values_plan(
            values,
            limit,
            order_by,
            scope,
            outer_query_refs,
            query_destination,
            resolver,
            program,
            connection,
            is_insert_source,
        ),
    }
}

/// The values of a SELECT core that are alive while its FROM clause is planned.
struct SelectHead {
    columns: Vec<ResultColumn>,
    where_clause: Option<Box<ast::Expr>>,
    group_by: Option<ast::GroupBy>,
    distinctness: Option<ast::SelectDistinctness>,
    window_clause: Vec<ast::WindowDef>,
    where_predicates: Vec<WhereTerm>,
    vtab_predicates: Vec<ast::Expr>,
    table_references: TableReferences,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    query_destination: QueryDestination,
}

/// Makes the [SelectHead] that the FROM clause of a SELECT core is planned
/// into.
///
/// [prepare_one_select_plan] is on the stack one time for each level of
/// nested FROM subqueries. This function is not inlined, so that its values
/// are not in that frame while the nested subqueries are planned. The head is
/// in a [Box] for the same reason.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn prepare_select_head(
    columns: Vec<ResultColumn>,
    where_clause: Option<Box<ast::Expr>>,
    group_by: Option<ast::GroupBy>,
    distinctness: Option<ast::SelectDistinctness>,
    window_clause: Vec<ast::WindowDef>,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    query_destination: QueryDestination,
    outer_query_refs: &[OuterQueryReference],
) -> Box<SelectHead> {
    Box::new(SelectHead {
        columns,
        where_clause,
        group_by,
        distinctness,
        window_clause,
        where_predicates: vec![],
        vtab_predicates: vec![],
        table_references: TableReferences::new(vec![], outer_query_refs.to_vec()),
        limit,
        order_by,
        query_destination,
    })
}

/// Plans the part of a SELECT core that comes after [expand_select], and
/// returns the plan of the SELECT core.
///
/// [prepare_one_select_plan] is on the stack one time for each level of
/// nested FROM subqueries. This function is not inlined, so that its large
/// values, for example the [SelectPlan], are on the stack only while it runs,
/// and not while the nested subqueries are planned.
#[inline(never)]
fn finish_select_plan(
    head: Box<SelectHead>,
    scope: &BindScope,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Box<SelectPlan>> {
    let SelectHead {
        columns,
        where_clause,
        mut group_by,
        mut distinctness,
        window_clause,
        where_predicates,
        mut vtab_predicates,
        table_references,
        limit,
        order_by,
        query_destination,
    } = *head;
    let result_columns = Vec::with_capacity(columns.len());
    let mut plan = SelectPlan {
        join_order: table_references
            .joined_tables()
            .iter()
            .enumerate()
            .map(|(i, t)| JoinOrderMember {
                table_id: t.internal_id,
                original_idx: i,
                is_outer: t.join_info.as_ref().is_some_and(|j| j.is_outer()),
            })
            .collect(),
        table_references,
        result_columns,
        where_clause: where_predicates,
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        offset: None,
        contains_constant_false_condition: false,
        query_destination,
        distinctness: match &distinctness {
            Some(ast::SelectDistinctness::Distinct) => Distinctness::Distinct {
                ctx: None,
                ordered: false,
            },
            Some(ast::SelectDistinctness::All | ast::SelectDistinctness::DistinctOn(_)) | None => {
                Distinctness::NonDistinct
            }
        },
        values: vec![],
        window: None,
        non_from_clause_subqueries: vec![],
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
    };

    // Like SQLite's resolveSelectStep, every name of every clause is bound
    // before any clause is planned. Subqueries are bound here too, and the
    // aggregates of this query that they read are collected while they are.
    let subqueries = std::cell::RefCell::new(Vec::new());
    let first_scalar_subqueries = std::cell::RefCell::new(Vec::new());
    let scope = &BindScope {
        subqueries: Some(&subqueries),
        first_scalar_subqueries: Some(&first_scalar_subqueries),
        ..*scope
    };
    resolver.begin_collecting_aggregates_from_subqueries();
    let mut windows: Vec<Window> = Vec::new();
    let mut named_windows: Vec<NamedWindowDef> = Vec::with_capacity(window_clause.len());
    {
        trace_stack!("bind_windows");
        for window_def in window_clause.iter() {
            let name = normalize_ident(window_def.name.as_str());
            let mut partition_by: Vec<_> = window_def
                .window
                .partition_by
                .iter()
                .map(|arg| *arg.clone())
                .collect();
            let mut order_by: Vec<_> = window_def
                .window
                .order_by
                .iter()
                .map(|col| {
                    (
                        *col.expr.clone(),
                        col.order.unwrap_or(SortOrder::Asc),
                        col.nulls,
                    )
                })
                .collect();
            for expr in partition_by
                .iter_mut()
                .chain(order_by.iter_mut().map(|(expr, _, _)| expr))
            {
                bind_names_and_subqueries(
                    expr,
                    Some(&mut plan.table_references),
                    scope,
                    resolver,
                    program,
                    connection,
                )?;
            }
            // Chain a `w2 AS (w1 ORDER BY ...)` definition to its base
            // (sqlite3WindowChain, window.c:1276). SQLite's grammar
            // only chains within the WINDOW clause, so:
            // - only EARLIER definitions are candidates, and
            // - the first definition is never chained — its base
            //   name (or a forward reference) is silently ignored,
            //   not an error.
            if let Some(base) = &window_def.window.base {
                if !named_windows.is_empty() {
                    let base_name = normalize_ident(base.as_str());
                    let Some(base_def) = named_windows.iter().rfind(|d| d.name == base_name) else {
                        crate::bail_parse_error!("no such window: {}", base_name);
                    };
                    if !window_def.window.partition_by.is_empty() {
                        crate::bail_parse_error!(
                            "cannot override PARTITION clause of window: {}",
                            base_name
                        );
                    }
                    let base_bound = base_def
                        .bound
                        .as_ref()
                        .expect("named defs retain bound until function resolution");
                    if !base_bound.order_by.is_empty() && !order_by.is_empty() {
                        crate::bail_parse_error!(
                            "cannot override ORDER BY clause of window: {}",
                            base_name
                        );
                    }
                    if base_def.user_frame_clause.is_some() {
                        crate::bail_parse_error!(
                            "cannot override frame specification of window: {}",
                            base_name
                        );
                    }
                    partition_by.clone_from(&base_bound.partition_by);
                    if order_by.is_empty() {
                        order_by.clone_from(&base_bound.order_by);
                    }
                }
            }
            named_windows.push(NamedWindowDef {
                name,
                user_frame_clause: window_def.window.frame_clause.clone(),
                bound: Some(NamedWindowBound {
                    partition_by,
                    order_by,
                }),
            });
        }
    }

    let mut aggregate_expressions = Vec::new();
    {
        trace_stack!("bind_result_columns");
        for column in columns.into_iter() {
            match column {
                ResultColumn::Star | ResultColumn::TableStar(_) => {
                    unreachable!("expand_select replaces every * in the result columns")
                }
                ResultColumn::Expr(mut expr, maybe_alias) => {
                    // Take the name before binding replaces the identifier.
                    let written_name =
                        column_reference_name(&expr).map(|name| name.as_str().to_string());
                    bind_names_and_subqueries(
                        &mut expr,
                        Some(&mut plan.table_references),
                        &BindScope {
                            clause: SubqueryOrigin::SelectList,
                            ..*scope
                        },
                        resolver,
                        program,
                        connection,
                    )?;
                    let contains_aggregates = resolve_window_and_aggregate_functions(
                        &expr,
                        resolver,
                        &mut aggregate_expressions,
                        Some(&mut windows),
                        &mut named_windows,
                    )?;
                    let (alias, implicit_column_name, written_name) = match &maybe_alias {
                        Some(ast::As::As(name)) | Some(ast::As::Elided(name)) => {
                            (Some(name.as_str().to_string()), None, None)
                        }
                        Some(ast::As::ImplicitColumnName(name)) => {
                            (None, Some(name.as_str().to_string()), written_name)
                        }
                        Some(ast::As::ReplacedColumnName(name)) => {
                            (None, None, Some(name.as_str().to_string()))
                        }
                        None => (None, None, written_name),
                    };
                    plan.result_columns.push(ResultSetColumn {
                        alias,
                        implicit_column_name,
                        written_name,
                        expr: *expr,
                        contains_aggregates,
                        values_condition_type: None,
                    });
                }
            }
        }
    }

    if plan.result_columns.len() > crate::types::MAX_COLUMN {
        crate::bail_parse_error!("too many columns in result set");
    }

    let mut having_predicates = None;
    let mut key = Vec::with_capacity(order_by.len());
    {
        trace_stack!("bind_clauses");
        let aggregates_moved_before_where = resolver.count_aggregates_moved_from_subqueries();
        let where_scope = BindScope {
            clause: SubqueryOrigin::SelectWhere,
            ..*scope
        };
        bind_join_conditions(
            &mut plan.where_clause,
            &mut plan.table_references,
            &plan.result_columns,
            &where_scope,
            resolver,
            program,
            connection,
        )?;
        let with_aliases = BindScope {
            aliases: &plan.result_columns,
            ..*scope
        };
        let where_scope = BindScope {
            aliases: &plan.result_columns,
            ..where_scope
        };
        parse_where(
            where_clause,
            &mut plan.table_references,
            &where_scope,
            &mut plan.where_clause,
            resolver,
            program,
            connection,
        )?;
        // SQLite adds table-function arguments after ON and WHERE terms.
        // Some virtual tables select the last constraint for a hidden column.
        append_vtab_predicates_to_where_clause(
            &mut vtab_predicates,
            &mut plan.table_references,
            &where_scope,
            &mut plan.where_clause,
            resolver,
            program,
            connection,
        )?;
        // A subquery in WHERE that reads an aggregate of this query's columns
        // is an error, as in SQLite's resolveSelectStep, which refuses
        // aggregates in WHERE (NC_AllowAgg is not set).
        if let Some(func) = resolver.aggregate_moved_from_subqueries(aggregates_moved_before_where)
        {
            crate::bail_parse_error!("misuse of aggregate: {}()", func);
        }

        if let Some(having) = group_by
            .as_mut()
            .and_then(|group_by| group_by.having.take())
        {
            let mut predicates = vec![];
            break_predicate_at_and_boundaries(*having, &mut predicates);
            // SQLite reports an alias of an aggregate used inside an aggregate in
            // HAVING while it resolves names, so the check reads the unbound names.
            for expr in predicates.iter() {
                check_aliased_aggregate_misuse(expr, &plan.table_references, &plan.result_columns)?;
            }
            for expr in predicates.iter_mut() {
                bind_names_and_subqueries(
                    expr,
                    Some(&mut plan.table_references),
                    &BindScope {
                        clause: SubqueryOrigin::SelectHaving,
                        ..with_aliases
                    },
                    resolver,
                    program,
                    connection,
                )?;
            }
            having_predicates = Some(predicates);
        }
        if let Some(group_by) = &mut group_by {
            for expr in group_by.exprs.iter_mut() {
                let is_copy = replace_column_number_with_copy_of_column_expr(
                    expr,
                    &plan.result_columns,
                    "GROUP BY",
                )?;
                if !is_copy {
                    bind_names_and_subqueries(
                        expr,
                        Some(&mut plan.table_references),
                        &BindScope {
                            clause: SubqueryOrigin::SelectGroupBy,
                            ..with_aliases.for_group_or_order_by()
                        },
                        resolver,
                        program,
                        connection,
                    )?;
                }
            }
        }

        let order_by_scope = BindScope {
            clause: SubqueryOrigin::SelectOrderBy,
            ..*scope
        };
        for mut o in order_by {
            bind_sort_term(
                &mut o.expr,
                "ORDER BY",
                &mut plan,
                &order_by_scope,
                resolver,
                program,
                connection,
            )?;
            key.push((o.expr, o.order.unwrap_or(ast::SortOrder::Asc), o.nulls));
        }
        if let Some(ast::SelectDistinctness::DistinctOn(distinct_on)) = &mut distinctness {
            for expr in distinct_on.iter_mut() {
                bind_sort_term(
                    expr,
                    "DISTINCT ON",
                    &mut plan,
                    &order_by_scope,
                    resolver,
                    program,
                    connection,
                )?;
            }
        }

        (plan.limit, plan.offset) = limit.map_or(Ok((None, None)), |l| {
            parse_limit(l, scope, resolver, program, connection)
        })?;

        debug_assert_bound(
            &plan,
            &named_windows,
            having_predicates.as_deref(),
            group_by.as_ref(),
            &key,
            distinctness.as_ref(),
        );
    }
    plan.non_from_clause_subqueries = subqueries.take();
    let aggregates_from_subqueries = resolver.take_aggregates_from_subqueries();

    {
        trace_stack!("process_group_by");
        if let Some(group_by) = group_by {
            if let Some(predicates) = &having_predicates {
                for expr in predicates.iter() {
                    resolve_window_and_aggregate_functions(
                        expr,
                        resolver,
                        &mut aggregate_expressions,
                        None,
                        &mut [],
                    )?;
                }
            }

            if !group_by.exprs.is_empty() {
                let exprs: Vec<ast::Expr> = group_by.exprs.into_iter().map(|expr| *expr).collect();
                let having = match having_predicates {
                    Some(having) => Some(move_group_by_only_having_terms_to_where(
                        having,
                        &exprs,
                        &aggregate_expressions,
                        &plan.table_references,
                        resolver,
                        &mut plan.where_clause,
                    )?)
                    .filter(|having| !having.is_empty()),
                    None => None,
                };
                plan.group_by = Some(GroupBy {
                    sort_order: Vec::new(),
                    nulls_order: Vec::new(),
                    exprs,
                    sort_elided: false,
                    having,
                    columns_read_by_group_subqueries: Vec::new(),
                    synthesized: false,
                });
            } else {
                // HAVING without GROUP BY: treat as ungrouped aggregation with filter
                plan.group_by = Some(GroupBy {
                    sort_order: Vec::new(),
                    nulls_order: Vec::new(),
                    sort_elided: false,
                    exprs: vec![],
                    having: having_predicates,
                    columns_read_by_group_subqueries: Vec::new(),
                    synthesized: false,
                });
            }
        }
    }

    plan.aggregates = aggregate_expressions;

    // An aggregate whose argument columns belong to the enclosing query
    // is computed by that query, not by this subquery (SQLite binds an
    // aggregate to the nearest query that supplies a referenced column).
    // Move those up so this subquery never computes them; the enclosing
    // query collects them once its subqueries are planned. When there is
    // no enclosing query the move fails and the aggregate stays here.
    let tables = &plan.table_references;
    plan.aggregates.retain(|agg| {
        !(aggregate_belongs_to_enclosing_query(agg, tables)
            && resolver.move_aggregate_to_enclosing_query(agg.clone()))
    });

    // HAVING without GROUP BY requires aggregates in the SELECT
    if let Some(ref group_by) = plan.group_by {
        if group_by.exprs.is_empty() && group_by.having.is_some() && plan.aggregates.is_empty() {
            crate::bail_parse_error!("HAVING clause on a non-aggregate query");
        }
    }

    let agg_count_before_order_by = plan.aggregates.len();
    let has_group_by = plan
        .group_by
        .as_ref()
        .is_some_and(|gb| !gb.exprs.is_empty());

    if matches!(distinctness, Some(ast::SelectDistinctness::Distinct)) {
        check_order_by_of_distinct_is_in_select_list(&key, &plan, resolver)?;
    }
    // Remove duplicate ORDER BY expressions, keeping the first occurrence.
    // Duplicates are semantically redundant.
    let mut i = 0;
    while i < key.len() {
        if key[..i]
            .iter()
            .any(|(prev, _, _)| exprs_are_equivalent(prev, &key[i].0))
        {
            key.remove(i);
        } else {
            i += 1;
        }
    }

    let distinct_on_expr_count = match distinctness {
        Some(ast::SelectDistinctness::DistinctOn(distinct_on)) => {
            sort_by_distinct_on_exprs(distinct_on, &mut key)?
        }
        _ => 0,
    };

    // SQLite optimizes away ORDER BY clauses after a rowid/INTEGER PRIMARY KEY column
    // when it's FIRST in the ORDER BY, since the table is stored in rowid order.
    // This means we truncate the ORDER BY to just the rowid column.
    // We do this for SQLite compatibility - SQLite truncates before validating, so
    // even invalid constructions like ORDER BY rowid, a IN (SELECT a, b FROM t) pass.
    let mut terms_cut_after_rowid = Vec::new();
    if key.len() > 1 && plan.table_references.joined_tables().len() == 1 {
        let joined = &plan.table_references.joined_tables()[0];
        let table_id = joined.internal_id;
        let rowid_alias_col = joined
            .btree()
            .and_then(|t| t.get_rowid_alias_column().map(|(idx, _)| idx));

        let first_is_rowid = match key[0].0.as_ref() {
            ast::Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } => *table == table_id && rowid_alias_col == Some(*column),
            ast::Expr::RowId {
                table,
                database: _database,
            } => *table == table_id,
            _ => false,
        };
        if first_is_rowid {
            terms_cut_after_rowid = key.split_off(1);
        }
    }

    {
        trace_stack!("process_order_by");
        let is_aggregate_query = has_group_by
            || agg_count_before_order_by > 0
            || result_columns_contain_aggregate(&plan.result_columns, resolver)?;
        if !is_aggregate_query {
            for (expr, _, _) in key.iter().take(distinct_on_expr_count) {
                if first_aggregate_without_over_clause(expr, resolver)?.is_some() {
                    crate::bail_parse_error!(
                        "an aggregate in a SELECT DISTINCT ON expression of a query with no other aggregate is not supported"
                    );
                }
            }
        }
        for (expr, _, _) in key.iter() {
            let had_agg = resolve_window_and_aggregate_functions(
                expr,
                resolver,
                &mut plan.aggregates,
                Some(&mut windows),
                &mut named_windows,
            )?;

            // SQLite rejects aggregate functions in ORDER BY when the query
            // has a FROM clause and is not already an aggregate query (no
            // GROUP BY and no aggregates in SELECT/HAVING).
            // e.g. SELECT f1 FROM t ORDER BY min(f1);
            // But SELECT 1 ORDER BY sum(1) is allowed (no FROM clause).
            let has_from = !plan.table_references.joined_tables().is_empty();
            if had_agg && has_from && !is_aggregate_query {
                let agg = &plan.aggregates[agg_count_before_order_by];
                crate::bail_parse_error!("misuse of aggregate: {}()", agg.func);
            }
        }
        let mut cut_aggregates = plan.aggregates.clone();
        let mut cut_windows = windows.clone();
        let mut cut_named_windows = named_windows.clone();
        for (expr, _, _) in terms_cut_after_rowid.iter() {
            resolve_window_and_aggregate_functions(
                expr,
                resolver,
                &mut cut_aggregates,
                Some(&mut cut_windows),
                &mut cut_named_windows,
            )?;
        }
        if !cut_windows.is_empty() && !is_aggregate_query {
            for (expr, _, _) in key.iter().chain(terms_cut_after_rowid.iter()) {
                if let Some(name) = first_aggregate_without_over_clause(expr, resolver)? {
                    crate::bail_parse_error!("misuse of aggregate: {}()", name);
                }
            }
        }
    }
    plan.order_by = key;

    // Single-row aggregate queries (aggregates without GROUP BY and without window functions)
    // produce exactly one row, so ORDER BY is meaningless. Clearing it here also avoids
    // eagerly validating subqueries in ORDER BY that SQLite would skip due to optimization.
    // Note: HAVING without GROUP BY sets group_by to Some with empty exprs, still single-row.
    let is_single_row_aggregate = !plan.aggregates.is_empty()
        && plan.group_by.as_ref().is_none_or(|gb| gb.exprs.is_empty())
        && windows.is_empty();
    if is_single_row_aggregate {
        let keys_are_aggregate_calls = plan
            .order_by
            .iter()
            .take(distinct_on_expr_count)
            .all(|(expr, _, _)| aggregate_call_name(expr, resolver).is_some());
        if !keys_are_aggregate_calls {
            crate::bail_parse_error!(
                "a SELECT DISTINCT ON expression that computes on an aggregate in a query without GROUP BY is not supported"
            );
        }
        plan.order_by.clear();
    }
    let distinct_on_key_count = distinct_on_expr_count.min(plan.order_by.len());
    if distinct_on_key_count > 0 {
        check_distinct_on_can_run_after_the_sort(&plan, distinct_on_key_count, resolver)?;
        plan.distinctness = Distinctness::DistinctOn {
            key_count: distinct_on_key_count,
        };
    }

    if let Some(group_by) = &mut plan.group_by {
        // now that we have resolved the ORDER BY expressions and aggregates, we can
        // compute the necessary sort order for the GROUP BY clause
        (group_by.sort_order, group_by.nulls_order) = compute_group_by_sort_order(
            &group_by.exprs,
            &plan.order_by,
            &plan.aggregates,
            resolver,
        );
        debug_assert_eq!(
            group_by.exprs.len(),
            group_by.sort_order.len(),
            "GROUP BY exprs and sort_order must have the same length"
        );
    }

    if !windows.is_empty() {
        plan_windows(program, &mut plan, resolver, &mut windows)?;
    }

    // Collect aggregates that this query's subqueries find to belong to
    // this query. Collection starts before the subqueries are planned
    // and ends after; the collected aggregates become this query's,
    // making it an aggregate query.
    plan_subqueries_from_select_plan(program, &mut plan, resolver)?;
    plan.aggregates.extend(aggregates_from_subqueries);

    {
        trace_stack!("validate_plan");
        validate_group_by_outer_scope_refs(&plan)?;

        validate_expr_correct_column_counts(&plan)?;
    }

    // Return the unoptimized query plan
    Ok(Box::new(plan))
}

/// Plans a VALUES clause. This function is not inlined, so that its large
/// values are not in the stack frame of [prepare_one_select_plan].
#[allow(clippy::too_many_arguments, clippy::vec_box)]
#[inline(never)]
fn prepare_values_plan(
    mut values: Vec<Vec<Box<ast::Expr>>>,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    is_insert_source: bool,
) -> Result<Box<SelectPlan>> {
    if !order_by.is_empty() {
        crate::bail_parse_error!("ORDER BY clause is not allowed with VALUES clause");
    }
    if limit.is_some() {
        crate::bail_parse_error!("LIMIT clause is not allowed with VALUES clause");
    }
    let len = values[0].len();
    if len > crate::types::MAX_COLUMN {
        crate::bail_parse_error!("too many columns in result set");
    }
    let mut result_columns = Vec::with_capacity(len);
    for i in 0..len {
        result_columns.push(ResultSetColumn {
            // these result_columns work as placeholders for the values, so the expr doesn't matter
            expr: ast::Expr::Literal(ast::Literal::Numeric(i.to_string())),
            alias: Some(format!("column{}", i + 1)),
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            values_condition_type: None,
        });
    }

    let mut table_references = TableReferences::new(vec![], outer_query_refs.to_vec());

    let mut non_from_clause_subqueries = vec![];
    plan_subqueries_from_values(
        program,
        &mut non_from_clause_subqueries,
        &mut table_references,
        &mut values,
        scope,
        resolver,
        connection,
    )?;

    // The values of a column are one result, so they have one type.
    // An INSERT converts each row to its target column, so its rows may differ in type.
    if !is_insert_source {
        let context =
            crate::translate::expr_context::ExprContext::new(Some(&table_references), resolver);
        for column in 0..len {
            crate::translate::collate::check_comparable_results(
                values
                    .iter()
                    .filter_map(|row| row.get(column))
                    .map(|v| v.as_ref()),
                &context,
            )?;
        }
    }

    let mut plan = SelectPlan {
        join_order: vec![],
        table_references,
        result_columns,
        where_clause: vec![],
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        offset: None,
        contains_constant_false_condition: false,
        query_destination,
        distinctness: Distinctness::NonDistinct,
        values,
        window: None,
        non_from_clause_subqueries,
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
    };

    validate_expr_correct_column_counts(&plan)?;
    if !is_insert_source {
        set_values_condition_types(&mut plan, resolver);
    }

    Ok(Box::new(plan))
}

fn set_values_condition_types(plan: &mut SelectPlan, resolver: &Resolver) {
    if resolver.schema().type_of_conditions().is_none() {
        return;
    }
    for column in 0..plan.result_columns.len() {
        let ty = select_column_type(plan, column, resolver);
        plan.result_columns[column].values_condition_type = ty.is_condition().then_some(ty);
    }
}

/// Whether a result column calls an aggregate, also one inside a window function
/// such as the `sum(a)` in `row_number() OVER (ORDER BY sum(a))`.
fn result_columns_contain_aggregate(
    result_columns: &[ResultSetColumn],
    resolver: &Resolver,
) -> Result<bool> {
    for result_column in result_columns {
        if first_aggregate_without_over_clause(&result_column.expr, resolver)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn first_aggregate_without_over_clause<'a>(
    expr: &'a ast::Expr,
    resolver: &Resolver,
) -> Result<Option<&'a str>> {
    let mut found = None;
    walk_expr(expr, &mut |e: &'a ast::Expr| -> Result<WalkControl> {
        if found.is_none() {
            found = aggregate_call_name(e, resolver);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(found)
}

/// The function name when `expr` itself is an aggregate call without an OVER clause.
fn aggregate_call_name<'a>(expr: &'a ast::Expr, resolver: &Resolver) -> Option<&'a str> {
    let (name, args_count, filter_over) = match expr {
        ast::Expr::FunctionCall {
            name,
            args,
            filter_over,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
        } => (name, args.len(), filter_over),
        ast::Expr::FunctionCallStar { name, filter_over } => (name, 0, filter_over),
        _ => return None,
    };
    if filter_over.over_clause.is_some() {
        return None;
    }
    matches!(
        resolver.resolve_function(name.as_str(), args_count),
        Ok(Some(func)) if func.is_aggregate()
    )
    .then_some(name.as_str())
}

/// Validate that all expressions in the plan return the correct number of values;
/// generally this only applies to parenthesized lists and subqueries.
fn validate_expr_correct_column_counts(plan: &SelectPlan) -> Result<()> {
    for result_column in plan.result_columns.iter() {
        let vec_size = expr_vector_size(&result_column.expr)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    for (expr, _, _) in plan.order_by.iter() {
        let vec_size = expr_vector_size(expr)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    if let Some(group_by) = &plan.group_by {
        for expr in group_by.exprs.iter() {
            let vec_size = expr_vector_size(expr)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
        if let Some(having) = &group_by.having {
            for expr in having.iter() {
                let vec_size = expr_vector_size(expr)?;
                if vec_size != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
        }
    }
    for aggregate in plan.aggregates.iter() {
        for arg in aggregate.input_exprs() {
            let vec_size = expr_vector_size(arg)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
    }
    for term in plan.where_clause.iter() {
        let vec_size = expr_vector_size(&term.expr)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    for expr in plan.values.iter() {
        for value in expr.iter() {
            let vec_size = expr_vector_size(value)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
    }
    if let Some(limit) = &plan.limit {
        let vec_size = expr_vector_size(limit)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    if let Some(offset) = &plan.offset {
        let vec_size = expr_vector_size(offset)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    Ok(())
}

/// SQLite compatibility: GROUP BY expressions in a correlated subquery cannot
/// reference columns from the outer query scope.
fn validate_group_by_outer_scope_refs(plan: &SelectPlan) -> Result<()> {
    if plan.table_references.outer_query_refs().is_empty() {
        return Ok(());
    }
    let Some(group_by) = &plan.group_by else {
        return Ok(());
    };
    for expr in &group_by.exprs {
        reject_outer_query_refs_in_group_by_expr(
            expr,
            &plan.table_references,
            &plan.non_from_clause_subqueries,
        )?;
    }
    Ok(())
}

fn reject_outer_query_refs_in_group_by_expr(
    expr: &Expr,
    table_references: &TableReferences,
    subqueries: &[super::plan::NonFromClauseSubquery],
) -> Result<()> {
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        match node {
            Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } => {
                if let Some(outer_ref) =
                    table_references.find_outer_query_ref_by_internal_id(*table)
                {
                    let column_name = outer_ref
                        .columns()
                        .get(*column)
                        .and_then(|col| col.name.as_deref())
                        .expect(
                            "bound outer-scope Expr::Column must point to a named column in schema",
                        );
                    crate::bail_parse_error!(
                        "no such column: {}.{}",
                        outer_ref.identifier,
                        normalize_ident(column_name)
                    );
                }
            }
            Expr::RowId {
                table,
                database: _database,
            } => {
                if let Some(outer_ref) =
                    table_references.find_outer_query_ref_by_internal_id(*table)
                {
                    crate::bail_parse_error!("no such column: {}.rowid", outer_ref.identifier);
                }
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let subquery = subqueries
                    .iter()
                    .find(|subquery| subquery.internal_id == *subquery_id)
                    .expect("GROUP BY SubqueryResult must reference a planned subquery");
                let super::plan::SubqueryState::Unevaluated {
                    plan: Some(subquery_plan),
                } = &subquery.state
                else {
                    unreachable!("GROUP BY subquery must be in unevaluated state during planning");
                };
                reject_outer_scope_refs_inside_plan_tree(subquery_plan, table_references)?;
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

fn reject_outer_scope_refs_inside_plan_tree(
    plan: &Plan,
    current_scope_table_refs: &TableReferences,
) -> Result<()> {
    match plan {
        Plan::Select(select_plan) => {
            reject_outer_scope_refs_inside_select_plan(select_plan, current_scope_table_refs)
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (sub_plan, _) in left {
                reject_outer_scope_refs_inside_select_plan(sub_plan, current_scope_table_refs)?;
            }
            reject_outer_scope_refs_inside_select_plan(right_most, current_scope_table_refs)
        }
        Plan::RecursiveCte(recursive_cte) => {
            reject_outer_scope_refs_inside_plan_tree(
                &recursive_cte.initial_query,
                current_scope_table_refs,
            )?;
            reject_outer_scope_refs_inside_plan_tree(
                &recursive_cte.recursive_query,
                current_scope_table_refs,
            )
        }
        Plan::Delete(_) | Plan::Update(_) => Ok(()),
    }
}

fn reject_outer_scope_refs_inside_select_plan(
    plan: &SelectPlan,
    current_scope_table_refs: &TableReferences,
) -> Result<()> {
    for outer_ref in plan
        .table_references
        .outer_query_refs()
        .iter()
        .filter(|outer_ref| outer_ref.is_used())
    {
        if current_scope_table_refs
            .find_outer_query_ref_by_internal_id(outer_ref.internal_id)
            .is_none()
        {
            continue;
        }
        if let Some(col_idx) = outer_ref.col_used_mask.iter().next() {
            let column_name = outer_ref
                .columns()
                .get(col_idx)
                .and_then(|col| col.name.as_deref())
                .expect("bound outer-scope Expr::Column must point to a named column in schema");
            crate::bail_parse_error!(
                "no such column: {}.{}",
                outer_ref.identifier,
                normalize_ident(column_name)
            );
        }
        if outer_ref.rowid_referenced {
            crate::bail_parse_error!("no such column: {}.rowid", outer_ref.identifier);
        }
        unreachable!("used outer query reference must reference at least one column or rowid");
    }

    for subquery in &plan.non_from_clause_subqueries {
        let super::plan::SubqueryState::Unevaluated {
            plan: Some(subquery_plan),
        } = &subquery.state
        else {
            continue;
        };
        reject_outer_scope_refs_inside_plan_tree(subquery_plan, current_scope_table_refs)?;
    }

    for joined_table in plan.table_references.joined_tables().iter() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &joined_table.table {
            reject_outer_scope_refs_inside_plan_tree(
                from_clause_subquery.plan.as_ref(),
                current_scope_table_refs,
            )?;
        }
    }

    Ok(())
}

/// Binds an ORDER BY or DISTINCT ON term, like SQLite's resolveOrderGroupBy.
/// In SQLite a term that is only a name, ignoring COLLATE, is a result alias
/// before it is a column, and a name in any other term is a column before it
/// is an alias. In PostgreSQL only a term that is only a name can name an
/// alias. A term that is a column number is a copy of a bound result column,
/// so it is not bound again.
fn bind_sort_term(
    expr: &mut ast::Expr,
    clause: &str,
    plan: &mut SelectPlan,
    scope: &BindScope,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    if replace_column_number_with_copy_of_column_expr(expr, &plan.result_columns, clause)? {
        return Ok(());
    }
    check_sort_name_is_one_output_column(expr, clause, plan, resolver)?;
    let (is_name, reads_aliases) = match resolver.catalog.dialect.sort_term_matching() {
        SortTermMatching::Sqlite => (bare_name(skip_parens_and_collate(expr)).is_some(), true),
        SortTermMatching::Sql92 => {
            let is_name = bare_name(expr).is_some();
            (is_name, is_name)
        }
    };
    let scope = BindScope {
        aliases: if reads_aliases {
            &plan.result_columns
        } else {
            &[]
        },
        aliases_before_columns: is_name,
        ..*scope
    };
    if resolver
        .catalog
        .dialect
        .subquery_order_by_sees_outer_queries()
    {
        return bind_names_and_subqueries(
            expr,
            Some(&mut plan.table_references),
            &scope,
            resolver,
            program,
            connection,
        );
    }
    let scope = BindScope {
        parent: None,
        ..scope
    };
    let outer_query_refs = std::mem::take(plan.table_references.outer_query_refs_mut());
    let result = bind_names_and_subqueries(
        expr,
        Some(&mut plan.table_references),
        &scope,
        resolver,
        program,
        connection,
    );
    *plan.table_references.outer_query_refs_mut() = outer_query_refs;
    result
}

/// Asserts that the clauses of a SELECT core have no name or subquery left to
/// bind. Each subquery binds its own names when it is bound.
fn debug_assert_bound(
    plan: &SelectPlan,
    named_windows: &[NamedWindowDef],
    having: Option<&[ast::Expr]>,
    group_by: Option<&ast::GroupBy>,
    order_by: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    distinctness: Option<&ast::SelectDistinctness>,
) {
    if !cfg!(debug_assertions) {
        return;
    }
    let window_exprs = named_windows
        .iter()
        .filter_map(|window| window.bound.as_ref())
        .flat_map(|bound| {
            bound
                .partition_by
                .iter()
                .chain(bound.order_by.iter().map(|(expr, _, _)| expr))
        });
    let distinct_on = match distinctness {
        Some(ast::SelectDistinctness::DistinctOn(exprs)) => exprs.as_slice(),
        _ => &[],
    };
    let exprs = window_exprs
        .chain(plan.result_columns.iter().map(|column| &column.expr))
        .chain(plan.where_clause.iter().map(|term| &term.expr))
        .chain(having.unwrap_or_default())
        .chain(
            group_by
                .into_iter()
                .flat_map(|group_by| group_by.exprs.iter().map(|expr| expr.as_ref())),
        )
        .chain(order_by.iter().map(|(expr, _, _)| expr.as_ref()))
        .chain(distinct_on.iter().map(|expr| expr.as_ref()))
        .chain(plan.limit.as_deref())
        .chain(plan.offset.as_deref());
    for expr in exprs {
        let _ = walk_expr(expr, &mut |e: &ast::Expr| {
            assert!(
                !matches!(
                    e,
                    ast::Expr::Id(_)
                        | ast::Expr::Qualified(..)
                        | ast::Expr::DoublyQualified(..)
                        | ast::Expr::Subquery(_)
                        | ast::Expr::Exists(_)
                        | ast::Expr::InSelect { .. }
                ),
                "name or subquery left unbound after the name pass: {e:?}"
            );
            Ok(WalkControl::Continue)
        });
    }
}

/// Makes the bound DISTINCT ON expressions the first ORDER BY terms and returns how many there are.
///
/// ORDER BY terms the query wrote keep their place, so they must start with DISTINCT ON
/// expressions.
#[allow(clippy::vec_box)]
fn sort_by_distinct_on_exprs(
    distinct_on: Vec<Box<ast::Expr>>,
    order_by: &mut Vec<(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)>,
) -> Result<usize> {
    let mut distinct_exprs: Vec<Box<ast::Expr>> = Vec::with_capacity(distinct_on.len());
    for expr in distinct_on {
        if !distinct_exprs
            .iter()
            .any(|seen| exprs_are_equivalent_as_written(seen, &expr))
        {
            distinct_exprs.push(expr);
        }
    }

    let is_distinct_expr = |expr: &ast::Expr| {
        distinct_exprs
            .iter()
            .any(|distinct_expr| exprs_are_equivalent_as_written(distinct_expr, expr))
    };
    if !order_by
        .iter()
        .take(distinct_exprs.len())
        .all(|(expr, _, _)| is_distinct_expr(expr))
    {
        crate::bail_parse_error!(
            "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
        );
    }

    let distinct_expr_count = distinct_exprs.len();
    for distinct_expr in distinct_exprs {
        if !order_by
            .iter()
            .any(|(expr, _, _)| exprs_are_equivalent_as_written(expr, &distinct_expr))
        {
            order_by.push((distinct_expr, ast::SortOrder::Asc, None));
        }
    }
    Ok(distinct_expr_count)
}

/// DISTINCT ON drops rows after every result column was computed, and in a grouped query its
/// expressions are computed from the group's row.
fn check_distinct_on_can_run_after_the_sort(
    plan: &SelectPlan,
    key_count: usize,
    resolver: &Resolver,
) -> Result<()> {
    for result_column in plan.result_columns.iter() {
        if expr_contains_function_that_changes_within_statement(&result_column.expr, resolver)? {
            crate::bail_parse_error!(
                "SELECT DISTINCT ON with a volatile function in the select list is not supported"
            );
        }
    }
    let group_exprs: &[ast::Expr] = match &plan.group_by {
        Some(group_by) => &group_by.exprs,
        None if plan.aggregates.is_empty() => return Ok(()),
        None => &[],
    };
    for (expr, _, _) in plan.order_by.iter().take(key_count) {
        if !expr_reads_only_grouped_values(expr, group_exprs, resolver)? {
            crate::bail_parse_error!(
                "a DISTINCT ON expression that is neither a GROUP BY expression nor an aggregate is not supported"
            );
        }
    }
    Ok(())
}

fn expr_reads_only_grouped_values(
    expr: &ast::Expr,
    group_exprs: &[ast::Expr],
    resolver: &Resolver,
) -> Result<bool> {
    let mut only_grouped = true;
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if group_exprs
            .iter()
            .any(|group_expr| exprs_are_equivalent(group_expr, e))
            || aggregate_call_name(e, resolver).is_some()
        {
            return Ok(WalkControl::SkipChildren);
        }
        if matches!(
            e,
            ast::Expr::Column { .. }
                | ast::Expr::RowId { .. }
                | ast::Expr::Subquery(_)
                | ast::Expr::SubqueryResult { .. }
                | ast::Expr::Exists(_)
                | ast::Expr::InSelect { .. }
        ) {
            only_grouped = false;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(only_grouped)
}

#[allow(clippy::vec_box)]
fn check_order_by_of_distinct_is_in_select_list(
    order_by: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    if resolver.catalog.dialect.sort_term_matching() == SortTermMatching::Sqlite {
        return Ok(());
    }
    let is_in_select_list = |expr: &ast::Expr| {
        plan.result_columns
            .iter()
            .any(|column| exprs_are_equivalent_as_written(&column.expr, expr))
    };
    if !order_by.iter().all(|(expr, _, _)| is_in_select_list(expr)) {
        crate::bail_parse_error!(
            "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
        );
    }
    Ok(())
}

fn check_sort_name_is_one_output_column(
    expr: &ast::Expr,
    clause: &str,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    if resolver.catalog.dialect.sort_term_matching() == SortTermMatching::Sqlite {
        return Ok(());
    }
    let Some(name) = bare_name(expr) else {
        return Ok(());
    };
    let name = normalize_ident(name.as_str());
    let mut columns_with_name = plan
        .result_columns
        .iter()
        .filter(|column| column.name(&plan.table_references) == Some(name.as_str()));
    if let Some(first) = columns_with_name.next() {
        if columns_with_name.any(|other| !exprs_are_equivalent(&first.expr, &other.expr)) {
            crate::bail_parse_error!("{clause} \"{name}\" is ambiguous");
        }
    }
    Ok(())
}

fn bare_name(expr: &ast::Expr) -> Option<&ast::Name> {
    match expr {
        ast::Expr::Id(name) => Some(name),
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => bare_name(&exprs[0]),
        _ => None,
    }
}

/// Replaces a column number in an ORDER BY or GROUP BY expression with a copy of the column expression.
/// For example, in SELECT u.first_name, count(1) FROM users u GROUP BY 1 ORDER BY 2,
/// the column number 1 is replaced with u.first_name and the column number 2 is replaced with count(1).
///
/// Per SQLite documentation, only constant integers are treated as column references.
/// Non-integer numeric literals (floats) are treated as constant expressions.
/// Returns whether the expression was a column number.
fn replace_column_number_with_copy_of_column_expr(
    order_by_or_group_by_expr: &mut ast::Expr,
    columns: &[ResultSetColumn],
    clause_name: &str,
) -> Result<bool> {
    match order_by_or_group_by_expr {
        ast::Expr::Collate(inner, _) => {
            return replace_column_number_with_copy_of_column_expr(inner, columns, clause_name);
        }
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            return replace_column_number_with_copy_of_column_expr(
                exprs[0].as_mut(),
                columns,
                clause_name,
            );
        }
        _ => {}
    }

    // Extract the numeric literal string, handling both bare integers (e.g. `2`)
    // and unary-plus integers (e.g. `+2`). In SQLite, `ORDER BY +2` strips the
    // unary plus and still resolves `2` as a column index reference.
    let num_str = match order_by_or_group_by_expr {
        ast::Expr::Literal(ast::Literal::Numeric(num)) => Some(num.clone()),
        ast::Expr::Unary(ast::UnaryOperator::Positive, inner) => {
            if let ast::Expr::Literal(ast::Literal::Numeric(num)) = inner.as_ref() {
                Some(num.clone())
            } else {
                None
            }
        }
        ast::Expr::Unary(ast::UnaryOperator::Negative, inner) => {
            if let ast::Expr::Literal(ast::Literal::Numeric(num)) = inner.as_ref() {
                if num.parse::<i32>().is_ok() {
                    crate::bail_parse_error!(
                        "1st {} term out of range - should be between 1 and {}",
                        clause_name,
                        columns.len()
                    );
                }
            }
            None
        }
        _ => None,
    };
    if let Some(num) = num_str {
        // Only treat as column reference if it parses as an integer that fits
        // a 32-bit int, mirroring SQLite's sqlite3ExprIsInteger. Float
        // literals like "0.5" and integers past the 32-bit range are valid
        // constant expressions, not column references.
        if let Ok(column_number) = num.parse::<i32>() {
            if column_number <= 0 || column_number as usize > columns.len() {
                crate::bail_parse_error!(
                    "1st {} term out of range - should be between 1 and {}",
                    clause_name,
                    columns.len()
                );
            }
            let ResultSetColumn { expr, .. } = &columns[column_number as usize - 1];
            *order_by_or_group_by_expr = expr.clone();
            return Ok(true);
        }
        // Otherwise, leave the expression as-is (constant expression, case 3 per SQLite docs)
    }
    Ok(false)
}

/// Resolves a compound SELECT ORDER BY term to a 0-based result column index.
fn resolve_compound_order_by_expr(
    expr: &ast::Expr,
    all_plans: &[&SelectPlan],
    resolver: &Resolver,
    term_number: usize,
) -> Result<(usize, Option<CollationSeq>)> {
    let num_result_columns = all_plans[0].result_columns.len();
    match expr {
        // An explicit COLLATE wraps the column reference. Resolve the inner
        // reference and carry the collation so it overrides the referenced
        // column's own collation when the compound result is sorted.
        ast::Expr::Collate(inner, collation_name) => {
            let (col_idx, _) =
                resolve_compound_order_by_expr(inner, all_plans, resolver, term_number)?;
            let collation = compound_order_by_collation(
                all_plans,
                col_idx,
                TextCollation::new(collation_name.as_str())?,
                resolver,
            )?;
            return Ok((col_idx, Some(collation)));
        }
        // Case 1: Numeric column reference (e.g., ORDER BY 1). As in SQLite's
        // sqlite3ExprIsInteger, only literals that fit a 32-bit int count as
        // column positions.
        ast::Expr::Literal(ast::Literal::Numeric(num)) => {
            if let Ok(column_number) = num.parse::<i32>() {
                if column_number <= 0 || column_number as usize > num_result_columns {
                    crate::bail_parse_error!(
                        "{} ORDER BY term out of range - should be between 1 and {}",
                        column_number,
                        num_result_columns
                    );
                }
                return Ok((column_number as usize - 1, None));
            }
        }
        _ => {}
    }

    for plan in all_plans {
        if let ast::Expr::Id(name) = expr {
            let normalized_name = normalize_ident(name.as_str());
            for (index, result_column) in plan.result_columns.iter().enumerate() {
                if let Some(alias) = &result_column.alias {
                    if normalize_ident(alias) == normalized_name {
                        return Ok((index, None));
                    }
                }
            }
            for (index, result_column) in plan.result_columns.iter().enumerate() {
                if let Some(column_name) = result_column.name(&plan.table_references) {
                    if normalize_ident(column_name) == normalized_name {
                        return Ok((index, None));
                    }
                }
            }
        }

        // A result column holds a planned subquery, which a new copy of the
        // subquery never equals.
        if expr_contains_subquery(expr) {
            continue;
        }
        // A bind error means only that the term is not an expression of this
        // arm. SQLite suppresses the error too (resolveOrderByTermToExprList
        // sets db->suppressErr) and tries the next arm, and reports that the
        // term matches no column when no arm matches.
        let mut bound_expr = expr.clone();
        let mut table_references = plan.table_references.clone();
        if bind_and_rewrite_expr(
            &mut bound_expr,
            Some(&mut table_references),
            &BindScope::default(),
            resolver,
        )
        .is_err()
        {
            continue;
        }
        if let Some(index) = plan
            .result_columns
            .iter()
            .position(|result_column| exprs_are_equivalent(&bound_expr, &result_column.expr))
        {
            return Ok((index, None));
        }
    }

    crate::bail_parse_error!(
        "{} ORDER BY term does not match any column in the result set",
        ordinal(term_number)
    );
}

fn resolve_compound_order_by(
    order_by: &[ast::SortedColumn],
    plans: &[&SelectPlan],
    resolver: &Resolver,
) -> Result<Option<Vec<super::plan::CompoundOrderByKey>>> {
    if order_by.is_empty() {
        return Ok(None);
    }
    order_by
        .iter()
        .enumerate()
        .map(|(index, term)| {
            let (column, collation) =
                resolve_compound_order_by_expr(&term.expr, plans, resolver, index + 1)?;
            Ok((
                column,
                term.order.unwrap_or(ast::SortOrder::Asc),
                term.nulls,
                collation,
            ))
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

pub(crate) fn resolve_recursive_cte_queue_order(
    order_by: &[ast::SortedColumn],
    initial_query: &Plan,
    recursive_query: &Plan,
    resolver: &Resolver,
) -> Result<Option<Vec<super::plan::CompoundOrderByKey>>> {
    fn collect_selects<'a>(plan: &'a Plan, out: &mut Vec<&'a SelectPlan>) {
        match plan {
            Plan::Select(plan) => out.push(plan),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                out.extend(left.iter().map(|(plan, _)| plan));
                out.push(right_most);
            }
            Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("recursive CTE queries must be SELECT plans")
            }
        }
    }

    let mut plans = Vec::new();
    collect_selects(initial_query, &mut plans);
    collect_selects(recursive_query, &mut plans);
    resolve_compound_order_by(order_by, &plans, resolver)
}

fn ordinal(n: usize) -> String {
    let suffix = match (n % 10, n % 100) {
        (1, 11) | (2, 12) | (3, 13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{suffix}")
}

/// Counts cursors needed to emit a query plan.
fn count_required_cursors_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => count_required_cursors_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            count_required_cursors_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| count_required_cursors_for_simple_select(p))
                    .sum::<usize>()
        }
        Plan::RecursiveCte(recursive_cte) => {
            count_required_cursors_for_plan(&recursive_cte.initial_query)
                + count_required_cursors_for_plan(&recursive_cte.recursive_query)
                + 2
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn count_required_cursors_for_simple_select(plan: &SelectPlan) -> usize {
    let num_table_cursors: usize = plan
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 1,
            Operation::Search(search) => match search {
                Search::RowidEq { .. } => 1,
                Search::Seek { index, .. } => 1 + index.is_some() as usize,
                Search::InSeek { index, source } => match source {
                    // table cursor + new ephemeral cursor + optional index cursor
                    InSeekSource::LiteralList { .. } => 2 + index.is_some() as usize,
                    // table cursor + optional index cursor (ephemeral already counted)
                    InSeekSource::Subquery { .. } => 1 + index.is_some() as usize,
                },
            }
            Operation::IndexMethodQuery(_) => 1,
            Operation::HashJoin(_) => 2,
            // One table cursor + one cursor per index branch
            Operation::MultiIndexScan(multi_idx) => 1 + multi_idx.branches.len(),
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            count_required_cursors_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum();
    let has_group_by_with_exprs = plan
        .group_by
        .as_ref()
        .is_some_and(|gb| !gb.exprs.is_empty());
    let num_sorter_cursors = has_group_by_with_exprs as usize + !plan.order_by.is_empty() as usize;
    let num_pseudo_cursors = has_group_by_with_exprs as usize + !plan.order_by.is_empty() as usize;

    num_table_cursors + num_sorter_cursors + num_pseudo_cursors
}

/// Estimates bytecode instructions needed to emit a query plan.
fn estimate_num_instructions_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => estimate_num_instructions_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            estimate_num_instructions_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| estimate_num_instructions_for_simple_select(p))
                    .sum::<usize>()
                + 20 // overhead for compound select operations
        }
        Plan::RecursiveCte(recursive_cte) => {
            estimate_num_instructions_for_plan(&recursive_cte.initial_query)
                + estimate_num_instructions_for_plan(&recursive_cte.recursive_query)
                + 32
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn estimate_num_instructions_for_simple_select(select: &SelectPlan) -> usize {
    let table_instructions: usize = select
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 10,
            Operation::Search(_) => 15,
            Operation::IndexMethodQuery(_) => 15,
            Operation::HashJoin(_) => 20,
            // Multi-index scan: scan overhead per branch + deduplication + final rowid fetch
            Operation::MultiIndexScan(multi_idx) => 15 * multi_idx.branches.len() + 10,
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            10 + estimate_num_instructions_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum();

    let group_by_instructions = select.group_by.is_some() as usize * 10;
    let order_by_instructions = !select.order_by.is_empty() as usize * 10;
    let condition_instructions = select.where_clause.len() * 3;

    20 + table_instructions + group_by_instructions + order_by_instructions + condition_instructions
}

/// Estimates jump labels needed to emit a query plan.
fn estimate_num_labels_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => estimate_num_labels_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            estimate_num_labels_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| estimate_num_labels_for_simple_select(p))
                    .sum::<usize>()
                + 10 // overhead for compound select operations
        }
        Plan::RecursiveCte(recursive_cte) => {
            estimate_num_labels_for_plan(&recursive_cte.initial_query)
                + estimate_num_labels_for_plan(&recursive_cte.recursive_query)
                + 4
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn estimate_num_labels_for_simple_select(select: &SelectPlan) -> usize {
    let init_halt_labels = 2;
    // 3 loop labels for each table in main loop + 1 to signify end of main loop
    let table_labels = select
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 3,
            Operation::Search(_) => 3,
            Operation::IndexMethodQuery(_) => 3,
            Operation::HashJoin(_) => 3,
            // Multi-index scan needs extra labels for each branch + rowset loop
            Operation::MultiIndexScan(multi_idx) => 3 + multi_idx.branches.len() * 2,
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            3 + estimate_num_labels_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum::<usize>()
        + 1;

    let group_by_labels = select.group_by.is_some() as usize * 10;
    let order_by_labels = !select.order_by.is_empty() as usize * 10;
    let condition_labels = select.where_clause.len() * 2;

    init_halt_labels + table_labels + group_by_labels + order_by_labels + condition_labels
}

pub fn emit_simple_count(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    plan: &SelectPlan,
) -> Result<bool> {
    let cursors = plan
        .joined_tables()
        .first()
        .unwrap()
        .resolve_cursors(program, OperationMode::SELECT)?;

    let cursor_id = {
        match cursors {
            (_, Some(cursor_id)) | (Some(cursor_id), None) => cursor_id,
            _ => return Ok(false),
        }
    };

    // Count opcode only works on BTree cursors. Materialized view trigger
    // queries may have pseudo cursors — fall back to normal aggregation.
    if !program.cursor_is_btree(cursor_id) {
        return Ok(false);
    }

    let target_reg = program.alloc_register();

    program.emit_insn(Insn::Count {
        cursor_id,
        target_reg,
        exact: true,
    });

    program.emit_insn(Insn::Close { cursor_id });

    let agg = plan
        .aggregates
        .first()
        .expect("simple count requires exactly one aggregate");
    t_ctx
        .resolver
        .cache_expr_reg(Cow::Owned(agg.original_expr.clone()), target_reg, false);
    t_ctx.resolver.enable_expr_to_reg_cache();

    // The row counts against the LIMIT and OFFSET, which the arms of a
    // compound SELECT share.
    let label_after_row = program.allocate_label();
    emit_select_result(
        program,
        &t_ctx.resolver,
        plan,
        Some(label_after_row),
        Some(label_after_row),
        None,
        t_ctx.reg_offset,
        t_ctx.reg_result_cols_start.unwrap(),
        t_ctx.limit_ctx,
    )?;
    program.preassign_label_to_next_insn(label_after_row);
    Ok(true)
}

/// True when this aggregate belongs to the immediate enclosing query rather
/// than the subquery it is written in: every argument column is a reference to
/// the enclosing query (scope depth 0), and none is this query's own column.
/// SQLite binds an aggregate to the nearest query that supplies a referenced
/// column; an argument column referencing a further ancestor (scope depth > 0)
/// is not handled here, so the aggregate stays with this query.
fn aggregate_belongs_to_enclosing_query(
    agg: &super::plan::Aggregate,
    tables: &TableReferences,
) -> bool {
    let mut belongs = false;
    let mut disqualified = false;
    for arg in agg.input_exprs() {
        let _ = walk_expr(arg, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } = e {
                if tables
                    .joined_tables()
                    .iter()
                    .any(|t| t.internal_id == *table)
                {
                    disqualified = true;
                } else if let Some(outer) = tables.find_outer_query_ref_by_internal_id(*table) {
                    if outer.scope_depth == 0 {
                        belongs = true;
                    } else {
                        disqualified = true;
                    }
                }
            }
            Ok(WalkControl::Continue)
        });
    }
    belongs && !disqualified
}

/// Walk a HAVING expression looking for aggregate function calls whose arguments
/// reference aliases of aggregate result columns (SQLite ticket #2526).
fn check_aliased_aggregate_misuse(
    expr: &ast::Expr,
    table_references: &TableReferences,
    result_columns: &[ResultSetColumn],
) -> Result<()> {
    use crate::translate::expr::{walk_expr, WalkControl};

    walk_expr(expr, &mut |e| {
        match e {
            Expr::FunctionCall {
                name,
                args,
                distinctness: _distinctness,
                order_by,
                within_group: _within_group,
                filter_over,
            } => {
                let is_agg = matches!(
                    crate::function::Func::resolve_function(name.as_str(), args.len()),
                    Ok(Some(crate::function::Func::Agg(_)))
                );
                if is_agg {
                    for arg in args.iter() {
                        find_aliased_aggregate_ref(arg, table_references, result_columns)?;
                    }
                    for sorted in order_by.iter() {
                        find_aliased_aggregate_ref(&sorted.expr, table_references, result_columns)?;
                    }
                    if let Some(filter) = &filter_over.filter_clause {
                        find_aliased_aggregate_ref(filter, table_references, result_columns)?;
                    }
                    return Ok(WalkControl::SkipChildren);
                }
            }
            Expr::FunctionCallStar { name, filter_over } => {
                if matches!(
                    crate::function::Func::resolve_function(name.as_str(), 0),
                    Ok(Some(crate::function::Func::Agg(_)))
                ) {
                    if let Some(filter) = &filter_over.filter_clause {
                        find_aliased_aggregate_ref(filter, table_references, result_columns)?;
                    }
                    return Ok(WalkControl::SkipChildren);
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Moves each HAVING term that reads only constants and GROUP BY terms into WHERE,
/// like SQLite's havingToWhere(). Such a term has the same value for every row of a
/// group, so filtering the rows before grouping removes the same groups, and the
/// aggregates of those groups are never computed. Like SQLite, a literal false term
/// stays in HAVING.
fn move_group_by_only_having_terms_to_where(
    having: Vec<ast::Expr>,
    group_by_exprs: &[ast::Expr],
    aggregates: &[super::plan::Aggregate],
    table_references: &TableReferences,
    resolver: &Resolver,
    where_clause: &mut Vec<WhereTerm>,
) -> Result<Vec<ast::Expr>> {
    let mut remaining = Vec::new();
    for term in having {
        if !is_literal_false(&term)
            && is_constant_or_group_by(
                &term,
                group_by_exprs,
                aggregates,
                table_references,
                resolver,
            )?
        {
            where_clause.push(term.into());
        } else {
            remaining.push(term);
        }
    }
    Ok(remaining)
}

/// Matches the terms SQLite keeps in HAVING as always false (`EP_IsFalse`): integer
/// literal zero (decimal or hex, without `_` separators), `FALSE` and `x IN ()`.
/// `Expr::is_always_false()` is not used because it also matches other constant false
/// expressions such as `0.0`, `'0'` and `NOT 1`, which SQLite moves into WHERE.
/// SQLite's parser also folds `X AND 0` into `0` when X has no function call, so it
/// keeps `HAVING g = 2 AND 0` in HAVING, while here `g = 2` is moved.
fn is_literal_false(expr: &ast::Expr) -> bool {
    match expr {
        Expr::Literal(ast::Literal::Numeric(n)) => {
            match n.strip_prefix("0x").or_else(|| n.strip_prefix("0X")) {
                Some(hex_digits) => u64::from_str_radix(hex_digits, 16) == Ok(0),
                None => n.parse::<i64>() == Ok(0),
            }
        }
        Expr::Literal(ast::Literal::False) => true,
        Expr::InList {
            rhs,
            not: false,
            lhs: _lhs,
        } => rhs.is_empty(),
        _ => false,
    }
}

/// Checks that `term` has no aggregates and is constant once every GROUP BY term in
/// it is replaced by NULL. Like SQLite's sqlite3ExprIsConstantOrGroupBy(), a GROUP BY
/// term is only replaced when it groups with BINARY collation, because rows that
/// another collation puts in one group can differ under BINARY.
fn is_constant_or_group_by(
    term: &ast::Expr,
    group_by_exprs: &[ast::Expr],
    aggregates: &[super::plan::Aggregate],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<bool> {
    let mut term = term.clone();
    let mut has_aggregate = false;
    walk_expr_mut(&mut term, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        if aggregates
            .iter()
            .any(|agg| exprs_are_equivalent(&agg.original_expr, e))
        {
            has_aggregate = true;
            return Ok(WalkControl::SkipChildren);
        }
        for group_by_expr in group_by_exprs {
            if exprs_are_equivalent(e, group_by_expr)
                && ExprContext::new(Some(table_references), resolver)
                    .expr_collation(group_by_expr)?
                    == CollationSeq::BINARY
            {
                *e = Expr::Literal(ast::Literal::Null);
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(!has_aggregate && term.is_constant(resolver))
}

/// Check if an expression (inside an aggregate's arguments) contains an identifier
/// that matches an alias of an aggregate result column. A name that is a column of a
/// FROM table is that column, not the alias.
fn find_aliased_aggregate_ref(
    expr: &ast::Expr,
    table_references: &TableReferences,
    result_columns: &[ResultSetColumn],
) -> Result<()> {
    use crate::translate::expr::{walk_expr, WalkControl};

    walk_expr(expr, &mut |e| {
        if let Expr::Id(id) = e {
            let normalized = normalize_ident(id.as_str());
            if resolve_unqualified_column(table_references.joined_tables(), &normalized)?.is_some()
            {
                return Ok(WalkControl::Continue);
            }
            for rc in result_columns.iter() {
                if let Some(alias) = &rc.alias {
                    if alias.eq_ignore_ascii_case(&normalized) && rc.contains_aggregates {
                        crate::bail_parse_error!("misuse of aliased aggregate {}", normalized);
                    }
                }
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

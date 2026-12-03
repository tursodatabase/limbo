//! The first pass over a SELECT core, like SQLite's `selectExpander`. It runs
//! before any name in the WHERE, GROUP BY, HAVING, ORDER BY and result
//! expressions is bound, and it makes the shape of the query:
//! - the CTEs of the WITH clause become visible,
//! - each FROM item (table, view, CTE, subquery, parenthesized join, table
//!   function) becomes a table in [TableReferences],
//! - NATURAL becomes USING, and each USING column becomes an equality term,
//! - `*` and `table.*` become one result column for each table column.
//!
//! The subqueries, views and CTEs of the FROM clause are planned here with
//! [prepare_select_plan]. The ON terms are bound here too, because a term can
//! read only the tables on its left, which are the tables added so far.

use crate::namespace::NamespaceRef;
use crate::sync::{Arc, Mutex};
use crate::turso_assert;

use super::{
    expr::{find_unqualified_column, walk_expr, BindingBehavior, WalkControl},
    plan::{
        alias_or_stored_name, left_using_column_sources, merge_columns, query_output_columns,
        resolve_unqualified_column, ColumnUsedMask, IterationDirection, JoinInfo, JoinOrigin,
        JoinType as PlanJoinType, JoinedTable, Operation, OuterQueryReference, Plan,
        QueryDestination, ResolvedColumn, ResultSetColumn, Scan, TableReferences, WhereTerm,
        WhereTermOrigin,
    },
    planner::{break_predicate_at_and_boundaries, parse_limit},
    select::{prepare_select_plan, prepare_select_plan_from_arms},
};
use crate::ast::{
    self, As, Expr, FromClause, JoinType, Materialized, QualifiedName, ResultColumn, Select,
    TableInternalId, With,
};
use crate::security::permission::Object;
use crate::translate::collate::check_comparable_results;
use crate::translate::emitter::Resolver;
use crate::translate::expr::bind_and_rewrite_expr_except;
use crate::translate::expr::expr_type::ExprType;
use crate::translate::expr_context::ExprContext;
use crate::translate::subquery::outer_query_refs_for_correlated_subquery;
use crate::translate::{roles, row_security};
use crate::{
    incremental::view::IncrementalView,
    schema::{
        Column, FromClauseSubquery, ParenthesizedJoinColumn, ParenthesizedJoinColumnSource,
        ParenthesizedJoinColumnVisibility, Table, View,
    },
    security::policy::Command,
    util::normalize_ident,
    vdbe::builder::ProgramBuilder,
    vtab::VirtualTableType,
    Result,
};
use smallvec::SmallVec;

/// Expands one SELECT core. The tables of `from` go to `table_references`,
/// the join terms and the row security filters go to `where_predicates`, and
/// the arguments of table functions go to `vtab_predicates`.
///
/// The other clauses are read only to find the CTEs that their subqueries
/// read. Returns `columns` with each `*` and `table.*` replaced by bound
/// columns, which have their output names as aliases.
///
/// This function is on the stack one time for each level of nested FROM
/// subqueries. It is inlined into its caller, so that each level does not
/// have one more frame. The work before and after [parse_from] is in
/// functions that are not inlined, so that this function adds few values to
/// the frame of its caller.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub(super) fn expand_select(
    columns: Vec<ResultColumn>,
    from: Option<FromClause>,
    with: Option<With>,
    where_clause: Option<&Expr>,
    group_by: Option<&ast::GroupBy>,
    window_clause: &[ast::WindowDef],
    order_by: &[ast::SortedColumn],
    limit: Option<&ast::Limit>,
    table_references: &mut TableReferences,
    where_predicates: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<ResultColumn>> {
    if columns.is_empty() {
        crate::bail_parse_error!("SELECT without columns is not allowed");
    }
    if from.is_none()
        && columns
            .iter()
            .any(|column| matches!(column, ResultColumn::Star))
    {
        crate::bail_parse_error!("no tables specified");
    }

    let table_refs_outside_from = if with.is_some() {
        collect_table_refs_outside_from(
            &columns,
            where_clause,
            group_by,
            window_clause,
            order_by,
            limit,
        )
    } else {
        Vec::new()
    };
    parse_from(
        from,
        resolver,
        program,
        with,
        &table_refs_outside_from,
        where_predicates,
        vtab_predicates,
        table_references,
        connection,
    )?;

    row_security::filter_rows(
        &[Command::Select],
        table_references,
        where_predicates,
        resolver,
        program,
    )?;

    expand_result_columns(columns, table_references, resolver, connection)
}

/// Collects the table names read by subqueries outside the FROM clause. This
/// function is not inlined, so that its values are not in the frame of
/// [expand_select] while the FROM clause is planned.
#[inline(never)]
fn collect_table_refs_outside_from(
    columns: &[ResultColumn],
    where_clause: Option<&Expr>,
    group_by: Option<&ast::GroupBy>,
    window_clause: &[ast::WindowDef],
    order_by: &[ast::SortedColumn],
    limit: Option<&ast::Limit>,
) -> Vec<String> {
    let mut table_refs = Vec::new();
    for column in columns {
        if let ResultColumn::Expr(expr, _) = column {
            collect_subquery_table_refs_in_expr(expr, &mut table_refs);
        }
    }
    if let Some(where_clause) = where_clause {
        collect_subquery_table_refs_in_expr(where_clause, &mut table_refs);
    }
    if let Some(group_by) = group_by {
        for expr in &group_by.exprs {
            collect_subquery_table_refs_in_expr(expr, &mut table_refs);
        }
        if let Some(having) = &group_by.having {
            collect_subquery_table_refs_in_expr(having, &mut table_refs);
        }
    }
    collect_subquery_table_refs_in_window_clause(window_clause, &mut table_refs);
    for sorted in order_by {
        collect_subquery_table_refs_in_expr(&sorted.expr, &mut table_refs);
    }
    if let Some(limit) = limit {
        collect_subquery_table_refs_in_expr(&limit.expr, &mut table_refs);
        if let Some(offset) = &limit.offset {
            collect_subquery_table_refs_in_expr(offset, &mut table_refs);
        }
    }
    table_refs
}

#[allow(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub fn parse_from(
    from: Option<FromClause>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    with: Option<With>,
    table_refs_outside_from: &[String],
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let mut cte_definitions = Vec::new();
    let mut shadowed_outer_ctes = Vec::new();

    if let Some(with) = with {
        (cte_definitions, shadowed_outer_ctes) = plan_with_clause(
            with,
            table_refs_outside_from,
            resolver,
            program,
            table_references,
            connection,
        )?;
    }

    // Process FROM clause if present
    if let Some(from_owned) = from {
        let from_owned = unwrap_leading_from_groups(from_owned);
        let select_owned = from_owned.select;
        let joins_owned = from_owned.joins;
        let from_item_start = table_references.joined_tables().len();
        let has_right_or_full_join = any_right_or_full_join(&joins_owned);
        parse_from_clause_table(
            select_owned,
            resolver,
            program,
            table_references,
            vtab_predicates,
            &cte_definitions,
            connection,
        )?;
        parse_joins(
            joins_owned,
            resolver,
            program,
            &cte_definitions,
            out_where_clause,
            vtab_predicates,
            table_references,
            connection,
            has_right_or_full_join,
            from_item_start,
        )?;
    }

    program.unmask_shadowed_ctes_being_defined(shadowed_outer_ctes);
    Ok(())
}

/// Plans the CTEs of a WITH clause. Returns their definitions and the names of
/// the CTEs from outer scopes that they shadow.
///
/// [parse_from] is on the stack one time for each level of nested FROM
/// subqueries. This function is not inlined, so that its values are not in
/// that frame while the subqueries are planned.
#[inline(never)]
fn plan_with_clause(
    with: With,
    table_refs_outside_from: &[String],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
) -> Result<(Vec<CteDefinition>, Vec<String>)> {
    let cte_definitions = collect_cte_definitions(with, program)?;

    // This WITH clause's definitions shadow same-named CTEs from outer
    // scopes that are still being planned, so references to those names
    // here are not circular.
    let shadowing_names = cte_definitions
        .iter()
        .map(|definition| definition.name.clone())
        .collect::<Vec<_>>();
    let shadowed_outer_ctes = program.mask_shadowed_ctes_being_defined(&shadowing_names);

    add_ctes_read_by_subqueries_as_outer_refs(
        &cte_definitions,
        table_refs_outside_from,
        resolver,
        program,
        table_references,
        connection,
    )?;
    Ok((cte_definitions, shadowed_outer_ctes))
}

/// Removes the unaliased groups that start a FROM clause. This function is not
/// inlined, so that the moves of the [SelectTable] are not in the frame of
/// [parse_from].
#[inline(never)]
fn unwrap_leading_from_groups(from: FromClause) -> FromClause {
    let mut select_owned = from.select;
    let mut joins_owned = from.joins;
    // SQLite removes an unaliased group when it starts the FROM clause.
    // Keep the inner joins before the joins that follow the group.
    while let ast::SelectTable::Sub(inner, None) = *select_owned {
        select_owned = inner.select;
        joins_owned.splice(0..0, inner.joins);
    }
    FromClause {
        select: select_owned,
        joins: joins_owned,
    }
}

/// Tells if a join of a FROM clause is a RIGHT or FULL join.
///
/// SQLite enables strict USING checks for the whole FROM list. A RIGHT or FULL
/// JOIN can appear after the USING clause that needs the check.
fn any_right_or_full_join(joins: &[ast::JoinedSelectTable]) -> bool {
    joins
        .iter()
        .any(|join| PlanJoinType::from_join_operator(&join.operator).keeps_right_rows())
}

/// Plans the joins that follow the first table of a FROM clause. This function
/// is not inlined, so that its values are not in the frame of [parse_from]
/// while the first table is planned.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn parse_joins(
    joins: Vec<ast::JoinedSelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    cte_definitions: &[CteDefinition],
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
    has_right_or_full_join: bool,
    mut from_item_start: usize,
) -> Result<()> {
    for join in joins {
        if matches!(join.operator, ast::JoinOperator::Comma) {
            from_item_start = table_references.joined_tables().len();
        }
        parse_join(
            join,
            resolver,
            program,
            cte_definitions,
            out_where_clause,
            vtab_predicates,
            table_references,
            connection,
            has_right_or_full_join,
            from_item_start,
        )?;
    }
    Ok(())
}

/// Plan CTEs from a WITH clause and add them as outer query references.
/// This is used by DML statements (DELETE, UPDATE) to make CTEs available
/// for subqueries in WHERE and SET clauses.
#[turso_macros::trace_stack]
pub fn plan_ctes_as_outer_refs(
    with: Option<With>,
    subquery_table_refs: &[String],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let Some(with) = with else {
        return Ok(());
    };

    let cte_definitions = collect_cte_definitions(with, program)?;
    add_ctes_read_by_subqueries_as_outer_refs(
        &cte_definitions,
        subquery_table_refs,
        resolver,
        program,
        table_references,
        connection,
    )
}

/// Data needed to plan each reference to a CTE separately.
///
/// Separate plans prevent two references from accidentally sharing table IDs
/// or cursor IDs unless the CTE is deliberately materialized once.
struct CteDefinition {
    /// Identifies materialized results shared by references to this CTE.
    cte_id: usize,
    /// Normalized CTE name.
    name: String,
    /// SELECT syntax used to build a plan for each reference.
    select: Select,
    /// Explicit column names from `WITH t(a, b) AS (...)`.
    explicit_columns: Vec<String>,
    /// Other CTE definitions referenced by this CTE.
    referenced_cte_indices: SmallVec<[usize; 2]>,
    /// True when `AS MATERIALIZED` requires one stored result.
    materialize_hint: bool,
    /// The CTE body contains a reference to its own name.
    references_itself: bool,
}

/// Returns the definitions of the CTEs of a WITH clause. This function is not
/// inlined, so that its values are not in the frame of [parse_from], which is
/// on the stack one time for each level of nested queries.
#[inline(never)]
fn collect_cte_definitions(with: With, program: &mut ProgramBuilder) -> Result<Vec<CteDefinition>> {
    let mut definitions = Vec::with_capacity(with.ctes.len());
    let mut referenced_table_names_by_cte = Vec::with_capacity(with.ctes.len());

    for cte in with.ctes {
        let name = normalize_ident(cte.tbl_name.as_str());
        if definitions
            .iter()
            .any(|definition: &CteDefinition| definition.name == name)
        {
            crate::bail_parse_error!("duplicate WITH table name: {}", cte.tbl_name.as_str());
        }

        let mut referenced_table_names = Vec::new();
        collect_from_clause_table_refs(&cte.select, &mut referenced_table_names);
        let references_itself = RecursiveRefCounter { cte_name: &name }
            .count_select(&cte.select, &mut RecursiveRefScope::new())
            > 0;
        referenced_table_names_by_cte.push(referenced_table_names);
        definitions.push(CteDefinition {
            cte_id: program.alloc_cte_id(),
            name,
            select: cte.select,
            explicit_columns: cte
                .columns
                .iter()
                .map(|column| normalize_ident(column.col_name.as_str()))
                .collect(),
            referenced_cte_indices: SmallVec::new(),
            materialize_hint: cte.materialized == Materialized::Yes,
            references_itself,
        });
    }

    for (cte_index, referenced_table_names) in referenced_table_names_by_cte.iter().enumerate() {
        definitions[cte_index].referenced_cte_indices = definitions
            .iter()
            .enumerate()
            .filter(|(candidate_index, definition)| {
                *candidate_index != cte_index && referenced_table_names.contains(&definition.name)
            })
            .map(|(candidate_index, _)| candidate_index)
            .collect();
    }
    Ok(definitions)
}

/// Collect the table names that a SELECT, its subqueries, and its nested WITH
/// clauses read in a FROM clause. Used to find the CTEs that a query reads.
fn collect_from_clause_table_refs(select: &Select, out: &mut Vec<String>) {
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            collect_from_clause_table_refs(&cte.select, out);
        }
    }
    collect_from_select_body(&select.body, out);
    collect_subquery_table_refs_in_select_exprs(select, out);
}

fn collect_from_select_body(body: &ast::SelectBody, out: &mut Vec<String>) {
    collect_from_one_select(&body.select, out);
    for compound in &body.compounds {
        collect_from_one_select(&compound.select, out);
    }
}

fn collect_from_one_select(one: &ast::OneSelect, out: &mut Vec<String>) {
    match one {
        ast::OneSelect::Select { from, .. } => {
            if let Some(from_clause) = from {
                collect_from_select_table(&from_clause.select, out);
                for join in &from_clause.joins {
                    collect_from_select_table(&join.table, out);
                }
            }
        }
        ast::OneSelect::Values(_) => {}
    }
}

fn collect_from_select_table(table: &ast::SelectTable, out: &mut Vec<String>) {
    match table {
        ast::SelectTable::Table(qualified_name, _, _) => {
            if qualified_name.namespace.is_none() {
                out.push(normalize_ident(qualified_name.name.as_str()));
            }
        }
        ast::SelectTable::TableCall(qualified_name, args, _) => {
            if qualified_name.namespace.is_none() {
                out.push(normalize_ident(qualified_name.name.as_str()));
            }
            for arg in args {
                collect_subquery_table_refs_in_expr(arg, out);
            }
        }
        ast::SelectTable::Select {
            select: subselect, ..
        } => {
            collect_from_clause_table_refs(subselect, out);
        }
        ast::SelectTable::Sub(from_clause, _) => {
            collect_from_select_table(&from_clause.select, out);
            for join in &from_clause.joins {
                collect_from_select_table(&join.table, out);
                if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                    collect_subquery_table_refs_in_expr(expr, out);
                }
            }
        }
    }
}

/// Collect table references from subqueries embedded in expressions.
fn collect_subquery_table_refs_in_select_exprs(select: &Select, out: &mut Vec<String>) {
    collect_subquery_table_refs_in_one_select(&select.body.select, out);
    for compound in &select.body.compounds {
        collect_subquery_table_refs_in_one_select(&compound.select, out);
    }

    for sorted in &select.order_by {
        collect_subquery_table_refs_in_expr(&sorted.expr, out);
    }

    if let Some(limit) = &select.limit {
        collect_subquery_table_refs_in_expr(&limit.expr, out);
        if let Some(offset) = &limit.offset {
            collect_subquery_table_refs_in_expr(offset, out);
        }
    }
}

fn collect_subquery_table_refs_in_one_select(one: &ast::OneSelect, out: &mut Vec<String>) {
    match one {
        ast::OneSelect::Select {
            columns,
            where_clause,
            group_by,
            window_clause,
            distinctness,
            ..
        } => {
            for column in columns {
                if let ast::ResultColumn::Expr(expr, _) = column {
                    collect_subquery_table_refs_in_expr(expr, out);
                }
            }
            if let Some(expr) = where_clause {
                collect_subquery_table_refs_in_expr(expr, out);
            }
            if let Some(group_by) = group_by {
                for expr in &group_by.exprs {
                    collect_subquery_table_refs_in_expr(expr, out);
                }
                if let Some(having) = &group_by.having {
                    collect_subquery_table_refs_in_expr(having, out);
                }
            }
            collect_subquery_table_refs_in_window_clause(window_clause, out);
            for expr in distinctness
                .iter()
                .flat_map(|distinctness| distinctness.exprs())
            {
                collect_subquery_table_refs_in_expr(expr, out);
            }
            if let ast::OneSelect::Select {
                from: Some(from), ..
            } = one
            {
                for join in &from.joins {
                    if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                        collect_subquery_table_refs_in_expr(expr, out);
                    }
                }
            }
        }
        ast::OneSelect::Values(rows) => {
            for row in rows {
                for expr in row {
                    collect_subquery_table_refs_in_expr(expr, out);
                }
            }
        }
    }
}

pub fn collect_subquery_table_refs_in_window_clause(
    window_clause: &[ast::WindowDef],
    out: &mut Vec<String>,
) {
    for window_def in window_clause {
        for expr in &window_def.window.partition_by {
            collect_subquery_table_refs_in_expr(expr, out);
        }
        for sorted in &window_def.window.order_by {
            collect_subquery_table_refs_in_expr(&sorted.expr, out);
        }
    }
}

pub fn collect_subquery_table_refs_in_expr(expr: &Expr, out: &mut Vec<String>) {
    let _ = walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        match node {
            Expr::Exists(select) | Expr::Subquery(select) => {
                collect_from_clause_table_refs(select, out);
                Ok(WalkControl::SkipChildren)
            }
            Expr::InSelect {
                rhs,
                lhs: _lhs,
                not: _not,
            } => {
                collect_from_clause_table_refs(rhs, out);
                // The walker does not descend into the subquery, only the
                // left-hand side expression.
                Ok(WalkControl::Continue)
            }
            _ => Ok(WalkControl::Continue),
        }
    });
}

/// Counts references to a recursive CTE's own name the way SQLite's name
/// resolution does:
/// - a nested `WITH` that redefines the name shadows it for that subtree, and
/// - references inside a nested CTE body only count when that CTE is itself
///   referenced (an unused nested CTE that mentions the recursive table does
///   not make the query recursive), weighted by how many references its body
///   contains.
struct RecursiveRefCounter<'a> {
    cte_name: &'a str,
}

/// Names visible at the current point, innermost last. Each entry carries the
/// number of recursive references that using the name implies: 0 for a name
/// that shadows the recursive table, and the body's own reference count for
/// any other nested CTE.
type RecursiveRefScope = Vec<(String, usize)>;

impl RecursiveRefCounter<'_> {
    /// The number of recursive references implied by referring to `name`.
    fn name_weight(&self, name: &str, scope: &RecursiveRefScope) -> usize {
        for (scope_name, weight) in scope.iter().rev() {
            if scope_name == name {
                return *weight;
            }
        }
        usize::from(name == self.cte_name)
    }

    /// Brings the CTEs of a nested `WITH` into scope with their reference
    /// weights. The caller is responsible for truncating `scope` afterwards.
    fn push_nested_ctes(&self, with: Option<&With>, scope: &mut RecursiveRefScope) {
        let Some(with) = with else {
            return;
        };
        for cte in &with.ctes {
            let name = normalize_ident(cte.tbl_name.as_str());
            // The CTE's own name is visible inside its body, where it refers
            // to the nested CTE itself rather than the recursive table.
            scope.push((name, 0));
            let weight = self.count_select(&cte.select, scope);
            scope.last_mut().expect("scope entry pushed above").1 = weight;
        }
    }

    fn count_select(&self, select: &Select, scope: &mut RecursiveRefScope) -> usize {
        let scope_base = scope.len();
        self.push_nested_ctes(select.with.as_ref(), scope);
        let mut count = self.count_one_select(&select.body.select, scope);
        for compound in &select.body.compounds {
            count += self.count_one_select(&compound.select, scope);
        }
        for sorted in &select.order_by {
            count += self.count_expr(&sorted.expr, scope);
        }
        if let Some(limit) = &select.limit {
            count += self.count_expr(&limit.expr, scope);
            if let Some(offset) = &limit.offset {
                count += self.count_expr(offset, scope);
            }
        }
        scope.truncate(scope_base);
        count
    }

    fn count_one_select(&self, one: &ast::OneSelect, scope: &mut RecursiveRefScope) -> usize {
        match one {
            ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
                distinctness,
            } => {
                let mut count = 0;
                if let Some(from) = from {
                    count += self.count_from_table(&from.select, scope);
                    for join in &from.joins {
                        count += self.count_from_table(&join.table, scope);
                        if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                            count += self.count_expr(expr, scope);
                        }
                    }
                }
                for column in columns {
                    if let ast::ResultColumn::Expr(expr, _) = column {
                        count += self.count_expr(expr, scope);
                    }
                }
                if let Some(expr) = where_clause {
                    count += self.count_expr(expr, scope);
                }
                if let Some(group_by) = group_by {
                    for expr in &group_by.exprs {
                        count += self.count_expr(expr, scope);
                    }
                    if let Some(having) = &group_by.having {
                        count += self.count_expr(having, scope);
                    }
                }
                for window_def in window_clause {
                    count += self.count_window(&window_def.window, scope);
                }
                for expr in distinctness
                    .iter()
                    .flat_map(|distinctness| distinctness.exprs())
                {
                    count += self.count_expr(expr, scope);
                }
                count
            }
            ast::OneSelect::Values(rows) => rows
                .iter()
                .flatten()
                .map(|expr| self.count_expr(expr, scope))
                .sum(),
        }
    }

    fn count_from_table(&self, table: &ast::SelectTable, scope: &mut RecursiveRefScope) -> usize {
        match table {
            ast::SelectTable::Table(name, _, _) => {
                if name.namespace.is_none() {
                    self.name_weight(&normalize_ident(name.name.as_str()), scope)
                } else {
                    0
                }
            }
            ast::SelectTable::TableCall(name, args, _) => {
                let mut count = if name.namespace.is_none() {
                    self.name_weight(&normalize_ident(name.name.as_str()), scope)
                } else {
                    0
                };
                for arg in args {
                    count += self.count_expr(arg, scope);
                }
                count
            }
            ast::SelectTable::Select {
                select: subselect, ..
            } => self.count_select(subselect, scope),
            ast::SelectTable::Sub(from, _) => {
                let mut count = self.count_from_table(&from.select, scope);
                for join in &from.joins {
                    count += self.count_from_table(&join.table, scope);
                    if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                        count += self.count_expr(expr, scope);
                    }
                }
                count
            }
        }
    }

    fn count_window(&self, window: &ast::Window, scope: &mut RecursiveRefScope) -> usize {
        let mut count = 0;
        for expr in &window.partition_by {
            count += self.count_expr(expr, scope);
        }
        for sorted in &window.order_by {
            count += self.count_expr(&sorted.expr, scope);
        }
        if let Some(frame_clause) = &window.frame_clause {
            for bound in std::iter::once(&frame_clause.start).chain(frame_clause.end.as_ref()) {
                if let ast::FrameBound::Following(expr) | ast::FrameBound::Preceding(expr) = bound {
                    count += self.count_expr(expr, scope);
                }
            }
        }
        count
    }

    fn count_expr(&self, expr: &Expr, scope: &mut RecursiveRefScope) -> usize {
        let mut count = 0;
        let _ = walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
            match node {
                Expr::Exists(select) | Expr::Subquery(select) => {
                    count += self.count_select(select, scope);
                    Ok(WalkControl::SkipChildren)
                }
                Expr::InSelect {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                } => {
                    count += self.count_select(rhs, scope);
                    // The walker does not descend into the subquery, only the
                    // left-hand side expression.
                    Ok(WalkControl::Continue)
                }
                _ => Ok(WalkControl::Continue),
            }
        });
        count
    }

    /// Returns `(top_level_from_count, total_count)` for one arm of a
    /// recursive CTE body: direct references to the recursive table in the
    /// arm's FROM clause, and all references reachable from the arm.
    fn count_arm(&self, one: &ast::OneSelect, scope: &mut RecursiveRefScope) -> (usize, usize) {
        fn count_direct_in_from_table(
            counter: &RecursiveRefCounter,
            table: &ast::SelectTable,
            scope: &RecursiveRefScope,
        ) -> usize {
            match table {
                ast::SelectTable::Table(name, _, _) | ast::SelectTable::TableCall(name, _, _) => {
                    if name.namespace.is_some() {
                        return 0;
                    }
                    let name = normalize_ident(name.name.as_str());
                    // A direct reference only counts when nothing shadows the
                    // recursive table's name.
                    usize::from(
                        name == counter.cte_name
                            && !scope.iter().any(|(scope_name, _)| *scope_name == name),
                    )
                }
                ast::SelectTable::Select { .. } => 0,
                ast::SelectTable::Sub(from, _) => {
                    count_direct_in_from_table(counter, &from.select, scope)
                        + from
                            .joins
                            .iter()
                            .map(|join| count_direct_in_from_table(counter, &join.table, scope))
                            .sum::<usize>()
                }
            }
        }

        let top_level_from_count = if let ast::OneSelect::Select {
            from: Some(from), ..
        } = one
        {
            count_direct_in_from_table(self, &from.select, scope)
                + from
                    .joins
                    .iter()
                    .map(|join| count_direct_in_from_table(self, &join.table, scope))
                    .sum::<usize>()
        } else {
            0
        };
        let total_count = self.count_one_select(one, scope);
        (top_level_from_count, total_count)
    }
}

/// Plans the CTEs that subqueries read and adds them as outer query references.
/// Like SQLite, a CTE that nothing reads is never planned, so errors in its body
/// are not reported. This function is not inlined, so that its values are not
/// in the frame of [parse_from].
#[inline(never)]
fn add_ctes_read_by_subqueries_as_outer_refs(
    cte_definitions: &[CteDefinition],
    subquery_table_refs: &[String],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let base_outer_query_refs =
        base_outer_refs_for_cte_planning(table_references.outer_query_refs(), cte_definitions);
    let ctes_read = ctes_read_by(cte_definitions, subquery_table_refs);
    for (cte_definition_index, cte_definition) in cte_definitions.iter().enumerate() {
        if !ctes_read[cte_definition_index] {
            continue;
        }
        let joined_table = plan_cte(
            cte_definition_index,
            cte_definitions,
            &base_outer_query_refs,
            resolver,
            program,
            connection,
            false,
        )?;
        table_references.add_outer_query_reference(OuterQueryReference {
            identifier: cte_definition.name.clone(),
            has_alias: false,
            internal_id: joined_table.internal_id,
            namespace: joined_table.namespace,
            table: joined_table.table,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            cte_select: (!cte_definition.references_itself)
                .then(|| Arc::new(cte_definition.select.clone())),
            cte_explicit_columns: cte_definition.explicit_columns.clone(),
            cte_id: Some(cte_definition.cte_id),
            // This entry only lets a nested FROM clause find the CTE name.
            cte_definition_only: true,
            rowid_referenced: false,
            outer_join_may_null_extend: false,
            scope_depth: 0,
        });
    }

    Ok(())
}

/// Returns, for each CTE, whether a query that reads the tables named in
/// `table_refs` reads it, either directly or through another CTE.
fn ctes_read_by(cte_definitions: &[CteDefinition], table_refs: &[String]) -> Vec<bool> {
    let mut read = vec![false; cte_definitions.len()];
    let mut pending: Vec<usize> = cte_definitions
        .iter()
        .enumerate()
        .filter(|(_, definition)| table_refs.contains(&definition.name))
        .map(|(index, _)| index)
        .collect();
    while let Some(index) = pending.pop() {
        if !read[index] {
            read[index] = true;
            pending.extend_from_slice(&cte_definitions[index].referenced_cte_indices);
        }
    }
    read
}

/// Build a stable outer-scope reference set for CTE planning.
/// Current WITH-scope CTE entries are excluded to avoid cloning/replanning cascades.
fn base_outer_refs_for_cte_planning(
    refs: &[OuterQueryReference],
    cte_definitions: &[CteDefinition],
) -> Vec<OuterQueryReference> {
    refs.iter()
        .filter(|r| !cte_definitions.iter().any(|cte| cte.name == r.identifier))
        .cloned()
        .map(|mut r| {
            if matches!(r.table, Table::FromClauseSubquery(_)) {
                r.cte_select = None;
            }
            r
        })
        .collect()
}

/// Plans one use of a CTE.
///
/// Each use gets separate table and cursor IDs unless it shares materialized rows.
/// This function is on the stack one time for each level of nested CTEs, and
/// one time for each CTE in a chain of CTEs that read each other. It returns
/// the table in a [Box], and the work before and after the planning of the
/// body is in functions that are not inlined, so that its frame stays small.
#[allow(clippy::too_many_arguments)]
fn plan_cte(
    cte_definition_index: usize,
    cte_definitions: &[CteDefinition],
    base_outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    validate_explicit_column_count: bool,
) -> Result<Box<JoinedTable>> {
    let cte_definition = &cte_definitions[cte_definition_index];
    if program.is_cte_being_defined(&cte_definition.name) {
        crate::bail_parse_error!("circular reference: {}", cte_definition.name);
    }

    // Plan only the other CTEs this definition names. Planning every preceding
    // CTE here would repeatedly plan the same transitive dependencies.
    program.push_cte_being_defined(cte_definition.name.clone());
    let outer_query_refs = referenced_cte_outer_query_refs(
        cte_definition,
        cte_definitions,
        base_outer_query_refs,
        resolver,
        program,
        connection,
    );
    program.pop_cte_being_defined();
    let outer_query_refs = outer_query_refs?;

    let cte_query_plan = if cte_definition.references_itself {
        prepare_recursive_cte_plan(
            cte_definition,
            resolver,
            program,
            &outer_query_refs,
            connection,
        )?
    } else {
        // A non-recursive CTE cannot read a table or view with the same name.
        // Keep that name hidden while planning so the lookup reports a circular reference.
        program.push_cte_being_defined(cte_definition.name.clone());
        let plan = prepare_select_plan(
            cte_definition.select.clone(),
            resolver,
            program,
            &outer_query_refs,
            QueryDestination::placeholder_for_subquery(),
            connection,
        );
        program.pop_cte_being_defined();
        plan?
    };

    cte_table_from_plan(
        cte_definition,
        cte_query_plan,
        validate_explicit_column_count,
        resolver,
        program,
    )
}

/// Returns the outer query references for the body of a CTE. They are
/// `base_outer_query_refs` and the other CTEs of the same WITH clause that the
/// body names, which this function plans. This function is not inlined, so
/// that its values are not in the frame of [plan_cte] while the body is planned.
#[inline(never)]
fn referenced_cte_outer_query_refs(
    cte_definition: &CteDefinition,
    cte_definitions: &[CteDefinition],
    base_outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<OuterQueryReference>> {
    let mut outer_query_refs = base_outer_query_refs.to_vec();
    for &referenced_cte_index in &cte_definition.referenced_cte_indices {
        let referenced_cte_name = &cte_definitions[referenced_cte_index].name;
        if outer_query_refs
            .iter()
            .any(|reference| &reference.identifier == referenced_cte_name)
        {
            continue;
        }
        // The plan of this CTE holds the plan of the CTE that it reads, so a
        // chain of CTEs in one WITH clause nests its plans one in another.
        let nested_query = resolver.enter_nested_query()?;
        let referenced_cte_table = plan_cte(
            referenced_cte_index,
            cte_definitions,
            base_outer_query_refs,
            resolver,
            program,
            connection,
            false,
        )?;
        drop(nested_query);
        push_referenced_cte_outer_query_ref(
            &mut outer_query_refs,
            &referenced_cte_table,
            cte_definitions[referenced_cte_index].cte_id,
        );
    }
    Ok(outer_query_refs)
}

/// Adds a CTE that the body of another CTE names to the outer query references
/// of that body. This function is not inlined, so that its large
/// [OuterQueryReference] is not in the frame of [referenced_cte_outer_query_refs]
/// while the CTEs of a chain are planned.
#[inline(never)]
fn push_referenced_cte_outer_query_ref(
    outer_query_refs: &mut Vec<OuterQueryReference>,
    referenced_cte_table: &JoinedTable,
    cte_id: usize,
) {
    outer_query_refs.push(OuterQueryReference {
        identifier: referenced_cte_table.identifier.clone(),
        has_alias: referenced_cte_table.has_alias,
        internal_id: referenced_cte_table.internal_id,
        table: referenced_cte_table.table.clone(),
        namespace: referenced_cte_table.namespace,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        cte_select: None,
        cte_explicit_columns: vec![],
        cte_id: Some(cte_id),
        // This entry only lets the body's FROM clause find the sibling
        // CTE by name; its columns become visible when a FROM clause
        // actually adds the table.
        cte_definition_only: true,
        rowid_referenced: false,
        outer_join_may_null_extend: false,
        scope_depth: 0,
    });
}

/// Makes the table of one use of a CTE from the plan of its body. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [plan_cte] while the body is planned.
#[inline(never)]
fn cte_table_from_plan(
    cte_definition: &CteDefinition,
    cte_query_plan: Plan,
    validate_explicit_column_count: bool,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<Box<JoinedTable>> {
    let explicit_columns = if cte_definition.explicit_columns.is_empty() {
        None
    } else {
        Some(cte_definition.explicit_columns.as_slice())
    };

    // SQLite defers explicit column-count validation until the CTE is actually
    // referenced, so preplanned visibility-only copies must not raise here.
    if validate_explicit_column_count {
        if let Some(columns) = explicit_columns {
            let result_column_count = cte_query_plan.select_result_columns().len();
            if columns.len() != result_column_count {
                crate::bail_parse_error!(
                    "table {} has {} columns but {} column names were provided",
                    cte_definition.name,
                    result_column_count,
                    columns.len()
                );
            }
        }
    }

    match cte_query_plan {
        Plan::Select(_) | Plan::CompoundSelect { .. } | Plan::RecursiveCte(_) => {
            Ok(Box::new(JoinedTable::new_subquery_from_plan(
                cte_definition.name.clone(),
                cte_query_plan,
                None,
                program.table_reference_counter.next(),
                explicit_columns,
                Some(cte_definition.cte_id),
                cte_definition.materialize_hint,
                resolver,
            )?))
        }
        Plan::Delete(_) | Plan::Update(_) => {
            crate::bail_parse_error!("DELETE/UPDATE queries are not supported in CTEs")
        }
    }
}

/// Plans the body of a recursive CTE.
///
/// This function is on the stack one time for each level of nested recursive
/// CTEs. The checks before the planning of the initial and recursive queries,
/// and the work after it, are in functions that are not inlined, so that their
/// values are not in this frame while the queries are planned.
#[inline(never)]
fn prepare_recursive_cte_plan(
    cte_definition: &CteDefinition,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let select = &cte_definition.select;
    let (first_recursive_query_index, recursive_compound_operator) =
        find_recursive_cte_queries(cte_definition)?;

    let initial_query = prepare_select_plan_from_arms(
        select.body.select.clone(),
        select.body.compounds[..first_recursive_query_index - 1]
            .iter()
            .cloned(),
        select.with.clone(),
        vec![],
        None,
        resolver,
        program,
        outer_query_refs,
        QueryDestination::placeholder_for_subquery(),
        connection,
        false,
    )?;

    let (input_table_id, recursive_query_outer_refs) = recursive_query_outer_refs(
        cte_definition,
        &initial_query,
        outer_query_refs,
        resolver,
        program,
    )?;

    let recursive_query = prepare_select_plan_from_arms(
        select.body.compounds[first_recursive_query_index - 1]
            .select
            .clone(),
        select.body.compounds[first_recursive_query_index..]
            .iter()
            .map(|compound| ast::CompoundSelect {
                operator: ast::CompoundOperator::UnionAll,
                select: compound.select.clone(),
            }),
        select.with.clone(),
        vec![],
        None,
        resolver,
        program,
        &recursive_query_outer_refs,
        QueryDestination::placeholder_for_subquery(),
        connection,
        false,
    )?;

    finish_recursive_cte_plan(
        cte_definition,
        initial_query,
        recursive_query,
        input_table_id,
        recursive_compound_operator,
        resolver,
    )
}

/// Finds the first recursive query of a recursive CTE, and checks that the
/// queries read the CTE and use compound operators as SQLite permits. Returns
/// the index of the first recursive query and the operator in front of it.
#[inline(never)]
fn find_recursive_cte_queries(
    cte_definition: &CteDefinition,
) -> Result<(usize, ast::CompoundOperator)> {
    let select = &cte_definition.select;
    let mut first_recursive_query_index = None;
    let ref_counter = RecursiveRefCounter {
        cte_name: &cte_definition.name,
    };
    // Nested CTEs defined at the body level are visible in every arm; bring
    // them into scope so shadowing and use-through-nested-CTE references are
    // counted the way name resolution will see them.
    let mut ref_scope = RecursiveRefScope::new();
    ref_counter.push_nested_ctes(select.with.as_ref(), &mut ref_scope);
    for (query_index, query) in std::iter::once(&select.body.select)
        .chain(
            select
                .body
                .compounds
                .iter()
                .map(|compound| &compound.select),
        )
        .enumerate()
    {
        let (top_level_from_count, total_count) = ref_counter.count_arm(query, &mut ref_scope);
        if first_recursive_query_index.is_none() && total_count == 0 {
            continue;
        }
        if query_index == 0 {
            crate::bail_parse_error!("circular reference: {}", cte_definition.name);
        }
        first_recursive_query_index.get_or_insert(query_index);
        if top_level_from_count == 0 {
            crate::bail_parse_error!("circular reference: {}", cte_definition.name);
        }
        if top_level_from_count > 1 {
            crate::bail_parse_error!(
                "multiple references to recursive table: {}",
                cte_definition.name
            );
        }
        if total_count > top_level_from_count {
            crate::bail_parse_error!("multiple recursive references: {}", cte_definition.name);
        }
    }
    let Some(first_recursive_query_index) = first_recursive_query_index else {
        return Err(crate::LimboError::InternalError(format!(
            "recursive CTE {} has no recursive query",
            cte_definition.name
        )));
    };

    let recursive_compound_operator =
        select.body.compounds[first_recursive_query_index - 1].operator;
    match recursive_compound_operator {
        ast::CompoundOperator::UnionAll | ast::CompoundOperator::Union => {}
        ast::CompoundOperator::Except | ast::CompoundOperator::Intersect => {
            crate::bail_parse_error!(
                "recursive CTEs must use UNION ALL or UNION between the initial and recursive queries"
            );
        }
    }
    for compound in select
        .body
        .compounds
        .iter()
        .skip(first_recursive_query_index)
    {
        if compound.operator != recursive_compound_operator {
            crate::bail_parse_error!("recursive CTE queries must use the same UNION operator");
        }
    }
    Ok((first_recursive_query_index, recursive_compound_operator))
}

/// Makes the input table of a recursive CTE from the plan of its initial
/// query. Returns the ID of the input table, and the outer query references of
/// the recursive query: `outer_query_refs` and the input table. This function
/// is not inlined, so that its large values are not in the frame of
/// [prepare_recursive_cte_plan] while the queries are planned.
#[inline(never)]
fn recursive_query_outer_refs(
    cte_definition: &CteDefinition,
    initial_query: &Plan,
    outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<(TableInternalId, Vec<OuterQueryReference>)> {
    let explicit_columns = (!cte_definition.explicit_columns.is_empty())
        .then_some(cte_definition.explicit_columns.as_slice());
    if let Some(columns) = explicit_columns {
        let result_column_count = initial_query.select_result_columns().len();
        if columns.len() != result_column_count {
            crate::bail_parse_error!(
                "table {} has {} values for {} columns",
                cte_definition.name,
                result_column_count,
                columns.len()
            );
        }
    }

    let input_table = JoinedTable::new_recursive_cte_input(
        cte_definition.name.clone(),
        initial_query,
        program.table_reference_counter.next(),
        explicit_columns,
        resolver,
    )?;
    let input_table_id = input_table.internal_id;

    let mut recursive_query_outer_refs = outer_query_refs.to_vec();
    recursive_query_outer_refs.push(OuterQueryReference {
        identifier: cte_definition.name.clone(),
        has_alias: false,
        internal_id: input_table.internal_id,
        table: input_table.table,
        namespace: input_table.namespace,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        cte_select: None,
        cte_explicit_columns: cte_definition.explicit_columns.clone(),
        cte_id: None,
        cte_definition_only: false,
        rowid_referenced: false,
        outer_join_may_null_extend: false,
        scope_depth: 0,
    });
    Ok((input_table_id, recursive_query_outer_refs))
}

/// Makes the plan of a recursive CTE from the plans of its initial and
/// recursive queries. This function is not inlined, so that its values are not
/// in the frame of [prepare_recursive_cte_plan] while the queries are planned.
#[inline(never)]
fn finish_recursive_cte_plan(
    cte_definition: &CteDefinition,
    initial_query: Plan,
    recursive_query: Plan,
    input_table_id: TableInternalId,
    recursive_compound_operator: ast::CompoundOperator,
    resolver: &Resolver,
) -> Result<Plan> {
    if initial_query.select_result_columns().len() != recursive_query.select_result_columns().len()
    {
        crate::bail_parse_error!(
            "SELECTs to the left and right of {} do not have the same number of result columns",
            recursive_compound_operator
        );
    }
    reject_aggregates_and_windows_in_recursive_query(&recursive_query)?;

    let select = &cte_definition.select;
    let queue_order = super::select::resolve_recursive_cte_queue_order(
        &select.order_by,
        &initial_query,
        &recursive_query,
        resolver,
    )?;
    let (limit, offset) = select
        .limit
        .clone()
        .map_or(Ok((None, None)), |limit| parse_limit(limit, resolver))?;

    Ok(Plan::RecursiveCte(Box::new(
        super::plan::RecursiveCtePlan {
            name: cte_definition.name.clone(),
            initial_query: Box::new(initial_query),
            recursive_query: Box::new(recursive_query),
            input_table_id,
            union_all: recursive_compound_operator == ast::CompoundOperator::UnionAll,
            limit,
            offset,
            queue_order,
            query_destination: QueryDestination::placeholder_for_subquery(),
        },
    )))
}

fn reject_aggregates_and_windows_in_recursive_query(query: &Plan) -> Result<()> {
    match query {
        Plan::Select(select) => {
            if !select.aggregates.is_empty() || select.group_by.is_some() {
                crate::bail_parse_error!("recursive aggregate queries not supported");
            }
            if select.window.is_some() {
                crate::bail_parse_error!("cannot use window functions in recursive queries");
            }
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            if left
                .iter()
                .any(|(select, _)| !select.aggregates.is_empty() || select.group_by.is_some())
                || !right_most.aggregates.is_empty()
                || right_most.group_by.is_some()
            {
                crate::bail_parse_error!("recursive aggregate queries not supported");
            }
            if left.iter().any(|(select, _)| select.window.is_some()) || right_most.window.is_some()
            {
                crate::bail_parse_error!("cannot use window functions in recursive queries");
            }
        }
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => {
            return Err(crate::LimboError::InternalError(
                "recursive CTE query is not a SELECT".to_string(),
            ));
        }
    }
    Ok(())
}

/// Plans one table of a FROM clause, and adds it to `table_references`.
///
/// [parse_from] and [parse_join] call this function for the tables of each
/// level of nested FROM subqueries. Each kind of table is planned in a
/// function that is not inlined, so that this function adds no values to
/// their frames.
#[inline]
fn parse_from_clause_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    cte_definitions: &[CteDefinition],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    match table.as_ref() {
        ast::SelectTable::Select { .. } => parse_subquery_table(
            table,
            resolver,
            program,
            table_references,
            cte_definitions,
            connection,
        ),
        ast::SelectTable::Table(..) | ast::SelectTable::TableCall(..) => parse_named_table(
            table,
            resolver,
            program,
            table_references,
            vtab_predicates,
            cte_definitions,
            connection,
        ),
        ast::SelectTable::Sub(from_clause, _) if from_clause.joins.is_empty() => {
            parse_one_source_group(
                table,
                resolver,
                program,
                table_references,
                vtab_predicates,
                cte_definitions,
                connection,
            )
        }
        ast::SelectTable::Sub(..) => parse_join_group_table(
            table,
            resolver,
            program,
            table_references,
            cte_definitions,
            connection,
        ),
    }
}

fn replace_select_table_alias(
    mut table: Box<ast::SelectTable>,
    alias: Option<ast::As>,
) -> Box<ast::SelectTable> {
    match table.as_mut() {
        ast::SelectTable::Table(_, table_alias, _)
        | ast::SelectTable::TableCall(_, _, table_alias)
        | ast::SelectTable::Select {
            alias: table_alias, ..
        }
        | ast::SelectTable::Sub(_, table_alias) => *table_alias = alias,
    }
    table
}

/// Plans a table, a view, a CTE reference or a table-valued function of a FROM
/// clause.
#[inline(never)]
fn parse_named_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    cte_definitions: &[CteDefinition],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    match table.as_ref() {
        ast::SelectTable::Table(qualified_name, maybe_alias, indexed) => parse_table(
            table_references,
            resolver,
            program,
            cte_definitions,
            vtab_predicates,
            qualified_name,
            maybe_alias.as_ref(),
            &[],
            indexed.clone(),
            connection,
        ),
        ast::SelectTable::TableCall(qualified_name, args, maybe_alias) => parse_table(
            table_references,
            resolver,
            program,
            cte_definitions,
            vtab_predicates,
            qualified_name,
            maybe_alias.as_ref(),
            args,
            None, // table-valued functions don't support INDEXED BY
            connection,
        ),
        _ => unreachable!("the table is a named table or a table-valued function"),
    }
}

/// Plans a parenthesized group with one source as that source.
#[inline(never)]
fn parse_one_source_group(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    cte_definitions: &[CteDefinition],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    // SQLite unwraps a one-source group. An outer alias replaces the
    // alias inside the parentheses, including when the outer alias is absent.
    let ast::SelectTable::Sub(from_clause, maybe_alias) = *table else {
        unreachable!("the table is a parenthesized group");
    };
    parse_from_clause_table(
        replace_select_table_alias(from_clause.select, maybe_alias),
        resolver,
        program,
        table_references,
        vtab_predicates,
        cte_definitions,
        connection,
    )
}

/// Plans a subquery in a FROM clause, and adds it to `table_references`.
///
/// This function is on the stack one time for each level of nested FROM
/// subqueries. The work before and after the planning of the subquery is in
/// functions that are not inlined, so that their values are not in this frame
/// while the subquery is planned.
#[inline(never)]
fn parse_subquery_table(
    mut table: Box<ast::SelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    cte_definitions: &[CteDefinition],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let ast::SelectTable::Select {
        select: subselect,
        alias: maybe_alias,
        lateral,
    } = &mut *table
    else {
        unreachable!("the table is a subquery");
    };
    let maybe_alias = maybe_alias.take();
    let lateral = *lateral && !table_references.joined_tables().is_empty();
    let outer_query_refs_for_subquery = subquery_outer_query_refs(
        subselect,
        lateral,
        table_references,
        cte_definitions,
        resolver,
        program,
        connection,
    )?;
    let subplan = prepare_subquery_plan(
        table,
        lateral,
        resolver,
        program,
        &outer_query_refs_for_subquery,
        connection,
    )?;
    add_subquery_table(subplan, maybe_alias, table_references, resolver, program)
}

/// Plans the query of a subquery table in a FROM clause. It takes the table
/// in a Box, so that the [Select] is moved out of the Box here and not in the
/// frame of [parse_subquery_table] while the subquery is planned.
#[inline(never)]
fn prepare_subquery_plan(
    table: Box<ast::SelectTable>,
    lateral: bool,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let ast::SelectTable::Select {
        select: subselect, ..
    } = *table
    else {
        unreachable!("the table is a subquery");
    };
    if lateral {
        prepare_lateral_subquery_plan(subselect, resolver, program, outer_query_refs, connection)
    } else {
        prepare_select_plan(
            subselect,
            resolver,
            program,
            outer_query_refs,
            QueryDestination::placeholder_for_subquery(),
            connection,
        )
    }
}

/// Returns the outer query references of a subquery in a FROM clause. It also
/// plans the CTEs of the enclosing query that the subquery reads, so that
/// their names are visible in the subquery. This function is not inlined, so
/// that its values are not in the frame of [parse_subquery_table] while the
/// subquery is planned.
#[inline(never)]
fn subquery_outer_query_refs(
    subselect: &Select,
    lateral: bool,
    table_references: &TableReferences,
    cte_definitions: &[CteDefinition],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<OuterQueryReference>> {
    let mut outer_query_refs_for_subquery: Vec<OuterQueryReference> = if lateral {
        outer_query_refs_for_correlated_subquery(table_references)?
            .into_iter()
            .collect()
    } else {
        table_references.outer_query_refs().to_vec()
    };
    // Make the parent's CTEs visible while planning this inline subquery.
    let base_outer_query_refs_for_subquery =
        base_outer_refs_for_cte_planning(table_references.outer_query_refs(), cte_definitions);
    let mut subquery_table_refs = Vec::new();
    collect_from_clause_table_refs(subselect, &mut subquery_table_refs);
    let ctes_read = ctes_read_by(cte_definitions, &subquery_table_refs);
    for (cte_definition_index, cte_definition) in cte_definitions.iter().enumerate() {
        if !ctes_read[cte_definition_index] {
            continue;
        }
        let already_visible = outer_query_refs_for_subquery.iter().any(|reference| {
            reference.identifier == cte_definition.name
                && reference.cte_id == Some(cte_definition.cte_id)
        });
        if already_visible {
            continue;
        }
        // This plan only makes the name visible. A later FROM lookup performs
        // the real CTE use and validates its explicit column list.
        let cte_table = plan_cte(
            cte_definition_index,
            cte_definitions,
            &base_outer_query_refs_for_subquery,
            resolver,
            program,
            connection,
            false,
        )?;
        outer_query_refs_for_subquery.push(OuterQueryReference {
            identifier: cte_definition.name.clone(),
            has_alias: false,
            internal_id: cte_table.internal_id,
            namespace: cte_table.namespace,
            table: cte_table.table,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            cte_select: (!cte_definition.references_itself)
                .then(|| Arc::new(cte_definition.select.clone())),
            cte_explicit_columns: cte_definition.explicit_columns.clone(),
            cte_id: Some(cte_definition.cte_id),
            cte_definition_only: true,
            rowid_referenced: false,
            outer_join_may_null_extend: false,
            scope_depth: 0,
        });
    }

    Ok(outer_query_refs_for_subquery)
}

/// Plans a LATERAL subquery of a FROM clause. This function is not inlined,
/// so that its values are not in the frame of [parse_subquery_table] while a
/// subquery that is not LATERAL is planned.
#[inline(never)]
fn prepare_lateral_subquery_plan(
    select: Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    outer_query_refs: &[OuterQueryReference],
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    resolver.begin_collecting_aggregates_from_subqueries();
    let plan = prepare_select_plan(
        select,
        resolver,
        program,
        outer_query_refs,
        QueryDestination::placeholder_for_subquery(),
        connection,
    );
    let aggregates_of_the_enclosing_query = resolver.take_aggregates_from_subqueries();
    let plan = plan?;
    if !aggregates_of_the_enclosing_query.is_empty() {
        crate::bail_parse_error!(
            "aggregate functions are not allowed in FROM clause of their own query level"
        );
    }
    Ok(plan)
}

/// Adds the plan of a subquery in a FROM clause to `table_references`. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [parse_subquery_table] while the subquery is planned.
#[inline(never)]
fn add_subquery_table(
    subplan: Plan,
    maybe_alias: Option<ast::As>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<()> {
    match &subplan {
        Plan::Select(_) | Plan::CompoundSelect { .. } | Plan::RecursiveCte(_) => {}
        Plan::Delete(_) | Plan::Update(_) => {
            crate::bail_parse_error!(
                "DELETE/UPDATE queries are not supported in FROM clause subqueries"
            );
        }
    }
    let cur_table_index = table_references.joined_tables().len();
    let identifier = maybe_alias
        .as_ref()
        .map(|a| normalize_ident(a.name().as_str()))
        .unwrap_or_else(|| format!("(subquery-{cur_table_index})"));
    let mut joined_table = JoinedTable::new_subquery_from_plan(
        identifier,
        subplan,
        None,
        program.table_reference_counter.next(),
        None,  // No explicit columns for regular subqueries
        None,  // Regular inline subqueries don't have a CTE identity
        false, // No materialize hint for inline subqueries
        resolver,
    )?;
    joined_table.has_alias = maybe_alias.is_some();
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Plans a parenthesized join group as a `SELECT *` subquery, and adds it to
/// `table_references`. This function is not inlined, so that the subquery
/// that it makes is not in the frame of [parse_from_clause_table].
#[inline(never)]
fn parse_join_group_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    cte_definitions: &[CteDefinition],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let ast::SelectTable::Sub(from_clause, maybe_alias) = *table else {
        unreachable!("the table is a parenthesized group");
    };
    // SQLite represents a parenthesized join group as a SELECT * subquery.
    // It names an unaliased group "(join-N)" in query plans.
    let alias = maybe_alias.unwrap_or_else(|| {
        ast::As::As(ast::Name::exact(format!(
            "(join-{})",
            table_references.joined_tables().len()
        )))
    });
    let join_select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Star],
                from: Some(from_clause),
                where_clause: None,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    };
    let outer_query_refs_for_subquery = subquery_outer_query_refs(
        &join_select,
        false,
        table_references,
        cte_definitions,
        resolver,
        program,
        connection,
    )?;
    let subplan = prepare_select_plan(
        join_select,
        resolver,
        program,
        &outer_query_refs_for_subquery,
        QueryDestination::placeholder_for_subquery(),
        connection,
    )?;
    add_join_group_table(subplan, alias, table_references, resolver, program)
}

/// Adds the plan of a parenthesized join group to `table_references`. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [parse_join_group_table] while the group is planned.
#[inline(never)]
fn add_join_group_table(
    mut subplan: Plan,
    alias: ast::As,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let identifier = normalize_ident(alias.name().as_str());
    let (columns, column_types, join_columns) =
        parenthesized_join_output_columns(&mut subplan, resolver)?;
    let mut joined_table = JoinedTable::new_from_clause_subquery(
        identifier.clone(),
        None,
        program.table_reference_counter.next(),
        FromClauseSubquery {
            name: identifier,
            plan: Box::new(subplan),
            columns,
            column_types,
            parenthesized_join_columns: Some(join_columns),
            result_columns_start_reg: None,
            materialized_cursor_id: None,
            cte: None,
        },
    );
    joined_table.has_alias = true;
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Sets the result columns of the `SELECT *` plan of a parenthesized join to
/// the source columns that SQLite stores for the join, and returns the output
/// columns of the join.
///
/// A normal `SELECT *` removes duplicate `USING` columns and all rowids.
/// SQLite keeps those values because an outer query can use qualified names.
fn parenthesized_join_output_columns(
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<(
    crate::alloc::Vec<Column>,
    crate::alloc::Vec<ExprType>,
    crate::alloc::Vec<ParenthesizedJoinColumn>,
)> {
    let Plan::Select(select_plan) = plan else {
        unreachable!("a parenthesized join must produce one SELECT plan");
    };
    let source_tables = select_plan.table_references.joined_tables();
    let mut result_columns = Vec::new();
    let mut join_columns = crate::alloc::vec![];
    let mut used_columns = Vec::new();

    for (table_index, source_table) in source_tables.iter().enumerate() {
        let next_using = source_tables
            .get(table_index + 1)
            .and_then(|next| next.join_info.as_ref())
            .map(|join| join.using.as_slice())
            .unwrap_or_default();

        // SQLite stores one canonical value before the source columns on both
        // sides of `USING`. Outer unqualified names find this value first.
        for using_name in next_using {
            let column_name = using_name.as_str();
            let resolved = resolve_unqualified_column(source_tables, column_name)?
                .expect("USING already proved that the column exists");
            used_columns.extend(resolved.source_columns);
            result_columns.push(parenthesized_join_result_column(resolved.expr, column_name));
            join_columns.push(ParenthesizedJoinColumn {
                source: ParenthesizedJoinColumnSource::Using {
                    column_name: column_name.to_string(),
                },
                visibility: ParenthesizedJoinColumnVisibility::Visible,
            });
        }

        let hidden_by_using = |column_name: &str| {
            source_table
                .join_info
                .as_ref()
                .is_some_and(|join| join.merges_column(column_name))
                || next_using
                    .iter()
                    .any(|name| name.as_str().eq_ignore_ascii_case(column_name))
        };

        let database_id = matches!(source_table.table, Table::BTree(_) | Table::Virtual(_))
            .then_some(source_table.namespace.database_id);
        let source_join_columns = source_table.table.parenthesized_join_columns();
        for (column_index, column) in source_table.columns().iter().enumerate() {
            let Some(column_name) = column.name.as_deref() else {
                continue;
            };
            let mut join_column = match source_join_columns {
                // SQLite does not copy rowid entries through a second join group.
                Some(saved) if saved[column_index].source.is_rowid() => continue,
                Some(saved) => saved[column_index].clone(),
                None if column.hidden() => continue,
                None => ParenthesizedJoinColumn {
                    source: ParenthesizedJoinColumnSource::Table {
                        database_id,
                        table_name: alias_or_stored_name(source_table).to_string(),
                        column_name: column_name.to_string(),
                    },
                    visibility: ParenthesizedJoinColumnVisibility::Visible,
                },
            };
            if hidden_by_using(column_name) {
                join_column.visibility = ParenthesizedJoinColumnVisibility::QualifiedOnly;
            }
            result_columns.push(parenthesized_join_result_column(
                Expr::Column {
                    database: None,
                    table: source_table.internal_id,
                    column: column_index,
                    is_rowid_alias: column.is_rowid_alias(),
                },
                column_name,
            ));
            join_columns.push(join_column);
            used_columns.push((source_table.internal_id, column_index));
        }

        let has_rowid = match &source_table.table {
            Table::BTree(btree) => btree.has_rowid,
            Table::Virtual(_) => true,
            Table::FromClauseSubquery(_) | Table::RecursiveCteInput(_) => false,
        };
        if !has_rowid {
            continue;
        }
        // SQLite uses the first rowid alias that is not a declared column.
        if let Some(rowid_name) = ["_ROWID_", "ROWID", "OID"]
            .into_iter()
            .find(|name| source_table.table.get_column_by_name(name).is_none())
        {
            result_columns.push(parenthesized_join_result_column(
                Expr::RowId {
                    database: None,
                    table: source_table.internal_id,
                },
                rowid_name,
            ));
            join_columns.push(ParenthesizedJoinColumn {
                source: ParenthesizedJoinColumnSource::RowId {
                    database_id,
                    table_name: alias_or_stored_name(source_table).to_string(),
                },
                visibility: ParenthesizedJoinColumnVisibility::Visible,
            });
        }
    }

    select_plan.result_columns = result_columns;
    for (table_id, column_index) in used_columns {
        select_plan
            .table_references
            .mark_column_used(table_id, column_index);
    }

    let (mut columns, column_types) = query_output_columns(plan, None, resolver)?;
    assert_eq!(columns.len(), join_columns.len());
    for column_index in 0..columns.len() {
        let original_name = columns[column_index]
            .name
            .clone()
            .expect("each generated join column has an alias");
        let mut column_name = original_name.clone();
        let mut suffix = 0;
        let base_name = original_name
            .rsplit_once(':')
            .filter(|(_, suffix)| suffix.chars().all(|ch| ch.is_ascii_digit()))
            .map_or(original_name.as_str(), |(base, _)| base);
        while let Some(previous_index) = columns[..column_index].iter().position(|column| {
            column
                .name
                .as_deref()
                .is_some_and(|name| name.eq_ignore_ascii_case(&column_name))
        }) {
            // SQLite omits every later collision from `*`. It also hides a
            // repeated merged value from bare-name lookup. An unrelated source
            // column stays visible to lookup and makes the bare name ambiguous.
            if join_columns[previous_index].source.is_using() {
                let join_column = &mut join_columns[column_index];
                if join_column.source.is_using() {
                    join_column.visibility = ParenthesizedJoinColumnVisibility::QualifiedOnly;
                } else if join_column.visibility != ParenthesizedJoinColumnVisibility::QualifiedOnly
                {
                    join_column.visibility = ParenthesizedJoinColumnVisibility::HiddenFromStar;
                }
            }
            suffix += 1;
            column_name = format!("{base_name}:{suffix}");
        }
        columns[column_index].name = Some(column_name);
    }
    Ok((columns, column_types, join_columns))
}

fn parenthesized_join_result_column(expr: Expr, column_name: &str) -> ResultSetColumn {
    ResultSetColumn {
        expr,
        alias: Some(column_name.to_string()),
        implicit_column_name: None,
        contains_aggregates: false,
        values_condition_type: None,
    }
}

/// Finds the table that a name in a FROM clause refers to, and adds it to
/// `table_references`.
///
/// The name can refer to a CTE, a table, a view or a materialized view. This
/// function is on the stack one time for each level of nested CTEs and views.
/// The work for each kind of table is in functions that are not inlined, so
/// that their values are not in this frame while a CTE or a view is planned.
#[allow(clippy::too_many_arguments)]
fn parse_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    cte_definitions: &[CteDefinition],
    vtab_predicates: &mut Vec<Expr>,
    qualified_name: &QualifiedName,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    indexed: Option<ast::Indexed>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let normalized_qualified_name = normalize_ident(qualified_name.name.as_str());
    let table_name = &qualified_name.name;

    if qualified_name.namespace.is_none() {
        // Each CTE use gets its own table and cursor IDs unless it shares materialized rows.
        if let Some(cte_definition_index) = cte_definitions
            .iter()
            .position(|definition| definition.name == normalized_qualified_name)
        {
            if !args.is_empty() {
                crate::bail_parse_error!("'{}' is not a function", table_name.as_str());
            }
            let planning_outer_query_refs = base_outer_refs_for_cte_planning(
                table_references.outer_query_refs(),
                cte_definitions,
            );
            // Only a real FROM/JOIN use should report an explicit column-count mismatch.
            let cte_table = plan_cte(
                cte_definition_index,
                cte_definitions,
                &planning_outer_query_refs,
                resolver,
                program,
                connection,
                true,
            )?;
            add_cte_table(
                table_references,
                cte_table,
                &normalized_qualified_name,
                maybe_alias,
            );
            return Ok(());
        }

        // A non-recursive CTE cannot read its own name, even when a table or view
        // with that name exists. A CTE with that name that is visible here comes
        // from a WITH clause inside the definition, and it hides the name.
        if program.is_cte_being_defined(&normalized_qualified_name)
            && table_references
                .find_cte_outer_query_ref_by_identifier(&normalized_qualified_name)
                .is_none()
        {
            crate::bail_parse_error!("circular reference: {}", table_name.as_str());
        }

        // A CTE can read another CTE defined by the surrounding WITH clause.
        if table_references
            .find_cte_outer_query_ref_by_identifier(&normalized_qualified_name)
            .is_some()
        {
            return parse_outer_cte_table(
                table_references,
                resolver,
                program,
                normalized_qualified_name,
                table_name,
                maybe_alias,
                args,
                connection,
            );
        }
    }

    // Resolve table using connection's with_schema method
    let namespace = resolver.resolve_queried_table(qualified_name)?;
    let database_id = namespace.database_id;
    let table = resolver.with_schema(database_id, |schema| {
        schema.get_table(namespace.id, table_name.as_str())
    });
    if let Some(table) = table {
        return add_schema_table(
            table_references,
            resolver,
            program,
            vtab_predicates,
            &table,
            namespace,
            normalized_qualified_name,
            table_name,
            maybe_alias,
            args,
            indexed,
            connection,
        );
    }

    let regular_view = resolver.with_schema(database_id, |schema| {
        schema.get_view(namespace.id, table_name.as_str())
    });
    if let Some(view) = regular_view {
        return parse_view_table(
            table_references,
            resolver,
            program,
            &view,
            namespace,
            table_name,
            maybe_alias,
            connection,
        );
    }

    let view = resolver.with_schema(database_id, |schema| {
        schema.get_materialized_view(namespace.id, table_name.as_str())
    });
    if let Some(view) = view {
        return add_materialized_view_table(
            table_references,
            resolver,
            program,
            &view,
            namespace,
            normalized_qualified_name,
            table_name,
            maybe_alias,
            connection,
        );
    }

    unknown_table_error(
        resolver,
        namespace,
        qualified_name,
        &normalized_qualified_name,
    )
}

/// Adds a planned use of a CTE of the current WITH clause to `table_references`.
/// This function is not inlined, so that the [JoinedTable] that it moves is not
/// in the frame of [parse_table].
#[inline(never)]
fn add_cte_table(
    table_references: &mut TableReferences,
    mut cte_table: Box<JoinedTable>,
    cte_name: &str,
    maybe_alias: Option<&As>,
) {
    // If there's an alias provided, update the identifier to use that alias
    if let Some(a) = maybe_alias {
        cte_table.identifier = normalize_ident(a.name().as_str());
        cte_table.has_alias = true;
    }

    // Mark the pre-planned outer_query_ref as "CTE definition only" so it is
    // still available for CTE lookup in subquery FROM clauses (e.g.
    // EXISTS (SELECT 1 FROM <cte_name> ...)), but no longer participates in
    // column resolution. Column resolution now goes through the joined_table
    // which has the alias (if any) or the original name.
    table_references.mark_outer_query_ref_cte_definition_only(cte_name);

    table_references.add_joined_table(*cte_table);
}

/// Plans a use of a CTE that a surrounding WITH clause defines, and adds it to
/// `table_references`.
///
/// This function is on the stack one time for each level of nested queries
/// that read such a CTE. The work after the planning of the CTE is in
/// functions that are not inlined, so that their values are not in this frame
/// while the CTE is planned.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn parse_outer_cte_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    normalized_qualified_name: String,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let outer_ref = table_references
        .find_cte_outer_query_ref_by_identifier(&normalized_qualified_name)
        .expect("the caller found the CTE in the outer query references");
    if !args.is_empty() {
        if matches!(outer_ref.table, Table::RecursiveCteInput(_)) {
            // SQLite resolves the recursive self-reference as a plain
            // table with zero table-valued-function parameters.
            crate::bail_parse_error!("too many arguments on {}() - max 0", table_name.as_str());
        }
        crate::bail_parse_error!("'{}' is not a function", table_name.as_str());
    }
    let Some(cte_select) = outer_ref.cte_select.clone() else {
        let outer_table = outer_ref.table.clone();
        let outer_internal_id = outer_ref.internal_id;
        return add_outer_cte_reference_table(
            table_references,
            program,
            normalized_qualified_name,
            outer_table,
            outer_internal_id,
            maybe_alias,
        );
    };
    let cte_explicit_columns = outer_ref.cte_explicit_columns.clone();
    let cte_id = outer_ref.cte_id;
    let materialize_hint = match &outer_ref.table {
        Table::FromClauseSubquery(subquery) => subquery.materialize_hint(),
        _ => false,
    };
    // Plan each use separately so two uses do not receive the same
    // table or cursor IDs.
    let cte_query_plan = prepare_select_plan(
        ast::Select::clone(&cte_select),
        resolver,
        program,
        table_references.outer_query_refs(),
        QueryDestination::placeholder_for_subquery(),
        connection,
    )?;
    add_outer_cte_plan_table(
        table_references,
        resolver,
        program,
        normalized_qualified_name,
        cte_query_plan,
        &cte_explicit_columns,
        cte_id,
        materialize_hint,
        maybe_alias,
    )
}

/// Adds a planned use of a CTE that a surrounding WITH clause defines to
/// `table_references`. This function is not inlined, so that its large
/// [JoinedTable] is not in the frame of [parse_outer_cte_table] while the CTE
/// is planned.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn add_outer_cte_plan_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    normalized_qualified_name: String,
    cte_query_plan: Plan,
    cte_explicit_columns: &[String],
    cte_id: Option<usize>,
    materialize_hint: bool,
    maybe_alias: Option<&As>,
) -> Result<()> {
    let explicit_columns = if cte_explicit_columns.is_empty() {
        None
    } else {
        Some(cte_explicit_columns)
    };
    // SQLite reports an explicit column-count mismatch only when the CTE is used.
    if let Some(columns) = explicit_columns {
        let result_column_count = cte_query_plan.select_result_columns().len();
        if columns.len() != result_column_count {
            crate::bail_parse_error!(
                "table {} has {} columns but {} column names were provided",
                normalized_qualified_name,
                result_column_count,
                columns.len()
            );
        }
    }
    let alias = maybe_alias.map(|a| normalize_ident(a.name().as_str()));
    let mut joined_table = JoinedTable::new_subquery_from_plan(
        normalized_qualified_name,
        cte_query_plan,
        None,
        program.table_reference_counter.next(),
        explicit_columns,
        cte_id,
        materialize_hint,
        resolver,
    )?;
    if let Some(alias) = alias {
        joined_table.identifier = alias;
        joined_table.has_alias = true;
    }
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Adds a use of a CTE that a surrounding WITH clause defines, and that has no
/// SELECT to plan again, to `table_references`. The input of a recursive CTE
/// is such a CTE.
#[inline(never)]
fn add_outer_cte_reference_table(
    table_references: &mut TableReferences,
    program: &mut ProgramBuilder,
    normalized_qualified_name: String,
    outer_table: Table,
    outer_internal_id: TableInternalId,
    maybe_alias: Option<&As>,
) -> Result<()> {
    let alias = maybe_alias.map(|a| normalize_ident(a.name().as_str()));
    // All recursive arms read the same one-row pseudo-cursor.
    let internal_id = if matches!(outer_table, Table::RecursiveCteInput(_)) {
        outer_internal_id
    } else {
        program.table_reference_counter.next()
    };
    table_references.add_joined_table(JoinedTable {
        op: Operation::default_scan_for(&outer_table),
        unmatched_right_rows_plan: None,
        table: outer_table,
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or(normalized_qualified_name),
        internal_id,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace: NamespaceRef::root_of(crate::MAIN_DB_ID),
        indexed: None,
        plan_estimate: None,
        row_filter: None,
    });
    Ok(())
}

/// Adds a table or a virtual table of the schema to `table_references`.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn add_schema_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    vtab_predicates: &mut Vec<Expr>,
    table: &Table,
    namespace: NamespaceRef,
    normalized_qualified_name: String,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    indexed: Option<ast::Indexed>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let alias = maybe_alias.map(|a| normalize_ident(a.name().as_str()));
    let internal_id = program.table_reference_counter.next();
    let tbl_ref = if let Table::Virtual(tbl) = table {
        if let VirtualTableType::Pragma(pragma) = &tbl.vtab_type {
            roles::check_pragma_function(resolver, &pragma.pragma_name)?;
        }
        row_security::check_virtual_table(tbl, resolver)?;
        transform_args_into_where_terms(args, internal_id, vtab_predicates, table)?;
        Table::Virtual(tbl.clone())
    } else if let Table::BTree(table) = table {
        if !args.is_empty() {
            crate::bail_parse_error!("'{}' is not a function", table_name.as_str());
        }
        roles::check_privilege(
            resolver,
            connection,
            namespace,
            &table.name.to_ascii_lowercase(),
            ast::Privilege::Select,
            Object::Table(table.name.to_ascii_lowercase()),
        )?;
        match resolver.table_overlay(namespace, table.name.as_str()) {
            Some(overlay) => {
                // The statement reads the overlay, and its cursor reads the
                // stored table and its indexes with a statement of its own,
                // so this statement cannot choose an index of the stored
                // table. The planner ignores INDEXED BY on a virtual table.
                if indexed.is_some() {
                    crate::bail_parse_error!(
                        "INDEXED BY and NOT INDEXED cannot be used on {}, which has an overlay",
                        table_name.as_str()
                    );
                }
                // Code that knows only the stored table, such as the binding
                // of `main.t.c`, uses its columns for the overlay too.
                if !overlay.has_columns_of(table) {
                    crate::bail_parse_error!(
                        "table {} does not have the columns of its overlay",
                        table_name.as_str()
                    );
                }
                Table::Virtual(overlay)
            }
            None => Table::BTree(table.clone()),
        }
    } else {
        return Err(crate::LimboError::InvalidArgument(
            "Table type not supported".to_string(),
        ));
    };
    table_references.add_joined_table(JoinedTable {
        op: Operation::default_scan_for(&tbl_ref),
        unmatched_right_rows_plan: None,
        table: tbl_ref,
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or(normalized_qualified_name),
        internal_id,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed,
        plan_estimate: None,
        row_filter: None,
    });
    Ok(())
}

fn transform_args_into_where_terms(
    args: &[Box<Expr>],
    internal_id: TableInternalId,
    predicates: &mut Vec<Expr>,
    table: &Table,
) -> Result<()> {
    let mut args_iter = args.iter();
    let mut hidden_count = 0;
    for (i, col) in table.columns().iter().enumerate() {
        if !col.hidden() {
            continue;
        }
        hidden_count += 1;

        if let Some(arg_expr) = args_iter.next() {
            let column_expr = Expr::Column {
                database: None,
                table: internal_id,
                column: i,
                is_rowid_alias: col.is_rowid_alias(),
            };
            // SQLite always uses equality, including for NULL. Unary plus keeps
            // the hidden column's affinity from changing the argument.
            let expr = Expr::Binary(
                column_expr.into(),
                ast::Operator::Equals,
                Expr::Unary(ast::UnaryOperator::Positive, arg_expr.clone()).into(),
            );
            predicates.push(expr);
        }
    }

    if args_iter.next().is_some() {
        return Err(crate::LimboError::ParseError(format!(
            "Too many arguments for {}: expected at most {}, got {}",
            table.legacy_name(),
            hidden_count,
            hidden_count + 1 + args_iter.count()
        )));
    }

    Ok(())
}

/// Plans a use of a view, and adds it to `table_references` as a subquery.
///
/// This function is on the stack one time for each level of views that read
/// views. The work after the planning of the view is in [add_view_table],
/// which is not inlined, so that its values are not in this frame while the
/// view is planned.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn parse_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    view: &View,
    namespace: NamespaceRef,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    roles::check_privilege(
        resolver,
        connection,
        namespace,
        &view.name,
        ast::Privilege::Select,
        Object::View(view.name.clone()),
    )?;
    // Views are essentially query aliases, so just Expand the view as a subquery.

    // A persistent view's unqualified table names resolve within the
    // view's own database (`namespace.database_id`, where [parse_table]
    // found it), never through a TEMP table that happens to share a source
    // table's name - matching SQLite's view schema fixer (`fix.c`,
    // sqlite3FixSelect/sqlite3FixSrcList): a view's unqualified names are
    // fixed to the database it was created in, not resolved TEMP-first
    // like an ordinary top-level query.
    let view_plan = resolver.with_view_scope(namespace, view.name.clone(), || {
        program.with_view_expansion(namespace.database_id, &view.name, |program| {
            prepare_select_plan(
                view.select_stmt.clone(),
                resolver,
                program,
                table_references.outer_query_refs(),
                QueryDestination::placeholder_for_subquery(),
                connection,
            )
        })
    })?;
    add_view_table(
        table_references,
        resolver,
        program,
        view,
        view_plan,
        table_name,
        maybe_alias,
    )
}

/// Adds the plan of a view to `table_references` as a subquery. This function
/// is not inlined, so that its large [JoinedTable] is not in the frame of
/// [parse_view_table] while the view is planned.
#[inline(never)]
fn add_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    view: &View,
    view_plan: Plan,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
) -> Result<()> {
    let has_alias = maybe_alias.is_some();
    let view_alias = maybe_alias
        .map(|a| normalize_ident(a.name().as_str()))
        .unwrap_or_else(|| normalize_ident(table_name.as_str()));
    let mut joined_table = JoinedTable::new_subquery_from_plan(
        view_alias,
        view_plan,
        None,
        program.table_reference_counter.next(),
        (!view.explicit_columns.is_empty()).then_some(view.explicit_columns.as_slice()),
        None,
        false,
        resolver,
    )?;
    joined_table.has_alias = has_alias;
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Adds a materialized view to `table_references` as a table that reads the
/// storage of the view.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn add_materialized_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    view: &Mutex<IncrementalView>,
    namespace: NamespaceRef,
    normalized_qualified_name: String,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Every materialized view carries an explicit storage-version marker,
    // including circuits with no stateful operators.
    let has_compatible_storage = resolver.with_schema(database_id, |schema| {
        schema.has_compatible_materialized_view_storage(namespace.id, table_name.as_str())
    });

    if !has_compatible_storage {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        return Err(crate::LimboError::InternalError(format!(
            "Materialized view '{table_name}' has an incompatible version. \n\
             The current version is {DBSP_CIRCUIT_VERSION}, but the view was created with a different version. \n\
             Please DROP and recreate the view to use it."
        )));
    }

    // Check if this materialized view has persistent storage
    let view_guard = view.lock();
    let root_page = view_guard.get_root_page();

    if root_page == 0 {
        drop(view_guard);
        return Err(crate::LimboError::InternalError(
            "Materialized view has no storage allocated".to_string(),
        ));
    }

    roles::check_privilege(
        resolver,
        connection,
        namespace,
        view_guard.name(),
        ast::Privilege::Select,
        Object::View(view_guard.name().to_string()),
    )?;

    // This is a materialized view with storage - treat it as a regular BTree table
    // Create a BTreeTable from the view's metadata
    let columns = view_guard.column_schema.flat_columns()?;
    let btree_table = Arc::new(crate::schema::BTreeTable::new(
        root_page,
        view_guard.name().to_string(),
        crate::alloc::vec![],
        columns,
        crate::schema::BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));
    drop(view_guard);

    let alias = maybe_alias.map(|a| normalize_ident(a.name().as_str()));

    table_references.add_joined_table(JoinedTable {
        op: Operation::Scan(Scan::BTreeTable {
            iter_dir: IterationDirection::Forwards,
            index: None,
        }),
        unmatched_right_rows_plan: None,
        table: Table::BTree(btree_table),
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or(normalized_qualified_name),
        internal_id: program.table_reference_counter.next(),
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed: None,
        plan_estimate: None,
        row_filter: None,
    });
    Ok(())
}

/// Returns the error for a name in a FROM clause that refers to no CTE, table,
/// view or materialized view that can be read.
#[inline(never)]
fn unknown_table_error(
    resolver: &Resolver,
    namespace: NamespaceRef,
    qualified_name: &QualifiedName,
    normalized_qualified_name: &str,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Check if this is an incompatible view
    let is_incompatible = resolver.with_schema(database_id, |schema| {
        schema.is_incompatible_view(namespace.id, normalized_qualified_name)
    });

    if is_incompatible {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Materialized view '{}' has an incompatible version. \n\
             The view was created with a different DBSP version than the current version ({}). \n\
             Please DROP and recreate the view to use it.",
            normalized_qualified_name,
            DBSP_CIRCUIT_VERSION
        );
    }

    // A view row whose stored SQL failed to parse at schema load
    let is_broken_view = resolver.with_schema(database_id, |schema| {
        schema.is_broken_view(namespace.id, normalized_qualified_name)
    });

    if is_broken_view {
        crate::bail_parse_error!(
            "view '{}' could not be loaded: its SQL in sqlite_schema does not parse. \n\
             Use DROP VIEW to remove it, then recreate it.",
            normalized_qualified_name
        );
    }

    crate::bail_parse_error!(
        "no such table: {}",
        crate::util::table_name_for_error(qualified_name)
    );
}

/// Plans one join of a FROM clause.
/// `from_item_start` is the index of the first table listed after the last comma.
///
/// This function is inlined into [parse_joins], so that one frame, and not
/// two, is on the stack for the joined table of each level of nested queries
/// in joins. The work after the planning of the joined table is in
/// [plan_join_constraint].
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn parse_join(
    join: ast::JoinedSelectTable,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    cte_definitions: &[CteDefinition],
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
    has_right_or_full_join: bool,
    from_item_start: usize,
) -> Result<()> {
    let ast::JoinedSelectTable {
        operator: join_operator,
        table,
        constraint,
    } = join;

    parse_from_clause_table(
        table,
        resolver,
        program,
        table_references,
        vtab_predicates,
        cte_definitions,
        connection,
    )?;
    plan_join_constraint(
        join_operator,
        constraint,
        resolver,
        out_where_clause,
        table_references,
        has_right_or_full_join,
        from_item_start,
    )
}

/// Plans the join operator and the join constraint of the table that a join
/// added last to `table_references`.
/// `from_item_start` is the index of the first table listed after the last comma.
#[inline(never)]
fn plan_join_constraint(
    join_operator: ast::JoinOperator,
    constraint: Option<ast::JoinConstraint>,
    resolver: &Resolver,
    out_where_clause: &mut Vec<WhereTerm>,
    table_references: &mut TableReferences,
    has_right_or_full_join: bool,
    from_item_start: usize,
) -> Result<()> {
    let lateral_reference = left_table_read_by_rightmost_table(table_references).map(str::to_owned);

    let is_cross = matches!(join_operator, ast::JoinOperator::TypedJoin(Some(jt)) if jt.contains(JoinType::CROSS));

    let plan_join_type = PlanJoinType::from_join_operator(&join_operator);
    if let Some(table) = lateral_reference
        .as_ref()
        .filter(|_| plan_join_type.keeps_right_rows())
    {
        crate::bail_parse_error!(
            "invalid reference to FROM-clause entry for table \"{table}\": \
             the combining JOIN type must be INNER or LEFT for a LATERAL reference"
        );
    }
    if lateral_reference.is_some() && has_right_or_full_join {
        crate::bail_parse_error!(
            "RIGHT and FULL joins are not supported in a FROM clause with a LATERAL subquery \
             that reads a table on its left"
        );
    }
    let natural = matches!(
        join_operator,
        ast::JoinOperator::TypedJoin(Some(join_type))
            if join_type.contains(JoinType::NATURAL)
    );
    let outer = !matches!(plan_join_type, PlanJoinType::Inner);

    if natural && constraint.is_some() {
        crate::bail_parse_error!("a NATURAL join may not have an ON or USING clause");
    }

    // SQLite allows duplicate table names/aliases in FROM clauses.
    // Ambiguity is detected later during column resolution.
    // The condition can name the tables from `first_visible_table` on.
    let first_visible_table = if resolver
        .catalog
        .dialect
        .join_condition_reads_only_tables_since_comma()
    {
        from_item_start
    } else {
        0
    };
    let (rightmost_table, left_tables) = table_references
        .joined_tables()
        .split_last()
        .expect("the joined table was just added");
    let visible_left_tables = &left_tables[first_visible_table..];
    let hidden_tables: Vec<TableInternalId> = left_tables[..first_visible_table]
        .iter()
        .map(|table| table.internal_id)
        .collect();
    let join_origin = JoinOrigin::new(rightmost_table.internal_id, outer);
    let constraint = if natural {
        turso_assert!(!visible_left_tables.is_empty());
        // NATURAL JOIN is first transformed into a USING join with the common columns
        let mut distinct_names: Vec<ast::Name> = vec![];
        // TODO: O(n^2) maybe not great for large tables or big multiway joins
        // SQLite doesn't use HIDDEN columns for NATURAL joins: https://www3.sqlite.org/src/info/ab09ef427181130b
        for right_col in rightmost_table.columns().iter().filter(|col| !col.hidden()) {
            let mut found_match = false;
            for left_table in visible_left_tables {
                for left_col in left_table.columns().iter().filter(|col| !col.hidden()) {
                    if left_col
                        .name
                        .as_deref()
                        .zip(right_col.name.as_deref())
                        .is_some_and(|(l, r)| l.eq_ignore_ascii_case(r))
                    {
                        // SQLite keeps the right column's spelling in the generated USING list.
                        distinct_names.push(ast::Name::exact(
                            right_col.name.clone().expect("column name is None"),
                        ));
                        found_match = true;
                        break;
                    }
                }
                if found_match {
                    break;
                }
            }
        }
        if distinct_names.is_empty() {
            None // No common columns = cross join
        } else {
            Some(ast::JoinConstraint::Using(distinct_names))
        }
    } else {
        constraint
    };

    let mut using = vec![];

    if let Some(constraint) = constraint {
        match constraint {
            ast::JoinConstraint::On(expr) => {
                let start_idx = out_where_clause.len();
                break_predicate_at_and_boundaries(*expr, out_where_clause);
                for predicate in out_where_clause[start_idx..].iter_mut() {
                    predicate.origin = WhereTermOrigin::Join(join_origin);
                    bind_and_rewrite_expr_except(
                        &mut predicate.expr,
                        Some(table_references),
                        None,
                        resolver,
                        BindingBehavior::TryResultColumnsFirst,
                        &hidden_tables,
                    )?;
                }
            }
            ast::JoinConstraint::Using(distinct_names) => {
                // USING join is replaced with a list of equality predicates
                for distinct_name in distinct_names.iter() {
                    let name_normalized = normalize_ident(distinct_name.as_str());
                    let cur_table_idx = table_references.joined_tables().len() - 1;
                    let left_tables =
                        &table_references.joined_tables()[first_visible_table..cur_table_idx];
                    turso_assert!(!left_tables.is_empty());
                    let right_table = table_references.joined_tables().last().unwrap();
                    // SQLite checks the right side before it checks ambiguity on the left.
                    // This order decides which error an invalid USING clause reports.
                    let Some((right_col_idx, right_col)) =
                        right_table.columns().iter().enumerate().find(|(_, col)| {
                            col.name
                                .as_deref()
                                .is_some_and(|name| name.eq_ignore_ascii_case(&name_normalized))
                        })
                    else {
                        crate::bail_parse_error!(
                            "cannot join using column {} - column not present in both tables",
                            distinct_name.as_str()
                        );
                    };
                    // SQLite compares the new table with all earlier copies merged by USING.
                    let Some(left_column) = find_left_using_column(
                        left_tables,
                        distinct_name.as_str(),
                        natural,
                        has_right_or_full_join,
                    )?
                    else {
                        crate::bail_parse_error!(
                            "cannot join using column {} - column not present in both tables",
                            distinct_name.as_str()
                        );
                    };
                    let right_column_expr = Expr::Column {
                        database: None,
                        table: right_table.internal_id,
                        column: right_col_idx,
                        is_rowid_alias: right_col.is_rowid_alias(),
                    };

                    // USING makes one merged column whose type PostgreSQL derives
                    // from both sides, so the pair must pass the result check even
                    // where a comparison of it is allowed.
                    check_comparable_results(
                        [&left_column.expr, &right_column_expr].into_iter(),
                        &ExprContext::new(Some(&*table_references), resolver),
                    )?;
                    let expr = Expr::Binary(
                        Box::new(left_column.expr),
                        ast::Operator::Equals,
                        Box::new(right_column_expr),
                    );

                    for (left_table_id, left_col_idx) in left_column.source_columns {
                        table_references.mark_column_used(left_table_id, left_col_idx);
                    }
                    let right_table: &mut JoinedTable = table_references
                        .joined_tables_mut()
                        .get_mut(cur_table_idx)
                        .unwrap();
                    right_table.mark_column_used(right_col_idx);
                    out_where_clause.push(WhereTerm {
                        expr,
                        origin: WhereTermOrigin::Join(join_origin),
                        consumed: false,
                    });
                }
                using = distinct_names;
            }
        }
    }

    if !hidden_tables.is_empty() {
        table_references.hide_tables_from_join_condition(join_origin.right_table(), hidden_tables);
    }

    assert!(table_references.joined_tables().len() >= 2);
    let last_idx = table_references.joined_tables().len() - 1;
    let rightmost_table = table_references
        .joined_tables_mut()
        .get_mut(last_idx)
        .unwrap();
    rightmost_table.join_info = Some(JoinInfo {
        join_type: plan_join_type,
        using,
        no_reorder: is_cross,
        lateral: lateral_reference.is_some(),
    });

    Ok(())
}

/// Find the left operand for one USING equality term.
///
/// SQLite merges all earlier copies when a RIGHT or FULL JOIN exists anywhere
/// in the FROM list. It also rejects an unmerged duplicate in that mode.
fn find_left_using_column(
    tables: &[JoinedTable],
    column_name: &str,
    ignore_hidden_columns: bool,
    has_right_or_full_join: bool,
) -> Result<Option<ResolvedColumn>> {
    let matches = left_using_column_sources(
        tables,
        column_name,
        has_right_or_full_join,
        |table| table.join_info.as_ref(),
        |table| {
            // NATURAL ignores hidden columns. An explicit USING clause can name one.
            table.columns().iter().position(|column| {
                (!ignore_hidden_columns || !column.hidden())
                    && column
                        .name
                        .as_deref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(column_name))
            })
        },
    )?;
    if matches.is_empty() {
        // The caller reports SQLite's "column not present in both tables" error.
        return Ok(None);
    }
    Ok(Some(merge_columns(matches.into_iter().map(
        |(table_index, column_index)| {
            let table = &tables[table_index];
            (table.internal_id, &table.table, column_index)
        },
    ))))
}

fn left_table_read_by_rightmost_table(table_references: &TableReferences) -> Option<&str> {
    let (last_table, tables_on_its_left) = table_references
        .joined_tables()
        .split_last()
        .expect("the joined table was just added");
    let Table::FromClauseSubquery(subquery) = &last_table.table else {
        return None;
    };
    let read_table_ids = subquery.plan.used_outer_query_ref_ids();
    tables_on_its_left
        .iter()
        .find(|table| read_table_ids.contains(&table.internal_id))
        .map(|table| table.identifier.as_str())
}

/// Replaces each `*` and `table.*` in the result columns with one result
/// column for each column that it selects. This function is not inlined, so
/// that its values are not in the frame of [expand_select] while the FROM
/// clause is planned.
#[inline(never)]
fn expand_result_columns(
    columns: Vec<ResultColumn>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<ResultColumn>> {
    let long_names = connection.get_full_column_names() && !connection.get_short_column_names();
    let mut expanded = Vec::with_capacity(columns.len());
    for column in columns {
        match column {
            ResultColumn::Star => {
                expand_star(table_references, &mut expanded, long_names, resolver)?
            }
            ResultColumn::TableStar(name) => {
                expand_table_star(table_references, &mut expanded, name.as_str(), long_names)?
            }
            ResultColumn::Expr(..) => expanded.push(column),
        }
    }
    Ok(expanded)
}

/// Add the columns selected by `*` and record each column read.
pub(super) fn expand_star(
    table_references: &mut TableReferences,
    out_columns: &mut Vec<ResultColumn>,
    long_names: bool,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    let tables = table_references.joined_tables();
    let mut used_columns = Vec::new();
    for (table_index, table) in tables.iter().enumerate() {
        // Semi/anti-join tables are internal (from EXISTS/NOT EXISTS unnesting)
        // and should not contribute columns to SELECT *.
        if table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_semi_or_anti())
        {
            continue;
        }
        // If this table's identifier appears more than once in the FROM clause,
        // expanding * would produce ambiguous column references (matches SQLite).
        // However, columns deduplicated by USING/NATURAL are not ambiguous.
        let has_duplicate_identifier = tables
            .iter()
            .filter(|t| t.identifier == table.identifier)
            .count()
            > 1;
        if has_duplicate_identifier {
            // Collect all USING columns from duplicate tables (both this table's
            // own join_info and the join_info of other tables with the same identifier).
            let using_cols: Vec<&str> = tables
                .iter()
                .filter(|t| t.identifier == table.identifier)
                .filter_map(|t| t.join_info.as_ref())
                .flat_map(|ji| ji.using.iter().map(|u| u.as_str()))
                .collect();
            for (_, col) in table.columns_for_star() {
                if let Some(col_name) = &col.name {
                    let in_using = using_cols.iter().any(|u| u.eq_ignore_ascii_case(col_name));
                    let matching_columns = tables
                        .iter()
                        .filter(|other| {
                            other.identifier == table.identifier
                                && other.table.get_column_by_name(col_name).is_some()
                        })
                        .count();
                    if !in_using && matching_columns > 1 {
                        crate::bail_parse_error!(
                            "ambiguous column name: {}.{}",
                            table.identifier,
                            col_name
                        );
                    }
                }
            }
        }
        let join_columns = table.table.parenthesized_join_columns();
        for join_column in join_columns.unwrap_or_default() {
            if let ParenthesizedJoinColumnSource::Using { column_name } = &join_column.source {
                find_unqualified_column(&table.table, column_name)?;
            }
        }
        for (mut column_index, column) in table.columns_for_star() {
            let Some(column_name) = column.name.as_deref() else {
                // Star expansion needs a name for its output and for later USING lookups.
                continue;
            };
            if table
                .join_info
                .as_ref()
                .is_some_and(|join| join.merges_column(column_name))
            {
                continue;
            }
            if join_columns.is_some() {
                if tables.len() == 1 {
                    column_index = rebind_parenthesized_star_column(table, column_name)?;
                }
            } else if parenthesized_star_source_match(tables, table_index, column_name)
                == StarSourceMatch::Ambiguous
            {
                if matches!(&table.table, Table::BTree(_) | Table::Virtual(_)) {
                    let database_name = resolver
                        .namespace_name(table.namespace.database_id)
                        .expect("the table database must exist while compiling a query");
                    crate::bail_parse_error!(
                        "ambiguous column name: {}.{}.{}",
                        database_name,
                        table.identifier,
                        column_name
                    );
                }
                crate::bail_parse_error!(
                    "ambiguous column name: {}.{}",
                    table.identifier,
                    column_name
                );
            }
            let resolved_column =
                resolve_star_column(tables, table_index, column_index, column_name)?;
            used_columns.extend(resolved_column.source_columns);
            out_columns.push(star_result_column(
                table,
                column_index,
                long_names,
                resolved_column.expr,
            ));
        }
    }
    for (table_id, column_index) in used_columns {
        table_references.mark_column_used(table_id, column_index);
    }
    Ok(())
}

/// Add the columns selected by `<table>.*` and record each column read.
fn expand_table_star(
    table_references: &mut TableReferences,
    out_columns: &mut Vec<ResultColumn>,
    table_name: &str,
    long_names: bool,
) -> crate::Result<()> {
    let normalized_name = crate::util::normalize_ident(table_name);
    let tables = table_references.joined_tables();

    let mut direct_matches = tables.iter().enumerate().filter(|(_, table)| {
        table.table.parenthesized_join_columns().is_none()
            && alias_or_stored_name(table) == normalized_name
    });
    let first_direct_match = direct_matches.next();
    if let (Some((_, first_table)), Some(_)) = (first_direct_match, direct_matches.next()) {
        let column_name = first_table
            .columns()
            .iter()
            .find(|column| !column.hidden())
            .and_then(|column| column.name.as_deref())
            .unwrap_or("?");
        crate::bail_parse_error!("ambiguous column name: {}.{}", table_name, column_name);
    }

    // SQLite binds each column after it expands `<table>.*`. A table outside
    // the group conflicts with one inside only if both contain that column.
    if let Some(column_name) = first_direct_match.and_then(|(table_index, table)| {
        table
            .columns_for_star()
            .filter_map(|(_, column)| column.name.as_deref())
            .find(|column_name| {
                parenthesized_star_source_match(tables, table_index, column_name)
                    == StarSourceMatch::Ambiguous
            })
    }) {
        crate::bail_parse_error!("ambiguous column name: {}.{}", table_name, column_name);
    }

    let mut matching_columns = Vec::new();
    for (table_index, table) in tables.iter().enumerate() {
        if let Some(join_columns) = table.table.parenthesized_join_columns() {
            // SQLite lets `<table>.*` refer to a table inside a parenthesized
            // join. The alias of the whole group cannot qualify `*` here.
            matching_columns.extend(
                join_columns
                    .iter()
                    .enumerate()
                    .filter(|(_, saved_column)| {
                        !saved_column.source.is_rowid()
                            && saved_column.source.matches_table(None, &normalized_name)
                    })
                    .map(|(column_index, _)| (table_index, column_index)),
            );
        } else if alias_or_stored_name(table) == normalized_name {
            matching_columns.extend(
                table
                    .columns_for_star()
                    .map(|(column_index, _)| (table_index, column_index)),
            );
        }
    }
    if matching_columns.is_empty() {
        crate::bail_parse_error!("no such table: {}", table_name);
    }

    let mut used_columns = Vec::new();
    for (table_index, mut column_index) in matching_columns {
        let table = &tables[table_index];
        // SQLite cannot add a nameless column to a qualified star result.
        let Some(column_name) = table.columns()[column_index].name.as_deref() else {
            continue;
        };
        if tables.len() == 1 && table.table.parenthesized_join_columns().is_some() {
            // SQLite emits a bare generated name in this case. Rebinding that
            // name can find several sources, or none after a numeric suffix.
            column_index = rebind_parenthesized_star_column(table, column_name)?;
        }
        let mut resolved_column =
            resolve_star_column(tables, table_index, column_index, column_name)?;
        if let Some((direct_index, _)) = first_direct_match {
            if let StarSourceMatch::Merged { first_table_index } =
                parenthesized_star_source_match(tables, direct_index, column_name)
            {
                // SQLite resolves a later direct copy through USING.
                if table_index == direct_index && table_index != first_table_index {
                    resolved_column = resolve_unqualified_column(tables, column_name)?
                        .expect("the merged source must have the USING column");
                }
            }
        }
        used_columns.extend(resolved_column.source_columns);
        out_columns.push(star_result_column(
            table,
            column_index,
            long_names,
            resolved_column.expr,
        ));
    }
    for (table_id, column_index) in used_columns {
        table_references.mark_column_used(table_id, column_index);
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StarSourceMatch {
    NoMatch,
    Merged { first_table_index: usize },
    Ambiguous,
}

/// Check whether a direct table and a saved source have the same column.
/// A later USING clause allows both names; otherwise SQLite reports ambiguity.
fn parenthesized_star_source_match(
    tables: &[JoinedTable],
    direct_table_index: usize,
    column_name: &str,
) -> StarSourceMatch {
    let direct_table = &tables[direct_table_index];
    let database_id = matches!(&direct_table.table, Table::BTree(_) | Table::Virtual(_))
        .then_some(direct_table.namespace.database_id);
    let mut first_table_index = None;
    for (group_index, table) in tables.iter().enumerate() {
        let Some(columns) = table.table.parenthesized_join_columns() else {
            continue;
        };
        let same_source_column = columns.iter().any(|column| {
            !column.source.is_rowid()
                && column
                    .source
                    .matches_table(database_id, &direct_table.identifier)
                && column.source.matches_column_name(column_name)
        });
        if !same_source_column {
            continue;
        }

        // A later USING(id) lets `same.*` name both copies of `same.id`.
        let later_join = &tables[direct_table_index.max(group_index)];
        if !later_join
            .join_info
            .as_ref()
            .is_some_and(|join| join.merges_column(column_name))
        {
            return StarSourceMatch::Ambiguous;
        }
        first_table_index.get_or_insert(direct_table_index.min(group_index));
    }
    first_table_index.map_or(StarSourceMatch::NoMatch, |first_table_index| {
        StarSourceMatch::Merged { first_table_index }
    })
}

fn rebind_parenthesized_star_column(table: &JoinedTable, column_name: &str) -> Result<usize> {
    let Some(column_index) = find_unqualified_column(&table.table, column_name)? else {
        crate::bail_parse_error!("no such column: {}", column_name);
    };
    Ok(column_index)
}

/// Bind one column from `*` or `table.*`.
fn resolve_star_column(
    tables: &[JoinedTable],
    table_index: usize,
    column_index: usize,
    column_name: &str,
) -> Result<ResolvedColumn> {
    let later_joins = tables[table_index + 1..]
        .iter()
        .filter_map(|table| table.join_info.as_ref());
    if star_column_uses_merged_value(later_joins, column_name) {
        // SQLite emits an unqualified name here, so normal USING binding merges its value.
        return Ok(resolve_unqualified_column(tables, column_name)?
            .expect("star expansion found this column"));
    }
    let table = &tables[table_index];
    Ok(merge_columns([(
        table.internal_id,
        &table.table,
        column_index,
    )]))
}

/// Return true when SQLite resolves a qualified star column as an unqualified name.
///
/// A later USING clause and a later RIGHT or FULL JOIN are both required.
/// They can belong to different joins.
pub fn star_column_uses_merged_value<'a>(
    later_joins: impl Iterator<Item = &'a JoinInfo>,
    column_name: &str,
) -> bool {
    let mut has_later_using = false;
    let mut has_later_right_or_full_join = false;
    for join_info in later_joins {
        has_later_using |= join_info.merges_column(column_name);
        has_later_right_or_full_join |= join_info.keeps_right_rows();
    }
    has_later_using && has_later_right_or_full_join
}

fn star_result_column(
    table: &JoinedTable,
    column_index: usize,
    long_names: bool,
    expr: Expr,
) -> ResultColumn {
    let column = &table.columns()[column_index];
    // SQLite gives star outputs explicit names. This bypasses the normal
    // short-name and full-name rules for expression results.
    let alias = column.name.as_ref().map(|column_name| {
        let alias = if long_names {
            format!("{}.{}", table.identifier, column_name)
        } else {
            column_name.clone()
        };
        ast::As::As(ast::Name::exact(alias))
    });
    ResultColumn::Expr(Box::new(expr), alias)
}

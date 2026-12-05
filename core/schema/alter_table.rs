use crate::ast;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::util::normalize_ident;

/// Rewrite column name references; used in e.g. ALTER TABLE RENAME COLUMN
/// to rewrite references to the old column name to the new column name.
/// Replaces `Id(old)` and `Name(old)` with `Id(new)`, and updates the
/// column name in `Qualified(tbl, old)` and `DoublyQualified(schema, tbl, old)`
/// references.
pub fn rename_identifiers(expr: &mut ast::Expr, from: &str, to: &str) {
    // The closure is infallible, so walk_expr_mut cannot fail.
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Id(ref name) | ast::Expr::Name(ref name)
                    if name.as_str().eq_ignore_ascii_case(from) =>
                {
                    *e = ast::Expr::Id(ast::Name::exact(to.to_owned()));
                }
                ast::Expr::Qualified(ref tbl, ref col_name)
                    if col_name.as_str().eq_ignore_ascii_case(from) =>
                {
                    let tbl = tbl.clone();
                    *e = ast::Expr::Qualified(tbl, ast::Name::exact(to.to_owned()));
                }
                // SQLite binds `schema.tbl.col` in a CHECK, a generated column
                // or an index WHERE to the own table whatever the schema name
                // is, so the schema name does not decide here.
                ast::Expr::DoublyQualified(_, _, ref mut col_name)
                    if col_name.as_str().eq_ignore_ascii_case(from) =>
                {
                    *col_name = ast::Name::exact(to.to_owned());
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

/// Rewrite table-qualified column references in a CHECK constraint expression,
/// replacing the table name from `from` to `to`. For example, `t1.a > 0` becomes
/// `t2.a > 0` when renaming t1 to t2. This matches SQLite 3.49.1+ behavior which
/// rewrites qualified refs during ALTER TABLE RENAME instead of rejecting them.
pub fn rewrite_check_expr_table_refs(expr: &mut ast::Expr, from: &str, to: &str) {
    rewrite_expr_table_refs(expr, TableRenameScope::new(from, to));
}

/// Rewrite table name references inside a trigger's body commands for ALTER TABLE RENAME.
/// Updates tbl_name fields in INSERT/UPDATE/DELETE commands and table references
/// in FROM clauses and qualified expressions throughout the trigger body.
pub fn rewrite_trigger_cmd_table_refs(cmd: &mut ast::TriggerCmd, old_tbl: &str, new_tbl: &str) {
    match cmd {
        ast::TriggerCmd::Update {
            tbl_name,
            sets,
            from,
            where_clause,
            ..
        } => {
            if tbl_name.as_str().eq_ignore_ascii_case(old_tbl) {
                *tbl_name = ast::Name::exact(new_tbl.to_owned());
            }
            let scope = TableRenameScope::new(old_tbl, new_tbl);
            let expr_scope = from
                .as_ref()
                .map_or(scope, |from| scope.inside_from_clause(from));
            for set in sets {
                rewrite_expr_table_refs(&mut set.expr, expr_scope);
            }
            if let Some(ref mut from) = from {
                rewrite_from_clause_table_refs(from, scope);
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_expr_table_refs(wc, expr_scope);
            }
        }
        ast::TriggerCmd::Insert {
            tbl_name,
            select,
            upsert,
            ..
        } => {
            if tbl_name.as_str().eq_ignore_ascii_case(old_tbl) {
                *tbl_name = ast::Name::exact(new_tbl.to_owned());
            }
            rewrite_select_table_refs(select, old_tbl, new_tbl);
            if let Some(ref mut upsert) = upsert {
                rewrite_upsert_table_refs(upsert, old_tbl, new_tbl);
            }
        }
        ast::TriggerCmd::Delete {
            tbl_name,
            where_clause,
        } => {
            if tbl_name.as_str().eq_ignore_ascii_case(old_tbl) {
                *tbl_name = ast::Name::exact(new_tbl.to_owned());
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_check_expr_table_refs(wc, old_tbl, new_tbl);
            }
        }
        ast::TriggerCmd::Select(select) => {
            rewrite_select_table_refs(select, old_tbl, new_tbl);
        }
    }
}

/// Collect the names by which each result column of a single SELECT arm can be
/// referenced from ORDER BY. Mirrors the set of identifiers SQLite would
/// consider when resolving a bare ORDER BY identifier against that arm's
/// output column list.
pub(crate) fn output_column_aliases(one_select: &ast::OneSelect) -> Vec<String> {
    let ast::OneSelect::Select { columns, .. } = one_select else {
        return Vec::new();
    };
    columns
        .iter()
        .filter_map(|col| match col {
            ast::ResultColumn::Expr(_, Some(alias)) => Some(normalize_ident(alias.name().as_str())),
            ast::ResultColumn::Expr(expr, None) => match expr.as_ref() {
                ast::Expr::Id(name) | ast::Expr::Name(name) => Some(normalize_ident(name.as_str())),
                ast::Expr::Qualified(_, col) | ast::Expr::DoublyQualified(_, _, col) => {
                    Some(normalize_ident(col.as_str()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Returns true when `expr` is a bare identifier that names the renamed column
/// and resolves to one of the SELECT's output column aliases (in the body or
/// any compound arm). Per SQLite's ORDER BY resolution rules, such a reference
/// is to the alias label, not to a FROM-clause column, so a column rename
/// must leave it alone.
///
/// Cheap in the common case: short-circuits before scanning aliases when the
/// expr is not a bare identifier or does not match `old_col`.
pub(crate) fn is_order_by_alias_ref(
    body: &ast::SelectBody,
    expr: &ast::Expr,
    old_col: &str,
) -> bool {
    let name = match expr {
        ast::Expr::Id(n) | ast::Expr::Name(n) => n.as_str(),
        _ => return false,
    };
    if !name.eq_ignore_ascii_case(old_col) {
        return false;
    }
    one_select_has_explicit_alias(&body.select, name)
        || body
            .compounds
            .iter()
            .any(|c| one_select_has_explicit_alias(&c.select, name))
}

// Only user-provided aliases (`AS x` or elided form) block ORDER BY rewriting.
// `As::ImplicitColumnName` is synthesized by the parser from the original
// expression text to label unaliased columns and is decoupled from the
// underlying expression — it must not be treated as an alias for rename
// purposes, since SQLite rewrites such ORDER BY refs along with the column.
fn one_select_has_explicit_alias(one_select: &ast::OneSelect, name: &str) -> bool {
    let ast::OneSelect::Select { columns, .. } = one_select else {
        return false;
    };
    columns.iter().any(|col| match col {
        ast::ResultColumn::Expr(_, Some(alias)) if alias.is_explicit() => {
            alias.name().as_str().eq_ignore_ascii_case(name)
        }
        _ => false,
    })
}

pub fn rewrite_select_table_refs(select: &mut ast::Select, old_tbl: &str, new_tbl: &str) {
    rewrite_select_in_scope(select, TableRenameScope::new(old_tbl, new_tbl));
}

/// Writes the qualifier `qualifier` in front of each reference to table
/// `tbl` in `select` that has no qualifier. A reference to a CTE named `tbl`
/// is left as written.
pub fn qualify_select_table_refs(select: &mut ast::Select, tbl: &str, qualifier: &str) {
    rewrite_select_in_scope(
        select,
        TableRenameScope {
            new_qualifier: Some(qualifier),
            ..TableRenameScope::new(tbl, tbl)
        },
    );
}

#[derive(Clone, Copy)]
struct TableRenameScope<'a> {
    old_tbl: &'a str,
    new_tbl: &'a str,
    table_is_visible: bool,
    qualifier_is_table: bool,
    /// When set, a reference to the table keeps its name and gets this
    /// qualifier, and column qualifiers and table functions are left alone.
    new_qualifier: Option<&'a str>,
}

impl<'a> TableRenameScope<'a> {
    fn new(old_tbl: &'a str, new_tbl: &'a str) -> Self {
        Self {
            old_tbl,
            new_tbl,
            table_is_visible: true,
            qualifier_is_table: true,
            new_qualifier: None,
        }
    }

    fn inside_with_clause(self, with: &ast::With) -> Self {
        if with.ctes.iter().any(|cte| self.is_old_name(&cte.tbl_name)) {
            Self {
                table_is_visible: false,
                qualifier_is_table: false,
                ..self
            }
        } else {
            self
        }
    }

    fn inside_one_select(self, one: &ast::OneSelect) -> Self {
        match one {
            ast::OneSelect::Select {
                from: Some(from), ..
            } => self.inside_from_clause(from),
            _ => self,
        }
    }

    fn inside_from_clause(self, from: &ast::FromClause) -> Self {
        match self.qualifier_target_in_from_clause(from) {
            Some(qualifier_is_table) => Self {
                qualifier_is_table,
                ..self
            },
            None => self,
        }
    }

    fn qualifier_target_in_from_clause(&self, from: &ast::FromClause) -> Option<bool> {
        std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|join| join.table.as_ref()))
            .find_map(|table| self.qualifier_target(table))
    }

    fn qualifier_target(&self, table: &ast::SelectTable) -> Option<bool> {
        match table {
            ast::SelectTable::Table(_, Some(alias), _)
            | ast::SelectTable::TableCall(_, _, Some(alias))
            | ast::SelectTable::Select {
                alias: Some(alias), ..
            }
            | ast::SelectTable::Sub(_, Some(alias)) => {
                self.is_old_name(alias.name()).then_some(false)
            }
            ast::SelectTable::Table(name, None, _) | ast::SelectTable::TableCall(name, _, None) => {
                self.is_old_name(&name.name)
                    .then(|| self.renames_table(name))
            }
            ast::SelectTable::Select { alias: None, .. } => None,
            ast::SelectTable::Sub(from, None) => self.qualifier_target_in_from_clause(from),
        }
    }

    fn renames_table(&self, name: &ast::QualifiedName) -> bool {
        let names_table = match &name.namespace {
            // A reference that has a qualifier keeps it.
            Some(_) => self.new_qualifier.is_none(),
            None => self.table_is_visible,
        };
        names_table && self.is_old_name(&name.name)
    }

    fn renames_qualifier(&self, name: &ast::Name) -> bool {
        self.new_qualifier.is_none() && self.qualifier_is_table && self.is_old_name(name)
    }

    /// Renames `tbl` in the column reference `[schema.]tbl.col` when it names
    /// the renamed table, as SQLite does. Any schema name is taken: SQLite
    /// binds a CHECK or an index WHERE to its own table whatever the schema
    /// name is.
    fn rename_column_table(&self, tbl: &mut ast::Name) {
        if self.renames_qualifier(tbl) {
            *tbl = self.new_name();
        }
    }

    fn renames_table_function(&self, name: &ast::QualifiedName) -> bool {
        self.new_qualifier.is_none() && self.renames_table(name)
    }

    fn rewrite_table(&self, name: &mut ast::QualifiedName) {
        match self.new_qualifier {
            Some(qualifier) => name.namespace = Some(ast::Name::exact(qualifier.to_owned())),
            None => name.name = self.new_name(),
        }
    }

    fn is_old_name(&self, name: &ast::Name) -> bool {
        name.as_str().eq_ignore_ascii_case(self.old_tbl)
    }

    fn new_name(&self) -> ast::Name {
        ast::Name::exact(self.new_tbl.to_owned())
    }
}

fn rewrite_select_in_scope(select: &mut ast::Select, scope: TableRenameScope) {
    let scope = select
        .with
        .as_ref()
        .map_or(scope, |with| scope.inside_with_clause(with));
    if let Some(with_clause) = &mut select.with {
        for cte in &mut with_clause.ctes {
            rewrite_select_in_scope(&mut cte.select, scope);
        }
    }
    let order_by_scope = if select.body.compounds.is_empty() {
        scope.inside_one_select(&select.body.select)
    } else {
        scope
    };
    rewrite_one_select_table_refs(&mut select.body.select, scope);
    for compound in &mut select.body.compounds {
        rewrite_one_select_table_refs(&mut compound.select, scope);
    }
    for col in &mut select.order_by {
        rewrite_expr_table_refs(&mut col.expr, order_by_scope);
    }
    if let Some(ref mut limit) = select.limit {
        rewrite_expr_table_refs(&mut limit.expr, scope);
        if let Some(ref mut offset) = limit.offset {
            rewrite_expr_table_refs(offset, scope);
        }
    }
}

fn rewrite_one_select_table_refs(one: &mut ast::OneSelect, scope: TableRenameScope) {
    let inner_scope = scope.inside_one_select(one);
    match one {
        ast::OneSelect::Select {
            from,
            where_clause,
            columns,
            group_by,
            window_clause,
            distinctness,
        } => {
            if let Some(ref mut from) = from {
                rewrite_from_clause_table_refs(from, scope);
            }
            for window_def in window_clause {
                for expr in &mut window_def.window.partition_by {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
                for col in &mut window_def.window.order_by {
                    rewrite_expr_table_refs(&mut col.expr, inner_scope);
                }
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_expr_table_refs(wc, inner_scope);
            }
            for col in columns {
                match col {
                    ast::ResultColumn::Expr(ref mut expr, _) => {
                        rewrite_expr_table_refs(expr, inner_scope);
                    }
                    ast::ResultColumn::TableStar(ref mut name) => {
                        if inner_scope.renames_qualifier(name) {
                            *name = inner_scope.new_name();
                        }
                    }
                    ast::ResultColumn::Star => {}
                }
            }
            for expr in distinctness
                .iter_mut()
                .flat_map(|distinctness| distinctness.exprs_mut())
            {
                rewrite_expr_table_refs(expr, inner_scope);
            }
            if let Some(ref mut gb) = group_by {
                for expr in &mut gb.exprs {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
                if let Some(ref mut having) = gb.having {
                    rewrite_expr_table_refs(having, inner_scope);
                }
            }
        }
        ast::OneSelect::Values(rows) => {
            for row in rows {
                for expr in row {
                    rewrite_expr_table_refs(expr, inner_scope);
                }
            }
        }
    }
}

fn rewrite_from_clause_table_refs(from: &mut ast::FromClause, scope: TableRenameScope) {
    let from_scope = scope.inside_from_clause(from);
    rewrite_select_table_entry_table_refs(&mut from.select, scope, from_scope);
    for join in &mut from.joins {
        rewrite_select_table_entry_table_refs(&mut join.table, scope, from_scope);
        if let Some(ast::JoinConstraint::On(ref mut expr)) = join.constraint {
            rewrite_expr_table_refs(expr, from_scope);
        }
    }
}

fn rewrite_select_table_entry_table_refs(
    st: &mut ast::SelectTable,
    scope: TableRenameScope,
    from_scope: TableRenameScope,
) {
    match st {
        ast::SelectTable::Table(ref mut name, _, _) => {
            if scope.renames_table(name) {
                scope.rewrite_table(name);
            }
        }
        ast::SelectTable::TableCall(ref mut name, ref mut args, _) => {
            if scope.renames_table_function(name) {
                name.name = scope.new_name();
            }
            for arg in args {
                rewrite_expr_table_refs(arg, from_scope);
            }
        }
        ast::SelectTable::Select {
            ref mut select,
            lateral,
            ..
        } => {
            rewrite_select_in_scope(select, if *lateral { from_scope } else { scope });
        }
        ast::SelectTable::Sub(ref mut from, _) => {
            rewrite_from_clause_table_refs(from, scope);
        }
    }
}

fn rewrite_expr_table_refs(expr: &mut ast::Expr, scope: TableRenameScope) {
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Qualified(tbl, _) | ast::Expr::DoublyQualified(_, tbl, _) => {
                    scope.rename_column_table(tbl)
                }
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    rewrite_select_in_scope(select, scope);
                }
                ast::Expr::InSelect { rhs, .. } => {
                    rewrite_select_in_scope(rhs, scope);
                }
                ast::Expr::InTable { rhs, .. } => {
                    if scope.renames_table(rhs) {
                        scope.rewrite_table(rhs);
                    }
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

fn rewrite_upsert_table_refs(upsert: &mut ast::Upsert, old_tbl: &str, new_tbl: &str) {
    if let Some(ref mut index) = upsert.index {
        if let Some(ref mut wc) = index.where_clause {
            rewrite_check_expr_table_refs(wc, old_tbl, new_tbl);
        }
    }
    if let ast::UpsertDo::Set {
        ref mut sets,
        ref mut where_clause,
    } = upsert.do_clause
    {
        for set in sets {
            rewrite_check_expr_table_refs(&mut set.expr, old_tbl, new_tbl);
        }
        if let Some(ref mut wc) = where_clause {
            rewrite_check_expr_table_refs(wc, old_tbl, new_tbl);
        }
    }
    if let Some(ref mut next) = upsert.next {
        rewrite_upsert_table_refs(next, old_tbl, new_tbl);
    }
}

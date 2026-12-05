//! The new text of a `sqlite_schema` row after `ALTER TABLE ... RENAME`, as
//! SQLite's renameColumnFunc and renameTableFunc (alter.c) make it. The row
//! is parsed with name positions and bound against the schema before the
//! rename. The names that the binder resolves to the renamed table or
//! column, and the DDL names that name it, get the new name in the original
//! text. Comments and formatting stay.

use super::emitter::{DoubleQuotedDml, NameUses, Resolver, UnusedCtes};
use super::expr::{bind_stored_self_reference, BindScope, SelfReference};
use super::plan::QueryDestination;
use super::select::bind_select_plan;
use crate::ast::{self, Cmd, Stmt};
use crate::namespace::{demangle_name, NamespaceRef, Qualifiers};
use crate::schema::Schema;
use crate::security::roles::RoleId;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::translate::expr::WalkControl;
use crate::util::{normalize_ident, visit_select, AstVisitor};
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts, QueryMode};
use crate::{Connection, LimboError, Result, SymbolTable};

/// What a rename changes: the table `table` of database `database_id`, or
/// its column `column` when that is set.
pub(crate) struct RenameTarget<'a> {
    pub database_id: usize,
    /// The normalized stored name of the table, with its namespace.
    pub table: &'a str,
    /// The normalized old name of the renamed column.
    pub column: Option<&'a str>,
    /// The new name. For a table it is the stored name, with its namespace.
    pub new_name: &'a str,
    /// Write the new name in double quotes even where the old one was bare.
    pub quote: bool,
}

/// Binds the SELECT `sql` for SQLite's renameTestSchema, as [bind_only] does.
pub(crate) fn bind_select(conn: &Arc<Connection>, sql: &str) -> Result<()> {
    let Some(Cmd::Stmt(Stmt::Select(select))) = conn.dialect().parse_internal(sql)?.0 else {
        unreachable!("the caller gives a SELECT");
    };
    let main_schema = conn.schema.read().clone();
    let syms = conn.syms.read();
    let qualifiers = conn.qualifiers(&main_schema);
    let resolver = schema_resolver(conn, &main_schema, &syms, &qualifiers);
    // SQLite's renameTestSchema parses the view as a rename does
    // (PARSE_MODE_RENAME), so the binder skips the checks that a rename skips.
    // The names that it finds are not used. It skips the CTEs that no query
    // reads, because only renameColumnFunc and renameTableFunc bind them
    // (renameWalkWith).
    *resolver.name_uses.borrow_mut() = Some(NameUses {
        namespace: NamespaceRef::root_of(crate::MAIN_DB_ID),
        table: String::new(),
        column: None,
        positions: Vec::new(),
        unused_ctes: UnusedCtes::Skip,
    });
    bind_only(select, &resolver, conn)
}

/// The text of the row `name` of type `row_type` in database `row_db`, with
/// each name of `target` renamed, or `None` when the text does not change.
pub(crate) fn renamed_sql(
    conn: &Arc<Connection>,
    row_db: usize,
    row_type: &str,
    name: &str,
    sql: &str,
    target: &RenameTarget,
) -> Result<Option<String>> {
    let dialect = conn.dialect();
    let supports_namespaces = dialect.supports_namespaces();
    // A table row is in the format of the dialect.
    let sqlite_sql = if row_type == "table" {
        dialect.table_sql_as_sqlite(sql)?
    } else {
        sql.to_string()
    };
    // As in SQLite's renameParseSql, a row that is not a CREATE statement is
    // corrupt.
    let malformed = || LimboError::Corrupt(format!("malformed database schema ({name})"));
    let Some(Cmd::Stmt(stmt)) = dialect.parse_internal_for_rename(&sqlite_sql)? else {
        return Err(malformed());
    };
    // The schema load skips a view row whose statement is not a view, so the
    // kind of the statement can differ from the type of the row. SQLite
    // refuses such a file at open, so it is corrupt. A materialized view has
    // a view row.
    let kind_matches = match &stmt {
        Stmt::CreateTable {
            body: ast::CreateTableBody::ColumnsAndConstraints { .. },
            ..
        }
        | Stmt::CreateVirtualTable(_) => row_type == "table",
        Stmt::CreateIndex {
            unique: _unique,
            if_not_exists: _if_not_exists,
            idx_name: _idx_name,
            tbl_name: _tbl_name,
            using: _using,
            columns: _columns,
            with_clause: _with_clause,
            where_clause: _where_clause,
        } => row_type == "index",
        Stmt::CreateView { .. } | Stmt::CreateMaterializedView { .. } => row_type == "view",
        Stmt::CreateTrigger {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            trigger_name: _trigger_name,
            time: _time,
            event: _event,
            tbl_name: _tbl_name,
            for_each_row: _for_each_row,
            when_clause: _when_clause,
            commands: _commands,
        } => row_type == "trigger",
        _ => false,
    };
    if !kind_matches {
        return Err(malformed());
    }
    let demangle = |database_id, name| {
        let (id, name) = demangle_name(supports_namespaces, name);
        (NamespaceRef { database_id, id }, name)
    };
    let (row_namespace, bare_name) = demangle(row_db, name);
    let (namespace, table_name) = demangle(target.database_id, target.table);
    // A DDL statement names a table of its own database.
    let names_target = |name: &ast::Name| {
        let (id, name) = demangle_name(supports_namespaces, name.as_str());
        let same_namespace = row_db == namespace.database_id && id == namespace.id;
        same_namespace && normalize_ident(name) == table_name
    };
    let main_schema = conn.schema.read().clone();
    let syms = conn.syms.read();
    let qualifiers = conn.qualifiers(&main_schema);
    let resolver = schema_resolver(conn, &main_schema, &syms, &qualifiers);
    let get_table = |s: &Schema| s.get_table(namespace.id, table_name);
    let table = conn.with_schema(namespace.database_id, get_table);
    let table = table.expect("the renamed table is in the schema");
    let column = target
        .column
        .map(|c| table.get_column_by_name(c).expect("a column").0);
    *resolver.name_uses.borrow_mut() = Some(NameUses {
        namespace,
        table: table_name.to_string(),
        column,
        positions: Vec::new(),
        unused_ctes: UnusedCtes::Bind,
    });
    // Names that a DDL clause gives by name, as SQLite finds them.
    let mut positions = Vec::new();
    // The names that keep their old name as the name of a result column.
    let mut keep_names = Vec::new();
    let mut index_method = None;
    let column_name = |name: &ast::Name| target.column == Some(&*normalize_ident(name.as_str()));
    // A view names a table without its namespace.
    let new_name = match &stmt {
        Stmt::CreateView {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            view_name: _view_name,
            columns: _columns,
            select: _select,
        } => demangle_name(supports_namespaces, target.new_name).1,
        _ => target.new_name,
    };
    let bound = match stmt {
        Stmt::CreateTable {
            tbl_name,
            body:
                ast::CreateTableBody::ColumnsAndConstraints {
                    mut columns,
                    mut constraints,
                    ..
                },
            ..
        } => {
            let row_table = conn.with_schema(row_db, |s| s.get_table(row_namespace.id, bare_name));
            // The schema is loaded from these rows, but a row whose name is
            // not the name in its CREATE TABLE gives a table of another name.
            let row_table = row_table.ok_or_else(malformed)?;
            let is_target = names_target(&tbl_name.name);
            if is_target && target.column.is_none() {
                positions.push(tbl_name.name.pos());
            }
            let mut exprs = Vec::new();
            let mut foreign_keys = Vec::new();
            for column in &mut columns {
                if is_target && column_name(&column.col_name) {
                    positions.push(column.col_name.pos());
                }
                for constraint in &mut column.constraints {
                    match &mut constraint.constraint {
                        ast::ColumnConstraint::Check { expr, .. } => {
                            exprs.push((expr.as_mut(), SelfReference::Check))
                        }
                        ast::ColumnConstraint::Generated { expr, .. } => {
                            exprs.push((expr.as_mut(), SelfReference::GeneratedColumn))
                        }
                        ast::ColumnConstraint::ForeignKey { clause, .. } => {
                            foreign_keys.push(&*clause)
                        }
                        // A DEFAULT is a constant, so it names no column.
                        ast::ColumnConstraint::PrimaryKey { .. }
                        | ast::ColumnConstraint::NotNull { .. }
                        | ast::ColumnConstraint::Unique(_)
                        | ast::ColumnConstraint::Default(_)
                        | ast::ColumnConstraint::Collate { .. }
                        | ast::ColumnConstraint::Identity(_) => {}
                    }
                }
            }
            for constraint in &mut constraints {
                match &mut constraint.constraint {
                    ast::TableConstraint::Check { expr, .. } => {
                        exprs.push((expr.as_mut(), SelfReference::Check))
                    }
                    ast::TableConstraint::PrimaryKey { columns, .. }
                    | ast::TableConstraint::Unique { columns, .. } => exprs.extend(
                        columns
                            .iter_mut()
                            .map(|c| (c.expr.as_mut(), SelfReference::IndexExpression)),
                    ),
                    ast::TableConstraint::ForeignKey {
                        columns, clause, ..
                    } => {
                        let children = columns.iter().map(|c| &c.col_name);
                        positions.extend(
                            children
                                .filter(|name| is_target && column_name(name))
                                .map(ast::Name::pos),
                        );
                        foreign_keys.push(&*clause);
                    }
                }
            }
            for clause in foreign_keys
                .into_iter()
                .filter(|c| names_target(&c.tbl_name))
            {
                if target.column.is_none() {
                    positions.push(clause.tbl_name.pos());
                }
                let parents = clause.columns.iter().map(|c| &c.col_name);
                positions.extend(parents.filter(|name| column_name(name)).map(ast::Name::pos));
            }
            // As in SQLite's sqlite3EndTable, the CHECK constraints are bound
            // before the generated columns.
            exprs.sort_by_key(|(_, kind)| matches!(kind, SelfReference::GeneratedColumn));
            exprs.into_iter().try_for_each(|(expr, kind)| {
                bind_stored_self_reference(expr, &row_table, row_namespace, kind, &resolver)
            })
        }
        Stmt::CreateIndex {
            tbl_name,
            mut columns,
            mut where_clause,
            using,
            ..
        } => {
            if !names_target(&tbl_name) {
                return Ok(None);
            }
            if target.column.is_none() {
                positions.push(tbl_name.pos());
            }
            // As in SQLite's sqlite3CreateIndex, the WHERE clause is bound
            // before the indexed terms.
            let where_clause = where_clause
                .as_deref_mut()
                .map(|expr| (expr, SelfReference::PartialIndexWhere));
            let keys = columns
                .iter_mut()
                .map(|c| (c.expr.as_mut(), SelfReference::IndexExpression));
            let bound = where_clause
                .into_iter()
                .chain(keys)
                .try_for_each(|(expr, kind)| {
                    bind_stored_self_reference(expr, &table, namespace, kind, &resolver)
                });
            index_method = using;
            bound
        }
        Stmt::CreateVirtualTable(vtab) => {
            if target.column.is_none() && names_target(&vtab.tbl_name.name) {
                positions.push(vtab.tbl_name.name.pos());
            }
            Ok(())
        }
        Stmt::CreateView { select, .. } => {
            // FIXME(pg-catalog): this rule keeps the name of a result column
            // that names the renamed column, but it cannot keep the names
            // that `*` gives. PostgreSQL expands `*` when it creates the
            // view: after RENAME COLUMN b TO c, the stored view is
            // `SELECT a, c AS b FROM t`, and ADD COLUMN does not change it.
            // Thus a view that reads `b` through a star view continues to
            // work there. Turso keeps `*`, so the star view gives the new
            // name, and the rename fails when another view reads the old
            // name through the star view. To bind the view at CREATE VIEW
            // and store the expanded result columns would replace this rule.
            if target.column.is_some() && dialect.rename_keeps_view_column_names() {
                visit_select(&select, &mut BareResultColumns(&mut keep_names))?;
            }
            let view = bare_name.to_string();
            resolver.with_view_scope(row_namespace, view, || bind_only(select, &resolver, conn))
        }
        // translate_alter_table rewrites the triggers for RENAME COLUMN. RENAME
        // TO does not call this function for a trigger row.
        Stmt::CreateTrigger { .. } => return Ok(None),
        // A materialized view that reads the table refuses ALTER TABLE, and
        // the row of another one does not name the table.
        Stmt::CreateMaterializedView { .. } => return Ok(None),
        Stmt::CreateTable {
            body: ast::CreateTableBody::AsSelect(_),
            ..
        }
        | Stmt::AlterTable(_)
        | Stmt::Analyze { .. }
        | Stmt::Attach { .. }
        | Stmt::Begin { .. }
        | Stmt::Commit { .. }
        | Stmt::CreateType { .. }
        | Stmt::CreateRole { .. }
        | Stmt::DropRole { .. }
        | Stmt::Grant(_)
        | Stmt::CreateDomain { .. }
        | Stmt::Delete { .. }
        | Stmt::Detach { .. }
        | Stmt::DropIndex { .. }
        | Stmt::DropTable { .. }
        | Stmt::DropTrigger { .. }
        | Stmt::DropView { .. }
        | Stmt::AlterType { .. }
        | Stmt::DropType { .. }
        | Stmt::DropDomain { .. }
        | Stmt::Insert { .. }
        | Stmt::Pragma { .. }
        | Stmt::Reindex { .. }
        | Stmt::Release { .. }
        | Stmt::Rollback { .. }
        | Stmt::Savepoint { .. }
        | Stmt::Select(_)
        | Stmt::Update(_)
        | Stmt::Vacuum { .. }
        | Stmt::Optimize { .. }
        | Stmt::CreateSequence { .. }
        | Stmt::DropSequence { .. }
        | Stmt::AlterSequenceOwnedBy { .. }
        | Stmt::CreateSchema { .. }
        | Stmt::DropSchema { .. }
        | Stmt::CreatePolicy(_)
        | Stmt::DropPolicy { .. } => unreachable!("the kind of the statement is checked above"),
    };
    bound.map_err(|e| LimboError::ParseError(format!("error in {row_type} {bare_name}: {e}")))?;
    let uses = resolver.name_uses.take().expect("set above").positions;
    positions.extend(uses);
    if positions.is_empty() && index_method.is_none() {
        return Ok(None);
    }
    let renamed = splice(&sqlite_sql, positions, new_name, target.quote, &keep_names);
    if let (Some(using), Some(old)) = (index_method, target.column) {
        return rename_in_with_clause(conn, &renamed, &using, old, new_name).map(Some);
    }

    if sqlite_sql == sql {
        return Ok(Some(renamed));
    }
    let stmt = dialect.parse_table_sql_ast(&renamed)?;
    dialect.format_rewritten_table_sql(&stmt).map(Some)
}

/// Binds `select` as SQLite's sqlite3SelectPrep does. The subqueries are not
/// planned, because SQLite makes some checks, such as the width of an IN
/// subquery, only in code generation.
fn bind_only(select: ast::Select, resolver: &Resolver, conn: &Arc<Connection>) -> Result<()> {
    let mut program =
        ProgramBuilder::new(QueryMode::Normal, None, ProgramBuilderOpts::new(1, 32, 2));
    let destination = QueryDestination::ResultRows;
    let plan = bind_select_plan(
        select,
        resolver,
        &mut program,
        &[],
        &BindScope::default(),
        destination,
        conn,
    );
    plan.map(|_| ())
}

/// A resolver that binds the statements of the schema rows of `conn`.
pub(super) fn schema_resolver<'a>(
    conn: &'a Arc<Connection>,
    main_schema: &'a Schema,
    syms: &'a SymbolTable,
    qualifiers: &'a Qualifiers,
) -> Resolver<'a> {
    Resolver::new(
        main_schema,
        conn.database_schemas(),
        &conn.temp.database,
        conn.attached_databases(),
        qualifiers,
        syms,
        conn.experimental_custom_types_enabled(),
        DoubleQuotedDml::Enabled,
        conn.dialect(),
        None,
        RoleId::SUPERUSER,
        StatementOrigin::InternalHelper,
    )
}

/// `sql` with `new_name` in place of the name at each of `positions`, as
/// SQLite's renameEditSql writes it. With `quote`, the new name is in double
/// quotes even where the old one was bare. A name at one of `keep_names` also
/// gets `AS <old name>` after it.
fn splice(
    sql: &str,
    positions: impl IntoIterator<Item = u32>,
    new_name: &str,
    quote: bool,
    keep_names: &[u32],
) -> String {
    let mut positions: Vec<u32> = positions.into_iter().collect();
    positions.sort_unstable();
    positions.dedup();
    let quoted = format!("\"{}\"", new_name.replace('"', "\"\""));
    let mut out = String::with_capacity(sql.len() + positions.len() * quoted.len());
    let mut done = 0;
    for pos in positions {
        let span = name_token_span(sql.as_bytes(), pos as usize - 1);
        out.push_str(&sql[done..span.start]);
        // SQLite writes the name bare only when the statement and the old
        // name were bare (sqlite3IsIdChar). Before a `"` it adds a space, so
        // that the two quotes do not read as one escaped quote.
        if !quote && is_id_char(sql.as_bytes()[span.start]) {
            out.push_str(new_name);
        } else {
            out.push_str(&quoted);
            if sql.as_bytes().get(span.end) == Some(&b'"') {
                out.push(' ');
            }
        }
        if keep_names.contains(&pos) {
            out.push_str(" AS ");
            out.push_str(&sql[span.clone()]);
        }
        done = span.end;
    }
    out.push_str(&sql[done..]);
    out
}

/// Collects the position of each result column that is a column name
/// without an alias: the name is also the name of the result column.
struct BareResultColumns<'a>(&'a mut Vec<u32>);

impl AstVisitor for BareResultColumns<'_> {
    fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
        Ok(WalkControl::Continue)
    }

    fn result_column(&mut self, column: &ast::ResultColumn) {
        let ast::ResultColumn::Expr(expr, alias) = column else {
            return;
        };
        if alias.as_ref().is_none_or(|alias| !alias.is_explicit()) {
            if let ast::Expr::Id(name)
            | ast::Expr::Qualified(_, name)
            | ast::Expr::DoublyQualified(_, _, name) = expr.as_ref()
            {
                self.0.push(name.pos());
            }
        }
    }
}

/// `sql`, an index of the index method `using`, with the column `old` named
/// `new` in its WITH parameters too. SQLite has no index methods. The
/// parameters can name a column in a string, which has no name position.
fn rename_in_with_clause(
    conn: &Arc<Connection>,
    sql: &str,
    using: &ast::Name,
    old: &str,
    new: &str,
) -> Result<String> {
    let Some(Cmd::Stmt(mut stmt)) = conn.dialect().parse_internal(sql)?.0 else {
        unreachable!("the index text was parsed before");
    };
    let Stmt::CreateIndex { with_clause, .. } = &mut stmt else {
        unreachable!("the index text was parsed before");
    };
    let syms = conn.syms.read();
    let method = syms.index_methods.get(using.as_str()).ok_or_else(|| {
        LimboError::InternalError(format!("index method {using} not found during ALTER TABLE"))
    })?;
    method.rename_column_in_with_clause(with_clause, old, new)?;
    Ok(stmt.to_string())
}

/// The byte range of the name token at `start` in `sql`, its quotes
/// included. Core does not link the lexer, and a name token is one of these
/// forms.
pub(super) fn name_token_span(sql: &[u8], start: usize) -> std::ops::Range<usize> {
    let end = match sql[start] {
        // A `]` cannot be escaped in a bracket-quoted name, but a valid
        // statement has no `]]` after one, so one loop reads both forms.
        open @ (b'[' | b'"' | b'`' | b'\'') => {
            let close = if open == b'[' { b']' } else { open };
            let mut end = start + 1;
            loop {
                if sql[end] == close && sql.get(end + 1) == Some(&close) {
                    end += 2;
                } else if sql[end] == close {
                    break end + 1;
                } else {
                    end += 1;
                }
            }
        }
        _ => start + sql[start..].iter().take_while(|&&b| is_id_char(b)).count(),
    };
    start..end
}

/// Whether SQLite's sqlite3IsIdChar holds for `byte`: it can be in a bare
/// name.
fn is_id_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | 0x80..)
}

#[cfg(test)]
#[path = "alter_rename_tests.rs"]
mod tests;

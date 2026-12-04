//! Bytecode that rewrites stored rows for `ALTER TABLE`: the rows of
//! `sqlite_schema`, and the rows of engine tables that name a user table.

use crate::ast;
use crate::dialect::{AddColumn, AlterColumn, CmdContext, DropColumn, RenameColumn, RenameTable};
use crate::function::AlterTableFunc;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::ops::plain_rows::{
    KeptColumns, NewColumn, OldRow, OpenPlainTable, ReportedAs, RewriteRowsWith, Root, Test,
    UpdateCounts, UpdateRows,
};
use crate::ops::{NewConstant, Scope};
use crate::schema::BTreeTable;
use crate::sync::Arc;
use crate::translate::alter::database_uses_mvcc;
use crate::translate::emitter::Resolver;
use crate::translate::schema::sqlite_schema_rows::{open_schema_table, statement_schema_table};
use crate::translate::schema::SQLITE_TABLEID;
use crate::translate::update::translate_update_for_schema_change;
use crate::util::escape_sql_string_literal;
use crate::vdbe::builder::ProgramBuilder;
use crate::{LimboError, Result, TEMP_DB_ID};

/// Renames a table in every row of `sqlite_schema` of its database, in its
/// row of `sqlite_sequence`, in the row of its AUTOINCREMENT backing table,
/// and in the triggers of the temp database.
pub(super) fn emit_rename_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &RenameTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let stored_old_name = table.stored_old_name;
    let stored_new_name = table.stored_new_name;

    // The rewrite function normalizes the old name it is given, and a
    // virtual table is in no namespace that changes its stored name.
    let old_name_argument = if table.is_virtual {
        table.written_old_name
    } else {
        stored_old_name
    };
    // The rewrite function stores this name in the `name` and `tbl_name`
    // columns. SQLite stores the new name with the case the statement gave it.
    let new_name_argument = resolver.mangle_name(
        NamespaceRef {
            database_id: ctx.database_id,
            id: table.namespace,
        },
        table.written_new_name,
    );
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::RenameTable,
        &[old_name_argument.to_string(), new_name_argument.clone()],
        table.written_old_name,
    );
    if table.is_virtual {
        return Ok(());
    }

    // Like the rows of sqlite_schema, the row of sqlite_sequence gets the
    // new name with the case the statement gave it. The row has the old
    // name as CREATE TABLE wrote it, or the normalized name when an older
    // Turso version wrote it.
    let written_old_row_name = resolver
        .with_schema(ctx.database_id, |s| {
            s.written_table_row_name(stored_old_name)
        })
        .unwrap_or_else(|| stored_old_name.to_string());
    emit_rename_sqlite_sequence_entry(
        program,
        resolver,
        ctx.connection,
        ctx.database_id,
        stored_old_name,
        &written_old_row_name,
        &new_name_argument,
    );
    let has_autoincrement_backing_table = resolver.with_schema(ctx.database_id, |s| {
        s.get_sequence(
            NamespaceId::ROOT,
            &crate::schema::autoincrement_sequence_name(stored_old_name),
        )
        .is_some()
    });
    if has_autoincrement_backing_table {
        emit_rename_autoincrement_backing_table_entry(
            program,
            resolver,
            ctx.connection,
            ctx.database_id,
            stored_old_name,
            stored_new_name,
        );
    }

    for trigger in table.temp_triggers {
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: TEMP_DB_ID,
                object_type: "trigger",
                name_for_errors: &trigger.name,
                name: &trigger.name,
                sql: &trigger.sql,
                new_tbl_name: trigger.is_on_the_table.then_some(table.written_new_name),
                statement: table.statement,
            },
        )?;
    }
    Ok(())
}

/// Renames a column in every row of `sqlite_schema` of the table's
/// database, and stores the new text of the triggers and views that name
/// the column.
pub(super) fn emit_rename_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &RenameColumn<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: column.namespace,
    };
    let new_definition = ast::ColumnDefinition {
        col_name: column.new_name.clone(),
        col_type: None,
        constraints: vec![],
    };
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::RenameColumn,
        &[
            resolver.mangle_name(namespace, column.table),
            column.written_old_name.to_string(),
            new_definition.to_string(),
        ],
        column.written_table_name,
    );

    for trigger in column.triggers {
        let stored_name = resolver.mangle_name(trigger.namespace, &trigger.name);
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: trigger.namespace.database_id,
                object_type: "trigger",
                name_for_errors: &trigger.name,
                name: &stored_name,
                sql: &trigger.sql,
                new_tbl_name: None,
                statement: column.statement,
            },
        )?;
    }
    for view in column.views {
        let stored_name = resolver.mangle_name(view.namespace, &view.name);
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: view.namespace.database_id,
                object_type: "view",
                name_for_errors: &stored_name,
                name: &stored_name,
                sql: &view.sql,
                new_tbl_name: None,
                statement: column.statement,
            },
        )?;
    }
    Ok(())
}

/// Replaces the definition of a column in every row of `sqlite_schema` of
/// the table's database.
pub(super) fn emit_alter_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &AlterColumn<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: column.namespace,
    };
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::AlterColumn,
        &[
            ctx.resolver.mangle_name(namespace, column.table),
            column.written_old_name.to_string(),
            column.definition.to_string(),
        ],
        column.written_table_name,
    );
    Ok(())
}

/// Stores the `CREATE TABLE` text of a table with its new column.
pub(super) fn emit_add_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &AddColumn<'_>,
) -> Result<()> {
    emit_update_of_table_sql(
        program,
        ctx,
        column.namespace,
        column.name,
        column.table,
        column.statement,
    )?;
    Ok(())
}

/// Stores the `CREATE TABLE` text of a table without its dropped column.
pub(super) fn emit_drop_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &DropColumn<'_>,
) -> Result<()> {
    emit_update_of_table_sql(
        program,
        ctx,
        column.namespace,
        column.name,
        column.table,
        column.statement,
    )?;
    Ok(())
}

/// Emits a loop over every row of `sqlite_schema` of the database the
/// statement changes. `func` gets the five columns of a row and then
/// `arguments`, and gives the five columns to store in place of the row.
/// `written_table_name` is the table the statement alters, as the statement
/// spells it.
fn emit_rewrite_of_every_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    func: AlterTableFunc,
    arguments: &[String],
    written_table_name: &str,
) {
    let schema_table = statement_schema_table(program, ctx);
    Scope::new(program).run(RewriteRowsWith {
        table: &schema_table,
        func,
        arguments: arguments.to_vec(),
        old_row: old_row_of(ctx.connection, ctx.database_id),
        reported_as: ReportedAs::Text(written_table_name.to_string()),
    });
}

/// Rewrite the sqlite_schema row for the AUTOINCREMENT backing table when
/// the parent table is renamed. The backing table is keyed by name
/// `__turso_internal_seq___turso_internal_autoincrement_<table>`, so its
/// row is not touched by the general `Func::AlterTable::RenameTable` sweep
/// (which only matches rows whose `tbl_name` column equals the renamed
/// user table). Without this rewrite, the persistent sqlite_schema row
/// keeps the old backing-table name and SQL, so the next process to open
/// the DB rebuilds the in-memory schema with the stale backing table —
/// and an INSERT into the renamed table fails with "missing implicit
/// sequence for AUTOINCREMENT table".
///
/// Mirrors the existing `emit_rename_sqlite_sequence_entry` helper for
/// the `sqlite_sequence` row; the in-memory rename of `schema.sequences`
/// and `schema.tables` happens in `op_rename_table`.
fn emit_rename_autoincrement_backing_table_entry(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    database_id: usize,
    old_table_name_norm: &str,
    new_table_name_norm: &str,
) {
    use crate::schema::autoincrement_sequence_name;
    use crate::translate::sequence::{sequence_backing_table_name, sequence_backing_table_sql};

    let old_backing_name =
        sequence_backing_table_name(&autoincrement_sequence_name(old_table_name_norm));
    let new_seq_name = autoincrement_sequence_name(new_table_name_norm);
    let new_backing_name = sequence_backing_table_name(&new_seq_name);
    let new_backing_sql = sequence_backing_table_sql(&new_seq_name);

    let schema_table = open_schema_table(program, resolver, database_id);
    let cx = &mut Scope::new(program);
    let old_name = cx.run(NewConstant(old_backing_name.into()));
    let new_name = cx.run(NewConstant(new_backing_name.into()));
    let new_sql = cx.run(NewConstant(new_backing_sql.into()));
    cx.run(UpdateRows {
        table: &schema_table,
        test: Test::equal(SQLITE_SCHEMA_NAME_COLUMN, old_name),
        // The type and the root page stay. The backing table is internal:
        // its SQL text comes from `sequence_backing_table_sql` and user DDL
        // never alters it, so the text is replaced and not rewritten.
        columns: vec![
            NewColumn::Kept,
            NewColumn::Is(new_name),
            NewColumn::Is(new_name),
            NewColumn::Kept,
            NewColumn::Is(new_sql),
        ],
        kept: KeptColumns::ReadIntoTheNewRow,
        affinities: None,
        old_row: old_row_of(connection, database_id),
        counts: UpdateCounts::Counted,
    });
}

/// The position of the column `name` of `sqlite_schema`.
const SQLITE_SCHEMA_NAME_COLUMN: usize = 1;

/// Stores the new name of a renamed table in its row of `sqlite_sequence`,
/// if the database has that table.
fn emit_rename_sqlite_sequence_entry(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    database_id: usize,
    old_table_name_norm: &str,
    written_old_table_name: &str,
    new_table_name: &str,
) {
    let Some(sqlite_sequence) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, crate::schema::SQLITE_SEQUENCE_TABLE_NAME)
    }) else {
        return;
    };
    let affinities = sqlite_sequence
        .columns()
        .iter()
        .map(|col| col.affinity().aff_mask())
        .collect::<String>();
    let root = Root::Page(sqlite_sequence.root_page);

    let cx = &mut Scope::new(program);
    let sequence_table = cx.run(OpenPlainTable {
        table: sqlite_sequence,
        db: database_id,
        root,
    });
    let old_name = cx.run(NewConstant(old_table_name_norm.into()));
    let new_name = cx.run(NewConstant(new_table_name.into()));
    // A row with the old name as CREATE TABLE wrote it is the row of the
    // table too.
    let written_old_name = (written_old_table_name != old_table_name_norm)
        .then(|| cx.run(NewConstant(written_old_table_name.into())));
    cx.run(UpdateRows {
        table: &sequence_table,
        test: Test::equal(SQLITE_SEQUENCE_NAME_COLUMN, old_name)
            .null_fails()
            .or_spelling(written_old_name),
        // The largest rowid that the table gave stays.
        columns: vec![NewColumn::Is(new_name), NewColumn::Kept],
        kept: KeptColumns::ReadThenCopied,
        affinities: Some(affinities),
        old_row: old_row_of(connection, database_id),
        counts: UpdateCounts::Bookkeeping,
    });
}

/// The position of the column `name` of `sqlite_sequence`.
const SQLITE_SEQUENCE_NAME_COLUMN: usize = 0;

/// How a scan of a table of database `database_id` stores a new row over
/// the old one. In MVCC mode the old version of the row must end first: an
/// update is a delete and an insert.
fn old_row_of(connection: &Arc<crate::Connection>, database_id: usize) -> OldRow {
    if database_uses_mvcc(connection, database_id) {
        OldRow::DeletedFirst
    } else {
        OldRow::Replaced
    }
}

/// Stores the `CREATE TABLE` text of `table`, which `ALTER TABLE` has
/// changed the columns of, in the row of the table `name`.
fn emit_update_of_table_sql(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table: &BTreeTable,
    statement: &str,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: namespace,
    };
    let stored_name = resolver.mangle_name(namespace, name);
    let sql = table.to_sql_as(&resolver.mangle_name(namespace, table.name.as_str()));
    emit_update_of_stored_sql(
        program,
        ctx,
        &StoredSqlUpdate {
            database_id: ctx.database_id,
            object_type: "table",
            name_for_errors: name,
            name: &stored_name,
            sql: &sql,
            new_tbl_name: None,
            statement,
        },
    )
}

/// Emits `UPDATE sqlite_schema SET sql = ...` for the row of one object.
fn emit_update_of_stored_sql(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    update: &StoredSqlUpdate<'_>,
) -> Result<()> {
    let StoredSqlUpdate {
        object_type,
        name_for_errors,
        ..
    } = update;
    let escaped_name = escape_sql_string_literal(update.name);
    let schema_table = schema_table_name_for_db(ctx.resolver, update.database_id);
    let escaped_sql = escape_sql_string_literal(update.sql);
    let tbl_name_update = match update.new_tbl_name {
        Some(tbl_name) => format!(", tbl_name = '{}'", escape_sql_string_literal(tbl_name)),
        None => String::new(),
    };
    let update_stmt = format!(
        r#"
            UPDATE {schema_table}
            SET sql = '{escaped_sql}'{tbl_name_update}
            WHERE name = '{escaped_name}' COLLATE NOCASE AND type = '{object_type}'
        "#,
    );

    let cmd = crate::dialect::parse_statement(ctx.connection.dialect().as_ref(), &update_stmt)
        .map_err(|e| {
            LimboError::ParseError(format!(
                "failed to parse {object_type} update SQL for {name_for_errors}: {e}"
            ))
        })?;
    let Some(ast::Cmd::Stmt(ast::Stmt::Update(update_ast))) = cmd else {
        return Err(LimboError::ParseError(format!(
            "failed to parse {object_type} update SQL for {name_for_errors}",
        )));
    };

    translate_update_for_schema_change(
        update_ast,
        ctx.resolver,
        program,
        ctx.connection,
        update.statement,
    )
}

/// The row of `sqlite_schema` that gets new SQL text.
struct StoredSqlUpdate<'a> {
    /// The database of the row.
    database_id: usize,
    /// The `type` column of the row.
    object_type: &'a str,
    name_for_errors: &'a str,
    /// The `name` column of the row.
    name: &'a str,
    /// The new `sql` column.
    sql: &'a str,
    /// The new `tbl_name` column, if it changes.
    new_tbl_name: Option<&'a str>,
    /// The text of the `ALTER TABLE` statement, for change data capture.
    statement: &'a str,
}

/// The name of `sqlite_schema` in SQL text, qualified with the database
/// name for the temp database and for an attached one.
fn schema_table_name_for_db(resolver: &Resolver, database_id: usize) -> String {
    if database_id == crate::MAIN_DB_ID {
        SQLITE_TABLEID.to_string()
    } else if database_id == crate::TEMP_DB_ID {
        format!("temp.{SQLITE_TABLEID}")
    } else {
        let db_name = resolver
            .namespace_name(database_id)
            .unwrap_or_else(|| "main".to_string());
        format!("{db_name}.{SQLITE_TABLEID}")
    }
}

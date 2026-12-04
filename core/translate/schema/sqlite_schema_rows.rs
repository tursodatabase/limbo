//! The rows of `sqlite_schema`, and of the types table and the namespaces
//! table, that DDL statements write.

use crate::ast;
use crate::dialect::{
    Catalog, CatalogCmd, CmdContext, CreateIndex, CreateMaterializedView, CreateSchema,
    CreateSequence, CreateTable, CreateTrigger, CreateType, CreateView, CreateVirtualTable,
    DropIndex, DropSchema, DropSequence, DropTable, DropTrigger, DropType, DropView, TableText,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::ops::plain_rows::{
    AddRow, Capture, CaptureDeletes, DeleteRowWithRowid, DeleteRows, Filler, NewRowid, OpenCapture,
    OpenPlainTable, Operand, PlainTable, Reads, ReportedAs, Root, RowidRead, Stop, Test,
};
use crate::ops::schema_change::{CookieFlag, NewBtree, ReloadSchemaRows, SetSchemaCookie};
use crate::ops::{NewConstant, NewVal, OpenCursor, Scope, Store, Val, Value};
use crate::schema::{BTreeTable, Index, TURSO_NAMESPACES_TABLE_NAME, TURSO_TYPES_TABLE_NAME};
use crate::storage::pager::CreateBTreeFlags;
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::Resolver;
use crate::translate::index::canonical_create_index_sql;
use crate::translate::insert::format_unique_violation_desc;
use crate::translate::schema::sqlite_schema_alter_rows::{
    emit_add_column_rows, emit_alter_column_rows, emit_drop_column_rows, emit_rename_column_rows,
    emit_rename_table_rows,
};
use crate::translate::schema::{count_autoindexes, emit_schema_cookie, SQLITE_TABLEID};
use crate::translate::sequence::{sequence_backing_table_name, sequence_backing_table_sql};
use crate::translate::ProgramBuilder;
use crate::util::{renamed_automatic_index_name, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX};
use crate::vdbe::builder::CursorType;
use crate::vdbe::insn::{
    to_u32, CmpInsFlags, ConstraintInfo, IdxInsertFlags, InsertFlags, Insn, RegisterOrLiteral,
    TypeText,
};
use crate::{turso_assert, Result, MAIN_DB_ID};

/// The catalog of a SQLite database: a row of `sqlite_schema` per object,
/// with the SQL text that creates it.
#[derive(Debug)]
pub struct SqliteCatalog;

impl Catalog for SqliteCatalog {
    fn emit(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        cmd: &CatalogCmd<'_>,
    ) -> Result<()> {
        match cmd {
            CatalogCmd::CreateTable(table) => emit_create_table_rows(program, ctx, table),
            CatalogCmd::CreateIndex(index) => emit_create_index_row(program, ctx, index),
            CatalogCmd::DropIndex(index) => emit_delete_index_row(program, ctx, index),
            CatalogCmd::CreateSequence(sequence) => {
                emit_create_sequence_row(program, ctx, sequence)
            }
            CatalogCmd::DropSequence(sequence) => emit_delete_sequence_row(program, ctx, sequence),
            CatalogCmd::DropTable(table) => emit_drop_table_rows(program, ctx, table),
            CatalogCmd::CreateView(view) => emit_create_view_row(program, ctx, view),
            CatalogCmd::CreateMaterializedView(view) => {
                emit_create_materialized_view_row(program, ctx, view)
            }
            CatalogCmd::DropView(view) => emit_drop_view_row(program, ctx, view),
            CatalogCmd::RenameTable(table) => emit_rename_table_rows(program, ctx, table),
            CatalogCmd::RenameColumn(column) => emit_rename_column_rows(program, ctx, column),
            CatalogCmd::AlterColumn(column) => emit_alter_column_rows(program, ctx, column),
            CatalogCmd::AddColumn(column) => emit_add_column_rows(program, ctx, column),
            CatalogCmd::DropColumn(column) => emit_drop_column_rows(program, ctx, column),
            CatalogCmd::CreateTrigger(trigger) => emit_create_trigger_row(program, ctx, trigger),
            CatalogCmd::DropTrigger(trigger) => emit_delete_trigger_row(program, ctx, trigger),
            CatalogCmd::CreateVirtualTable(table) => {
                emit_create_virtual_table_row(program, ctx, table)
            }
            CatalogCmd::CreateType(ty) => emit_create_type_row(program, ctx, ty),
            CatalogCmd::ReplaceType(ty) => {
                emit_delete_type_row(program, ctx, &DropType { name: ty.name })?;
                emit_create_type_row(program, ctx, ty)
            }
            CatalogCmd::DropType(ty) => emit_delete_type_row(program, ctx, ty),
            CatalogCmd::CreateSchema(schema) => emit_create_schema_row(program, ctx, schema),
            CatalogCmd::DropSchema(schema) => emit_delete_schema_row(program, ctx, schema),
        }
    }
}

/// Writes the row of a new table and a row for each of its automatic
/// indexes.
fn emit_create_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: table.namespace,
    };
    // SQLite stores the name with the case that the statement gave it.
    let stored_name = resolver.mangle_name(namespace, table.written_name.as_str());
    let sql = table_sql(resolver, namespace, table)?;

    let schema_table = statement_schema_table(program, ctx);
    let cx = &mut Scope::new(program);
    let capture = cx.run(OpenCapture {
        resolver,
        db: ctx.database_id,
        changed_table: SQLITE_TABLEID,
    })?;
    add_schema_row(
        cx,
        &schema_table,
        capture.as_ref(),
        SchemaRow {
            entry_type: SchemaEntryType::Table,
            name: &stored_name,
            tbl_name: &stored_name,
            root_page: Value::Of(table.root),
            sql: Some(sql),
        },
    )?;
    let normalized_stored_name = resolver.mangle_name(namespace, table.name);
    for index in table.automatic_indexes {
        let index_name =
            renamed_automatic_index_name(&index.name, &normalized_stored_name, &stored_name)
                .expect("an automatic index name starts with the name of its table");
        add_schema_row(
            cx,
            &schema_table,
            None,
            SchemaRow {
                entry_type: SchemaEntryType::Index,
                name: &index_name,
                tbl_name: &stored_name,
                root_page: Value::Of(index.root),
                sql: None,
            },
        )?;
    }

    Ok(())
}

/// The SQL text to store for a new table. The resolver's dialect is the
/// one the statement was parsed with: the engine's own for an engine schema
/// statement, which stores plain SQLite text, the connection's otherwise.
/// The SQLite dialect renders canonical text from the AST; a frontend
/// dialect keeps its own input text.
fn table_sql(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &CreateTable<'_>,
) -> Result<String> {
    let dialect = &resolver.catalog.dialect;
    let name_in_sql = ast::QualifiedName {
        namespace: None,
        name: resolver.name_in_sql(namespace, table.written_name),
        alias: None,
    };
    match table.text {
        TableText::FromSelect(sql) => Ok(sql.to_string()),
        TableText::Rewritten => dialect.format_rewritten_table_sql(&ast::Stmt::CreateTable {
            temporary: table.temporary,
            if_not_exists: table.if_not_exists,
            tbl_name: name_in_sql,
            body: table.body.clone(),
        }),
        TableText::Statement(input) => dialect.format_table_sql(input, &name_in_sql, table.body),
    }
}

/// Writes the row of a new index.
fn emit_create_index_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    index: &CreateIndex<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: index.namespace,
    };
    // SQLite stores the index name as the statement wrote it, and the
    // table name as the CREATE statement of the table wrote it.
    let stored_name = resolver.mangle_name(namespace, index.written_name.as_str());
    let sql = canonical_create_index_sql(
        index.statement,
        resolver.name_in_sql(namespace, index.written_name),
        resolver.name_in_sql(namespace, index.written_table),
    );

    let schema_table = statement_schema_table(program, ctx);
    let cx = &mut Scope::new(program);
    let capture = cx.run(OpenCapture {
        resolver,
        db: ctx.database_id,
        changed_table: SQLITE_TABLEID,
    })?;
    add_schema_row(
        cx,
        &schema_table,
        capture.as_ref(),
        SchemaRow {
            entry_type: SchemaEntryType::Index,
            name: &stored_name,
            tbl_name: &resolver.mangle_name(namespace, index.declared_table),
            root_page: Value::Of(index.root),
            sql: Some(sql),
        },
    )
}

/// Writes the row of a new sequence. The schema reads a sequence from the
/// row of its backing table, so that row is the one written.
fn emit_create_sequence_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    sequence: &CreateSequence<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: sequence.namespace,
    };
    let stored_name = ctx.resolver.mangle_name(namespace, sequence.name);
    let backing_table_name = sequence_backing_table_name(&stored_name);
    let schema_table = statement_schema_table(program, ctx);
    add_schema_row(
        &mut Scope::new(program),
        &schema_table,
        None,
        SchemaRow {
            entry_type: SchemaEntryType::Table,
            name: &backing_table_name,
            tbl_name: &backing_table_name,
            root_page: Value::Of(sequence.root),
            sql: Some(sequence_backing_table_sql(&stored_name)),
        },
    )
}

/// Deletes the row of a sequence that is dropped, which is the row of its
/// backing table.
fn emit_delete_sequence_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    sequence: &DropSequence<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: sequence.namespace,
    };
    let stored_name = ctx.resolver.mangle_name(namespace, sequence.name);
    let schema_table = statement_schema_table(program, ctx);
    delete_sequence_backing_table_row(
        &mut Scope::new(program),
        &schema_table,
        sequence_backing_table_name(&stored_name),
    )
}

/// Deletes the `sqlite_schema` row of the table `backing_table_name` of a
/// sequence, with a scan of `schema_table`.
pub(crate) fn emit_delete_sequence_backing_table_row(
    program: &mut ProgramBuilder,
    schema_table: &PlainTable,
    backing_table_name: String,
) {
    let deleted = delete_sequence_backing_table_row(
        &mut Scope::new(program),
        schema_table,
        backing_table_name,
    );
    assert!(
        deleted.is_ok(),
        "only the capture of a delete can fail, and this delete is not captured"
    );
}

fn delete_sequence_backing_table_row(
    cx: &mut Scope<'_>,
    schema_table: &PlainTable,
    backing_table_name: String,
) -> Result<()> {
    let name = cx.run(NewVal(Value::Text(backing_table_name)));
    let entry_type = cx.run(NewVal("table".into()));
    cx.run(DeleteRows {
        table: schema_table,
        tests: vec![
            Test::equal(column::TYPE, entry_type).into(),
            Test::equal(column::NAME, name).into(),
        ],
        or_tests: None,
        reads: Reads::AllBeforeTheTests,
        rowid: RowidRead::No,
        filler: Filler::None,
        stop: Stop::AtTheEnd,
        capture: None,
    })
}

/// Deletes the row of an index.
fn emit_delete_index_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    index: &DropIndex<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: index.namespace,
    };

    let cx = &mut Scope::new(program);
    let capture = cx.run(OpenCapture {
        resolver,
        db: ctx.database_id,
        changed_table: SQLITE_TABLEID,
    })?;
    // SQLite sets a register to NULL here. Nothing reads it.
    cx.run(NewVal(Value::Null));
    let name = cx.run(NewVal(Value::Text(
        resolver.mangle_name(namespace, index.name),
    )));
    let entry_type = cx.run(NewVal("index".into()));

    let schema_table = statement_schema_table(program, ctx);
    Scope::new(program).run(DeleteRows {
        table: &schema_table,
        tests: vec![
            Test::equal(column::NAME, name)
                .without_case()
                .value_first()
                .into(),
            Test::equal(column::TYPE, entry_type).value_first().into(),
        ],
        or_tests: None,
        reads: Reads::OneRegister,
        rowid: RowidRead::New,
        filler: Filler::Once,
        stop: Stop::AtTheEnd,
        capture: capture.as_ref().map(|capture| CaptureDeletes {
            capture,
            only_if: None,
        }),
    })
}

/// Deletes the rows of a dropped table and of its indexes and triggers.
fn emit_drop_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    emit_delete_rows_of_table(program, ctx, table)?;
    emit_delete_temp_triggers_on_table(program, ctx, table)?;
    Ok(())
}

/// Deletes every row whose `tbl_name` is the table: its own row and the
/// rows of its indexes and triggers.
fn emit_delete_rows_of_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let database_id = ctx.database_id;
    let stored_name = resolver.mangle_name(
        NamespaceRef {
            database_id,
            id: table.namespace,
        },
        table.name,
    );
    let cx = &mut Scope::new(program);
    let capture = cx.run(OpenCapture {
        resolver,
        db: database_id,
        changed_table: SQLITE_TABLEID,
    })?;

    // The statement shares both registers with its later instructions.
    let [null_reg, tbl_name_reg] = table.scratch_regs;
    cx.run(Store {
        into: Val::seam_from_register(null_reg),
        value: Value::Null,
    });
    let name = cx.run(NewConstant(Value::Text(stored_name)));
    // Nothing reads this value. It is here because the bytecode had it
    // before this code moved onto operations.
    cx.run(NewConstant("trigger".into()));

    let schema_table = statement_schema_table(program, ctx);
    let cx = &mut Scope::new(program);
    // Only the row of the table itself is captured.
    let captured_type = capture
        .as_ref()
        .map(|_| cx.run(NewConstant("table".into())));
    cx.run(DeleteRows {
        table: &schema_table,
        tests: vec![Test::equal(column::TBL_NAME, name).without_case().into()],
        or_tests: None,
        reads: Reads::Into(Val::seam_from_register(tbl_name_reg)),
        rowid: RowidRead::New,
        filler: Filler::None,
        stop: Stop::AtTheEnd,
        capture: capture.as_ref().map(|capture| CaptureDeletes {
            capture,
            only_if: captured_type.map(|entry_type| (column::TYPE, entry_type)),
        }),
    })
}

/// Deletes the rows of the triggers in the temp database that are on the
/// table, when the table is in another database.
fn emit_delete_temp_triggers_on_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    // SQLite removes temp triggers targeting the dropped table.
    // Enumerate the temp schema triggers at translate time (which is
    // safe because a concurrent DDL would bump the schema cookie and
    // force a reprepare) and emit per-trigger bytecode to delete only
    // the rows that should be removed. Filtering in the bytecode by
    // `tbl_name` alone is not enough: two triggers with the same
    // unqualified table name can live in the temp schema but point to
    // different databases (e.g. one on `main.t`, one on `temp.t` when a
    // shadow table exists). We must key on trigger name.
    let resolver = ctx.resolver;
    let database_id = ctx.database_id;
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        // A temp schema trigger targets the dropped db iff:
        //   - it explicitly qualifies with the dropped db, or
        //   - it is unqualified AND dropping from main AND temp has no
        //     shadow table of the same name (in which case the
        //     unqualified reference resolves to main).
        let temp_has_shadow = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_table(NamespaceId::ROOT, table.name).is_some()
        });
        let trigger_names_to_drop: Vec<String> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_triggers_for_table(NamespaceId::ROOT, table.name)
                .filter(|trigger| match trigger.target_database_id {
                    Some(db_id) => db_id == database_id,
                    None => !temp_has_shadow && database_id == crate::MAIN_DB_ID,
                })
                .map(|trigger| trigger.name.clone())
                .collect()
        });

        if !trigger_names_to_drop.is_empty() {
            let temp_schema_cookie = resolver.with_schema(crate::TEMP_DB_ID, |s| s.schema_version);
            program.begin_write_on_database(crate::TEMP_DB_ID, temp_schema_cookie)?;
            let temp_schema_table = open_schema_table(program, resolver, crate::TEMP_DB_ID);
            let cx = &mut Scope::new(program);
            // The program sets the type and the names once, before the scan.
            let trigger_type = cx.run(NewConstant("trigger".into()));
            let names: Vec<Val> = trigger_names_to_drop
                .into_iter()
                .map(|name| cx.run(NewConstant(Value::Text(name))))
                .collect();
            cx.run(DeleteRows {
                table: &temp_schema_table,
                tests: vec![
                    Test::equal(column::TYPE, trigger_type).into(),
                    Test::EqualToOneOf {
                        column: column::NAME,
                        values: names,
                    },
                ],
                or_tests: None,
                reads: Reads::EachBeforeItsTest,
                rowid: RowidRead::No,
                filler: Filler::None,
                stop: Stop::AtTheEnd,
                capture: None,
            })?;
            // As in SQLite's `sqlite3DropTriggerPtr`. This also tells
            // ROLLBACK to restore the temp triggers that `DropTable`
            // removes from the in-memory temp schema.
            cx.run(SetSchemaCookie {
                db: crate::TEMP_DB_ID,
                value: (temp_schema_cookie + 1) as i32,
                flag: CookieFlag::None,
            });
        }
    }
    Ok(())
}

/// Writes the row of a new view.
fn emit_create_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &CreateView<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let stored_name = resolver.mangle_name(namespace, view.written_name.as_str());
    let sql = create_view_sql(
        "VIEW",
        &resolver
            .name_in_sql(namespace, view.written_name)
            .as_ident(),
        view.columns,
        view.select,
    );

    let schema_table = statement_schema_table(program, ctx);
    add_schema_row(
        &mut Scope::new(program),
        &schema_table,
        None,
        SchemaRow {
            entry_type: SchemaEntryType::View,
            name: &stored_name,
            tbl_name: &stored_name,
            // A view has no B-tree.
            root_page: Value::Int(0),
            sql: Some(sql),
        },
    )
}

/// Writes the row of a new materialized view.
fn emit_create_materialized_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &CreateMaterializedView<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let stored_name = resolver.mangle_name(namespace, view.written_name.as_str());
    let sql = create_view_sql(
        "MATERIALIZED VIEW",
        &view.written_name.as_ident(),
        view.columns,
        view.select,
    );

    let schema_table = statement_schema_table(program, ctx);
    add_schema_row(
        &mut Scope::new(program),
        &schema_table,
        None,
        SchemaRow {
            entry_type: SchemaEntryType::View,
            name: &stored_name,
            tbl_name: &stored_name,
            root_page: Value::Of(view.root),
            sql: Some(sql),
        },
    )
}

/// Deletes the row of a view or materialized view.
fn emit_drop_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &DropView<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let schema_table = statement_schema_table(program, ctx);
    // Each view that the statement drops reads its rowid into this one
    // register of the statement.
    let rowid = ctx.sqlite_schema_rowid(program);

    let cx = &mut Scope::new(program);
    let name = cx.run(NewVal(Value::Text(
        ctx.resolver.mangle_name(namespace, view.name),
    )));
    let entry_type = cx.run(NewVal("view".into()));
    cx.run(DeleteRows {
        table: &schema_table,
        tests: vec![
            Test::equal(column::TYPE, entry_type).into(),
            Test::equal(column::NAME, name).without_case().into(),
        ],
        or_tests: None,
        reads: Reads::AllBeforeTheTests,
        rowid: RowidRead::Into(rowid),
        filler: Filler::None,
        stop: Stop::AtTheEnd,
        capture: None,
    })
}

/// The SQL text to store for a new view or materialized view.
fn create_view_sql(
    view_kind: &str,
    view_name: &str,
    columns: &[ast::IndexedColumn],
    select_stmt: &ast::Select,
) -> String {
    let columns_str = columns
        .iter()
        .map(|col| col.col_name.as_ident())
        .collect::<Vec<String>>()
        .join(", ");
    if !columns_str.is_empty() {
        return format!("CREATE {view_kind} {view_name} ({columns_str}) AS {select_stmt}");
    }
    format!("CREATE {view_kind} {view_name} AS {select_stmt}")
}

/// Writes the row of a new trigger.
fn emit_create_trigger_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    trigger: &CreateTrigger<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: trigger.namespace,
    };
    let schema_table = statement_schema_table(program, ctx);
    add_schema_row(
        &mut Scope::new(program),
        &schema_table,
        // Changes of triggers are not captured.
        None,
        SchemaRow {
            entry_type: SchemaEntryType::Trigger,
            // SQLite stores both names as the statement wrote them.
            name: &resolver.mangle_name(namespace, trigger.name),
            tbl_name: &resolver.mangle_name(trigger.table_namespace, trigger.table),
            // A trigger has no B-tree.
            root_page: Value::Int(0),
            sql: Some(trigger.sql.to_string()),
        },
    )
}

/// Deletes the row of a trigger.
fn emit_delete_trigger_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    trigger: &DropTrigger<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: trigger.namespace,
    };
    let schema_table = statement_schema_table(program, ctx);
    // The name column keeps the case that CREATE TRIGGER gave the name.
    Scope::new(program).run(DeleteRows {
        table: &schema_table,
        tests: vec![
            Test::equal(column::TYPE, Operand::SetForEachRow("trigger".into())).into(),
            Test::equal(
                column::NAME,
                Operand::SetForEachRow(Value::Text(
                    ctx.resolver.mangle_name(namespace, trigger.name),
                )),
            )
            .without_case()
            .into(),
        ],
        or_tests: None,
        reads: Reads::AllBeforeTheTests,
        rowid: RowidRead::No,
        filler: Filler::None,
        stop: Stop::AfterTheFirstDelete,
        capture: None,
    })
}

/// Writes the row of a new virtual table.
fn emit_create_virtual_table_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateVirtualTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let schema_table = statement_schema_table(program, ctx);
    let cx = &mut Scope::new(program);
    let capture = cx.run(OpenCapture {
        resolver,
        db: ctx.database_id,
        changed_table: SQLITE_TABLEID,
    })?;
    add_schema_row(
        cx,
        &schema_table,
        capture.as_ref(),
        SchemaRow {
            entry_type: SchemaEntryType::Table,
            name: table.name,
            tbl_name: table.name,
            // A virtual table has no B-tree.
            root_page: Value::Int(0),
            sql: Some(table.sql.to_string()),
        },
    )
}

/// Writes the row of a new type or domain into the types table and its
/// indexes. It creates the table first when the database has none.
fn emit_create_type_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    ty: &CreateType<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let types_table: Arc<BTreeTable>;
    let types_root_page: RegisterOrLiteral<i64>;
    let indexes: Vec<(Arc<Index>, RegisterOrLiteral<i64>)>;
    if let Some(existing) = resolver
        .schema()
        .get_btree_table(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
    {
        types_root_page = RegisterOrLiteral::Literal(existing.root_page);
        types_table = existing;
        // A types table that an older version created has no index.
        indexes = resolver
            .schema()
            .get_indices(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
            .map(|index| (index.clone(), RegisterOrLiteral::Literal(index.root_page)))
            .collect();
    } else {
        let created = emit_create_internal_table(
            program,
            resolver,
            TURSO_TYPES_TABLE_NAME,
            &format!("CREATE TABLE {TURSO_TYPES_TABLE_NAME}(name TEXT PRIMARY KEY, sql TEXT)"),
        )?;
        types_table = created.table;
        types_root_page = RegisterOrLiteral::Register(created.root_page.seam_to_register());
        indexes = created
            .indexes
            .into_iter()
            .map(|(index, root)| (index, RegisterOrLiteral::Register(root.seam_to_register())))
            .collect();
    }

    let types_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(types_table.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: types_cursor_id,
        root_page: types_root_page,
        db: MAIN_DB_ID,
    });
    let mut index_cursor_ids = Vec::with_capacity(indexes.len());
    for (index, root_page) in &indexes {
        let cursor_id = program.alloc_cursor_index(None, index)?;
        program.emit_insn(Insn::OpenWrite {
            cursor_id,
            root_page: *root_page,
            db: MAIN_DB_ID,
        });
        index_cursor_ids.push(cursor_id);
    }

    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: types_cursor_id,
        rowid_reg,
        prev_largest_reg: 0,
    });
    let name_reg = program.emit_string8_new_reg(ty.name.to_string());
    match ty.sql {
        TypeText::Literal(sql) => {
            program.emit_string8_new_reg(sql.to_string());
        }
        TypeText::Register(sql_reg) => {
            let copy_reg = program.alloc_register();
            program.emit_insn(Insn::Copy {
                src_reg: *sql_reg,
                dst_reg: copy_reg,
                extra_amount: 0,
            });
        }
    }

    // As for an INSERT, the index entries are written before the row.
    for ((index, _), &cursor_id) in indexes.iter().zip(&index_cursor_ids) {
        turso_assert!(index.has_rowid);
        turso_assert!(index.where_clause.is_none());
        let num_cols = index.columns.len();
        let key_reg = program.alloc_registers(num_cols + 1);
        for (i, column) in index.columns.iter().enumerate() {
            turso_assert!(column.expr.is_none());
            program.emit_insn(Insn::Copy {
                src_reg: name_reg + column.pos_in_table,
                dst_reg: key_reg + i,
                extra_amount: 0,
            });
        }
        program.emit_insn(Insn::Copy {
            src_reg: rowid_reg,
            dst_reg: key_reg + num_cols,
            extra_amount: 0,
        });
        let no_conflict_label = program.allocate_label();
        program.emit_insn(Insn::NoConflict {
            cursor_id,
            target_pc: no_conflict_label,
            record_reg: key_reg,
            num_regs: num_cols,
        });
        let constraint_info = ConstraintInfo::unique_index(
            &types_table,
            index,
            (key_reg..key_reg + num_cols).collect(),
        );
        program.emit_insn(Insn::Halt {
            err_code: constraint_info.kind.sqlite_extended_result_code(),
            description: format_unique_violation_desc(&types_table, index),
            constraint_info: Some(Box::new(constraint_info)),
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(no_conflict_label);
        let index_record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(key_reg),
            count: to_u32(num_cols + 1),
            dest_reg: to_u32(index_record_reg),
            index_name: Some(index.name.as_str().to_string()),
            affinity_str: None,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id,
            record_reg: index_record_reg,
            unpacked_start: Some(key_reg),
            unpacked_count: Some(to_u32(num_cols + 1)),
            flags: IdxInsertFlags::new(),
        });
    }

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(name_reg),
        count: to_u32(2),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: types_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new(),
        table_name: TURSO_TYPES_TABLE_NAME.to_string(),
    });
    Ok(())
}

/// Deletes the row of a type or domain from the types table and its
/// indexes.
fn emit_delete_type_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    ty: &DropType<'_>,
) -> Result<()> {
    let schema = ctx.resolver.schema();
    let types_table = schema
        .get_btree_table(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
        .ok_or_else(|| crate::LimboError::ParseError(format!("no such type: {}", ty.name)))?;
    let types_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(types_table.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: types_cursor_id,
        root_page: types_table.root_page.into(),
        db: MAIN_DB_ID,
    });
    // A types table that an older version created has no index.
    let indexes: Vec<Arc<Index>> = schema
        .get_indices(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
        .cloned()
        .collect();
    let mut index_cursor_ids = Vec::with_capacity(indexes.len());
    for index in &indexes {
        let cursor_id = program.alloc_cursor_index(None, index)?;
        program.emit_insn(Insn::OpenWrite {
            cursor_id,
            root_page: index.root_page.into(),
            db: MAIN_DB_ID,
        });
        index_cursor_ids.push(cursor_id);
    }

    let name_reg = program.alloc_register();
    program.emit_insn(Insn::String8 {
        dest: name_reg,
        value: ty.name.to_string(),
    });

    let end_loop_label = program.allocate_label();
    let loop_start_label = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: types_cursor_id,
        pc_if_empty: end_loop_label,
    });
    program.preassign_label_to_next_insn(loop_start_label);

    let col0_reg = program.alloc_register();
    program.emit_column_or_rowid(types_cursor_id, 0, col0_reg);

    let skip_delete_label = program.allocate_label();

    program.emit_insn(Insn::Ne {
        lhs: col0_reg,
        rhs: name_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });

    for (index, &cursor_id) in indexes.iter().zip(&index_cursor_ids) {
        turso_assert!(index.has_rowid);
        turso_assert!(index.where_clause.is_none());
        let num_cols = index.columns.len();
        let key_reg = program.alloc_registers(num_cols + 1);
        for (i, column) in index.columns.iter().enumerate() {
            turso_assert!(column.expr.is_none());
            program.emit_column_or_rowid(types_cursor_id, column.pos_in_table, key_reg + i);
        }
        program.emit_insn(Insn::RowId {
            cursor_id: types_cursor_id,
            dest: key_reg + num_cols,
        });
        program.emit_insn(Insn::IdxDelete {
            start_reg: key_reg,
            num_regs: num_cols + 1,
            cursor_id,
            raise_error_if_no_matching_entry: true,
        });
    }

    program.emit_insn(Insn::Delete {
        cursor_id: types_cursor_id,
        table_name: TURSO_TYPES_TABLE_NAME.to_string(),
        is_part_of_update: false,
    });

    program.preassign_label_to_next_insn(skip_delete_label);

    program.emit_insn(Insn::Next {
        cursor_id: types_cursor_id,
        pc_if_next: loop_start_label,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(end_loop_label);
    Ok(())
}

/// Writes the row of a new namespace into the namespaces table.
fn emit_create_schema_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &CreateSchema<'_>,
) -> Result<()> {
    let namespaces_table = open_namespaces_table_for_writing(program, ctx.resolver)?;
    add_namespace_row(
        &mut Scope::new(program),
        &namespaces_table,
        schema.id,
        schema.name,
    )
}

/// Deletes the row of a namespace from the namespaces table. The statement
/// fails when the table has no row for the namespace.
fn emit_delete_schema_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &DropSchema<'_>,
) -> Result<()> {
    let namespaces_table = open_namespaces_table_for_writing(program, ctx.resolver)?;
    Scope::new(program).run(DeleteRowWithRowid {
        table: &namespaces_table,
        rowid: i64::from(schema.id.as_u32()),
        missing: format!(
            "{TURSO_NAMESPACES_TABLE_NAME} has no row for namespace {}",
            schema.name
        ),
    });
    Ok(())
}

/// Opens the namespaces table of the main database for writing. A database
/// that has never created or dropped a namespace has no namespaces table
/// yet, so it is created first with a row for each namespace the database
/// has, which are its default namespaces.
fn open_namespaces_table_for_writing(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
) -> Result<PlainTable> {
    let existing = resolver.with_schema(MAIN_DB_ID, |s| {
        s.get_btree_table(NamespaceId::ROOT, TURSO_NAMESPACES_TABLE_NAME)
    });
    let created = existing.is_none();
    let (table, root) = match existing {
        Some(table) => {
            let root = Root::Page(table.root_page);
            (table, root)
        }
        None => {
            let created = emit_create_internal_table(
                program,
                resolver,
                TURSO_NAMESPACES_TABLE_NAME,
                &format!(
                    "CREATE TABLE {TURSO_NAMESPACES_TABLE_NAME}(id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
                ),
            )?;
            (created.table, Root::Of(created.root_page))
        }
    };
    let cx = &mut Scope::new(program);
    let namespaces_table = cx.run(OpenPlainTable {
        table,
        db: MAIN_DB_ID,
        root,
    });
    if created {
        let namespaces = resolver.with_schema(MAIN_DB_ID, |s| {
            s.namespaces()
                .map(|(id, name)| (id, name.to_string()))
                .collect::<Vec<_>>()
        });
        for (id, name) in namespaces {
            add_namespace_row(cx, &namespaces_table, id, &name)?;
        }
    }
    Ok(namespaces_table)
}

/// Inserts the row of namespace `id` called `name` into the namespaces
/// table. The statement fails if the table has a row with that id.
fn add_namespace_row(
    cx: &mut Scope<'_>,
    namespaces_table: &PlainTable,
    id: NamespaceId,
    name: &str,
) -> Result<()> {
    cx.run(AddRow {
        table: namespaces_table,
        rowid: NewRowid::Unused {
            rowid: i64::from(id.as_u32()),
            taken: format!("UNIQUE constraint failed: {TURSO_NAMESPACES_TABLE_NAME}.id"),
        },
        // The id is the rowid, so the record keeps NULL for it, as SQLite
        // does for an INTEGER PRIMARY KEY column.
        values: vec![Value::Null, name.into()],
        reported_as: ReportedAs::TheTable,
        capture: None,
    })
}

/// Creates one of the engine's own tables in the main database the first
/// time it is used: a new B-tree, its row in `sqlite_schema`, and the table
/// in the in-memory schema, and the same for the automatic index that its
/// PRIMARY KEY needs, as CREATE TABLE does. Returns
/// the table and its indexes, each with the root page that its new B-tree
/// will have.
///
/// `SetCookie` is what marks the transaction as having changed the schema,
/// so that a rollback restores the connection schema (see
/// `Pager::rollback`). It has to precede `ParseSchema`: if a later
/// instruction fails, the schema would otherwise keep the table while the
/// rollback removed its page.
fn emit_create_internal_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_name: &str,
    create_sql: &str,
) -> Result<InternalTable> {
    let table = Arc::new(BTreeTable::from_stored_sql(
        resolver.catalog.dialect.as_ref(),
        create_sql,
        0,
        false,
    )?);
    let root_page = Scope::new(program).run(NewBtree {
        db: MAIN_DB_ID,
        flags: CreateBTreeFlags::new_table(),
    });
    let index_roots: Vec<Val> = (0..count_autoindexes(&table)?)
        .map(|_| {
            Scope::new(program).run(NewBtree {
                db: MAIN_DB_ID,
                flags: CreateBTreeFlags::new_index(),
            })
        })
        .collect();
    let schema_table = open_schema_table(program, resolver, MAIN_DB_ID);
    let cx = &mut Scope::new(program);
    add_schema_row(
        cx,
        &schema_table,
        None,
        SchemaRow {
            entry_type: SchemaEntryType::Table,
            name: table_name,
            tbl_name: table_name,
            root_page: Value::Of(root_page),
            sql: Some(create_sql.to_string()),
        },
    )?;
    // The engine's own tables have no UNIQUE constraint, so the only
    // automatic index is the one of the PRIMARY KEY.
    turso_assert!(index_roots.len() <= 1);
    let mut indexes = Vec::with_capacity(index_roots.len());
    for root in index_roots {
        let index_name = format!("{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{table_name}_1");
        add_schema_row(
            cx,
            &schema_table,
            None,
            SchemaRow {
                entry_type: SchemaEntryType::Index,
                name: &index_name,
                tbl_name: table_name,
                root_page: Value::Of(root),
                sql: None,
            },
        )?;
        let primary_key = table
            .unique_sets
            .iter()
            .find(|unique_set| unique_set.is_primary_key)
            .expect("an automatic index of an internal table is a primary key index");
        let index = Index::automatic_from_primary_key(
            &table,
            (index_name, 0),
            primary_key.columns.len(),
            primary_key.conflict_clause,
            &primary_key.columns,
            primary_key.constraint_name.clone(),
        )?;
        indexes.push((Arc::new(index), root));
    }
    emit_schema_cookie(resolver, program);
    Scope::new(program).run(ReloadSchemaRows {
        db: MAIN_DB_ID,
        filter: Some(format!("tbl_name = '{table_name}' AND type != 'trigger'")),
        trigger_target_db: None,
    });
    Ok(InternalTable {
        table,
        root_page,
        indexes,
    })
}

/// A table that [`emit_create_internal_table`] creates.
struct InternalTable {
    table: Arc<BTreeTable>,
    root_page: Val,
    /// The automatic indexes of the table, each with its root page.
    indexes: Vec<(Arc<Index>, Val)>,
}

/// Adds a row to `sqlite_schema`.
pub(crate) fn add_schema_row(
    cx: &mut Scope<'_>,
    schema_table: &PlainTable,
    capture: Option<&Capture<'_, '_>>,
    row: SchemaRow<'_>,
) -> Result<()> {
    cx.run(AddRow {
        table: schema_table,
        rowid: NewRowid::Largest,
        values: vec![
            row.entry_type.as_str().into(),
            row.name.into(),
            row.tbl_name.into(),
            row.root_page,
            row.sql.map_or(Value::Null, Value::Text),
        ],
        reported_as: ReportedAs::Text(row.tbl_name.to_string()),
        capture,
    })
}

/// A new row of `sqlite_schema`.
pub(crate) struct SchemaRow<'a> {
    pub(crate) entry_type: SchemaEntryType,
    pub(crate) name: &'a str,
    pub(crate) tbl_name: &'a str,
    /// 0 for an object with no B-tree.
    pub(crate) root_page: Value,
    /// `None` for an automatic index.
    pub(crate) sql: Option<String>,
}

/// The positions of the columns of `sqlite_schema`.
pub(crate) mod column {
    pub(crate) const TYPE: usize = 0;
    pub(crate) const NAME: usize = 1;
    pub(crate) const TBL_NAME: usize = 2;
}

/// The `sqlite_schema` of the database that the statement changes, open for
/// writing. The first call for a statement opens it.
pub(crate) fn statement_schema_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
) -> PlainTable {
    schema_table_over(ctx.sqlite_schema_cursor(program))
}

/// Opens `sqlite_schema` of the given database for writing.
pub(crate) fn open_schema_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
) -> PlainTable {
    schema_table_over(open_sqlite_schema_for_write(program, resolver, database_id))
}

/// The `sqlite_schema` that the open cursor `sqlite_schema_cursor_id`
/// writes.
fn schema_table_over(sqlite_schema_cursor_id: usize) -> PlainTable {
    PlainTable::over(
        OpenCursor::seam_from_cursor_id(sqlite_schema_cursor_id),
        SQLITE_TABLEID,
    )
}

/// Opens `sqlite_schema` of the given database for writing and returns the
/// cursor.
pub(crate) fn open_sqlite_schema_for_write(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
) -> usize {
    let cursor_id = alloc_sqlite_schema_cursor(program, resolver, database_id);
    emit_open_sqlite_schema_cursor(program, cursor_id, database_id);
    cursor_id
}

/// Gives a cursor for writing `sqlite_schema` of the given database its
/// number, without opening it.
pub(crate) fn alloc_sqlite_schema_cursor(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
) -> usize {
    let sqlite_schema = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_TABLEID)
            .expect("every database has sqlite_schema")
    });
    program.alloc_cursor_id(CursorType::BTreeTable(sqlite_schema))
}

/// Opens a cursor that [`alloc_sqlite_schema_cursor`] gave a number.
pub(crate) fn emit_open_sqlite_schema_cursor(
    program: &mut ProgramBuilder,
    cursor_id: usize,
    database_id: usize,
) {
    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: RegisterOrLiteral::Literal(SQLITE_SCHEMA_ROOT_PAGE),
        db: database_id,
    });
}

/// `sqlite_schema` is at the first page of every database.
const SQLITE_SCHEMA_ROOT_PAGE: i64 = 1;

#[derive(Debug, Clone, Copy)]
pub enum SchemaEntryType {
    Table,
    Index,
    View,
    Trigger,
}

impl SchemaEntryType {
    fn as_str(&self) -> &'static str {
        match self {
            SchemaEntryType::Table => "table",
            SchemaEntryType::Index => "index",
            SchemaEntryType::View => "view",
            SchemaEntryType::Trigger => "trigger",
        }
    }
}

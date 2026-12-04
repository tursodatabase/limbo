use crate::ast;
use crate::dialect::{
    CatalogCmd, CmdContext, CreateMaterializedView, CreateView, Dependent, DependentObject,
    DropView,
};
use crate::namespace::is_reserved_object_name;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::ops::plain_rows::{
    DeleteRows, Filler, OpenPlainTable, Reads, Root, RowidRead, Stop, Test,
};
use crate::ops::schema_change::{
    CookieFlag, DestroyBtree, NewBtree, ReloadSchemaRows, SetSchemaCookie,
};
use crate::ops::schema_memory::ChangeSchemaInMemory;
use crate::ops::table_storage::FillMaterializedView;
use crate::ops::{NewVal, Scope, Value};
use crate::schema::alter_table::qualify_select_table_refs;
use crate::schema::view::{extract_view_columns, referenced_tables};
use crate::schema::{BTreeCharacteristics, BTreeTable, Schema, SchemaObjectType};
use crate::storage::pager::CreateBTreeFlags;
use crate::sync::Arc;
use crate::translate::{
    emitter::Resolver,
    schema::{
        self, add_schema_row, sqlite_schema_column, statement_schema_table, SchemaEntryType,
        SchemaRow,
    },
};
use crate::util::{
    escape_sql_string_literal, normalize_ident, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX,
};
use crate::vdbe::builder::ProgramBuilder;
use crate::{bail_parse_error, Connection, Result};

fn validate_materialized(
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    resolver: &Resolver,
    normalized_view_name: &str,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Check if experimental views are enabled
    if !connection.experimental_views_enabled() {
        return Err(crate::LimboError::ParseError(
            "CREATE MATERIALIZED VIEW is an experimental feature. Enable with --experimental-views flag"
                .to_string(),
        ));
    }
    // Compiled maintenance programs currently bind every persistent cursor to
    // the main pager/schema. Block attached databases until those handles
    // carry a database id.
    if database_id != crate::MAIN_DB_ID {
        crate::bail_parse_error!("materialized views are not supported on attached databases");
    }
    if is_reserved_object_name(
        resolver.catalog.dialect.supports_namespaces(),
        normalized_view_name,
    ) && !connection.is_nested_stmt()
    {
        bail_parse_error!("Object name reserved for internal use: {normalized_view_name}",);
    }

    // Check if view already exists (including broken sqlite_schema rows,
    // which must be dropped before the name can be reused)
    if resolver.with_schema(database_id, |s| {
        s.materialized_view_exists(namespace.id, normalized_view_name)
            || s.is_broken_view(namespace.id, normalized_view_name)
    }) {
        return Err(crate::LimboError::ParseError(format!(
            "View {normalized_view_name} already exists"
        )));
    }
    Ok(())
}

pub fn translate_create_materialized_view(
    view_name: &ast::QualifiedName,
    resolver: &Resolver,
    select_stmt: &ast::Select,
    columns: &[ast::IndexedColumn],
    if_not_exists: bool,
    connection: Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    if connection.mvcc_enabled() {
        bail_parse_error!("Materialized views are not supported in MVCC mode");
    }
    let namespace = resolver.resolve_namespace_for_create(view_name)?;
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;
    let normalized_view_name = normalize_ident(view_name.name.as_str());

    if schema::relation_name_is_taken(resolver, namespace, &normalized_view_name, if_not_exists)? {
        return Ok(());
    }
    if if_not_exists
        && resolver.with_schema(database_id, |s| {
            s.get_view(namespace.id, &normalized_view_name).is_some()
                || s.materialized_view_exists(namespace.id, &normalized_view_name)
                || s.is_broken_view(namespace.id, &normalized_view_name)
        })
    {
        return Ok(());
    }

    // Validate the view can be created and extract its columns
    // This validation happens before updating sqlite_master to prevent
    // storing invalid view definitions
    validate_materialized(&connection, namespace, resolver, &normalized_view_name)?;

    // Check for cross-database table references first
    crate::util::validate_select_for_views(select_stmt, resolver, database_id)?;

    let mut view_column_schema = resolver.with_schema(database_id, |s| {
        extract_view_columns(namespace.id, select_stmt, s)
    })?;
    // The parser checks the column count when it can count the SELECT's
    // columns; a `*` is only expanded here.
    if !columns.is_empty() && columns.len() != view_column_schema.columns.len() {
        bail_parse_error!(
            "expected {} columns for {} but got {}",
            columns.len(),
            view_name,
            view_column_schema.columns.len()
        );
    }
    view_column_schema.rename_columns(columns);
    let view_columns = view_column_schema.flat_columns()?;

    // One plan owns validation, the executable operator DAG, and the hidden
    // storage derived from that DAG. CREATE must not independently classify
    // the SQL and guess which tables codegen will later open.
    //
    // A materialized view's unqualified table names must resolve within its
    // own database, the same way SQLite pins a plain view's unqualified
    // names to the database it was created in rather than searching temp
    // first (#9456): a TEMP table that happens to share a source table's
    // name must not shadow it here.
    // The maintenance machinery knows the view by its key, the stored
    // name, which also names its hidden state tables in the root namespace.
    let view_key = resolver.mangle_name(namespace, &normalized_view_name);
    let maintenance_plan =
        resolver.with_view_scope(namespace, normalized_view_name.clone(), || {
            resolver.with_schema(database_id, |_| {
                crate::incremental::vdbe_maintenance::plan_view(
                    &view_key,
                    select_stmt,
                    resolver,
                    &connection,
                )
            })
        })?;
    if maintenance_plan.output_arity() != view_columns.len() {
        return Err(crate::LimboError::InternalError(format!(
            "materialized view result schema has {} columns but its maintenance DAG emits {}",
            view_columns.len(),
            maintenance_plan.output_arity(),
        )));
    }
    let hidden_tables = maintenance_plan
        .hidden_tables()
        .cloned()
        .collect::<Vec<_>>();

    // Create a btree for storing the materialized view state
    // This btree will hold the materialized rows (row_id -> values)
    let view_root = Scope::new(program).run(NewBtree {
        db: database_id,
        flags: CreateBTreeFlags::new_table(),
    });

    // Create a proper BTreeTable for the cursor with the actual view columns
    let view_table = Arc::new(BTreeTable::new(
        0, // root_page, will be set to actual root page after creation
        normalized_view_name.clone(),
        crate::alloc::vec![], // primary_key_columns — materialized views use implicit rowid
        view_columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));

    // Open the view's btree, for the write of its rows during population
    let cx = &mut Scope::new(program);
    let view_storage = cx.run(OpenPlainTable {
        table: view_table,
        db: database_id,
        root: Root::Of(view_root),
    });

    // Clear any existing data in the btree
    // This is important because if we're reusing a page that previously held
    // a materialized view, there might be old data still there
    // We need to start with a clean slate
    cx.run(DeleteRows {
        table: &view_storage,
        tests: vec![],
        or_tests: None,
        reads: Reads::EachBeforeItsTest,
        rowid: RowidRead::No,
        filler: Filler::None,
        stop: Stop::AtTheEnd,
        capture: None,
    })?;

    let cmd_context = CmdContext::new(&connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateMaterializedView(CreateMaterializedView {
            namespace: namespace.id,
            name: &normalized_view_name,
            written_name: &view_name.name,
            columns,
            select: select_stmt,
            root: view_root,
        }),
    )?;

    // Create the version marker and node-owned operator storage described by
    // the maintenance plan. Stateful tables expose a primary-key index used by
    // codegen; the marker only persists compatibility metadata. They are
    // engine tables, so their sqlite_schema rows are written here and not by
    // the catalog.
    let schema_table = statement_schema_table(program, &cmd_context);
    let cx = &mut Scope::new(program);
    // The row of the view has the name as the statement wrote it.
    let mut parse_schema_names = vec![escape_sql_string_literal(
        &resolver.mangle_name(namespace, view_name.name.as_str()),
    )];
    for hidden in &hidden_tables {
        let table_root = cx.run(NewBtree {
            db: database_id,
            flags: CreateBTreeFlags::new_table(),
        });
        add_schema_row(
            cx,
            &schema_table,
            None,
            SchemaRow {
                entry_type: SchemaEntryType::Table,
                name: &hidden.table_name,
                tbl_name: &hidden.table_name,
                root_page: Value::Of(table_root),
                sql: Some(hidden.create_sql.clone()),
            },
        )?;

        parse_schema_names.push(escape_sql_string_literal(&hidden.table_name));
        if hidden.primary_key_index {
            let index_root = cx.run(NewBtree {
                db: database_id,
                flags: CreateBTreeFlags::new_index(),
            });
            let index_name = format!(
                "{}{}_1",
                PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX, &hidden.table_name
            );
            add_schema_row(
                cx,
                &schema_table,
                None,
                SchemaRow {
                    entry_type: SchemaEntryType::Index,
                    name: &index_name,
                    tbl_name: &hidden.table_name,
                    root_page: Value::Of(index_root),
                    sql: None,
                },
            )?;
            parse_schema_names.push(escape_sql_string_literal(&index_name));
        }
    }

    // Parse schema to load the new view (and its state table, if any)
    let where_clause = parse_schema_names
        .iter()
        .map(|name| format!("name = '{name}'"))
        .collect::<Vec<_>>()
        .join(" OR ");
    Scope::new(program).run(ReloadSchemaRows {
        db: database_id,
        filter: Some(where_clause),
        trigger_target_db: None,
    });

    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    Scope::new(program).run(SetSchemaCookie {
        db: database_id,
        value: (schema_version + 1) as i32,
        flag: CookieFlag::None,
    });

    // Populate the materialized view
    Scope::new(program).run(FillMaterializedView {
        view: view_key,
        table: &view_storage,
    });

    program.epilogue(resolver.schema());
    Ok(())
}

fn validate_create_view(
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    namespace: NamespaceRef,
    view_name: &ast::Name,
    normalized_view_name: &str,
) -> Result<()> {
    // Check if view already exists. A broken view (unparseable sqlite_schema
    // row) also counts: creating over it would produce a duplicate row, so
    // the user must DROP VIEW it first.
    if resolver.with_schema(namespace.database_id, |s| {
        s.get_view(namespace.id, normalized_view_name).is_some()
            || s.materialized_view_exists(namespace.id, normalized_view_name)
            || s.is_broken_view(namespace.id, normalized_view_name)
    }) {
        return Err(crate::LimboError::ParseError(format!(
            "view {} already exists",
            crate::util::identifier_token_for_error(view_name)
        )));
    }
    if is_reserved_object_name(
        resolver.catalog.dialect.supports_namespaces(),
        normalized_view_name,
    ) && !connection.is_nested_stmt()
    {
        bail_parse_error!("Object name reserved for internal use: {normalized_view_name}",);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn translate_create_view(
    view_name: &ast::QualifiedName,
    resolver: &Resolver,
    select_stmt: &ast::Select,
    columns: &[ast::IndexedColumn],
    temporary: bool,
    if_not_exists: bool,
    connection: &Arc<crate::Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // TEMP views always live in the temp schema. The parser rejects
    // CREATE TEMP VIEW with a database name other than "temp".
    let namespace = if temporary {
        NamespaceRef::root_of(crate::TEMP_DB_ID)
    } else {
        resolver.resolve_namespace_for_create(view_name)?
    };
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;
    let normalized_view_name = normalize_ident(view_name.name.as_str());

    if schema::relation_name_is_taken(resolver, namespace, &normalized_view_name, if_not_exists)? {
        return Ok(());
    }
    if if_not_exists
        && resolver.with_schema(database_id, |s| {
            s.get_view(namespace.id, &normalized_view_name).is_some()
                || s.materialized_view_exists(namespace.id, &normalized_view_name)
                || s.is_broken_view(namespace.id, &normalized_view_name)
        })
    {
        return Ok(());
    }

    validate_create_view(
        connection,
        resolver,
        namespace,
        &view_name.name,
        &normalized_view_name,
    )?;

    // Check for name conflicts with existing schema objects
    if let Some(object_type) = resolver.with_schema(database_id, |s| {
        s.get_object_type(namespace.id, &normalized_view_name)
    }) {
        // IF NOT EXISTS suppresses errors for table/view conflicts, matching
        // CREATE TABLE IF NOT EXISTS behavior
        if if_not_exists
            && matches!(
                object_type,
                SchemaObjectType::Table | SchemaObjectType::View
            )
        {
            return Ok(());
        }
        // SQLite echoes the new view's name token as written, except when the
        // name clashes with an index, which gets its own message shape.
        let token = crate::util::identifier_token_for_error(&view_name.name);
        return Err(crate::LimboError::ParseError(match object_type {
            SchemaObjectType::Table => format!("table {token} already exists"),
            SchemaObjectType::View => format!("view {token} already exists"),
            SchemaObjectType::Index => format!(
                "there is already an index named {}",
                view_name.name.as_str()
            ),
        }));
    }

    crate::util::validate_select_for_views(select_stmt, resolver, database_id)?;

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateView(CreateView {
            namespace: namespace.id,
            name: &normalized_view_name,
            written_name: &view_name.name,
            columns,
            select: select_stmt,
        }),
    )?;

    // Parse schema to load the new view
    // The row of the view has the name as the statement wrote it.
    let escaped_view_name =
        escape_sql_string_literal(&resolver.mangle_name(namespace, view_name.name.as_str()));
    Scope::new(program).run(ReloadSchemaRows {
        db: database_id,
        filter: Some(format!("name = '{escaped_view_name}'")),
        trigger_target_db: None,
    });

    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    Scope::new(program).run(SetSchemaCookie {
        db: database_id,
        value: (schema_version + 1) as i32,
        flag: CookieFlag::None,
    });

    Ok(())
}

pub fn translate_drop_view(
    resolver: &Resolver,
    view_name: &ast::QualifiedName,
    if_exists: bool,
    connection: &Arc<crate::Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // Unqualified names search the temp schema first, then main, then
    // attached databases, so DROP VIEW finds temp views like SQLite does.
    let normalized_view_name = normalize_ident(view_name.name.as_str());
    let Some(namespace) = resolver.find_existing_table(view_name)? else {
        if if_exists {
            return Ok(());
        }
        return Err(crate::LimboError::ParseError(format!(
            "no such view: {normalized_view_name}"
        )));
    };
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;

    // Check if view exists: regular, materialized, or a broken sqlite_schema
    // row whose stored SQL failed to parse at load time. Broken views have no
    // in-memory representation, but DROP VIEW must still delete their row so
    // affected databases can be cleaned up.
    let (is_regular_view, is_materialized_view, is_broken_view) =
        resolver.with_schema(database_id, |s| {
            (
                s.get_view(namespace.id, &normalized_view_name).is_some(),
                s.materialized_view_exists(namespace.id, &normalized_view_name),
                s.is_broken_view(namespace.id, &normalized_view_name),
            )
        });
    let view_exists = is_regular_view || is_materialized_view || is_broken_view;

    if !view_exists && !if_exists {
        return Err(crate::LimboError::ParseError(format!(
            "no such view: {normalized_view_name}"
        )));
    }

    if !view_exists && if_exists {
        // View doesn't exist but IF EXISTS was specified, nothing to do
        return Ok(());
    }

    if is_materialized_view || is_regular_view {
        let dependent_views = resolver.with_schema(database_id, |s| {
            s.get_dependent_materialized_views(namespace.id, &normalized_view_name)
        });
        if !dependent_views.is_empty() {
            let kind = if is_materialized_view {
                "materialized view"
            } else {
                "view"
            };
            return Err(crate::LimboError::ParseError(format!(
                "cannot drop {kind} \"{normalized_view_name}\": it has dependent materialized view(s): {}",
                dependent_views.join(", ")
            )));
        }
    }

    if is_materialized_view || is_regular_view {
        let kind = if is_materialized_view {
            "materialized view"
        } else {
            "view"
        };
        let dependents =
            dependents_blocking_drop(resolver, connection, namespace, &normalized_view_name);
        if !dependents.is_empty() {
            let shown_name = resolver.with_schema(database_id, |schema| {
                connection.dialect().relation_name_in_messages(
                    connection,
                    schema,
                    namespace.id,
                    &normalized_view_name,
                )
            });
            return Err(crate::LimboError::dependent_objects(
                format!("{kind} {shown_name}"),
                dependents,
            ));
        }
    }

    // If this is a materialized view, we need to destroy its btree as well
    // and also clean up its internal tables (aggregate state, MIN/MAX
    // multiset) — those that exist for its shape.
    let internal_table_names: Vec<String> = if is_materialized_view {
        if let Some(table) = resolver.with_schema(database_id, |s| {
            s.get_table(namespace.id, &normalized_view_name)
        }) {
            if let Some(btree_table) = table.btree() {
                // Destroy the btree for the materialized view
                Scope::new(program).run(DestroyBtree {
                    db: database_id,
                    root: btree_table.root_page,
                });
            }
        } else if let Some(root_page) = resolver.with_schema(database_id, |s| {
            s.incompatible_materialized_view_root(namespace.id, &normalized_view_name)
        }) {
            Scope::new(program).run(DestroyBtree {
                db: database_id,
                root: root_page,
            });
        }

        // Every node-owned hidden state/multiset table of this view, including
        // incompatible older storage versions. They are tables of the root
        // namespace named after the view's key. Ownership parses the complete
        // node/branch suffix so similarly prefixed view names cannot steal
        // each other's state.
        let view_key = resolver.mangle_name(namespace, &normalized_view_name);
        resolver.with_schema(database_id, |s| {
            s.table_names(NamespaceId::ROOT)
                .filter(|table_name| {
                    crate::incremental::view::state_table_belongs_to_view(table_name, &view_key)
                })
                .map(str::to_string)
                .collect::<Vec<String>>()
        })
    } else {
        Vec::new()
    };

    // Destroy the internal tables' btrees and indexes (those that exist).
    for internal_table_name in &internal_table_names {
        let internal_indexes: Vec<_> = resolver.with_schema(database_id, |s| {
            s.get_indices(NamespaceId::ROOT, internal_table_name)
                .cloned()
                .collect()
        });
        for index in &internal_indexes {
            Scope::new(program).run(DestroyBtree {
                db: database_id,
                root: index.root_page,
            });
        }

        if let Some(internal_table) = resolver.with_schema(database_id, |s| {
            s.get_table(NamespaceId::ROOT, internal_table_name)
        }) {
            if let Some(internal_btree) = internal_table.btree() {
                Scope::new(program).run(DestroyBtree {
                    db: database_id,
                    root: internal_btree.root_page,
                });
            }
        }
    }

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropView(DropView {
            namespace: namespace.id,
            name: &normalized_view_name,
        }),
    )?;

    // The tables with the state of a materialized view are engine tables,
    // so their sqlite_schema rows are deleted here and not by the catalog.
    let schema_table = statement_schema_table(program, &cmd_context);
    // Each delete of the statement reads its rowid into this one register.
    let rowid = cmd_context.sqlite_schema_rowid(program);

    // One scan for each state table: it deletes the row of the table and
    // the row of the index of the table.
    let cx = &mut Scope::new(program);
    for dbsp_table_name in &internal_table_names {
        let table_name = cx.run(NewVal(Value::Text(dbsp_table_name.clone())));
        let table_type = cx.run(NewVal("table".into()));
        let index_type = cx.run(NewVal("index".into()));
        let index_name = cx.run(NewVal(Value::Text(format!(
            "{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{dbsp_table_name}_1"
        ))));
        cx.run(DeleteRows {
            table: &schema_table,
            tests: vec![
                Test::equal(sqlite_schema_column::TYPE, table_type).into(),
                Test::equal(sqlite_schema_column::NAME, table_name).into(),
            ],
            or_tests: Some(vec![
                Test::equal(sqlite_schema_column::TYPE, index_type),
                Test::equal(sqlite_schema_column::NAME, index_name),
            ]),
            reads: Reads::AllBeforeTheTests,
            rowid: RowidRead::Into(rowid),
            filler: Filler::None,
            stop: Stop::AtTheEnd,
            capture: None,
        })?;
    }

    // Remove the view from the in-memory schema
    Scope::new(program).run(ChangeSchemaInMemory::DropView {
        db: database_id,
        namespace: namespace.id,
        view_name: normalized_view_name,
    });

    // Update schema version (increment schema cookie)
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    let cx = &mut Scope::new(program);
    // Nothing reads this value. It is here because the bytecode had it
    // before this code moved onto operations.
    cx.run(NewVal(Value::Int((schema_version + 1) as i64)));
    cx.run(SetSchemaCookie {
        db: database_id,
        value: (schema_version + 1) as i32,
        flag: CookieFlag::One,
    });

    program.epilogue(resolver.schema());
    Ok(())
}

/// A description of each object that depends on the table or view `name` of
/// `namespace`, directly or through other objects, nearest first. `name` is
/// normalized.
pub(crate) fn dependents_blocking_drop(
    resolver: &Resolver,
    connection: &Connection,
    namespace: NamespaceRef,
    name: &str,
) -> Vec<String> {
    if namespace.database_id != crate::MAIN_DB_ID {
        return Vec::new();
    }
    let namespace_being_dropped = connection.namespace_being_dropped();
    resolver.with_schema(namespace.database_id, |schema| {
        resolver
            .catalog
            .dialect
            .relation_dependents(schema, namespace.id, name)
            .iter()
            .rev()
            .filter(|dependent| match &dependent.object {
                DependentObject::View { namespace, .. } => {
                    Some(*namespace) != namespace_being_dropped
                }
            })
            .map(|dependent| describe_dependent(connection, schema, dependent))
            .collect()
    })
}

/// A dependent object as PostgreSQL describes it, such as
/// `view v depends on table t`.
pub(crate) fn describe_dependent(
    connection: &Connection,
    schema: &Schema,
    dependent: &Dependent,
) -> String {
    let (depends_on_namespace, depends_on) = &dependent.depends_on;
    let depends_on_kind = if schema.get_view(*depends_on_namespace, depends_on).is_some() {
        "view"
    } else if schema.is_materialized_view(*depends_on_namespace, depends_on) {
        "materialized view"
    } else {
        "table"
    };
    let dialect = connection.dialect();
    let depends_on =
        dialect.relation_name_in_messages(connection, schema, *depends_on_namespace, depends_on);
    match &dependent.object {
        DependentObject::View { namespace, name } => format!(
            "view {} depends on {depends_on_kind} {depends_on}",
            dialect.relation_name_in_messages(connection, schema, *namespace, name)
        ),
    }
}

/// Writes, in front of each table that the body of a new view names without
/// a schema, the schema the name is found in now, so that the view keeps
/// reading that table when the search path changes. A name that no schema
/// has a table for is left as written.
pub(crate) fn bind_table_names(select: &mut ast::Select, resolver: &Resolver) {
    for (qualifier, table) in referenced_tables(select) {
        if qualifier.is_some() {
            continue;
        }
        if let Some(schema_name) = schema_with_table(resolver, &table) {
            qualify_select_table_refs(select, &table, &schema_name);
        }
    }
}

/// The name of the schema of the main database that a statement finds the
/// table or view `table` in when it names it without a schema.
fn schema_with_table(resolver: &Resolver, table: &str) -> Option<String> {
    let unqualified = ast::QualifiedName::single(ast::Name::exact(table.to_string()));
    let namespace = resolver.find_existing_table(&unqualified).ok()??;
    if namespace.database_id != crate::MAIN_DB_ID {
        return None;
    }
    resolver.with_schema(namespace.database_id, |schema| {
        let has_relation = schema.get_table(namespace.id, table).is_some()
            || schema.get_view(namespace.id, table).is_some();
        has_relation
            .then(|| schema.namespace_name(namespace.id).map(str::to_string))
            .flatten()
    })
}

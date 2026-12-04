use crate::namespace::{NamespaceId, NamespaceRef};
use crate::sync::Arc;

use crate::ast;
use crate::{
    bail_parse_error,
    function::{Func, ScalarFunc},
    ops::{
        function_call::{CallFunctionOnValues, Computed},
        plain_rows::{OpenPlainTable, PlainTable, Root},
        schema_change::{CookieFlag, NewBtree, ReloadSchemaRows, SetSchemaCookie},
        stat_rows::{AddIndexStatRow, AddRowCountStat, DeleteStatRows, StartTableStats, StatName},
        NewVal, Scope, Val, Vals, Value,
    },
    schema::{BTreeTable, Index, RESERVED_TABLE_PREFIXES},
    storage::pager::CreateBTreeFlags,
    translate::{
        catalog::CatalogContext,
        emitter::Resolver,
        schema::{add_schema_row, open_schema_table, SchemaEntryType, SchemaRow},
    },
    util::normalize_ident,
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{CmpInsFlags, Insn},
    },
    Result,
};

/// A table paired with an optional specific index to analyze.
type AnalyzeTarget = (Arc<BTreeTable>, Option<Arc<Index>>);

/// Resolve the target database_id and collect analyze targets from the QualifiedName.
///
/// ANALYZE can target:
/// - Nothing (None): analyze all tables in main (database_id = 0)
/// - A database name ("main", "temp", "aux"): analyze all tables in that database
/// - A table name: analyze all indexes on that table
/// - A qualified table name (db.table): analyze in the specified database
/// - An index name: analyze just that index
fn resolve_analyze_targets(
    target_opt: &Option<ast::QualifiedName>,
    resolver: &CatalogContext,
) -> Result<(NamespaceRef, Vec<AnalyzeTarget>)> {
    match target_opt {
        Some(target) => {
            let normalized = normalize_ident(target.name.as_str());

            // If db_name is specified, resolve to that database
            if let Some(db_name) = &target.namespace {
                let namespace = resolver.resolve_namespace(target)?;
                let db_normalized = normalize_ident(db_name.as_str());

                // "ANALYZE db.table" — the name part is the table/index
                // But first check if the name is actually a database name too (shouldn't be with db_name set)
                let targets = resolve_targets_in_db(&normalized, namespace, resolver)?;
                if targets.is_empty() {
                    bail_parse_error!("no such table or index: {}.{}", db_normalized, normalized);
                }
                return Ok((namespace, targets));
            }

            // No db_name — check if the name is a database name first
            if normalized.eq_ignore_ascii_case("main") {
                let namespace = NamespaceRef::root_of(crate::MAIN_DB_ID);
                let targets = collect_all_tables_in_db(namespace, resolver);
                return Ok((namespace, targets));
            }

            // Check if it's the temp or an attached database name
            if let Some(db_id) = resolver
                .namespace_database_id(&normalized)
                .filter(|&db_id| db_id != crate::MAIN_DB_ID)
            {
                let namespace = NamespaceRef::root_of(db_id);
                let targets = collect_all_tables_in_db(namespace, resolver);
                return Ok((namespace, targets));
            }

            // Like SQLite, look the name up as an index before a table, in the
            // same database order as other unqualified names (temp first).
            let index_namespace = resolver
                .find_existing_index(target)?
                .unwrap_or(NamespaceRef::root_of(crate::MAIN_DB_ID));
            if let Some(target) = find_index_target(&normalized, index_namespace, resolver) {
                return Ok((index_namespace, vec![target]));
            }
            let table_namespace = resolver
                .find_existing_table(target)?
                .unwrap_or(NamespaceRef::root_of(crate::MAIN_DB_ID));
            let targets = resolve_targets_in_db(&normalized, table_namespace, resolver)?;
            if targets.is_empty() {
                bail_parse_error!("no such table or index: {}", target.name);
            }
            Ok((table_namespace, targets))
        }
        None => {
            // ANALYZE with no target — analyze all tables in main
            let namespace = NamespaceRef::root_of(crate::MAIN_DB_ID);
            let targets = collect_all_tables_in_db(namespace, resolver);
            Ok((namespace, targets))
        }
    }
}

/// Collect all user tables in the given database.
fn collect_all_tables_in_db(
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Vec<AnalyzeTarget> {
    resolver.with_schema(namespace.database_id, |schema| {
        schema
            .tables(namespace.id)
            .filter_map(|table| {
                let name = table.name();
                if RESERVED_TABLE_PREFIXES.iter().any(|prefix| {
                    name.get(..prefix.len())
                        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
                }) {
                    return None;
                }
                table.btree().map(|bt| (bt, None))
            })
            .collect()
    })
}

/// Resolve a name as a table or index within a specific database.
fn resolve_targets_in_db(
    name: &str,
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Result<Vec<AnalyzeTarget>> {
    // Try as a table first
    let table_opt: Option<Arc<BTreeTable>> = resolver.with_schema(namespace.database_id, |s| {
        s.get_btree_table(namespace.id, name)
    });
    if let Some(table) = table_opt {
        return Ok(vec![(table, None)]);
    }

    if let Some(target) = find_index_target(name, namespace, resolver) {
        return Ok(vec![target]);
    }

    Ok(vec![])
}

fn find_index_target(
    name: &str,
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Option<AnalyzeTarget> {
    resolver.with_schema(namespace.database_id, |schema| {
        schema.indexes(namespace.id).find_map(|index| {
            if !index.name.eq_ignore_ascii_case(name) {
                return None;
            }
            let table = schema.get_btree_table(namespace.id, &index.table_name)?;
            Some((table, Some(index.clone())))
        })
    })
}

pub fn translate_analyze(
    target_opt: Option<ast::QualifiedName>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // Resolve the target database and collect analyze targets.
    let (namespace, analyze_targets) = resolve_analyze_targets(&target_opt, &resolver.catalog)?;
    let database_id = namespace.database_id;

    // Register a write transaction for the target database so that the
    // epilogue emits a Transaction instruction (which starts the MVCC
    // exclusive transaction required by OpenWrite on sqlite_schema).
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;
    program.begin_write_operation()?;

    // This is emitted early because SQLite does, and thus generated VDBE matches a bit closer.
    // Nothing reads the value.
    let _null = Scope::new(program).run(NewVal(Value::Null));

    // After preparing/creating sqlite_stat1, we need to open it for writing. The table
    // and its root page come from the schema, or from the B-tree that this statement makes.
    let stat1_table: Option<Arc<BTreeTable>> = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, "sqlite_stat1")
    });
    let (sqlite_stat1, stat1_root) = if let Some(sqlite_stat1) = stat1_table {
        let root = Root::Page(sqlite_stat1.root_page);
        (sqlite_stat1, root)
    } else {
        // FIXME: Emit ReadCookie 0 3 2
        // FIXME: Emit If 3 +2 0
        // FIXME: Emit SetCookie 0 2 4
        // FIXME: Emit SetCookie 0 5 1

        // See the large comment in schema.rs:translate_create_table about
        // deviating from SQLite codegen, as the same deviation is being done
        // here.
        let table_root = Scope::new(program).run(NewBtree {
            db: database_id,
            flags: CreateBTreeFlags::new_table(),
        });
        let sql = "CREATE TABLE sqlite_stat1(tbl,idx,stat)";
        // The root_page==0 is false, but we don't rely on it, and there's no
        // way to initialize it with a correct value.
        let sqlite_stat1 = Arc::new(BTreeTable::from_stored_sql(
            resolver.catalog.dialect.as_ref(),
            sql,
            0,
            false,
        )?);

        let schema_table = open_schema_table(program, resolver, database_id);

        // Add the table entry to sqlite_schema
        add_schema_row(
            &mut Scope::new(program),
            &schema_table,
            None,
            SchemaRow {
                entry_type: SchemaEntryType::Table,
                name: "sqlite_stat1",
                tbl_name: "sqlite_stat1",
                root_page: Value::Of(table_root),
                sql: Some(sql.to_string()),
            },
        )?;

        let parse_schema_where_clause =
            "tbl_name = 'sqlite_stat1' AND type != 'trigger'".to_string();
        Scope::new(program).run(ReloadSchemaRows {
            db: database_id,
            filter: Some(parse_schema_where_clause),
            trigger_target_db: None,
        });

        // Bump schema cookie so subsequent statements reparse schema.
        let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
        Scope::new(program).run(SetSchemaCookie {
            db: database_id,
            value: schema_version as i32 + 1,
            flag: CookieFlag::None,
        });
        (sqlite_stat1, Root::Of(table_root))
    };

    // Count the number of rows in the target table(s), and insert into sqlite_stat1.
    let stat_table = Scope::new(program).run(OpenPlainTable {
        table: sqlite_stat1,
        db: database_id,
        root: stat1_root,
    });

    for (target_table, target_index) in analyze_targets {
        if !target_table.has_rowid {
            bail_parse_error!("ANALYZE on tables without rowid is not supported");
        }

        // The rows of sqlite_stat1 have the names of tables and indexes as
        // the CREATE statements wrote them, as in SQLite.
        let mangled_table_name = resolver.mangle_name(namespace, target_table.name.as_str());
        let normalized_table_name =
            resolver.mangle_name(namespace, &target_table.name.to_ascii_lowercase());
        let normalized_index_name = target_index
            .as_ref()
            .map(|index| index.name.to_ascii_lowercase());
        let mut cx = Scope::new(program);
        // Remove existing stat rows for this target before inserting fresh ones.
        cx.run(DeleteStatRows {
            table: &stat_table,
            tbl: StatName {
                written: &mangled_table_name,
                normalized: &normalized_table_name,
            },
            idx: target_index
                .as_ref()
                .zip(normalized_index_name.as_deref())
                .map(|(index, normalized)| StatName {
                    written: index.name.as_str(),
                    normalized,
                }),
        });
        let analyzed = cx.run(StartTableStats {
            table: target_table.clone(),
            db: database_id,
            name: mangled_table_name.clone(),
        });
        // Emit index stats for this table (or for a single index target).
        let is_specific_index_target = target_index.is_some();
        let indexes: Vec<Arc<Index>> = match target_index {
            Some(idx) => vec![idx],
            None => resolver.with_schema(database_id, |s| {
                s.get_indices(namespace.id, target_table.name.as_str())
                    .filter(|idx| idx.index_method.is_none()) // skip custom for now
                    .cloned()
                    .collect()
            }),
        };
        // Match SQLite: emit the table-level sqlite_stat1 row only when ANALYZE
        // targets a table and there are no non-partial indexes contributing stats.
        let emit_table_stat =
            !is_specific_index_target && !indexes.iter().any(|index| index.where_clause.is_none());
        if emit_table_stat {
            cx.run(AddRowCountStat {
                stats: &stat_table,
                of: analyzed,
            });
        }
        for index in indexes {
            emit_index_stats(
                program,
                &stat_table,
                &mangled_table_name,
                &index,
                database_id,
            );
        }
    }

    // FIXME: Emit LoadAnalysis
    // FIXME: Emit Expire
    Ok(())
}

/// Emit VDBE code to gather and insert statistics for a single index.
///
/// This uses the stat_init/stat_push/stat_get functions to collect statistics.
/// The bytecode scans the index in sorted order, comparing columns to detect
/// when prefixes change, and calls stat_push with the change index.
///
/// The stat string format is: "total avg1 avg2 avg3"
/// where avgN = ceil(total / distinctN) = average rows per distinct prefix
fn emit_index_stats(
    program: &mut ProgramBuilder,
    stat_table: &PlainTable,
    mangled_table_name: &str,
    index: &Arc<Index>,
    database_id: usize,
) {
    let n_cols = index.columns.len();
    if n_cols == 0 {
        return;
    }

    // Open the index cursor
    let idx_cursor = program.alloc_cursor_id(CursorType::BTreeIndex(index.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id: idx_cursor,
        root_page: index.root_page,
        db: database_id,
    });

    // Allocate registers contiguously for stat_push(accum, chng):
    let reg_accum = program.alloc_register();
    let reg_chng = program.alloc_register();

    // Registers for previous row values and comparison temp
    let reg_prev_base = program.alloc_registers(n_cols);
    let reg_temp = program.alloc_register();

    // Initialize the accumulator with stat_init(n_cols)
    // Reuse reg_chng temporarily for the n_cols argument
    program.emit_insn(Insn::Integer {
        value: n_cols as i64,
        dest: reg_chng,
    });
    Scope::new(program).run(CallFunctionOnValues::new(
        Func::Scalar(ScalarFunc::StatInit),
        Computed::Values(Vals::seam_from_registers(reg_chng, 1)),
        Val::seam_from_register(reg_accum),
    ));

    // Labels for control flow
    let lbl_empty = program.allocate_label();
    let lbl_loop = program.allocate_label();
    let lbl_stat_push = program.allocate_label();

    // We need one label per column for the update_prev jump targets
    let lbl_update_prev: Vec<_> = (0..n_cols).map(|_| program.allocate_label()).collect();

    // Rewind the index cursor; if empty, skip to end
    program.emit_insn(Insn::Rewind {
        cursor_id: idx_cursor,
        pc_if_empty: lbl_empty,
    });

    // First row: set chng=0 and jump to update all prev columns
    program.emit_insn(Insn::Integer {
        value: 0,
        dest: reg_chng,
    });
    program.emit_insn(Insn::Goto {
        target_pc: lbl_update_prev[0],
    });

    // Main loop: compare columns to find change point
    program.preassign_label_to_next_insn(lbl_loop);

    // Set reg_chng = 0, then check each column
    program.emit_insn(Insn::Integer {
        value: 0,
        dest: reg_chng,
    });

    for (i, lbl) in lbl_update_prev.iter().enumerate().take(n_cols) {
        program.emit_insn(Insn::Column {
            cursor_id: idx_cursor,
            column: i,
            dest: reg_temp,
            default: None,
        });
        program.emit_insn(Insn::Ne {
            lhs: reg_temp,
            rhs: reg_prev_base + i,
            target_pc: *lbl,
            flags: CmpInsFlags::default().null_eq(),
            collation: index.columns[i].collation.clone(),
        });
        // If columns match, increment chng and continue to next column
        if i < n_cols - 1 {
            program.emit_insn(Insn::Integer {
                value: (i + 1) as i64,
                dest: reg_chng,
            });
        }
    }

    // All columns equal - chng = n_cols (duplicate row), jump over update section to stat_push
    program.emit_insn(Insn::Integer {
        value: n_cols as i64,
        dest: reg_chng,
    });
    program.emit_insn(Insn::Goto {
        target_pc: lbl_stat_push,
    });

    // Update prev section: emit n_cols consecutive Column instructions that cascade
    // When col i differs from prev, jump here to update prev[i], prev[i+1], ..., prev[n_cols-1]
    for (i, lbl) in lbl_update_prev.iter().enumerate().take(n_cols) {
        program.preassign_label_to_next_insn(*lbl);
        program.emit_insn(Insn::Column {
            cursor_id: idx_cursor,
            column: i,
            dest: reg_prev_base + i,
            default: None,
        });
        // Fall through to next column update, then to stat_push
    }

    program.preassign_label_to_next_insn(lbl_stat_push);
    // The arguments are `reg_accum` and `reg_chng`.
    Scope::new(program).run(CallFunctionOnValues::new(
        Func::Scalar(ScalarFunc::StatPush),
        Computed::Values(Vals::seam_from_registers(reg_accum, 2)),
        Val::seam_from_register(reg_accum),
    ));

    // Next iteration
    program.emit_insn(Insn::Next {
        cursor_id: idx_cursor,
        pc_if_next: lbl_loop,
        fullscan: false,
        is_index: false,
    });

    // stat_get(accum) to get the final stat string
    let reg_stat = program.alloc_register();
    Scope::new(program).run(CallFunctionOnValues::new(
        Func::Scalar(ScalarFunc::StatGet),
        Computed::Values(Vals::seam_from_registers(reg_accum, 1)),
        Val::seam_from_register(reg_stat),
    ));

    // Skip insert if stat is NULL (empty index)
    program.emit_insn(Insn::IsNull {
        reg: reg_stat,
        target_pc: lbl_empty,
    });

    // Insert the row of the index into sqlite_stat1.
    Scope::new(program).run(AddIndexStatRow {
        stats: stat_table,
        tbl: mangled_table_name,
        idx: index.name.as_str(),
        stat: Val::seam_from_register(reg_stat),
    });

    // Label for empty index case, just skip the insert
    program.preassign_label_to_next_insn(lbl_empty);
}

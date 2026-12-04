use super::*;
use crate::ops::{
    coroutine::Producer,
    eval::{Eval, Hoist},
};
use crate::translate::main_loop::{conditions::LoopConditionEmitter, hash::HashProbeSetupEmitter};
use crate::translate::{
    main_loop::close::AutoIndexBuild,
    plan::{self, SubqueryEvalPhase},
    subquery::{materialized_from_clause_subquery_storage, MaterializedFromClauseSubqueryStorage},
};

/// Load the materialized subquery columns that the parent query uses.
///
/// SQLite reads these columns where expressions use them, so it never reads an
/// unused column. A materialized nested join can also omit unused columns.
fn emit_materialized_subquery_result_columns(
    program: &mut ProgramBuilder,
    from_clause_subquery: &crate::schema::FromClauseSubquery,
    used_columns: &crate::translate::plan::ColumnUsedMask,
    cursor_id: CursorID,
    index: Option<&Index>,
) {
    let Some(start_reg) = from_clause_subquery.result_columns_start_reg else {
        return;
    };

    let index_to_table = index.map(|index| {
        let mut source_cols = vec![None; from_clause_subquery.columns.len()];
        for (source_col, idx_col) in index.columns.iter().enumerate() {
            source_cols[idx_col.pos_in_table] = Some(source_col);
        }
        source_cols
    });

    for col_idx in used_columns.iter() {
        let source_col = index_to_table
            .as_ref()
            .map(|source_cols| {
                source_cols[col_idx]
                    .expect("direct materialized subquery index must cover every result column")
            })
            .unwrap_or(col_idx);
        program.emit_insn(Insn::Column {
            cursor_id,
            column: source_col,
            dest: start_reg + col_idx,
            default: None,
        });
    }
}

/// Opens the main loop for each table in the join order, emitting instructions to initialize
/// cursors and perform index seeks as necessary.
pub struct OpenLoop;

impl OpenLoop {
    #[allow(clippy::too_many_arguments)]
    pub fn emit(
        program: &mut ProgramBuilder,
        t_ctx: &mut TranslateCtx,
        table_references: &TableReferences,
        join_order: &[JoinOrderMember],
        predicates: &[WhereTerm],
        temp_cursor_id: Option<CursorID>,
        mode: OperationMode,
        subqueries: &mut [NonFromClauseSubquery],
    ) -> Result<()> {
        let live_table_ids: HashSet<_> = join_order.iter().map(|member| member.table_id).collect();
        for (join_index, join) in join_order.iter().enumerate() {
            let joined_table_index = join.original_idx;
            let table = &table_references.joined_tables()[joined_table_index];
            let row_loop = *t_ctx
                .main_loops
                .get(joined_table_index)
                .expect("table has no loop");
            let next = row_loop.next();

            // For chained anti-joins (e.g. NOT EXISTS t2 AND NOT EXISTS t3),
            // when anti-join N exhausts without a match, execution should continue
            // to anti-join N+1's open_loop (not jump to the body). Resolve the
            // previous anti-join's label_body to the current program offset.
            if join_index > 0 {
                let prev_table_idx = join_order[join_index - 1].original_idx;
                let prev_is_anti = table_references.joined_tables()[prev_table_idx]
                    .join_info
                    .as_ref()
                    .is_some_and(|ji| ji.is_anti());
                if prev_is_anti {
                    if let Some(prev_sa_meta) = t_ctx.meta_semi_anti_joins[prev_table_idx].as_ref()
                    {
                        Scope::new(program).run(PlaceTarget(prev_sa_meta.label_body));
                    }
                }
            }

            // Each OUTER JOIN has a "match flag" that is initially set to false,
            // and is set to true when a match is found for the OUTER JOIN.
            // This is used to determine whether to emit actual columns or NULLs for the columns of the right table.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.keeps_left_rows() {
                    let lj_meta = t_ctx.meta_left_joins[joined_table_index].as_ref().unwrap();
                    Scope::new(program).run(SetFlag {
                        flag: lj_meta.matched,
                        to: false,
                    });
                }
            }

            let (table_cursor_id, index_cursor_id) =
                table.resolve_cursors(program, mode.clone())?;

            // The code that ends the loop reads the started loop here.
            t_ctx.main_loops[joined_table_index] = match &table.op {
                Operation::HashJoin(hash_join_op) => HashProbeSetupEmitter::new(
                    program,
                    t_ctx,
                    table_references,
                    subqueries,
                    predicates,
                    hash_join_op,
                    &mode,
                    table_cursor_id.expect("Probe table must have a cursor"),
                    row_loop,
                    &live_table_ids,
                )
                .emit()?,
                operation => emit_table_read_start(
                    program,
                    t_ctx,
                    table_references,
                    table,
                    operation,
                    joined_table_index,
                    TableReadCursors {
                        table_cursor_id,
                        index_cursor_id,
                        temp_cursor_id,
                    },
                    row_loop,
                )?,
            };

            let condition_fail_target =
                if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                    right_join.row_done
                } else if let Operation::HashJoin(ref hj) = table.op {
                    t_ctx
                        .hash_table_contexts
                        .get(&hj.build_table_idx)
                        .map(|ctx| ctx.labels.next)
                        .expect("should have hash context for build table")
                } else {
                    next
                };
            let scans_unmatched_hash_rows = matches!(table.op, Operation::HashJoin(ref hj) if
                hj.join_type.keeps_unmatched_build_rows());

            if let Some(row_filter) = &table.row_filter {
                emit_row_filter(
                    program,
                    t_ctx,
                    table_references,
                    table,
                    row_filter,
                    condition_fail_target,
                )?;
            }

            // Emit OUTER JOIN conditions (must run before setting match flags).
            LoopConditionEmitter::new(
                program,
                t_ctx,
                table_references,
                join_order,
                predicates,
                join_index,
                condition_fail_target,
                true,
                subqueries,
            )
            .emit()?;

            // Record the right row after its ON terms pass. Later WHERE terms
            // must not change whether this row matched the join.
            if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                let table_cursor_id = table_cursor_id
                    .expect("a RIGHT or FULL JOIN must keep its right table cursor open");
                emit_right_join_match(program, right_join, table_cursor_id);
            }

            // Set the LEFT JOIN match flag. Skip outer hash join probes - they use
            // HashMarkMatched / check_outer instead.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.keeps_left_rows() && !scans_unmatched_hash_rows {
                    let lj_meta = t_ctx.meta_left_joins[joined_table_index].as_ref().unwrap();
                    Scope::new(program).run(PlaceTarget(lj_meta.row_matched));
                    Scope::new(program).run(SetFlag {
                        flag: lj_meta.matched,
                        to: true,
                    });
                }
            }

            // Outer hash joins: mark the build entry as matched.
            if let Operation::HashJoin(ref hj) = table.op {
                if matches!(
                    hj.join_type,
                    HashJoinType::LeftOuter | HashJoinType::FullOuter
                ) {
                    let build_table = &table_references.joined_tables()[hj.build_table_idx];
                    let hash_table_id: usize = build_table.internal_id.into();
                    program.emit_insn(Insn::HashMarkMatched { hash_table_id });

                    // FULL OUTER: also set the probe-side match flag.
                    if matches!(hj.join_type, HashJoinType::FullOuter) {
                        let probe_idx = hj.probe_table_idx;
                        if let Some(lj_meta) = t_ctx.meta_left_joins[probe_idx].as_ref() {
                            Scope::new(program).run(PlaceTarget(lj_meta.row_matched));
                            Scope::new(program).run(SetFlag {
                                flag: lj_meta.matched,
                                to: true,
                            });
                        }
                    }
                }
            }

            // Normal loop execution enters the row body inline. The unmatched
            // right-row scan enters the same body with Gosub.
            if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                Scope::new(program).run(BeginSub {
                    sub: right_join.body,
                    entry: Entry::RunsInPlaceFirst,
                });
            }

            // Emit non-OUTER JOIN conditions.
            let from_outer_join = false;
            LoopConditionEmitter::new(
                program,
                t_ctx,
                table_references,
                join_order,
                predicates,
                join_index,
                condition_fail_target,
                from_outer_join,
                subqueries,
            )
            .emit()?;

            // ANTI-JOIN: all conditions passed means a match was found.
            // Skip the outer row by jumping to the outer loop's Next.
            // label_body is resolved later in emit_loop, right before the body is emitted.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.is_anti() {
                    if let Operation::HashJoin(hj) = &table.op {
                        if hj.join_type != HashJoinType::LeftAnti {
                            unreachable!("anti hash join must use left anti semantics");
                        }
                        let build_table = &table_references.joined_tables()[hj.build_table_idx];
                        let hash_table_id: usize = build_table.internal_id.into();
                        program.emit_insn(Insn::HashMarkMatched { hash_table_id });
                        Scope::new(program).run(Jump(condition_fail_target));
                    } else {
                        let sa_meta = t_ctx.meta_semi_anti_joins[joined_table_index]
                            .as_ref()
                            .expect("anti-join must have SemiAntiJoinMetadata");
                        Scope::new(program).run(Jump(sa_meta.label_next_outer));
                    }
                }
            }

            // Unmatched build rows use this subroutine to enter later loops.
            if let Operation::HashJoin(ref hj) = table.op {
                if hj.join_type.keeps_unmatched_build_rows() {
                    let inner_loops = Scope::new(program).run(DeclareSub);
                    let return_label = Scope::new(program).run(NewTarget);
                    let skip_label = Scope::new(program).run(NewTarget);

                    Scope::new(program).run(Call(inner_loops));
                    Scope::new(program).run(Jump(skip_label));
                    // Subroutine body starts here (inner loops follow)
                    Scope::new(program).run(BeginSub {
                        sub: inner_loops,
                        entry: Entry::CalledOnly,
                    });

                    if let Some(hash_ctx) = t_ctx.hash_table_contexts.get_mut(&hj.build_table_idx) {
                        hash_ctx.inner_loops = Some(inner_loops);
                        hash_ctx.labels.inner_loop_return = Some(return_label);
                        hash_ctx.labels.inner_loop_skip = Some(skip_label);
                    }
                }
            }
        }

        if subqueries.iter().any(|s| {
            !s.has_been_evaluated() && matches!(s.eval_phase, SubqueryEvalPhase::BeforeLoop)
        }) {
            crate::bail_parse_error!(
                "all before-loop subqueries should have already been emitted, but found {} unevaluated subqueries",
                subqueries
                    .iter()
                    .filter(|s| {
                        !s.has_been_evaluated()
                            && matches!(s.eval_phase, SubqueryEvalPhase::BeforeLoop)
                    })
                    .count()
            );
        }

        Ok(())
    }
}

/// Skips the row the loop just read unless it passes the table's row-level
/// security filter. The filter is checked before every other condition of
/// the loop, so no expression of the statement sees a row that fails it.
pub(super) fn emit_row_filter(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_references: &TableReferences,
    table: &JoinedTable,
    row_filter: &Expr,
    condition_fail_target: Target,
) -> Result<()> {
    // Hash joins and multi-index scans read rows outside this loop, and the
    // optimizer does not choose them for a table with a filter.
    turso_assert!(
        matches!(
            table.op,
            Operation::Scan(_) | Operation::Search(_) | Operation::IndexMethodQuery(_)
        ),
        "a table with a row-level security filter is read by a loop that checks it"
    );
    Scope::new(program).run(JumpUnless {
        condition: row_filter,
        tables: table_references,
        resolver: &t_ctx.resolver,
        to: condition_fail_target,
    })
}

/// The cursors one table read uses.
#[derive(Clone, Copy)]
pub(super) struct TableReadCursors {
    pub table_cursor_id: Option<CursorID>,
    pub index_cursor_id: Option<CursorID>,
    /// A cursor that replaces the table or index cursor for the loop, such as
    /// the prebuilt copy that an UPDATE scans.
    pub temp_cursor_id: Option<CursorID>,
}

impl TableReadCursors {
    /// The cursor that the loop over the table steps: the replacement when
    /// there is one, else the index, else the table.
    pub(super) fn stepped_cursor_id(&self) -> CursorID {
        self.temp_cursor_id
            .or(self.index_cursor_id)
            .or(self.table_cursor_id)
            .expect("Either ephemeral or index or table cursor must be opened")
    }
}

/// Start reading one table with `operation`: move to the first row, or jump
/// to the end of `row_loop` when there is none. Gives the started loop, for
/// [super::close::emit_table_read_advance].
///
/// The main loop and the unmatched-row pass of a RIGHT or FULL JOIN both use
/// this, so the two reads of a table emit the same code. A hash join starts
/// its reads in [HashProbeSetupEmitter] instead.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_table_read_start(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    table: &JoinedTable,
    operation: &Operation,
    joined_table_index: usize,
    cursors: TableReadCursors,
    row_loop: RowLoop,
) -> Result<RowLoop> {
    let TableReadCursors {
        table_cursor_id,
        index_cursor_id,
        ..
    } = cursors;
    let row_loop = match operation {
        Operation::Scan(scan) => {
            let row_loop = match (scan, &table.table) {
                (Scan::BTreeTable { iter_dir, .. }, Table::BTree(_)) => {
                    Scope::new(program).run(BeginLoop {
                        of: row_loop,
                        rows: Rows::Scan {
                            cursor: OpenCursor::seam_from_cursor_id(cursors.stepped_cursor_id()),
                            direction: *iter_dir,
                            // An unconstrained scan is a full scan no matter
                            // what it steps: the table, a covering index, or
                            // the prebuilt ephemeral copy an UPDATE scans.
                            // SQLite tags any WHERE loop without a constraint;
                            // constrained loops go through Operation::Search.
                            counted_as: Steps::FullScan,
                        },
                    })?
                }
                (
                    Scan::VirtualTable {
                        idx_num,
                        idx_str,
                        constraints,
                    },
                    Table::Virtual(_),
                ) => Scope::new(program).run(BeginLoop {
                    of: row_loop,
                    rows: Rows::VirtualTable {
                        cursor: OpenCursor::seam_from_cursor_id(
                            table_cursor_id
                                .expect("Virtual tables do not support covering indexes"),
                        ),
                        idx_num: *idx_num,
                        idx_str: idx_str.as_deref(),
                        arguments: constraints,
                        tables: table_references,
                        resolver: &t_ctx.resolver,
                    },
                })?,
                (Scan::Subquery { iter_dir }, Table::FromClauseSubquery(from_clause_subquery)) => {
                    let destination = from_clause_subquery.plan.select_query_destination();
                    match destination {
                        Some(QueryDestination::EphemeralTable { cursor_id, .. }) => {
                            // Materialized CTE - scan the ephemeral table with Rewind/Next
                            let row_loop = Scope::new(program).run(BeginLoop {
                                of: row_loop,
                                rows: Rows::Scan {
                                    cursor: OpenCursor::seam_from_cursor_id(*cursor_id),
                                    direction: *iter_dir,
                                    counted_as: Steps::Search,
                                },
                            })?;
                            emit_materialized_subquery_result_columns(
                                program,
                                from_clause_subquery,
                                &table.col_used_mask,
                                *cursor_id,
                                None,
                            );
                            row_loop
                        }
                        Some(destination) => {
                            let Some(coroutine) = Producer::seam_from_destination(destination)
                            else {
                                unreachable!("Subquery table with unexpected query destination")
                            };
                            turso_assert_eq!(
                                *iter_dir,
                                IterationDirection::Forwards,
                                "coroutine-backed subqueries cannot scan backwards"
                            );
                            // A subquery within the main loop of a parent query has no cursor.
                            // The loop asks the coroutine of the subquery for each row. In
                            // case the subquery is an inner loop, the loop starts the
                            // coroutine again on each iteration of the outer loop.
                            Scope::new(program).run(BeginLoop {
                                of: row_loop,
                                rows: Rows::Coroutine(coroutine),
                            })?
                        }
                        None => {
                            unreachable!("Subquery table with unexpected query destination")
                        }
                    }
                }
                (Scan::RecursiveCteInput, Table::RecursiveCteInput(_)) => {
                    Scope::new(program).run(BeginLoop {
                        of: row_loop,
                        rows: Rows::Current,
                    })?
                }
                _ => unreachable!(
                    "{:?} scan cannot be used with {:?} table",
                    scan, table.table
                ),
            };
            if let Some(table_cursor_id) = table_cursor_id {
                if let Some(index_cursor_id) = index_cursor_id {
                    program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                }
            }
            row_loop
        }
        Operation::Search(search) => {
            let materialized_subquery_storage = match (&table.table, search) {
                (
                    Table::FromClauseSubquery(from_clause_subquery),
                    Search::Seek {
                        index: Some(index), ..
                    },
                ) if index.ephemeral => {
                    materialized_from_clause_subquery_storage(from_clause_subquery)
                }
                _ => None,
            };

            // Open the loop for the index search.
            // Rowid equality point lookups are handled with a SeekRowid instruction which does not loop, since it is a single row lookup.
            match search {
                Search::RowidEq { cmp_expr } => {
                    assert!(
                        !matches!(table.table, Table::FromClauseSubquery(_)),
                        "Subqueries do not support rowid seeks"
                    );
                    let rowid = Scope::new(program).run(Eval {
                        expr: cmp_expr,
                        tables: Some(table_references),
                        resolver: &t_ctx.resolver,
                        hoist: Hoist::Allowed,
                    })?;
                    Scope::new(program).run(BeginLoop {
                        of: row_loop,
                        rows: Rows::RowWithRowid {
                            cursor: OpenCursor::seam_from_cursor_id(
                                table_cursor_id.expect("Search::RowidEq requires a table cursor"),
                            ),
                            rowid,
                        },
                    })?
                }
                Search::Seek {
                    index, seek_def, ..
                } => {
                    // Otherwise, it's an index/rowid scan, i.e. first a seek is performed and then a scan until the comparison expression is not satisfied anymore.
                    let mut bloom_filter = false;
                    if let Some(index) = index {
                        if index.ephemeral
                            && !matches!(
                                materialized_subquery_storage,
                                Some(MaterializedFromClauseSubqueryStorage::DirectIndex)
                            )
                        {
                            // Build auxiliary ephemeral indexes lazily from the row source,
                            // whether it is a base table or a table-backed materialized subquery.
                            let table_has_rowid = if let Table::BTree(btree) = &table.table {
                                btree.has_rowid
                            } else {
                                matches!(&table.table, Table::FromClauseSubquery(_))
                            };
                            let num_seek_keys = seek_def.size(&seek_def.start);
                            let table_columns = if let Table::BTree(btree) = &table.table {
                                Some(btree.columns())
                            } else {
                                None
                            };
                            let AutoIndexResult {
                                use_bloom_filter, ..
                            } = emit_autoindex(
                                program,
                                AutoIndexBuild {
                                    index,
                                    table_cursor_id: table_cursor_id.expect(
                                        "an ephemeral index must have a source table cursor",
                                    ),
                                    index_cursor_id: index_cursor_id
                                        .expect("an ephemeral index must have an index cursor"),
                                    table_has_rowid,
                                    num_seek_keys,
                                    seek_def,
                                    affinity_str: plan::synthesized_seek_affinity_str(
                                        index, seek_def,
                                    )
                                    .as_ref(),
                                    table_columns,
                                    table_ref_id: table.internal_id,
                                    table_references,
                                    resolver: &t_ctx.resolver,
                                },
                            )?;
                            bloom_filter = use_bloom_filter;
                        }
                    }

                    // A table-backed materialized subquery steps its
                    // auxiliary ephemeral index.
                    let seek_cursor_id = if materialized_subquery_storage.is_some() {
                        index_cursor_id.expect("materialized subquery must have index cursor")
                    } else {
                        cursors.stepped_cursor_id()
                    };

                    let row_loop = Scope::new(program).run(BeginLoop {
                        of: row_loop,
                        rows: Rows::Seek(SeekRows {
                            cursor: OpenCursor::seam_from_cursor_id(seek_cursor_id),
                            index: index.as_ref(),
                            seek: seek_def,
                            tables: table_references,
                            resolver: &t_ctx.resolver,
                            probe_bloom_filter: bloom_filter,
                            key_registers: KeyRegisters::OnePerKeyPart,
                        }),
                    })?;

                    if let Some(materialized_subquery_storage) = materialized_subquery_storage {
                        let index_cursor_id = index_cursor_id
                            .expect("materialized subquery seek requires index cursor");
                        let Table::FromClauseSubquery(from_clause_subquery) = &table.table else {
                            unreachable!("materialized subquery seek requires subquery")
                        };
                        match materialized_subquery_storage {
                            MaterializedFromClauseSubqueryStorage::TableBacked => {
                                let table_cursor_id = table_cursor_id
                                    .expect("materialized subquery must have table cursor");
                                program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                                emit_materialized_subquery_result_columns(
                                    program,
                                    from_clause_subquery,
                                    &table.col_used_mask,
                                    table_cursor_id,
                                    None,
                                );
                            }
                            // Expressions read direct index columns when they need them.
                            // Copying all columns here would only write unused registers.
                            MaterializedFromClauseSubqueryStorage::DirectIndex => {}
                        }
                    } else {
                        // Only emit DeferredSeek for non-subquery tables
                        if let Some(index_cursor_id) = index_cursor_id {
                            if let Some(table_cursor_id) = table_cursor_id {
                                // Don't do a btree table seek until it's actually necessary to read from the table.
                                program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                            }
                        }
                    }
                    row_loop
                }
                Search::InSeek { index, source } => {
                    let (row_loop, meta) = emit_in_seek_start(
                        program,
                        table_references,
                        &t_ctx.resolver,
                        index.as_ref(),
                        source,
                        table_cursor_id,
                        index_cursor_id,
                        row_loop,
                    )?;
                    t_ctx.meta_in_seeks[joined_table_index] = Some(meta);
                    row_loop
                }
            }
        }
        Operation::IndexMethodQuery(query) => {
            let index_cursor_id = index_cursor_id.expect("IndexMethod requires a index cursor");
            let row_loop = Scope::new(program).run(BeginLoop {
                of: row_loop,
                rows: Rows::IndexMethod {
                    cursor: OpenCursor::seam_from_cursor_id(index_cursor_id),
                    pattern: query.pattern_idx as i64,
                    arguments: &query.arguments,
                    tables: table_references,
                    resolver: &t_ctx.resolver,
                },
            })?;
            if let Some(table_cursor_id) = table_cursor_id {
                program.emit_deferred_seek(index_cursor_id, table_cursor_id);
            }
            row_loop
        }
        Operation::MultiIndexScan(multi_idx_op) => {
            // Hand-written code starts and ends this loop.
            emit_multi_index_scan_loop(
                program,
                t_ctx,
                table,
                table_references,
                multi_idx_op,
                row_loop.start(),
                row_loop.end(),
            )?;
            row_loop
        }
        Operation::HashJoin(_) => {
            unreachable!("a hash join starts its reads in HashProbeSetupEmitter")
        }
    };
    Ok(row_loop)
}

/// Record one matched right-side row in the exact set and its bloom filter.
///
/// The exact `Found` check avoids duplicate index inserts when several left rows
/// match the same right row. The bloom filter only speeds up the later scan.
fn emit_right_join_match(
    program: &mut ProgramBuilder,
    right_join: &RightJoinMetadata,
    table_cursor_id: CursorID,
) {
    emit_right_join_key(program, right_join, table_cursor_id, None);
    let key_len = right_join.key_len();
    let already_recorded = Scope::new(program).run(NewTarget);
    program.emit_insn(Insn::Found {
        cursor_id: right_join.matched_rows_cursor_id,
        target_pc: already_recorded.seam_to_label(),
        record_reg: right_join.key_start_reg,
        num_regs: key_len,
    });
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(right_join.key_start_reg),
        count: to_u32(key_len),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::IdxInsert {
        cursor_id: right_join.matched_rows_cursor_id,
        record_reg,
        unpacked_start: Some(right_join.key_start_reg),
        unpacked_count: Some(to_u32(key_len)),
        flags: IdxInsertFlags::new(),
    });
    program.emit_insn(Insn::FilterAdd {
        cursor_id: right_join.matched_rows_cursor_id,
        key_reg: right_join.key_start_reg,
        num_keys: key_len,
    });
    Scope::new(program).run(PlaceTarget(already_recorded));
}

/// Read the current right-side row's key into the shared match-key registers.
///
/// SQLite uses the rowid as the identity of a matched right row, or the
/// primary key for a WITHOUT ROWID table. A recursive pseudo-row has a NULL
/// rowid and still follows the same exact-set lookup.
pub(super) fn emit_right_join_key(
    program: &mut ProgramBuilder,
    right_join: &RightJoinMetadata,
    table_cursor_id: CursorID,
    index_cursor_id: Option<CursorID>,
) {
    if let Some(primary_key_columns) = &right_join.primary_key_columns {
        turso_assert!(
            index_cursor_id.is_none(),
            "a WITHOUT ROWID table has no secondary index to drive its loop"
        );
        for (key_position, &column_position) in primary_key_columns.iter().enumerate() {
            program.emit_column_or_rowid(
                table_cursor_id,
                column_position,
                right_join.key_start_reg + key_position,
            );
        }
    } else if let Some(index_cursor_id) = index_cursor_id {
        // The index drives this loop, so its rowid identifies the current row.
        // The table cursor does not move until `DeferredSeek` runs.
        program.emit_insn(Insn::IdxRowId {
            cursor_id: index_cursor_id,
            dest: right_join.key_start_reg,
        });
    } else {
        program.emit_insn(Insn::RowId {
            cursor_id: table_cursor_id,
            dest: right_join.key_start_reg,
        });
    }
}

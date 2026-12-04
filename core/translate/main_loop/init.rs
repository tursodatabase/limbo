use super::*;
use crate::alloc::TursoIteratorExt;
use crate::function::AggFunc;
use crate::ops::{
    query_source::{OpenSource, ReadOnlyVirtualTables},
    Scope,
};
use crate::schema::ident::Ident;
use crate::translate::expr_context::ExprContext;

pub fn init_distinct(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<DistinctCtx> {
    let collations = plan
        .result_columns
        .iter()
        .map(|col| {
            ExprContext::new(Some(&plan.table_references), resolver).expr_collation(&col.expr)
        })
        .collect::<Result<Vec<_>>>()?;
    DistinctCtx::new(program, collations, plan.distinctness.is_ordered())
}

/// First step of Loop emission, opens cursors for all tables and initializes distinct aggregate
/// hash tables. Also emits condition checks for any WHERE clause terms that need to be evaluated
/// before the loop (e.g. those that reference only tables that are on the outermost level of the
/// join order).
pub struct InitLoop;
impl InitLoop {
    #[allow(clippy::too_many_arguments)]
    pub fn emit<'a>(
        program: &mut ProgramBuilder,
        t_ctx: &mut TranslateCtx<'a>,
        tables: &TableReferences,
        aggregates: &mut [Aggregate],
        mode: &OperationMode,
        where_clause: &[WhereTerm],
        join_order: &[JoinOrderMember],
        subqueries: &mut [NonFromClauseSubquery],
    ) -> Result<()> {
        turso_assert_eq!(
            t_ctx.meta_left_joins.len(),
            tables.joined_tables().len(),
            "meta_left_joins length must match tables length"
        );
        turso_assert_eq!(
            t_ctx.meta_right_joins.len(),
            tables.joined_tables().len(),
            "meta_right_joins length must match tables length"
        );

        if matches!(
            &mode,
            OperationMode::INSERT | OperationMode::UPDATE { .. } | OperationMode::DELETE
        ) {
            turso_assert_eq!(tables.joined_tables().len(), 1);
            let changed_table = match mode {
                OperationMode::UPDATE(UpdateRowSource::PrebuiltEphemeralTable {
                    target_table,
                    ..
                }) => target_table.as_ref(),
                _ => &tables.joined_tables()[0],
            };
            let prepared = prepare_cdc_if_necessary(
                program,
                t_ctx.resolver.schema(),
                changed_table.namespace.database_id,
                Some(&changed_table.table.legacy_name()),
            )?;
            if let Some((cdc_cursor_id, _)) = prepared {
                t_ctx.cdc_cursor_id = Some(cdc_cursor_id);
            }
        }

        // Evaluate + range-check percentile direct arguments once, pre-loop.
        // Doing this before the row loop opens means an out-of-range fraction
        // halts the program regardless of how many rows reach the aggregate
        // body (including empty / all-NULL / all-filtered input), matching PG.
        for agg in aggregates
            .iter_mut()
            .filter(|a| matches!(a.func, AggFunc::PercentileCont | AggFunc::PercentileDisc))
        {
            emit_percentile_fraction_check(program, tables, &t_ctx.resolver, agg)?;
        }

        // Initialize distinct aggregates using hash tables
        for agg in aggregates.iter_mut().filter(|agg| agg.is_distinct()) {
            turso_assert_eq!(
                agg.args.len(),
                1,
                "DISTINCT aggregate functions must have exactly one argument"
            );
            let collations =
                vec![ExprContext::new(Some(tables), &t_ctx.resolver).expr_collation(&agg.args[0])?];
            let ordered = agg.distinctness.is_ordered();
            let ctx = DistinctCtx::new(program, collations, ordered)?;
            ctx.emit_reset(program);
            agg.distinctness = Distinctness::Distinct {
                ctx: Some(ctx),
                ordered,
            };
            if !ordered {
                emit_explain!(
                    program,
                    false,
                    crate::translate::eqp::EqpDetail::DistinctAggregate {
                        function: agg.func.to_string(),
                    }
                );
            }
        }
        let mut required_tables: TableMask = join_order
            .iter()
            .map(|member| member.original_idx)
            .try_collect()?;
        for table in tables.joined_tables().iter() {
            let Operation::HashJoin(hash_join_op) = &table.op else {
                continue;
            };
            if t_ctx
                .materialized_build_inputs
                .get(&hash_join_op.build_table_idx)
                .is_some_and(|input| !input.requires_build_table())
            {
                continue;
            }
            required_tables.set(hash_join_op.build_table_idx)?;
        }

        for (table_index, table) in tables.joined_tables().iter().enumerate() {
            if !required_tables.get(table_index) {
                continue;
            }
            // Ensure non-main databases have a Transaction instruction for read access.
            let schema_cookie = t_ctx
                .resolver
                .with_schema(table.namespace.database_id, |s| s.schema_version);
            program.begin_read_on_database(table.namespace.database_id, schema_cookie)?;
            // Initialize bookkeeping for OUTER JOIN
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.keeps_left_rows() {
                    let lj_metadata = LeftJoinMetadata {
                        matched: Scope::new(program).run(DeclareFlag),
                        row_matched: Scope::new(program).run(NewTarget),
                    };
                    t_ctx.meta_left_joins[table_index] = Some(lj_metadata);
                }
                if join_info.keeps_right_rows() {
                    t_ctx.meta_right_joins[table_index] =
                        Some(right_join_metadata(program, table)?);
                }
                let is_hash_anti = matches!(table.op, Operation::HashJoin(ref hj) if
                    hj.join_type == HashJoinType::LeftAnti);
                if join_info.is_semi_or_anti() && !is_hash_anti {
                    let join_idx = join_order
                        .iter()
                        .position(|m| m.original_idx == table_index)
                        .expect("table must be in join_order");
                    let outer_table_idx =
                        find_non_semi_anti_ancestor(join_order, tables.joined_tables(), join_idx);
                    // For hash join probe tables, the `next` of the loop points to the probe
                    // cursor's Next (which advances to the next outer row), but we need
                    // to jump to the HashNext (which advances to the next hash match
                    // for the current outer row). We allocate a fresh label here and
                    // resolve it in close_loop at the right point.
                    let sa_metadata = SemiAntiJoinMetadata {
                        label_body: Scope::new(program).run(NewTarget),
                        label_next_outer: Scope::new(program).run(NewTarget),
                        outer_table_idx,
                    };
                    t_ctx.meta_semi_anti_joins[table_index] = Some(sa_metadata);
                }
            }
            let read_only_virtual_tables = if t_ctx.unsafe_testing {
                ReadOnlyVirtualTables::WritePagesForTesting
            } else {
                ReadOnlyVirtualTables::Refuse
            };
            Scope::new(program).run(OpenSource {
                table,
                mode,
                resolver: &t_ctx.resolver,
                read_only_virtual_tables,
            })?;
        }

        for right_join in t_ctx.meta_right_joins.iter().flatten() {
            // A correlated subquery can run this loop more than once. Clear the
            // old return address before the first path reaches Return.
            Scope::new(program).run(ForgetCaller(right_join.body));
            program.emit_insn(Insn::OpenEphemeral {
                cursor_id: right_join.matched_rows_cursor_id,
                is_table: false,
            });
        }

        for cond in where_clause.iter().filter(|c| {
            c.should_eval_before_loop(join_order, subqueries, Some(tables), &t_ctx.resolver)
        }) {
            Scope::new(program).run(JumpUnless {
                condition: &cond.expr,
                tables,
                resolver: &t_ctx.resolver,
                to: Target::seam_from_label(t_ctx.label_main_loop_end.expect(
                    "main_loop_end label should be set before emitting condition expressions",
                )),
            })?;
        }

        Ok(())
    }
}

/// Allocate the match set and subroutine state for one RIGHT or FULL JOIN.
///
/// SQLite records matched right rowids during the main loop. It scans the same
/// source later and calls the shared result body for each missing rowid.
/// A WITHOUT ROWID table has no rowid, so SQLite records its primary key instead.
fn right_join_metadata(
    program: &mut ProgramBuilder,
    table: &JoinedTable,
) -> Result<RightJoinMetadata> {
    let primary_key_columns = match &table.table {
        Table::BTree(btree) if !btree.has_rowid => Some(
            btree
                .primary_key_columns
                .iter()
                .map(|(name, _)| {
                    btree
                        .get_column(name)
                        .map(|(position, _)| position)
                        .expect("a primary key column must exist in its table")
                })
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    let key_columns = match &primary_key_columns {
        Some(positions) => positions
            .iter()
            .enumerate()
            .map(|(key_position, &column_position)| {
                let name = table.table.columns()[column_position]
                    .name
                    .clone()
                    .unwrap_or_default();
                IndexColumn::new(&name, key_position, CollationSeq::BINARY)
            })
            .try_collect::<crate::alloc::Vec<_>>()?,
        None => crate::alloc::vec![IndexColumn::new("rowid", 0, CollationSeq::BINARY)],
    };
    let key_len = key_columns.len();
    let matched_rows_index = Arc::new(Index {
        name: Ident::new(format!(
            "right_join_matches_{}",
            usize::from(table.internal_id)
        )),
        table_name: table.table.legacy_name(),
        root_page: 0,
        columns: key_columns,
        unique: true,
        ephemeral: true,
        has_rowid: false,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
    });
    Ok(RightJoinMetadata {
        matched_rows_cursor_id: program.alloc_cursor_id(CursorType::BTreeIndex(matched_rows_index)),
        key_start_reg: program.alloc_registers(key_len),
        primary_key_columns,
        body: Scope::new(program).run(DeclareSub),
        row_done: Scope::new(program).run(NewTarget),
    })
}

/// Evaluates and range-checks a percentile aggregate's fraction direct
/// argument. Stores the resulting register in `agg.fraction_reg`; bytecode
/// halts on out-of-range. NULL fractions are allowed (propagated as a NULL
/// result by finalize).
fn emit_percentile_fraction_check(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    resolver: &Resolver,
    agg: &mut crate::translate::plan::Aggregate,
) -> Result<()> {
    use crate::ast::Expr;
    // The fraction must be constant w.r.t. the aggregated rows. Outer
    // (correlated) columns are constant for the inner aggregate and allowed;
    // a subquery may hide an input-column reference, so reject conservatively.
    // This must run before we emit the expression — at this point the cursors
    // for this query's tables aren't open yet, so a local Column or RowId read would
    // panic in translate_expr.
    walk_expr(&agg.args[1], &mut |e: &Expr| -> Result<WalkControl> {
        let invalid = match e {
            Expr::Column { table, .. } | Expr::RowId { table, .. } => {
                matches!(tables.find_table_by_internal_id(*table), Some((false, _)))
            }
            Expr::Subquery(_) | Expr::Exists(_) | Expr::SubqueryResult { .. } => true,
            _ => false,
        };
        if invalid {
            crate::bail_parse_error!(
                "the fraction argument of {}() must be a constant expression that does \
                 not depend on the aggregated rows",
                agg.func
            );
        }
        Ok(WalkControl::Continue)
    })?;

    let fraction_reg = program.alloc_register();
    translate_expr(program, Some(tables), &agg.args[1], fraction_reg, resolver)?;

    // NULL skips the range check and propagates to a NULL result in finalize.
    // Use one scratch register for both bounds: success falls through to `done`
    // via `Le` on the upper bound; failure on either bound jumps to `bad: Halt`.
    let done = Scope::new(program).run(NewTarget);
    let bad = Scope::new(program).run(NewTarget);
    let bound_reg = program.alloc_register();
    program.emit_insn(Insn::IsNull {
        reg: fraction_reg,
        target_pc: done.seam_to_label(),
    });
    program.emit_insn(Insn::Real {
        value: 0.0,
        dest: bound_reg,
    });
    program.emit_insn(Insn::Lt {
        lhs: fraction_reg,
        rhs: bound_reg,
        target_pc: bad.seam_to_label(),
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Real {
        value: 1.0,
        dest: bound_reg,
    });
    program.emit_insn(Insn::Le {
        lhs: fraction_reg,
        rhs: bound_reg,
        target_pc: done.seam_to_label(),
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    Scope::new(program).run(PlaceTarget(bad));
    program.emit_insn(Insn::Halt {
        constraint_info: None,
        err_code: crate::error::SQLITE_ERROR,
        description: "percentile value is not between 0 and 1".to_string(),
        on_error: None,
        description_reg: None,
    });
    Scope::new(program).run(PlaceTarget(done));
    agg.fraction_reg = Some(fraction_reg);
    Ok(())
}

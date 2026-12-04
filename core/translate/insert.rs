use crate::alloc::{TursoFromIterator, TursoIteratorExt};
use crate::ast::{
    self, Expr, InsertBody, OneSelect, QualifiedName, ResolveType, ResultColumn, TriggerEvent,
    TriggerTime, Upsert, UpsertDo, With,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::ops::coroutine::{Coroutine, Producer, RowOfQuery};
use crate::ops::env::{After, WithBindings};
use crate::ops::eval::{Is, JumpIf};
use crate::ops::new_row::{
    CheckGivenRowid, DefaultForm, GenerateAutoincrementRowid, GenerateRowid, KeepLargest,
    ReadSourceValue, ReplaceNullWithDefault, SourceRow, UserFacingValue,
};
use crate::ops::row_loop::{Loop, Rows, Steps};
use crate::ops::row_write::{
    AddIndexEntry, Affinities, BeforeWrite, CdcAfterImage, CdcChange, CdcRow, ChildrenWithKey,
    ConstraintHalt, ContinueAfterConflict, ConvertKey, DeleteCounts, DeleteRow, EntryRowid, Failed,
    FireActions, FireTriggers, FkStep, ForeignKeyReport, ForeignKeysOnDelete, FoundRowid, InIndex,
    IndexKey, IndexLookupForm, Key, KeyOf, NewEntry, NotNullReport, OldRow, OnError, OnIgnore,
    ParentLookup, ProbeRowid, ProbeUniqueIndex, RecordPlace, RowImage, RowRecord, RowSource,
    RowidAliasValue, RowidReport, SameRow, SeekForm, SeekRow, SkipUnlessMember, Via, WriteRow,
};
use crate::ops::sequence_rows::{
    CloseSequenceTable, OpenSequenceTable, ReadSequenceRow, SetSequenceRow,
};
use crate::ops::state::LeaveWhenNull;
use crate::ops::temp_store::{CloseTempTable, CopyRowIn, OpenTempTable, TempTable};
use crate::ops::{
    Block, CopyVal, DeclareVal, Jump, NewTarget, NewVal, OpenCursor, Opens, PlaceTarget, Scope,
    Store, Target, Val, Vals, Value,
};
use crate::schema::ColumnLayout;
use crate::security::permission::Object;
use crate::translate::emitter::gencol;
use crate::translate::emitter::new_values::{emit_input_conversion, StatementValues};
use crate::translate::emitter::RegisterColumn;
use crate::translate::{roles, row_security};
use crate::turso_debug_assert;
use crate::{
    schema::{
        self, BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Index, ResolvedFkRef,
        Table, SQLITE_SEQUENCE_TABLE_NAME,
    },
    sync::Arc,
    translate::{
        emitter::{
            emit_cdc_autocommit_commit, emit_check_constraints, prepare_cdc_if_necessary, Resolver,
        },
        expand::CteScope,
        expr::{
            bind_and_rewrite_expr, bind_returning_row_image, emit_returning_results,
            emit_returning_scan_back, process_returning_clause, translate_expr,
            translate_expr_no_constant_opt, walk_expr, BindScope, NoConstantOptReason,
            ReturningBufferCtx, WalkControl,
        },
        fkeys::child_index_for_fk,
        plan::{
            ColumnMask, ColumnUsedMask, EvalAt, IterationDirection, JoinedTable,
            NonFromClauseSubquery, Operation, ResultSetColumn, TableReferences,
        },
        planner::ROWID_STRS,
        select::translate_insert_source_select,
        stmt_journal::{any_index_or_ipk_has_replace, set_insert_stmt_journal_flags},
        subquery::{
            emit_non_from_clause_subqueries_for_eval_at, emit_non_from_clause_subquery,
            plan_subqueries_from_returning,
        },
        trigger_exec::{get_triggers_including_temp, has_triggers_including_temp},
        upsert::{
            bind_do_update, emit_upsert, resolve_upsert_target, BoundDoUpdate, ResolvedUpsertTarget,
        },
    },
    util::normalize_ident,
    vdbe::{
        affinity::Affinity,
        builder::{
            CursorKey, CursorType, DmlColumnContext, DmlRowForm, ProgramBuilder, ProgramBuilderOpts,
        },
        insn::{to_u32, InsertFlags, Insn, RegisterOrLiteral},
        BranchOffset,
    },
    Connection, Result, VirtualTable,
};
use gencol::compute_generated_columns;
use std::num::NonZeroUsize;
use turso_macros::turso_assert;

/// Validate anything with this insert statement that should throw an early parse error
fn validate(
    table_name: &str,
    resolver: &Resolver,
    _table: &Table,
    namespace: NamespaceRef,
    conn: &Arc<Connection>,
) -> Result<()> {
    // Check if this is a system table that should be protected from direct writes
    if !conn.is_nested_stmt()
        && !conn.is_mvcc_bootstrap_connection()
        && !crate::schema::allow_user_dml(table_name)
    {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    if resolver.table_overlay(namespace, table_name).is_some() {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    // Check if this table has any incompatible dependent views
    // Check if this is a materialized view. Must look up the schema of the
    // table's own database: a table in an attached database can share a name
    // with a materialized view in a different database.
    if resolver.with_schema(namespace.database_id, |s| {
        s.is_materialized_view(namespace.id, table_name)
    }) {
        crate::bail_parse_error!("cannot modify materialized view {}", table_name);
    }
    resolver.with_schema(namespace.database_id, |s| s.with_incompatible_dependent_views(namespace.id, table_name, |views| {
    if !views.is_empty() {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Cannot INSERT into table '{table_name}' because it has incompatible dependent materialized view(s): {}. \n\
             These views were created with a different DBSP version than the current version ({DBSP_CIRCUIT_VERSION}). \n\
             Please DROP and recreate the view(s) before modifying this table.",
            views.iter().map(|view| view.as_str()).collect::<Vec<_>>().join(", "),
        );
    }
    Ok(())
    }))
}

/// Where an INSERT reads its rows from.
enum InsertRows {
    /// The one row of VALUES or DEFAULT VALUES, whose expressions the
    /// statement holds.
    One,
    /// The rows of a coroutine, as the coroutine gives them. `row` holds
    /// each row.
    Coroutine { producer: Producer, row: Vals },
    /// The rows of a coroutine, copied into a temporary table first.
    Copied(TempTable),
}

/// Labels for INSERT loop control flow
pub struct InsertLoopLabels {
    /// Label to jump to when a row is done processing (either inserted or upserted).
    /// The loop over the rows sets it when it starts.
    pub row_done: BranchOffset,
}

#[allow(dead_code)]
pub struct InsertEmitCtx<'a> {
    /// Parent table being inserted into
    pub table: &'a Arc<BTreeTable>,

    /// Index cursors we need to populate for this table
    /// (idx name, root_page, idx cursor id)
    pub idx_cursors: Vec<(String, i64, usize)>,

    /// on conflict, default to ABORT
    pub on_conflict: ResolveType,
    /// The original statement-level ON CONFLICT clause (None = no explicit clause)
    pub statement_on_conflict: Option<ResolveType>,
    /// Arity of the insert values
    pub num_values: usize,
    /// The register to hold the rowid of a conflicting row
    pub conflict_rowid_reg: usize,
    /// The cursor id of the table being inserted into
    pub cursor_id: usize,

    /// The place that ends the statement
    pub halt: Target,
    /// Labels for loop control flow
    pub loop_labels: InsertLoopLabels,

    /// CDC table info
    pub cdc_table: Option<(usize, Arc<BTreeTable>)>,
    /// Autoincrement sequence table info
    pub autoincrement_meta: Option<AutoincMeta>,
    /// The namespace of the table.
    pub namespace: NamespaceRef,
    /// Ephemeral table for buffering RETURNING results.
    /// When present, RETURNING rows are buffered into an ephemeral table during the DML loop,
    /// then scanned back and yielded to the caller after all DML is complete.
    pub returning_buffer: Option<ReturningBufferCtx>,
    /// Ephemeral table of the rowids this statement inserted or updated, used
    /// when a DO UPDATE must fail on such a row (see
    /// [crate::Dialect::upsert_rejects_row_written_by_same_statement]).
    pub written_rowids_cursor_id: Option<usize>,
    /// The source type of each value of a row, in the order of the values.
    pub value_sources: Vec<crate::dialect::CastSource>,
}

impl<'a> InsertEmitCtx<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        table: &'a Arc<BTreeTable>,
        on_conflict: Option<ResolveType>,
        cdc_table: Option<(usize, Arc<BTreeTable>)>,
        num_values: usize,
        namespace: NamespaceRef,
    ) -> Result<Self> {
        // allocate cursor id's for each btree index cursor we'll need to populate the indexes
        let indices: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
            s.get_indices(namespace.id, table.name.as_str())
                .cloned()
                .collect()
        });
        let mut idx_cursors = Vec::new();
        for idx in &indices {
            idx_cursors.push((
                idx.name.as_str().to_string(),
                idx.root_page,
                program.alloc_cursor_index(None, idx)?,
            ));
        }
        let loop_labels = InsertLoopLabels {
            row_done: BranchOffset::Placeholder,
        };
        Ok(Self {
            table,
            idx_cursors,
            on_conflict: on_conflict.unwrap_or(ResolveType::Abort),
            statement_on_conflict: on_conflict,
            conflict_rowid_reg: program.alloc_register(),
            cursor_id: 0, // set later in emit_source_emission
            halt: Scope::new(program).run(NewTarget),
            loop_labels,
            cdc_table,
            num_values,
            autoincrement_meta: None,
            namespace,
            returning_buffer: None,
            written_rowids_cursor_id: None,
            value_sources: Vec::new(),
        })
    }

    /// The write cursor of the table, as a handle for operations.
    pub fn table_cursor(&self) -> OpenCursor {
        OpenCursor::seam_from_cursor_id(self.cursor_id)
    }

    /// The register of the rowid of a conflicting row, as a handle.
    pub fn conflict_rowid(&self) -> Val {
        Val::seam_from_register(self.conflict_rowid_reg)
    }

    /// The place where the work for one row ends, as a handle.
    pub fn row_done(&self) -> Target {
        Target::seam_from_label(self.loop_labels.row_done)
    }

    /// The place that ends the statement, as a handle.
    pub fn halt(&self) -> Target {
        self.halt
    }

    /// The cursor of the CDC table, as a handle, when the connection
    /// captures the changes of this table.
    pub fn cdc_cursor(&self) -> Option<OpenCursor> {
        self.cdc_table
            .as_ref()
            .map(|(cursor_id, _)| OpenCursor::seam_from_cursor_id(*cursor_id))
    }
}

#[allow(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub fn translate_insert(
    resolver: &mut Resolver,
    on_conflict: Option<ResolveType>,
    tbl_name: QualifiedName,
    columns: Vec<ast::Name>,
    mut body: InsertBody,
    mut returning: Vec<ResultColumn>,
    with: Option<With>,
    overriding_system_value: bool,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let opts = ProgramBuilderOpts::new(1, 30, 5);
    program.extend(&opts);

    // Merge INSERT's WITH clause into the SELECT source's WITH clause.
    // For VALUES/DEFAULT VALUES with subqueries, we route through the multi-row
    // path which goes through translate_select and handles CTEs properly.
    // The subqueries of RETURNING and of DO UPDATE can name the CTEs too.
    let cte_scope = with
        .clone()
        .map(|with| CteScope::new(with, None, &[], program))
        .transpose()?;
    if let Some(insert_with) = with {
        if let InsertBody::Select(select, _) = &mut body {
            match &mut select.with {
                Some(select_with) => {
                    // Prepend INSERT's CTEs to SELECT's CTEs
                    let mut merged = insert_with.ctes;
                    merged.append(&mut select_with.ctes);
                    select_with.ctes = merged;
                    select_with.recursive |= insert_with.recursive;
                }
                None => select.with = Some(insert_with),
            }
        } else {
            // WITH clause on INSERT with VALUES or DEFAULT VALUES is not useful
            // e.g. WITH unused AS (SELECT c FROM a) INSERT INTO b VALUES (1, 2, 3)
            // but: we can, and indeed must, just ignore it instead of erroring.
            // leaving this empty else block here for documentation.
        }
    }

    let namespace = resolver.resolve_queried_table(&tbl_name)?;
    let database_id = namespace.database_id;
    let table_name = &tbl_name.name;
    let table = match resolver.with_schema(database_id, |s| {
        s.get_table(namespace.id, table_name.as_str())
    }) {
        Some(table) => table,
        None => crate::bail_parse_error!(
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        ),
    };
    if program.trigger.is_some() && table.virtual_table().is_some() {
        crate::bail_parse_error!("unsafe use of virtual table \"{}\"", tbl_name.name.as_str());
    }
    validate(table_name.as_str(), resolver, &table, namespace, connection)?;
    let lowercase_name = table.legacy_name();
    roles::check_write_privileges(
        resolver,
        connection,
        namespace,
        &lowercase_name,
        ast::Privilege::Insert,
        false,
    )?;
    roles::hide_constraint_values_from_role_without_select(
        program,
        resolver,
        connection,
        namespace,
        &lowercase_name,
    );

    let fk_enabled = connection.foreign_keys_enabled();
    if let Some(virtual_table) = &table.virtual_table() {
        let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
        program.begin_write_on_database(database_id, schema_cookie)?;
        translate_virtual_table_insert(
            program,
            resolver,
            virtual_table.clone(),
            table_name.as_str(),
            namespace,
            columns,
            body,
            returning,
            cte_scope.as_ref(),
            on_conflict,
            connection,
        )?;
        return Ok(());
    }

    let Some(btree_table) = table.btree() else {
        crate::bail_parse_error!(
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        );
    };

    if !overriding_system_value && !connection.writes_stored_values() {
        ensure_no_always_identity_values(&table, &columns, &body)?;
    }
    let BoundInsertResult {
        mut values,
        mut upsert_actions,
        inserting_multiple_rows,
    } = bind_insert(
        program,
        resolver,
        &table,
        &columns,
        &mut body,
        on_conflict.unwrap_or(ResolveType::Abort),
        namespace,
    )?;

    let is_mvcc = connection.mv_store_for_db(database_id).is_some();

    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        database_id,
        Some(&lowercase_name),
    )?;

    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;

    let updates_on_conflict = upsert_actions
        .iter()
        .any(|(_, _, upsert)| matches!(upsert.do_clause, ast::UpsertDo::Set { .. }));
    // Each DO UPDATE arm plans the RETURNING clause again from the clause as
    // written, see bind_do_update.
    let returning_as_written = if updates_on_conflict {
        returning.clone()
    } else {
        Vec::new()
    };
    let (mut table_references, result_columns, mut returning_subqueries) = plan_insert_returning(
        program,
        resolver,
        &table,
        table_name.as_str(),
        namespace,
        &mut returning,
        cte_scope.as_ref(),
        connection,
    )?;
    let reads_columns = updates_on_conflict
        || upsert_actions
            .iter()
            .any(|(_, _, upsert)| upsert.index.is_some())
        || roles::reads_columns_of(
            table_references.joined_tables()[0].internal_id,
            result_columns.iter().map(|column| &column.expr),
            &returning_subqueries,
        )?;
    check_upsert_privileges(
        &table_references,
        &upsert_actions,
        reads_columns,
        resolver,
        connection,
    )?;
    let row_checks = row_security::new_row_checks(
        resolver,
        namespace,
        table_name.as_str(),
        crate::security::policy::Command::Insert,
        reads_columns,
    );
    let upsert_row_checks = if updates_on_conflict {
        crate::translate::row_security::upsert_row_checks(resolver, namespace, table_name.as_str())
    } else {
        Default::default()
    };
    let has_fks = fk_enabled
        && (resolver.with_schema(database_id, |s| {
            s.has_child_fks(namespace.id, table_name.as_str())
        }) || resolver.with_schema(database_id, |s| {
            s.any_resolved_fks_referencing(namespace.id, table_name.as_str())
        }));
    if !btree_table.has_rowid {
        if has_fks {
            crate::bail_parse_error!("foreign keys on WITHOUT ROWID tables are not supported");
        }
        if on_conflict == Some(ResolveType::Replace) || !upsert_actions.is_empty() {
            crate::bail_parse_error!(
                "UPSERT and REPLACE on WITHOUT ROWID tables are not supported"
            );
        }
        if cdc_table.is_some() {
            crate::bail_parse_error!("CDC on WITHOUT ROWID tables is not supported");
        }
        if resolver.with_schema(database_id, |s| {
            !s.get_dependent_materialized_views(namespace.id, btree_table.name.as_str())
                .is_empty()
        }) {
            crate::bail_parse_error!(
                "materialized views on WITHOUT ROWID tables are not supported"
            );
        }
        if resolver.with_schema(database_id, |s| {
            s.get_indices(namespace.id, table_name.as_str())
                .next()
                .is_some()
        }) {
            crate::bail_parse_error!("secondary indexes on WITHOUT ROWID tables are not supported");
        }
    }

    let has_user_provided_rowid = btree_table.has_rowid
        && statement_gives_rowid(
            &table,
            &columns,
            resolver.catalog.dialect.generates_integer_primary_keys(),
        );
    // Build a list of upsert constraints/indexes we need to run preflight
    // checks against, in the proper order of evaluation,
    let constraints = build_constraints_to_check(
        table_name.as_str(),
        &upsert_actions,
        btree_table.has_rowid,
        has_user_provided_rowid,
        resolver,
        namespace,
        btree_table.rowid_alias_conflict_clause,
        on_conflict.is_some(),
    );
    // Like SQLite, code only an upsert arm that some constraint check can jump
    // to, and bind the names of a DO UPDATE arm only then (insert.c
    // sqlite3GenerateConstraintChecks calls upsert.c sqlite3UpsertDoUpdate
    // only for these arms). A non-unique index never conflicts.
    let reachable_upserts: Vec<bool> = (0..upsert_actions.len())
        .map(|position| {
            constraints
                .constraints_to_check
                .iter()
                .any(|(target, handler)| {
                    let can_conflict =
                        !matches!(target, ResolvedUpsertTarget::Index(index) if !index.unique);
                    can_conflict
                        && handler.or(constraints.upsert_catch_all_position) == Some(position)
                })
        })
        .collect();
    let mut do_updates = Vec::with_capacity(upsert_actions.len());
    for ((_, _, upsert), reachable) in upsert_actions.iter_mut().zip(&reachable_upserts) {
        let UpsertDo::Set { sets, where_clause } = &mut upsert.do_clause else {
            do_updates.push(None);
            continue;
        };
        if !reachable {
            do_updates.push(None);
            continue;
        }
        do_updates.push(Some(bind_do_update(
            program,
            resolver,
            connection,
            &mut table_references,
            tbl_name.alias.as_ref().map(|alias| alias.as_str()),
            cte_scope.as_ref(),
            sets,
            where_clause.as_deref_mut(),
            returning_as_written.clone(),
        )?));
    }

    let mut ctx = InsertEmitCtx::new(
        program,
        resolver,
        &btree_table,
        on_conflict,
        cdc_table,
        values.len(),
        namespace,
    )?;
    program
        .flags
        .set_has_statement_conflict(on_conflict.is_some());

    // Open an ephemeral table for buffering RETURNING results.
    // All DML completes before any RETURNING rows are yielded to the caller.
    if !result_columns.is_empty() {
        ctx.returning_buffer = Some(ReturningBufferCtx::open(
            program,
            &btree_table.name.to_ascii_lowercase(),
            &result_columns,
            &table_references,
        )?);
    }

    if resolver
        .catalog
        .dialect
        .upsert_rejects_row_written_by_same_statement()
        && upsert_actions
            .iter()
            .any(|(_, _, upsert)| matches!(upsert.do_clause, UpsertDo::Set { .. }))
    {
        let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(btree_table.clone()));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id,
            is_table: true,
        });
        ctx.written_rowids_cursor_id = Some(cursor_id);
    }

    if ctx.table.has_autoincrement && !is_mvcc {
        init_autoincrement(program, &mut ctx, resolver)?;
    }

    let rows = init_source_emission(
        program,
        &table,
        connection,
        &mut ctx,
        resolver,
        &mut values,
        body,
        &columns,
        &table_references,
        namespace,
    )?;
    let has_upsert = !upsert_actions.is_empty();

    // Set up the program to return result columns if RETURNING is specified
    if !result_columns.is_empty() {
        program.result_columns.clone_from(&result_columns);
    }
    // The steps below run for each row. The rows of a coroutine, or of
    // their copy, are a loop.
    let (notnull_col_exists, has_unique, has_triggers) =
        Scope::new(program).run(Block::new(|cx, epilogue| -> Result<_> {
            let flags = for_each_insert_row(cx, &rows, |cx, row_done| -> Result<_> {
                // Hand-written code of this file and of upsert.rs jumps to the label.
                ctx.loop_labels.row_done = row_done.seam_to_label();
                let program = cx.seam_program();
                let insertion = build_insertion(
                    program,
                    &table,
                    &columns,
                    ctx.num_values,
                    resolver.catalog.dialect.generates_integer_primary_keys(),
                )?;

                translate_rows_and_open_tables(
                    program, resolver, &insertion, &ctx, &values, &rows,
                )?;

                // Emit subqueries for RETURNING clause (uncorrelated subqueries are evaluated once)
                emit_non_from_clause_subqueries_for_eval_at(
                    program,
                    resolver,
                    &mut returning_subqueries,
                    &[],
                    Some(&table_references),
                    EvalAt::BeforeLoop,
                    |_| true,
                )?;

                // The row is now in the registers of `insertion`, as the source gave it. The rest follows
                // the order of sqlite3Insert:
                //   1. BEFORE triggers, which see a converted copy of the row
                //   2. rowid: NewRowid or MustBeInt
                //   3. NOT NULL, conversion to the column types, generated columns
                //   4. CHECK, uniqueness, foreign keys
                //   5. MakeRecord, Insert, AFTER triggers
                let relevant_before_triggers = get_triggers_including_temp(
                    resolver,
                    namespace,
                    TriggerEvent::Insert,
                    TriggerTime::Before,
                    None,
                    &btree_table,
                    connection,
                );
                let has_before_triggers = !relevant_before_triggers.is_empty();
                if has_before_triggers {
                    let new_row = emit_new_row_for_before_triggers(
                        program,
                        resolver,
                        &insertion,
                        &btree_table,
                        has_user_provided_rowid,
                    )?;
                    // Determine the conflict resolution to propagate to triggers:
                    // 1. If there's already an override from UPSERT DO UPDATE context, use it (forces ABORT)
                    // 2. If the INSERT uses an explicit ON CONFLICT clause, propagate it to
                    //    trigger statements (per SQLite semantics, the outer statement's
                    //    conflict resolution overrides the trigger body's)
                    // 3. Otherwise, don't override (use statement's own conflict resolution)
                    let override_conflict = program
                        .trigger_conflict_override
                        .or(ctx.statement_on_conflict);
                    Scope::new(program).run(FireTriggers {
                        triggers: relevant_before_triggers,
                        table: &btree_table,
                        new: Some(new_row),
                        new_form: DmlRowForm::UserFacing,
                        old: None, // No OLD for INSERT
                        override_conflict,
                        on_ignore: OnIgnore::JumpTo(ctx.row_done()),
                        connection,
                        namespace,
                        resolver,
                    })?;
                }

                // The inserted values are the user's values until ENCODE runs below.
                let dml_ctx = DmlColumnContext::from_column_reg_mapping(
                    insertion.col_mappings.iter().map(|cm| {
                        (
                            cm.column,
                            if cm.column.is_rowid_alias() {
                                insertion.key_register()
                            } else {
                                cm.register
                            },
                        )
                    }),
                    None,
                    DmlRowForm::UserFacing,
                );

                // A rowid that the statement gives must be an integer. A NULL rowid, or
                // none, is replaced with a new one.
                let generates_rowid = ctx.table.has_rowid
                    && (insertion.generates_integer_primary_keys
                        || !matches!(insertion.key, InsertionKey::RowidAlias(_)));
                Scope::new(program).run(Block::new(|cx, rowid_ready| -> Result<()> {
                    cx.run(Block::new(|cx, generate| {
                        if has_user_provided_rowid {
                            cx.run(CheckGivenRowid {
                                rowid: insertion.rowid(),
                                when_null: generate,
                                then: rowid_ready,
                            });
                        }
                    }));
                    if generates_rowid {
                        emit_rowid_generation(cx, &ctx, &insertion, resolver, is_mvcc)?;
                    }
                    Ok(())
                }))?;

                // For AUTOINCREMENT tables with an explicit rowid, record it before CHECK
                // constraints. SQLite advances sqlite_sequence even when INSERT OR IGNORE
                // skips the row due to a CHECK failure.
                if has_user_provided_rowid {
                    if is_mvcc && ctx.table.has_autoincrement {
                        // MVCC mode: advance the implicit sequence's disk watermark past
                        // the user-supplied rowid so the next auto-generated rowid is
                        // strictly greater. The helper is a no-op when the explicit
                        // rowid is already <= current watermark.
                        let seq_name = crate::schema::autoincrement_sequence_name(
                            &resolver
                                .mangle_name(ctx.namespace, &ctx.table.name.to_ascii_lowercase()),
                        );
                        let seq = resolver
                            .with_schema(ctx.namespace.database_id, |s| {
                                s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
                            })
                            .ok_or_else(|| {
                                crate::LimboError::InternalError(format!(
                                    "missing implicit sequence for AUTOINCREMENT table \"{}\"",
                                    ctx.table.name.to_ascii_lowercase()
                                ))
                            })?;
                        crate::translate::sequence::emit_disk_advance_past(
                            program,
                            resolver,
                            NamespaceRef::root_of(ctx.namespace.database_id),
                            &seq_name,
                            &seq,
                            insertion.key_register(),
                        )?;
                    } else if let Some(meta) = ctx.autoincrement_meta {
                        Scope::new(program).run(KeepLargest {
                            largest: meta.max_rowid,
                            value: insertion.rowid(),
                        });
                    }
                }
                // An INSERT run by a trigger reads sqlite_sequence from disk, so it cannot
                // see the rowids this statement has used unless they are written first.
                if let Some(meta) = ctx
                    .autoincrement_meta
                    .filter(|meta| meta.trigger_inserts_into_table)
                {
                    emit_write_sqlite_sequence(
                        &mut Scope::new(program),
                        resolver,
                        ctx.namespace.database_id,
                        meta,
                    )?;
                }

                // We need to emit NOT NULL constraints (and their actions) a first time for stored columns,
                // then compute virtual columns, and then emit constraints+actions again for virtual columns
                // only. For example, when running this:
                //
                //   CREATE TABLE t(a NOT NULL DEFAULT 5, b AS (a + 1) NOT NULL);
                //   INSERT OR REPLACE INTO t(a) VALUES(NULL);
                //
                //  We need to do the following steps in order:
                //    1. replace `a` with 5 (the NOT NULL REPLACE action)
                //    2. compute `b`
                //    3. check that `b` isn't null (the NOT NULL constraint)
                //
                // SQLite checks NOT NULL before the STRICT types, unless the table has generated columns:
                // then the row is type checked first, before computing the generated columns. Columns with
                // a custom type are always checked for NOT NULL after encoding, because their NOT NULL
                // check looks at the decoded value.
                //TODO building the type-check table is expensive, we should cache it somehow.
                let maybe_type_check_table = ctx
                    .table
                    .is_strict
                    .then(|| BTreeTable::type_check_table_ref(ctx.table, resolver.schema()));
                let has_custom_type = |column: &Column| {
                    resolver
                        .schema()
                        .column_has_custom_type(column, ctx.table.is_strict)
                };
                let types_checked_first = insertion.has_generated_columns()
                    || resolver.catalog.dialect.converts_values_before_not_null();
                if !types_checked_first {
                    emit_notnulls(
                        &mut Scope::new(program),
                        &ctx,
                        &insertion,
                        resolver,
                        false,
                        |column| !column.is_generated() && !has_custom_type(column),
                    )?;
                }
                let value_sources = match ctx.table.is_strict {
                    true => insert_value_sources(&insertion, &ctx.value_sources, resolver),
                    false => Vec::new(),
                };
                emit_input_conversion(
                    program,
                    resolver,
                    ctx.table,
                    insertion.first_col_register(),
                    &ctx.table.column_layout()?,
                    StatementValues::of_insert(program),
                    &value_sources,
                )?;
                if let Some(type_check_table) = &maybe_type_check_table {
                    if !program.flags.writes_stored_values() {
                        // Encode values for columns with custom types.
                        emit_custom_type_encode(
                            program,
                            resolver,
                            &insertion,
                            &ctx.table.name.to_ascii_lowercase(),
                        )?;
                    }

                    // Post-encode TypeCheck: validate that encode produced the correct storage type (BASE).
                    // We don't check generated columns in this initial pass because their dependencies could
                    // still be REPLACEd.
                    program.emit_insn(Insn::TypeCheck {
                        start_reg: insertion.first_col_register(),
                        count: insertion.num_non_virtual_cols,
                        check_generated: false,
                        table_reference: Arc::clone(type_check_table),
                    });
                }
                emit_notnulls(
                    &mut Scope::new(program),
                    &ctx,
                    &insertion,
                    resolver,
                    true,
                    |column| {
                        !column.is_generated() && (types_checked_first || has_custom_type(column))
                    },
                )?;

                if insertion.has_generated_columns() {
                    compute_generated_columns(
                        program,
                        &ctx.table.columns_topo_sort()?,
                        &dml_ctx.with_form(DmlRowForm::Stored),
                        resolver,
                        &btree_table,
                    )?;

                    if let Some(type_check_table) = maybe_type_check_table {
                        program.emit_insn(Insn::TypeCheck {
                            start_reg: insertion.first_col_register(),
                            count: ctx.table.columns().len(),
                            //TODO here we could eventually type-check only virtual columns and the stored
                            // columns that have NOT NULL REPLACE.
                            check_generated: true,
                            table_reference: type_check_table,
                        });
                    }

                    emit_notnulls(
                        &mut Scope::new(program),
                        &ctx,
                        &insertion,
                        resolver,
                        true,
                        Column::is_generated,
                    )?;
                }

                // Rows that row-level security does not let the role write fail before
                // the CHECK constraints, as in PostgreSQL, and before ON CONFLICT looks
                // for a conflicting row, so that every row proposed is checked.
                crate::translate::row_security::emit_row_checks(
                    program,
                    resolver,
                    &row_checks,
                    &table_references,
                    insertion.key_register(),
                    insertion.col_mappings.iter().map(|m| {
                        let reg = if m.column.is_rowid_alias() {
                            insertion.key_register()
                        } else {
                            m.register
                        };
                        (m.column, reg)
                    }),
                )?;

                // Evaluate CHECK constraints after NOT NULL default substitution and before index mutations.
                let check_halt_on_error = program.constraint_halt_on_error(ctx.on_conflict);
                emit_check_constraints(
                    program,
                    &ctx.table.check_constraints,
                    resolver,
                    ctx.table,
                    insertion.key_register(),
                    insertion.col_mappings.iter().map(|m| {
                        // Rowid alias columns have NULL in their register (the real value
                        // lives in the key register), so point CHECK to the key register.
                        let reg = if m.column.is_rowid_alias() {
                            insertion.key_register()
                        } else {
                            m.register
                        };
                        (m.column, reg)
                    }),
                    connection,
                    ctx.on_conflict,
                    check_halt_on_error,
                    ctx.loop_labels.row_done,
                    &table_references,
                )?;

                // We need to separate index handling and insertion into a `preflight` and a
                // `commit` phase, because in UPSERT mode we might need to skip the actual insertion, as we can
                // have a naked ON CONFLICT DO NOTHING, so if we eagerly insert any indexes, we could insert
                // invalid index entries before we hit a conflict down the line.
                //
                // REPLACE (whether statement-level OR REPLACE or constraint-level ON CONFLICT REPLACE)
                // deletes conflicting rows in preflight; the new index entries are still inserted
                // in the commit phase. It applies to every constraint that no UPSERT clause handles.
                // When there's no statement-level override (e.g. INSERT OR ...), individual
                // constraints keep their DDL modes, so some of them can use REPLACE while others
                // don't. This mixed-mode detection is unnecessary when a statement override exists,
                // because the override applies uniformly to all constraints.
                let has_ddl_replace = ctx.statement_on_conflict.is_none()
                    && resolver.with_schema(ctx.namespace.database_id, |schema| {
                        any_index_or_ipk_has_replace(
                            ctx.table.rowid_alias_conflict_clause,
                            schema
                                .get_indices(ctx.namespace.id, ctx.table.name.as_str())
                                .map(|idx| idx.on_conflict),
                        )
                    });
                let on_replace = matches!(ctx.on_conflict, ResolveType::Replace) || has_ddl_replace;
                let recheck_after_replace_reg = (on_replace && has_fks).then(|| {
                    let reg = program.alloc_register();
                    program.emit_insn(Insn::Integer {
                        value: 0,
                        dest: reg,
                    });
                    reg
                });
                let mut preflight_ctx = PreflightCtx {
                    upsert_actions: &upsert_actions,
                    on_replace,
                    effective_on_conflict: ctx.on_conflict,
                    recheck_after_replace_reg,
                    connection,
                    table_references: &mut table_references,
                };

                // Populate register-to-affinity map so partial index WHERE clauses get
                // correct column affinity during INSERT.
                //
                // Partial index WHEREs use rewrite_partial_index_where which converts
                // column refs to Expr::Register — register_columns handles those.
                //
                // Without this, comparisons like `integer_col < '2'` lose their
                // INTEGER affinity and evaluate under type-ordering rules, producing
                // wrong index entries. Collations likewise: a rewritten reference to a
                // NOCASE column must keep comparing case-insensitively.
                for cm in &insertion.col_mappings {
                    let register_column = RegisterColumn::table_column(
                        cm.column,
                        ctx.table.is_strict,
                        resolver.schema(),
                    );
                    resolver
                        .register_columns
                        .insert(cm.register, register_column);
                }
                resolver
                    .register_columns
                    .insert(insertion.key_register(), RegisterColumn::rowid());

                emit_preflight_constraint_checks(
                    program,
                    &mut ctx,
                    resolver,
                    &insertion,
                    &constraints,
                    &mut preflight_ctx,
                )?;

                // Create and insert the record
                let record = Scope::new(program).run(RowRecord {
                    columns: insertion.col_mappings.iter().map(|m| m.column),
                    first_column: insertion.first_column(),
                    place: RecordPlace::Declared(insertion.record()),
                });

                // The AFTER INSERT triggers fire after the row is written, but the foreign
                // key checks below need to know whether there are any.
                let relevant_after_triggers = get_triggers_including_temp(
                    resolver,
                    namespace,
                    TriggerEvent::Insert,
                    TriggerTime::After,
                    None,
                    &btree_table,
                    connection,
                );
                let has_after_triggers = !relevant_after_triggers.is_empty();

                if has_fks {
                    // The FK checks run before any writes (IdxInsert / Insert), in the
                    // order of SQLite's sqlite3FkCheck: first the parent of the new row,
                    // then the child rows that the new row repairs.
                    //
                    // A single-row insert of an immediate FK halts when the parent is
                    // missing, so no index entry is written. Like SQLite, it counts the
                    // violation instead when something can still insert the parent: a
                    // later row, an AFTER trigger of this row, or, when this INSERT runs
                    // in a trigger, the rest of the statement that fired the trigger.
                    // The count is checked when the statement ends.
                    let runs_in_trigger = program.flags.is_subprogram();
                    let fk_layout = btree_table.column_layout()?;
                    emit_fk_child_insert_checks(
                        program,
                        &btree_table,
                        insertion.first_col_register(),
                        insertion.key_register(),
                        inserting_multiple_rows,
                        has_after_triggers || runs_in_trigger,
                        resolver,
                        namespace,
                        &fk_layout,
                    )?;
                    // The new row repairs the violations of the child rows that reference
                    // its key. A violation of an immediate FK is only counted before this
                    // point by a REPLACE delete, an earlier row, a trigger, or the
                    // statement that fired this trigger. The scan comes before the AFTER
                    // triggers, so it does not find the child rows that they insert: those
                    // rows found their parent and counted no violation.
                    emit_parent_side_fk_decrement_on_insert(
                        program,
                        &btree_table,
                        &insertion,
                        on_replace
                            || inserting_multiple_rows
                            || has_before_triggers
                            || has_after_triggers
                            || runs_in_trigger,
                        resolver,
                        namespace,
                    )?;
                }

                emit_commit_phase(program, resolver, &insertion, &ctx)?;

                resolver.register_columns.clear();

                Scope::new(program).run(WriteRow {
                    cursor: ctx.table_cursor(),
                    rowid: insertion.rowid(),
                    record,
                    // For REPLACE (statement-level or constraint-level), we need to force a seek on the
                    // insert, as we may have already deleted the conflicting row and the cursor is not
                    // guaranteed to be positioned.
                    old_row: OldRow::None {
                        cursor_moved: matches!(ctx.on_conflict, ResolveType::Replace)
                            || has_ddl_replace,
                    },
                    before: BeforeWrite::Nothing,
                    // Runtime change attribution must use the resolved table identity,
                    // not the SQL token spelling (`"t"`, `[t]`, aliases, case, ...).
                    changed_table: &btree_table.name.to_ascii_lowercase(),
                });
                emit_remember_written_rowid(program, &ctx, insertion.key_register());

                // CDC must capture the row right after the INSERT updated the table, before any AFTER
                // trigger or FK action this INSERT fires can write further CDC rows of their own.
                if let Some(cdc) = ctx.cdc_cursor() {
                    let layout = ColumnLayout::from_table(&table)?;
                    let mut cx = Scope::new(program);
                    let after = cx.run(CdcAfterImage {
                        table: &table,
                        first_column: insertion.first_column(),
                        record,
                        rowid: insertion.rowid(),
                        layout: &layout,
                    });
                    cx.run(CdcRow {
                        cdc,
                        change: CdcChange::Insert {
                            rowid: insertion.rowid(),
                            after,
                        },
                        table_name: table_name.as_str(),
                        resolver,
                    })?;
                }

                // RETURNING reads the row before the AFTER triggers run, as in SQLite, so
                // a subquery in it does not see what a trigger writes.
                emit_insert_returning_row(
                    program,
                    resolver,
                    &table_references,
                    &result_columns,
                    &mut returning_subqueries,
                    insertion.first_col_register(),
                    insertion.key_register(),
                    ctx.returning_buffer.as_ref(),
                    &btree_table.column_layout()?,
                )?;

                // Fire AFTER INSERT triggers
                if has_after_triggers {
                    // The NEW row for AFTER triggers. Values are encoded at this point;
                    // the triggers see them decoded.
                    let key_reg = insertion.key_register();
                    let new_row = RowImage::seam_from_registers(
                        insertion
                            .col_mappings
                            .iter()
                            .map(|cm| {
                                if cm.column.is_rowid_alias() {
                                    key_reg
                                } else {
                                    cm.register
                                }
                            })
                            .collect(),
                        key_reg,
                    );
                    // Determine the conflict resolution to propagate to AFTER triggers (same logic as BEFORE)
                    let override_conflict = program
                        .trigger_conflict_override
                        .or(ctx.statement_on_conflict);
                    // RAISE(IGNORE) in an AFTER trigger should only abort the trigger body,
                    // not skip post-row work (FK counters, autoincrement, CDC).
                    Scope::new(program).run(FireTriggers {
                        triggers: relevant_after_triggers,
                        table: &btree_table,
                        new: Some(new_row),
                        new_form: DmlRowForm::Stored,
                        old: None,
                        override_conflict,
                        on_ignore: OnIgnore::EndTriggers,
                        connection,
                        namespace,
                        resolver,
                    })?;
                }

                Scope::new(program).run(Jump(row_done));
                if !upsert_actions.is_empty() {
                    resolve_upserts(
                        program,
                        resolver,
                        &upsert_actions,
                        &reachable_upserts,
                        &mut do_updates,
                        &ctx,
                        &insertion,
                        &table,
                        connection,
                        &mut table_references,
                        &upsert_row_checks,
                    )?;
                }
                // The journal flags of the statement need these facts of the row.
                let notnull_col_exists = insertion.col_mappings.iter().any(|m| {
                    m.column.notnull()
                        && (!insertion.generates_integer_primary_keys || !m.column.is_rowid_alias())
                });
                let has_unique = !constraints.constraints_to_check.is_empty();
                Ok((
                    notnull_col_exists,
                    has_unique,
                    has_before_triggers || has_after_triggers,
                ))
            })?;
            if let InsertRows::Copied(copy) = &rows {
                cx.run(CloseTempTable(copy));
            }
            cx.run(Jump(epilogue));
            Ok(flags)
        }))?;

    emit_epilogue(program, resolver, &ctx)?;

    {
        let has_statement_conflict = ctx.statement_on_conflict.is_some();
        let has_upsert_do_update = upsert_actions
            .iter()
            .any(|(_, _, upsert)| matches!(upsert.do_clause, UpsertDo::Set { .. }));
        let has_returning = !result_columns.is_empty();
        set_insert_stmt_journal_flags(
            program,
            resolver,
            namespace,
            ctx.table,
            has_statement_conflict,
            ctx.on_conflict,
            inserting_multiple_rows,
            has_triggers,
            has_returning,
            has_fks,
            has_upsert,
            has_upsert_do_update,
            btree_table.has_autoincrement,
            notnull_col_exists,
            has_unique,
        );
    }

    program.result_columns = result_columns;
    program.table_references.extend(table_references);
    Ok(())
}

/// Builds the row that BEFORE INSERT triggers see as NEW, in registers of its own, and returns
/// the register of each column followed by the register of the rowid.
fn emit_new_row_for_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
    has_user_provided_rowid: bool,
) -> Result<RowImage> {
    let column_count = insertion.col_mappings.len();
    let new_key_reg = program.alloc_registers(column_count + 1);
    let new_first_col_reg = new_key_reg + 1;

    if has_user_provided_rowid {
        program.emit_insn(Insn::Copy {
            src_reg: insertion.key_register(),
            dst_reg: new_key_reg,
            extra_amount: 0,
        });
        let key_is_given = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: new_key_reg,
            target_pc: key_is_given,
        });
        program.emit_insn(Insn::Integer {
            value: -1,
            dest: new_key_reg,
        });
        program.preassign_label_to_next_insn(key_is_given);
        program.emit_insn(Insn::MustBeInt {
            reg: new_key_reg,
            target_pc: None,
        });
    } else {
        // The rowid is not generated yet. SQLite shows -1 to the trigger.
        program.emit_insn(Insn::Integer {
            value: -1,
            dest: new_key_reg,
        });
    }

    program.emit_insn(Insn::Copy {
        src_reg: insertion.first_col_register(),
        dst_reg: new_first_col_reg,
        extra_amount: insertion.num_non_virtual_cols - 1,
    });
    emit_input_conversion(
        program,
        resolver,
        table,
        new_first_col_reg,
        &table.column_layout()?,
        StatementValues::of_insert(program),
        &[],
    )?;

    let new_registers: Vec<usize> = insertion
        .col_mappings
        .iter()
        .map(|mapping| {
            if mapping.column.is_rowid_alias() {
                new_key_reg
            } else {
                new_first_col_reg + (mapping.register - insertion.first_col_register())
            }
        })
        .collect();
    if insertion.has_generated_columns() {
        let dml_ctx = DmlColumnContext::from_column_reg_mapping(
            insertion
                .col_mappings
                .iter()
                .map(|mapping| mapping.column)
                .zip(new_registers.iter().copied()),
            None,
            DmlRowForm::UserFacing,
        );
        compute_generated_columns(
            program,
            &table.columns_topo_sort()?,
            &dml_ctx,
            resolver,
            table,
        )?;
    }

    Ok(RowImage::seam_from_registers(new_registers, new_key_reg))
}

/// Emits the RETURNING subqueries of an INSERT against the row whose column
/// values start at `reg_columns_start` and whose rowid is in `rowid_reg`.
pub(crate) fn emit_returning_subqueries(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table_references: &TableReferences,
    returning_subqueries: &mut [NonFromClauseSubquery],
    reg_columns_start: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
) -> Result<()> {
    let target_table = table_references
        .joined_tables()
        .first()
        .expect("INSERT RETURNING target table must exist");
    WithBindings {
        after: After::Restore,
        body: |resolver: &mut Resolver<'_>| -> Result<()> {
            bind_returning_row_image(
                program,
                table_references,
                reg_columns_start,
                rowid_reg,
                resolver,
                layout,
            )?;
            for subquery in returning_subqueries
                .iter_mut()
                .filter(|s| !s.has_been_evaluated())
            {
                let rerun_for_target_scan =
                    subquery.reads_table(target_table.namespace, target_table.table.name());
                let subquery_plan = subquery.consume_plan(EvalAt::Loop(0));
                emit_non_from_clause_subquery(
                    program,
                    resolver,
                    *subquery_plan,
                    &subquery.query_type,
                    subquery.correlated || rerun_for_target_scan,
                )?;
            }
            Ok(())
        },
    }
    .run(resolver)
}

pub(crate) fn emit_remember_written_rowid(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    rowid_reg: usize,
) {
    let Some(cursor_id) = ctx.written_rowids_cursor_id else {
        return;
    };
    let empty_record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(rowid_reg),
        count: 0,
        dest_reg: to_u32(empty_record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: cursor_id,
        key_reg: rowid_reg,
        record_reg: empty_record_reg,
        // The rowid comes from the row, not from NewRowid, so the insert has to
        // seek to keep the table's cells in order for the NotExists lookup.
        flag: InsertFlags::new()
            .require_seek()
            .is_ephemeral_table_insert(),
        table_name: ctx.table.name.to_ascii_lowercase(),
    });
}

/// Emits the end of the statement, after its last row.
fn emit_epilogue(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    ctx: &InsertEmitCtx,
) -> Result<()> {
    if let Some(meta) = ctx.autoincrement_meta {
        emit_write_sqlite_sequence(
            &mut Scope::new(program),
            resolver,
            ctx.namespace.database_id,
            meta,
        )?;
        Scope::new(program).run(CloseSequenceTable(meta.seq_cursor));
    }
    emit_cdc_autocommit_commit(
        program,
        resolver,
        ctx.cdc_table
            .as_ref()
            .map(|(cdc_cursor_id, _)| *cdc_cursor_id),
    )?;
    // Emit scan-back loop for buffered RETURNING results.
    // All DML is complete at this point; now yield the buffered rows to the caller.
    // FkCheck must come before the scan-back so that FK violations prevent
    // RETURNING rows from being emitted (matching SQLite behavior).
    if let Some(ref buf) = ctx.returning_buffer {
        program.emit_insn(Insn::FkCheck { deferred: false });
        emit_returning_scan_back(program, buf);
    }
    Scope::new(program).run(PlaceTarget(ctx.halt));
    Ok(())
}

/// Runs `body` for each row of `rows`. `body` gets the place that ends the
/// work for a row.
fn for_each_insert_row<R>(
    cx: &mut Scope,
    rows: &InsertRows,
    body: impl FnOnce(&mut Scope, Target) -> Result<R>,
) -> Result<R> {
    match rows {
        InsertRows::One => cx.run(Block::new(body)),
        InsertRows::Coroutine { producer, .. } => cx
            .run(Loop::new(Rows::CoroutineOnce(*producer), |cx, lp| {
                body(cx, lp.next())
            })),
        InsertRows::Copied(copy) => cx.run(Loop::new(
            Rows::Scan {
                cursor: copy.cursor(),
                direction: IterationDirection::Forwards,
                counted_as: Steps::Search,
            },
            |cx, lp| body(cx, lp.next()),
        )),
    }
}

fn any_trigger_inserts_into(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> bool {
    let inserts_into_table = |schema: &schema::Schema, namespace: NamespaceId| {
        schema
            .triggers(namespace)
            .flat_map(|trigger| trigger.commands.iter())
            .any(|command| {
                matches!(command, ast::TriggerCmd::Insert { tbl_name, .. }
                    if normalize_ident(tbl_name.as_str()).eq_ignore_ascii_case(table_name))
            })
    };
    resolver.with_schema(namespace.database_id, |schema| {
        inserts_into_table(schema, namespace.id)
    }) || (namespace.database_id != crate::TEMP_DB_ID
        && resolver.has_temp_database()
        && resolver.with_schema(crate::TEMP_DB_ID, |schema| {
            inserts_into_table(schema, NamespaceId::ROOT)
        }))
}

/// Writes the largest rowid that the statement used to the row of the table in
/// sqlite_sequence, unless the row holds a value that is as large.
fn emit_write_sqlite_sequence(
    cx: &mut Scope,
    resolver: &Resolver,
    database_id: usize,
    meta: AutoincMeta,
) -> Result<()> {
    if meta.trigger_inserts_into_table {
        reload_autoincrement_state(cx, meta);
    }
    let seq_table = get_valid_sqlite_sequence_table(resolver, database_id)?;
    let affinities = seq_table
        .columns()
        .iter()
        .map(|col| col.affinity().aff_mask())
        .collect::<String>();
    cx.run(Block::new(|cx, done| {
        cx.run(Block::new(|cx, write| {
            cx.run(LeaveWhenNull {
                value: meta.seq_rowid,
                to: write,
            });
            cx.run(JumpIf {
                lhs: meta.max_rowid,
                is: Is::LessOrEqual,
                rhs: meta.seq,
                to: done,
            });
        }));
        cx.run(SetSequenceRow {
            cursor: meta.seq_cursor,
            rowid: meta.seq_rowid,
            name: meta.table_name,
            value: meta.max_rowid,
            affinities,
        });
    }));
    Ok(())
}

// COMMIT PHASE: no preflight jumps happened; emit the actual index writes now
// We re-check partial-index predicates against the NEW image, produce packed records,
// and insert into all applicable indexes, we do not re-probe uniqueness here, as preflight
// already guaranteed non-conflict.
fn emit_commit_phase(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
) -> Result<()> {
    let indices: Vec<_> = resolver.with_schema(ctx.namespace.database_id, |s| {
        s.get_indices(ctx.namespace.id, ctx.table.name.as_str())
            .cloned()
            .collect()
    });
    let new_row = insertion.row_image();
    for index in &indices {
        let idx_cursor_id = ctx
            .idx_cursors
            .iter()
            .find(|(name, _, _)| name == index.name.as_str())
            .map(|(_, _, c_id)| *c_id)
            .expect("no cursor found for index");

        let mut cx = Scope::new(program);
        // Re-evaluate partial predicate on the would-be inserted image
        let member = cx.run(InIndex {
            index,
            row: RowSource::Image {
                row: &new_row,
                table: ctx.table,
            },
            resolver,
        })?;
        // Build [key cols..., rowid] from insertion registers
        cx.run(AddIndexEntry {
            cursor: OpenCursor::seam_from_cursor_id(idx_cursor_id),
            entry: NewEntry::Build {
                index,
                of: KeyOf::Image {
                    row: &new_row,
                    table: ctx.table,
                    rowid_alias: RowidAliasValue::InRowid,
                },
                resolver,
            },
            only_if: member,
        })?;
    }
    Ok(())
}

#[turso_macros::trace_stack]
fn translate_rows_and_open_tables(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
    values: &[Box<Expr>],
    rows: &InsertRows,
) -> Result<()> {
    match rows {
        InsertRows::One => {
            // Single row - populate registers directly
            program.emit_insn(Insn::OpenWrite {
                cursor_id: ctx.cursor_id,
                root_page: RegisterOrLiteral::Literal(ctx.table.root_page),
                db: ctx.namespace.database_id,
            });

            translate_rows_single(program, values, insertion, resolver, ctx.table.is_strict)?;
        }
        InsertRows::Coroutine { row, .. } => translate_rows_multiple(
            program,
            insertion,
            SourceRow::Coroutine(*row),
            resolver,
            ctx.table.is_strict,
        )?,
        InsertRows::Copied(copy) => translate_rows_multiple(
            program,
            insertion,
            SourceRow::Copy(copy.cursor()),
            resolver,
            ctx.table.is_strict,
        )?,
    }

    // Open all the index btrees for writing
    for idx_cursor in ctx.idx_cursors.iter() {
        program.emit_insn(Insn::OpenWrite {
            cursor_id: idx_cursor.2,
            root_page: idx_cursor.1.into(),
            db: ctx.namespace.database_id,
        });
    }
    Ok(())
}

/// Puts a new rowid in the rowid register of `insertion`.
fn emit_rowid_generation(
    cx: &mut Scope,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    resolver: &Resolver,
    is_mvcc: bool,
) -> Result<()> {
    if ctx.table.has_autoincrement && is_mvcc {
        let seq_name = crate::schema::autoincrement_sequence_name(
            &resolver.mangle_name(ctx.namespace, &ctx.table.name.to_ascii_lowercase()),
        );
        let seq = resolver
            .with_schema(ctx.namespace.database_id, |s| {
                s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
            })
            .ok_or_else(|| {
                crate::LimboError::InternalError(format!(
                    "missing implicit sequence for AUTOINCREMENT table \"{}\"",
                    ctx.table.name.to_ascii_lowercase()
                ))
            })?;
        crate::translate::sequence::emit_disk_read_nextval(
            cx.seam_program(),
            resolver,
            NamespaceRef::root_of(ctx.namespace.database_id),
            &seq_name,
            &seq,
            insertion.key_register(),
        )?;
    } else if let Some(meta) = ctx.autoincrement_meta {
        if meta.trigger_inserts_into_table {
            reload_autoincrement_state(cx, meta);
        }
        cx.run(GenerateAutoincrementRowid {
            cursor: ctx.table_cursor(),
            rowid: insertion.rowid(),
            sequence: meta.seq,
            largest: meta.max_rowid,
        });
    } else {
        cx.run(GenerateRowid {
            cursor: ctx.table_cursor(),
            rowid: insertion.rowid(),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn resolve_upserts(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    upsert_actions: &[(ResolvedUpsertTarget, Target, Box<Upsert>)],
    reachable_upserts: &[bool],
    do_updates: &mut [Option<BoundDoUpdate>],
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    table: &Table,
    connection: &Arc<crate::Connection>,
    table_references: &mut TableReferences,
    row_checks: &crate::translate::row_security::UpsertRowChecks,
) -> Result<()> {
    for (((_, handler, upsert), reachable), do_update) in upsert_actions
        .iter()
        .zip(reachable_upserts)
        .zip(do_updates.iter_mut())
    {
        if !reachable {
            continue;
        }
        Scope::new(program).run(PlaceTarget(*handler));

        if let (UpsertDo::Set { sets, where_clause }, Some(do_update)) =
            (&upsert.do_clause, do_update)
        {
            let set_column_names: Vec<_> = sets
                .iter()
                .flat_map(|set| set.col_names.iter().cloned())
                .collect();

            emit_upsert(
                program,
                table,
                ctx,
                insertion,
                sets.as_slice(),
                &set_column_names,
                where_clause.as_deref(),
                do_update,
                resolver,
                connection,
                table_references,
                row_checks,
            )?;
        } else {
            // UpsertDo::Nothing case
            Scope::new(program).run(Jump(ctx.row_done()));
        }
    }
    Ok(())
}

fn get_valid_sqlite_sequence_table(
    resolver: &Resolver,
    database_id: usize,
) -> Result<Arc<BTreeTable>> {
    let Some(seq_table) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
    }) else {
        crate::bail_corrupt_error!("missing sqlite_sequence table");
    };

    if !seq_table.has_rowid {
        crate::bail_corrupt_error!("malformed sqlite_sequence: table must have rowid");
    }

    if seq_table.columns().len() != 2 {
        crate::bail_corrupt_error!(
            "malformed sqlite_sequence: expected 2 columns, got {}",
            seq_table.columns().len()
        );
    }

    let col0_name = seq_table.columns()[0].name.as_deref();
    let col1_name = seq_table.columns()[1].name.as_deref();
    if !matches!(col0_name, Some(name) if name.eq_ignore_ascii_case("name"))
        || !matches!(col1_name, Some(name) if name.eq_ignore_ascii_case("seq"))
    {
        crate::bail_corrupt_error!("malformed sqlite_sequence: expected columns (name, seq)");
    }

    Ok(seq_table)
}

fn init_autoincrement(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &Resolver,
) -> Result<()> {
    open_autoincrement_state(program, ctx, resolver)?;
    let meta = ctx
        .autoincrement_meta
        .expect("AUTOINCREMENT metadata should be initialized");
    let mut cx = Scope::new(program);
    reload_autoincrement_state(&mut cx, meta);
    cx.run(CopyVal {
        from: meta.seq,
        into: meta.max_rowid,
    });
    Ok(())
}

fn open_autoincrement_state(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &Resolver,
) -> Result<()> {
    let seq_table = get_valid_sqlite_sequence_table(resolver, ctx.namespace.database_id)?;
    let mut cx = Scope::new(program);
    let seq_cursor = cx.run(OpenSequenceTable {
        table: seq_table,
        db: ctx.namespace.database_id,
    });
    // A new row of sqlite_sequence gets the table name as the CREATE TABLE
    // statement wrote it, as in SQLite. The read of an existing row replaces
    // this name with the name that the row has.
    let written_name = resolver.mangle_name(ctx.namespace, ctx.table.name.as_str());
    let normalized_name = resolver.mangle_name(ctx.namespace, &ctx.table.name.to_ascii_lowercase());
    let table_name = cx.run(NewVal(Value::Text(written_name.clone())));
    // An older Turso version wrote the row with the normalized name.
    let normalized_table_name =
        (normalized_name != written_name).then(|| cx.run(NewVal(Value::Text(normalized_name))));
    let max_rowid = cx.run(DeclareVal);
    let seq = cx.run(NewVal(Value::Int(0)));
    let seq_rowid = cx.run(NewVal(Value::Null));
    ctx.autoincrement_meta = Some(AutoincMeta {
        seq_cursor,
        seq,
        seq_rowid,
        table_name,
        normalized_table_name,
        max_rowid,
        trigger_inserts_into_table: any_trigger_inserts_into(
            resolver,
            ctx.namespace,
            ctx.table.name.as_str(),
        ),
    });
    Ok(())
}

/// Reads the row of the table in sqlite_sequence again.
fn reload_autoincrement_state(cx: &mut Scope, meta: AutoincMeta) {
    cx.run(ReadSequenceRow {
        cursor: meta.seq_cursor,
        name: meta.table_name,
        normalized_name: meta.normalized_table_name,
        value: meta.seq,
        rowid: meta.seq_rowid,
    });
}

fn emit_notnulls(
    cx: &mut Scope,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    resolver: &Resolver,
    row_is_encoded: bool,
    include_column: impl Fn(&Column) -> bool,
) -> Result<()> {
    for (column_index, column_mapping) in insertion
        .col_mappings
        .iter()
        .enumerate()
        .filter(|(_, m)| m.column.notnull() && include_column(m.column))
    {
        let is_key = column_mapping.column.is_rowid_alias();
        if is_key && insertion.generates_integer_primary_keys {
            continue;
        }

        // Compute effective conflict for this NOT NULL constraint:
        // Statement-level OR clause overrides; otherwise use column's clause.
        let effective = if ctx.statement_on_conflict.is_some() {
            ctx.on_conflict
        } else {
            column_mapping
                .column
                .notnull_conflict_clause
                .unwrap_or(ResolveType::Abort)
        };
        let on_replace = matches!(effective, ResolveType::Replace);
        let on_ignore = matches!(effective, ResolveType::Ignore);

        // If a NOT NULL constraint violation occurs, the REPLACE conflict resolution replaces the NULL value with the default value for that column,
        // or if the column has no default value, then the ABORT algorithm is used
        let column_value = Val::seam_from_register(column_mapping.register);
        if on_replace {
            if let Some(default_expr) = column_mapping.column.default.as_ref() {
                // The statement-level Affinity insn already ran on the
                // original (NULL) value, so the substituted default needs the
                // column affinity applied here or index keys copied from this
                // register keep the default's literal type (e.g. text '5' for
                // an INT column) while MakeRecord converts the table row.
                let affinity = column_mapping.column.affinity();
                cx.run(ReplaceNullWithDefault {
                    value: column_value,
                    default: default_expr,
                    // The input conversion, its type check and ENCODE
                    // already ran on the original (NULL) value, so the
                    // default must go through them here, as a value that the
                    // statement gives does.
                    form: if row_is_encoded && ctx.table.is_strict {
                        DefaultForm::Encoded {
                            column: column_mapping.column,
                            table: ctx.table,
                            first_column: insertion.first_column(),
                            column_index,
                        }
                    } else {
                        DefaultForm::Computed
                    },
                    affinity: (!ctx.table.is_strict && affinity != Affinity::Blob)
                        .then_some(affinity),
                    resolver,
                })?;
            }
            // OR REPLACE but no DEFAULT, fall through to ABORT behavior
        }

        // Determine which register to check: for custom type columns with
        // a DECODE expression, decode the encoded value into a temp register
        // and check the *decoded* value. This prevents "ghost NULLs" where
        // ENCODE produces a non-NULL value but DECODE returns NULL. An array's
        // DECODE runs on its elements, so it never makes the array NULL.
        let has_decode = !column_mapping.column.is_array()
            && resolver
                .schema()
                .column_has_decode(column_mapping.column, ctx.table.is_strict);
        let checked = if has_decode {
            cx.run(UserFacingValue {
                stored: column_value,
                column: column_mapping.column,
                is_strict: ctx.table.is_strict,
                resolver,
            })?
        } else if is_key {
            insertion.rowid()
        } else {
            column_value
        };

        // For IGNORE, skip to the next row if NULL
        if on_ignore {
            cx.run(LeaveWhenNull {
                value: checked,
                to: ctx.row_done(),
            });
        } else {
            let all_regs: Vec<Val> = insertion
                .col_mappings
                .iter()
                .filter(|m| !m.column.is_virtual_generated())
                .map(|m| {
                    Val::seam_from_register(if m.column.is_rowid_alias() {
                        insertion.key_register()
                    } else {
                        m.register
                    })
                })
                .collect();
            let all_names: Vec<String> = insertion
                .col_mappings
                .iter()
                .filter(|m| !m.column.is_virtual_generated())
                .filter_map(|m| m.column.name.clone())
                .collect();
            let table_has_custom_type = ctx.table.columns().iter().any(|column| {
                resolver
                    .schema()
                    .column_has_custom_type(column, ctx.table.is_strict)
            });
            let decode = (row_is_encoded
                && table_has_custom_type
                && resolver.catalog.dialect.constraint_errors_show_values())
            .then_some((resolver, ctx.table.as_ref()));
            cx.run(ConstraintHalt {
                failed: Failed::NotNull {
                    table: ctx.table.name.as_str(),
                    column: column_mapping
                        .column
                        .name
                        .as_deref()
                        .expect("Column name must be present"),
                    value: checked,
                    report: NotNullReport::Row {
                        values: all_regs,
                        names: all_names,
                        decode,
                    },
                },
                on_error: OnError::OfMode(effective),
            })?;
        }
    }
    Ok(())
}

/// Checks the privileges an INSERT needs besides INSERT, as in PostgreSQL:
/// UPDATE for ON CONFLICT DO UPDATE, and SELECT when `reads_columns` says
/// that RETURNING reads the table's columns, ON CONFLICT names the columns
/// that conflict, or DO UPDATE reads the row that conflicts.
fn check_upsert_privileges(
    table_references: &TableReferences,
    upsert_actions: &[(ResolvedUpsertTarget, Target, Box<Upsert>)],
    reads_columns: bool,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let target = &table_references.joined_tables()[0];
    let name = target.table.legacy_name();
    let object = || Object::Table(name.clone());
    let updates = upsert_actions
        .iter()
        .any(|(_, _, upsert)| matches!(upsert.do_clause, ast::UpsertDo::Set { .. }));
    if updates {
        roles::check_privilege(
            resolver,
            connection,
            target.namespace,
            &name,
            ast::Privilege::Update,
            object(),
        )?;
    }
    if reads_columns {
        roles::check_privilege(
            resolver,
            connection,
            target.namespace,
            &name,
            ast::Privilege::Select,
            object(),
        )?;
    }
    Ok(())
}

struct BoundInsertResult {
    #[allow(clippy::vec_box)]
    values: Vec<Box<Expr>>,
    upsert_actions: Vec<(ResolvedUpsertTarget, Target, Box<Upsert>)>,
    inserting_multiple_rows: bool,
}

/// Check if an expression contains a subquery (Subquery, InSelect, or Exists).
/// This is used to detect when single-row VALUES should be routed through the
/// multi-row path which has proper subquery handling.
pub(crate) fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut found_subquery = false;
    let _ = walk_expr(expr, &mut |e| {
        if matches!(
            e,
            Expr::Subquery(_) | Expr::InSelect { .. } | Expr::Exists(_)
        ) {
            found_subquery = true;
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    });
    found_subquery
}

/// Returns an error if the INSERT writes a value other than DEFAULT to a
/// `GENERATED ALWAYS AS IDENTITY` column.
fn ensure_no_always_identity_values(
    table: &Table,
    columns: &[ast::Name],
    body: &InsertBody,
) -> Result<()> {
    if !table
        .columns()
        .iter()
        .any(|column| column.identity == Some(ast::IdentityKind::Always))
    {
        return Ok(());
    }
    let InsertBody::Select(select, _) = body else {
        return Ok(());
    };
    let selects = std::iter::once(&select.body.select).chain(
        select
            .body
            .compounds
            .iter()
            .map(|compound| &compound.select),
    );
    for one_select in selects {
        match one_select {
            OneSelect::Values(rows) => {
                for row in rows {
                    for (position, value) in row.iter().enumerate() {
                        if !matches!(value.as_ref(), Expr::Default) {
                            ensure_value_allowed_at(table, columns, position)?;
                        }
                    }
                }
            }
            OneSelect::Select { .. } => {
                let value_count = if columns.is_empty() {
                    table.columns().len()
                } else {
                    columns.len()
                };
                for position in 0..value_count {
                    ensure_value_allowed_at(table, columns, position)?;
                }
            }
        }
    }
    Ok(())
}

fn ensure_value_allowed_at(table: &Table, columns: &[ast::Name], position: usize) -> Result<()> {
    match insert_target_column(table, columns, position) {
        Some(column) => column.ensure_insert_value_allowed(),
        None => Ok(()),
    }
}

/// Resolve `Expr::Default` in a VALUES row by replacing it with the column's
/// default expression from the schema.
fn resolve_defaults_in_row(
    row: &mut [Box<Expr>],
    table: &Table,
    columns: &[ast::Name],
    resolver: &Resolver,
) {
    let is_strict = table.is_strict();
    for (i, expr) in row.iter_mut().enumerate() {
        if !matches!(expr.as_ref(), Expr::Default) {
            continue;
        }
        *expr = match insert_target_column(table, columns, i) {
            Some(col) => column_default_expr(col, is_strict, resolver),
            None => Box::new(ast::Expr::Literal(ast::Literal::Null)),
        };
    }
}

/// The column that the value at `position` of an INSERT row is written to.
fn insert_target_column<'a>(
    table: &'a Table,
    columns: &[ast::Name],
    position: usize,
) -> Option<&'a Column> {
    if columns.is_empty() {
        return table
            .columns()
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .nth(position);
    }
    columns.get(position).and_then(|name| {
        let name = crate::util::normalize_ident(name.as_str());
        table.get_column_by_name(&name).map(|(_, col)| col)
    })
}

/// The value a column takes when a statement writes DEFAULT to it.
pub(crate) fn column_default_expr(
    column: &Column,
    is_strict: bool,
    resolver: &Resolver,
) -> Box<Expr> {
    column.default.clone().unwrap_or_else(|| {
        if let Ok(Some(resolved)) = resolver.schema().resolve_type(&column.ty_str, is_strict) {
            if let Some(default_expr) = resolved.default_expr() {
                return Box::new(default_expr.clone());
            }
        }
        Box::new(ast::Expr::Literal(ast::Literal::Null))
    })
}

#[turso_macros::trace_stack]
fn bind_insert(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    columns: &[ast::Name],
    body: &mut InsertBody,
    on_conflict: ResolveType,
    namespace: NamespaceRef,
) -> Result<BoundInsertResult> {
    let mut values: Vec<Box<Expr>> = vec![];
    let mut upsert: Option<Box<Upsert>> = None;
    let mut upsert_actions: Vec<(ResolvedUpsertTarget, Target, Box<Upsert>)> = Vec::new();
    let mut inserting_multiple_rows = false;
    match body {
        InsertBody::DefaultValues => {
            // Generate default values for the table.
            // Check column-level default first, then type-level default.
            let is_strict = table.is_strict();
            values = table
                .columns()
                .iter()
                .filter(|c| !c.hidden() && !c.is_generated())
                .map(|c| {
                    c.default.clone().unwrap_or_else(|| {
                        if let Ok(Some(resolved)) =
                            resolver.schema().resolve_type(&c.ty_str, is_strict)
                        {
                            if let Some(default_expr) = resolved.default_expr() {
                                return Box::new(default_expr.clone());
                            }
                        }
                        Box::new(ast::Expr::Literal(ast::Literal::Null))
                    })
                })
                .collect();
        }
        InsertBody::Select(select, upsert_opt) => {
            // Resolve Expr::Default in all VALUES rows before any compilation.
            if let OneSelect::Values(values_expr) = &mut select.body.select {
                for row in values_expr.iter_mut() {
                    resolve_defaults_in_row(row, table, columns, resolver);
                }
            }
            for compound in select.body.compounds.iter_mut() {
                if let OneSelect::Values(values_expr) = &mut compound.select {
                    for row in values_expr.iter_mut() {
                        resolve_defaults_in_row(row, table, columns, resolver);
                    }
                }
            }
            if select.body.compounds.is_empty() {
                match &mut select.body.select {
                    // TODO see how to avoid clone
                    OneSelect::Values(values_expr) if values_expr.len() <= 1 => {
                        if values_expr.is_empty() {
                            crate::bail_parse_error!("no values to insert");
                        }
                        // Check if any VALUES expression contains a subquery.
                        // If so, route through multi-row path which handles subqueries.
                        let has_subquery = values_expr
                            .iter()
                            .any(|row| row.iter().any(|expr| expr_contains_subquery(expr)));
                        if has_subquery {
                            inserting_multiple_rows = true;
                        } else {
                            for expr in values_expr.iter_mut().flat_map(|v| v.iter_mut()) {
                                match expr.as_mut() {
                                    Expr::Id(name) => {
                                        if name.quoted_with('"') && resolver.dqs_dml.is_enabled() {
                                            *expr = Expr::Literal(ast::Literal::String(
                                                name.as_literal(),
                                            ))
                                            .into();
                                        } else {
                                            crate::bail_parse_error!("no such column: {name}");
                                        }
                                    }
                                    Expr::Qualified(first_name, second_name) => {
                                        // an INSERT INTO ... VALUES (...) cannot reference columns
                                        crate::bail_parse_error!(
                                            "no such column: {first_name}.{second_name}"
                                        );
                                    }
                                    _ => {}
                                }
                                bind_and_rewrite_expr(expr, None, &BindScope::default(), resolver)?;
                            }
                            values = values_expr.pop().unwrap_or_else(Vec::new);
                        }
                    }
                    _ => inserting_multiple_rows = true,
                }
            } else {
                inserting_multiple_rows = true;
            }
            upsert = upsert_opt.take();
        }
    }
    program.set_resolve_type(on_conflict);
    while let Some(mut upsert_opt) = upsert.take() {
        let next = upsert_opt.next.take();
        upsert_actions.push((
            // resolve the constrained target for UPSERT in the chain
            resolver.with_schema(namespace.database_id, |s| {
                resolve_upsert_target(s, namespace.id, table, &upsert_opt)
            })?,
            Scope::new(program).run(NewTarget),
            upsert_opt,
        ));
        upsert = next;
    }
    Ok(BoundInsertResult {
        values,
        upsert_actions,
        inserting_multiple_rows,
    })
}

/// Depending on the InsertBody, we begin to initialize the source of the insert values
/// into registers using the following methods:
///
/// Values with a single row, expressions are directly evaluated into registers, so nothing
/// is emitted here, we simply allocate the cursor ID and store the arity.
///
/// Values with multiple rows, we use a coroutine to yield each row into registers directly.
///
/// Select, we use a coroutine to yield each row from the SELECT into registers,
/// materializing into a temporary table if the target table is also read by the SELECT.
///
/// For DefaultValues, we allocate the cursor and extend the empty values vector with either the
/// default expressions registered for the columns, or NULLs, so they can be translated into
/// registers later.
#[allow(clippy::too_many_arguments, clippy::vec_box)]
#[turso_macros::trace_stack]
fn init_source_emission<'a>(
    program: &mut ProgramBuilder,
    table: &Table,
    connection: &Arc<Connection>,
    ctx: &mut InsertEmitCtx<'a>,
    resolver: &Resolver,
    values: &mut Vec<Box<Expr>>,
    body: InsertBody,
    columns: &[ast::Name],
    table_references: &TableReferences,
    namespace: NamespaceRef,
) -> Result<InsertRows> {
    // Check if INSERT triggers exist - if so, we need to use ephemeral table for VALUES with more than one row
    let has_insert_triggers = has_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Insert,
        None,
        ctx.table.as_ref(),
        connection,
    );

    let (num_values, cursor_id, rows) = match body {
        InsertBody::Select(select, _) => {
            // Simple common case of INSERT INTO <table> VALUES (...) without compounds.
            // Note: values.is_empty() check ensures we use the multi-row path when
            // single-row VALUES contains subqueries (values extraction was skipped).
            if !values.is_empty()
                && select.body.compounds.is_empty()
                && matches!(&select.body.select, OneSelect::Values(values) if values.len() <= 1)
            {
                (
                    values.len(),
                    program.alloc_cursor_id_keyed(
                        CursorKey::table(table_references.joined_tables()[0].internal_id),
                        CursorType::BTreeTable(ctx.table.clone()),
                    ),
                    InsertRows::One,
                )
            } else {
                // Multiple rows - use coroutine for value population
                let value_columns: Vec<Option<&Column>> =
                    match ctx.table.is_strict && !program.flags.writes_stored_values() {
                        true => {
                            let value_count = match columns.is_empty() {
                                true => table
                                    .columns()
                                    .iter()
                                    .filter(|c| !c.hidden() && !c.is_generated())
                                    .count(),
                                false => columns.len(),
                            };
                            (0..value_count)
                                .map(|position| insert_target_column(table, columns, position))
                                .collect()
                        }
                        false => Vec::new(),
                    };
                let (producer, row, num_result_cols, value_sources) = emit_insert_select_coroutine(
                    &mut Scope::new(program),
                    select,
                    resolver,
                    connection,
                    &value_columns,
                )?;
                ctx.value_sources = value_sources;
                let cursor_id = program.alloc_cursor_id_keyed(
                    CursorKey::table(table_references.joined_tables()[0].internal_id),
                    CursorType::BTreeTable(ctx.table.clone()),
                );

                // From SQLite
                /* Set useTempTable to TRUE if the result of the SELECT statement
                 ** should be written into a temporary table (template 4).  Set to
                 ** FALSE if each output row of the SELECT can be written directly into
                 ** the destination table (template 3).
                 **
                 ** A temp table must be used if the table being updated is also one
                 ** of the tables being read by the SELECT statement.  Also use a
                 ** temp table in the case of row triggers.
                 */
                let rows = if program.is_table_open(table) || has_insert_triggers {
                    let temp_table = insert_select_temp_table(table, columns, num_result_cols)?;
                    InsertRows::Copied(emit_insert_select_into_temp_table(
                        &mut Scope::new(program),
                        temp_table,
                        producer,
                        row,
                    )?)
                } else {
                    InsertRows::Coroutine { producer, row }
                };
                program.emit_insn(Insn::OpenWrite {
                    cursor_id,
                    root_page: RegisterOrLiteral::Literal(ctx.table.root_page),
                    db: ctx.namespace.database_id,
                });
                (num_result_cols, cursor_id, rows)
            }
        }
        InsertBody::DefaultValues => {
            let storable_columns: Vec<_> = table
                .columns()
                .iter()
                .filter(|c| !c.is_generated())
                .collect();
            let num_values = storable_columns.len();
            let is_strict = table.is_strict();
            values.extend(storable_columns.iter().map(|c| {
                c.default.clone().unwrap_or_else(|| {
                    if let Ok(Some(resolved)) = resolver.schema().resolve_type(&c.ty_str, is_strict)
                    {
                        if let Some(default_expr) = resolved.default_expr() {
                            return Box::new(default_expr.clone());
                        }
                    }
                    Box::new(ast::Expr::Literal(ast::Literal::Null))
                })
            }));
            (
                num_values,
                program.alloc_cursor_id_keyed(
                    CursorKey::table(table_references.joined_tables()[0].internal_id),
                    CursorType::BTreeTable(ctx.table.clone()),
                ),
                InsertRows::One,
            )
        }
    };
    ctx.num_values = num_values;
    ctx.cursor_id = cursor_id;
    if matches!(rows, InsertRows::One) {
        let env = crate::translate::expr::expr_type::TypeEnv::new(None, resolver);
        ctx.value_sources = values
            .iter()
            .map(|value| {
                crate::translate::expr::expr_type::cast_source_of(value, &env, resolver.schema())
            })
            .collect();
    }
    Ok(rows)
}

#[derive(Clone, Copy)]
pub struct AutoincMeta {
    /// The cursor on sqlite_sequence.
    seq_cursor: OpenCursor,
    /// The `seq` of the row of the table in sqlite_sequence, or 0.
    seq: Val,
    /// The rowid of that row, or NULL.
    seq_rowid: Val,
    /// The table name as CREATE TABLE wrote it, or the name that the row of
    /// sqlite_sequence has, when the statement has read the row.
    table_name: Val,
    /// The normalized table name, when it differs from the name as written.
    normalized_table_name: Option<Val>,
    /// The largest rowid that the statement used.
    max_rowid: Val,
    /// A trigger inserts into this table. Such an INSERT runs as its own
    /// program and moves sqlite_sequence on disk, so this statement has to
    /// read sqlite_sequence again before using it.
    trigger_inserts_into_table: bool,
}

pub static ROWID_COLUMN: std::sync::LazyLock<Column> = std::sync::LazyLock::new(|| {
    Column::new(
        None,          // name
        String::new(), // type string
        None,          // default
        None,          // generated
        schema::Type::Integer,
        None,
        ColDef {
            flags: ColDefFlags::PrimaryKey | ColDefFlags::RowIdAlias | ColDefFlags::NotNull,
            ..Default::default()
        },
    )
});

/// Represents how a table should be populated during an INSERT.
#[derive(Debug)]
pub struct Insertion<'a> {
    /// The integer key ("rowid") provided to the VDBE.
    key: InsertionKey<'a>,
    /// Whether a NULL or missing `INTEGER PRIMARY KEY` gets a generated rowid.
    generates_integer_primary_keys: bool,
    /// The column values that will be fed to the MakeRecord instruction to insert the row.
    /// If the table has a rowid alias column, it will also be included in this record,
    /// but a NULL will be stored for it.
    col_mappings: Vec<ColMapping<'a>>,
    /// The register that will contain the record built using the MakeRecord instruction.
    record_reg: usize,
    /// Base register of the contiguous column block. Non-virtual columns occupy
    /// `base_reg..base_reg + non_virtual_col_count`, virtual columns follow after.
    base_reg: usize,
    /// Number of non-virtual (storable) columns.
    num_non_virtual_cols: usize,
}

impl<'a> Insertion<'a> {
    /// The registers of the new row, as a handle for operations.
    pub fn row_image(&self) -> RowImage {
        RowImage::seam_from_registers(
            self.col_mappings.iter().map(|cm| cm.register).collect(),
            self.key_register(),
        )
    }

    /// The rowid of the new row, as a handle for operations.
    pub fn rowid(&self) -> Val {
        Val::seam_from_register(self.key_register())
    }

    /// The first register of the new row, as a handle.
    pub fn first_column(&self) -> Val {
        Val::seam_from_register(self.base_reg)
    }

    /// The register of the table record of the new row, as a handle.
    pub fn record(&self) -> Val {
        Val::seam_from_register(self.record_reg)
    }

    /// Return the register that contains the rowid.
    pub fn key_register(&self) -> usize {
        self.key.register()
    }

    pub fn first_col_register(&self) -> usize {
        self.base_reg
    }

    fn has_generated_columns(&self) -> bool {
        self.col_mappings.iter().any(|m| m.column.is_generated())
    }

    /// Returns the column mapping for a given column name.
    pub fn get_col_mapping_by_name(&self, name: &str) -> Option<&ColMapping<'a>> {
        if let InsertionKey::RowidAlias(mapping) = &self.key {
            // If the key is a rowid alias, a NULL is emitted as the column value,
            // so we need to return the key mapping instead so that the non-NULL rowid is used
            // for the index insert.
            if mapping
                .column
                .name
                .as_ref()
                .is_some_and(|n| n.eq_ignore_ascii_case(name))
            {
                return Some(mapping);
            }
        }
        self.col_mappings.iter().find(|col| {
            col.column
                .name
                .as_ref()
                .is_some_and(|n| n.eq_ignore_ascii_case(name))
        })
    }
}

#[derive(Debug)]
enum InsertionKey<'a> {
    /// Rowid is not provided by user and will be autogenerated.
    Autogenerated { register: usize },
    /// Rowid is provided via the 'rowid' keyword.
    LiteralRowid {
        value_index: Option<usize>,
        register: usize,
    },
    /// Rowid is provided via a rowid alias column.
    RowidAlias(ColMapping<'a>),
}

impl InsertionKey<'_> {
    fn register(&self) -> usize {
        match self {
            InsertionKey::Autogenerated { register } => *register,
            InsertionKey::LiteralRowid { register, .. } => *register,
            InsertionKey::RowidAlias(x) => x.register,
        }
    }

    fn column_name(&self) -> &str {
        match self {
            InsertionKey::RowidAlias(x) => x
                .column
                .name
                .as_ref()
                .expect("rowid alias column must be present")
                .as_str(),
            InsertionKey::LiteralRowid { .. } => ROWID_STRS[0],
            InsertionKey::Autogenerated { .. } => ROWID_STRS[0],
        }
    }
}

/// Represents how a column in a table should be populated during an INSERT.
/// In a vector of [ColMapping], the index of a given [ColMapping] is
/// the position of the column in the table.
#[derive(Debug)]
pub struct ColMapping<'a> {
    /// Column definition
    pub column: &'a Column,
    /// Index of the value to use from a tuple in the insert statement.
    /// This is needed because the values in the insert statement are not necessarily
    /// in the same order as the columns in the table, nor do they necessarily contain
    /// all of the columns in the table.
    /// If None, a NULL will be emitted for the column, unless it has a default value.
    /// A NULL rowid alias column's value will be autogenerated.
    pub value_index: Option<usize>,
    /// Register where the value will be stored for insertion into the table.
    pub register: usize,
}

/// Resolves how each column in a table should be populated during an INSERT.
/// Returns an [Insertion] struct that contains the key and record for the insertion.
fn build_insertion<'a>(
    program: &mut ProgramBuilder,
    table: &'a Table,
    columns: &'a [ast::Name],
    num_values: usize,
    generates_integer_primary_keys: bool,
) -> Result<Insertion<'a>> {
    let table_columns = table.columns();
    let num_cols = table_columns.len();
    let rowid_register = program.alloc_register();
    let insertion_key = insertion_key(
        table,
        columns,
        generates_integer_primary_keys,
        rowid_register,
    );
    let layout = table
        .btree()
        .map(|bt| bt.column_layout())
        .transpose()?
        .unwrap_or(ColumnLayout::Identity {
            column_count: num_cols,
        });

    let base_reg = program.alloc_registers(num_cols);
    let mut column_mappings = table_columns
        .iter()
        .enumerate()
        .map(|(i, c)| ColMapping {
            column: c,
            value_index: None,
            register: layout.to_register(base_reg, i),
        })
        .collect::<Vec<_>>();

    if !columns.is_empty() && num_values != columns.len() {
        crate::bail_parse_error!(
            "table {} has {} columns but {} values were supplied",
            &table.legacy_name(),
            columns.len(),
            num_values
        );
    }
    if columns.is_empty() {
        // Case 1: No columns specified - map values to columns in order
        let num_storable_columns = table_columns
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .count();
        if num_values != num_storable_columns {
            crate::bail_parse_error!(
                "table {} has {} columns but {} values were supplied",
                &table.legacy_name(),
                num_storable_columns,
                num_values
            );
        }
        let mut value_idx = 0;
        for (i, col) in table_columns.iter().enumerate() {
            if col.hidden() || col.is_generated() {
                // Hidden and generated columns are not taken into account.
                continue;
            }
            // The key holds the value of the rowid alias.
            if !col.is_rowid_alias() {
                column_mappings[i].value_index = Some(value_idx);
            }
            value_idx += 1;
        }
    } else {
        // Case 2: Columns specified - map named columns to their values
        // Map each named column to its value index
        for (value_index, column_name) in columns.iter().enumerate() {
            let column_name = normalize_ident(column_name.as_str());
            if let Some((idx_in_table, col_in_table)) = table.get_column_by_name(&column_name) {
                // Generated columns cannot be written to directly
                col_in_table.ensure_not_generated("INSERT into", &column_name)?;
                // The key holds the value of the rowid alias.
                if !col_in_table.is_rowid_alias()
                    && column_mappings[idx_in_table].value_index.is_none()
                {
                    column_mappings[idx_in_table].value_index = Some(value_index);
                }
            } else if !ROWID_STRS
                .iter()
                .any(|s| s.eq_ignore_ascii_case(&column_name))
            {
                crate::bail_parse_error!(
                    "table {} has no column named {}",
                    &table.legacy_name(),
                    column_name
                );
            }
        }
    }

    Ok(Insertion {
        key: insertion_key,
        generates_integer_primary_keys,
        col_mappings: column_mappings,
        record_reg: program.alloc_register(),
        base_reg,
        num_non_virtual_cols: layout.num_non_virtual_cols(),
    })
}

/// How the statement gives the rowid of an inserted row, which is then in
/// `register`.
fn insertion_key<'a>(
    table: &'a Table,
    columns: &[ast::Name],
    generates_integer_primary_keys: bool,
    register: usize,
) -> InsertionKey<'a> {
    if !statement_gives_rowid(table, columns, generates_integer_primary_keys) {
        return InsertionKey::Autogenerated { register };
    }
    let value_index = rowid_value_index(table, columns);
    match table.columns().iter().find(|c| c.is_rowid_alias()) {
        Some(column) => InsertionKey::RowidAlias(ColMapping {
            column,
            value_index,
            register,
        }),
        None => InsertionKey::LiteralRowid {
            value_index,
            register,
        },
    }
}

/// Whether the statement gives the rowid of an inserted row, instead of
/// letting the table generate it.
fn statement_gives_rowid(
    table: &Table,
    columns: &[ast::Name],
    generates_integer_primary_keys: bool,
) -> bool {
    rowid_value_index(table, columns).is_some()
        // A dialect that does not generate integer primary keys reads the
        // rowid alias from its default.
        || (!generates_integer_primary_keys && table.columns().iter().any(|c| c.is_rowid_alias()))
}

/// The index of the value that gives the rowid, if a value gives it. The last
/// value that names the rowid wins, as in SQLite's sqlite3Insert (ipkColumn).
fn rowid_value_index(table: &Table, columns: &[ast::Name]) -> Option<usize> {
    if columns.is_empty() {
        table
            .columns()
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .position(|c| c.is_rowid_alias())
    } else {
        columns.iter().rposition(|name| {
            let name = normalize_ident(name.as_str());
            match table.get_column_by_name(&name) {
                Some((_, column)) => column.is_rowid_alias(),
                None => ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&name)),
            }
        })
    }
}

/// Populates the column registers with the values of the current row of a coroutine,
/// or of the ephemeral table that holds its rows.
/// This is used for INSERT INTO <table> VALUES (...), (...), ... or INSERT INTO <table> SELECT ...
fn translate_rows_multiple<'short, 'long: 'short>(
    program: &mut ProgramBuilder,
    insertion: &'short Insertion<'long>,
    from: SourceRow,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    let translate_value_fn =
        |prg: &mut ProgramBuilder, value_index: usize, column_register: usize| {
            Scope::new(prg).run(ReadSourceValue {
                from,
                index: value_index,
                into: Val::seam_from_register(column_register),
            });
            Ok(())
        };
    translate_rows_base(program, insertion, translate_value_fn, resolver, is_strict)
}

/// Populates the column registers with values for a single row
fn translate_rows_single(
    program: &mut ProgramBuilder,
    value: &[Box<Expr>],
    insertion: &Insertion,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    let translate_value_fn =
        |prg: &mut ProgramBuilder, value_index: usize, column_register: usize| -> Result<()> {
            translate_expr_no_constant_opt(
                prg,
                None,
                value.get(value_index).unwrap_or_else(|| {
                    panic!("value index out of bounds: {value_index} for value: {value:?}")
                }),
                column_register,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            Ok(())
        };
    translate_rows_base(program, insertion, translate_value_fn, resolver, is_strict)
}

/// Translate the key and the columns of the insertion.
/// This function is called by both [translate_rows_single] and [translate_rows_multiple],
/// each providing a different [translate_value_fn] implementation, because for multiple rows
/// we need to emit the values in a loop, from either an ephemeral table or a coroutine,
/// whereas for the single row the translation happens in a single pass without looping.
fn translate_rows_base<'short, 'long: 'short>(
    program: &mut ProgramBuilder,
    insertion: &'short Insertion<'long>,
    mut translate_value_fn: impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    translate_key(
        program,
        insertion,
        &mut translate_value_fn,
        resolver,
        is_strict,
    )?;
    for col in insertion.col_mappings.iter() {
        if col.column.is_rowid_alias() {
            // Although a non-NULL integer key is used for the insertion key,
            // the rowid alias column is emitted as NULL.
            program.emit_insn(Insn::SoftNull { reg: col.register });
            continue;
        }
        translate_column(
            program,
            col.column,
            col.register,
            col.value_index,
            &mut translate_value_fn,
            resolver,
            is_strict,
        )?;
    }

    Ok(())
}

/// Translate the [InsertionKey].
fn translate_key(
    program: &mut ProgramBuilder,
    insertion: &Insertion,
    mut translate_value_fn: impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    match &insertion.key {
        InsertionKey::RowidAlias(rowid_alias_column) => translate_column(
            program,
            rowid_alias_column.column,
            rowid_alias_column.register,
            rowid_alias_column.value_index,
            &mut translate_value_fn,
            resolver,
            is_strict,
        ),
        InsertionKey::LiteralRowid {
            value_index,
            register,
        } => translate_column(
            program,
            &ROWID_COLUMN,
            *register,
            *value_index,
            &mut translate_value_fn,
            resolver,
            is_strict,
        ),
        InsertionKey::Autogenerated { .. } => Ok(()), // will be populated later
    }
}

fn translate_column(
    program: &mut ProgramBuilder,
    column: &Column,
    column_register: usize,
    value_index: Option<usize>,
    translate_value_fn: &mut impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    if let Some(value_index) = value_index {
        // Save/restore target_union_type so union_value() resolves tags
        // against this column's union type. See ProgramBuilder::target_union_type.
        let union_td = resolver
            .schema()
            .get_type_def_unchecked(&column.ty_str)
            .filter(|td| td.is_union())
            .cloned();
        let prev = program.target_union_type.take();
        program.target_union_type = union_td;
        let result = translate_value_fn(program, value_index, column_register);
        program.target_union_type = prev;
        result?;
    } else if column.is_generated() {
    } else if column.hidden() {
        program.emit_insn(Insn::Null {
            dest: column_register,
            dest_end: None,
        });
    } else {
        translate_column_default(program, column, column_register, resolver, is_strict)?;
    }
    Ok(())
}

fn translate_column_default(
    program: &mut ProgramBuilder,
    column: &Column,
    column_register: usize,
    resolver: &Resolver,
    is_strict: bool,
) -> Result<()> {
    let resolved = resolver
        .schema()
        .resolve_type(&column.ty_str, is_strict)
        .ok()
        .flatten();
    let default_expr = column
        .default
        .as_deref()
        .or_else(|| resolved.as_ref().and_then(|r| r.default_expr()));
    let Some(default_expr) = default_expr else {
        program.emit_insn(Insn::Null {
            dest: column_register,
            dest_end: None,
        });
        return Ok(());
    };
    // FIXME(registered-types): A DEFAULT is translated without the binding pass, so a string literal next to a bytea in it is not read as bytea. The dialect refuses a bare string literal compared with such a value (`check_string_literal_comparison`). A typed expression tree that every context analyzes once replaces this.
    let has_custom_encode = resolved.as_ref().is_some_and(|r| r.has_encode_or_coerce());
    if has_custom_encode {
        translate_expr_no_constant_opt(
            program,
            None,
            default_expr,
            column_register,
            resolver,
            NoConstantOptReason::CustomTypeEncode,
        )?;
    } else {
        translate_expr(program, None, default_expr, column_register, resolver)?;
    }
    Ok(())
}

/// Emit bytecode to check PRIMARY KEY uniqueness constraint.
/// Handles ON REPLACE (delete conflicting row) and UPSERT routing.
fn emit_pk_uniqueness_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    if !ctx.table.has_rowid {
        let pk_regs = program.alloc_registers(ctx.table.primary_key_columns.len());
        let pk_affinities = ctx
            .table
            .primary_key_columns
            .iter()
            .map(|(name, _)| {
                let col = insertion
                    .get_col_mapping_by_name(name)
                    .unwrap_or_else(|| panic!("primary key column missing from insertion: {name}"));
                col.column.affinity().aff_mask()
            })
            .collect::<String>();
        for (i, (name, _)) in ctx.table.primary_key_columns.iter().enumerate() {
            let src_reg = insertion
                .get_col_mapping_by_name(name)
                .unwrap_or_else(|| panic!("primary key column missing from insertion: {name}"))
                .register;
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: pk_regs + i,
                extra_amount: 0,
            });
        }
        program.emit_insn(Insn::Affinity {
            start_reg: pk_regs,
            count: NonZeroUsize::new(ctx.table.primary_key_columns.len())
                .expect("WITHOUT ROWID tables must have a primary key"),
            affinities: pk_affinities,
        });
        let primary_key = Vals::seam_from_registers(pk_regs, ctx.table.primary_key_columns.len());
        let mut cx = Scope::new(program);
        return cx.run(
            ProbeUniqueIndex {
                cursor: ctx.table_cursor(),
                key: primary_key,
                only_if: None,
                found: FoundRowid::NotRead,
                own: None,
            }
            .over(|cx| -> Result<()> {
                if let Some(position) = position.or(upsert_catch_all) {
                    cx.run(Jump(preflight.upsert_handler(position)));
                } else if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
                    cx.run(Jump(ctx.row_done()));
                } else {
                    cx.run(ConstraintHalt {
                        failed: Failed::PrimaryKey {
                            table: ctx.table,
                            key: primary_key,
                            resolver,
                        },
                        on_error: OnError::OfMode(preflight.effective_on_conflict),
                    })?;
                }
                Ok(())
            }),
        );
    }

    let new_rowid = insertion.rowid();
    let conflict_rowid = ctx.conflict_rowid();
    let rowid_column_name = insertion.key.column_name();

    // Conflict on rowid: attempt to route through UPSERT if it targets the PK, otherwise raise constraint.
    // emit Halt for every case *except* when upsert handles the conflict
    Scope::new(program).run(
        ProbeRowid {
            cursor: ctx.table_cursor(),
            rowid: new_rowid,
            own: None,
        }
        .with(|cx, conflict| -> Result<()> {
            if let Some(position) = position.or(upsert_catch_all) {
                // PK conflict: the conflicting rowid is exactly the attempted key.
                // Upsert clause takes precedence over column-level ON CONFLICT.
                cx.run(Store {
                    into: conflict_rowid,
                    value: Value::Of(new_rowid),
                });
                cx.run(Jump(preflight.upsert_handler(position)));
            } else if preflight.on_replace {
                // copy the conflicting rowid into the key register and delete the existing row inline
                cx.run(Store {
                    into: conflict_rowid,
                    value: Value::Of(new_rowid),
                });
                emit_replace_delete_conflicting_row(cx.seam_program(), resolver, ctx, preflight)?;
                cx.run(ContinueAfterConflict(conflict));
            } else if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
                // IGNORE: skip this row entirely on PK conflict
                cx.run(Jump(ctx.row_done()));
            } else {
                cx.run(ConstraintHalt {
                    failed: Failed::Rowid {
                        table: ctx.table.name.as_str(),
                        column: rowid_column_name,
                        report: RowidReport::Constraint {
                            constraint_name: ctx.table.primary_key_constraint_name.clone(),
                            value: new_rowid,
                        },
                    },
                    on_error: OnError::OfMode(preflight.effective_on_conflict),
                })?;
            }
            Ok(())
        }),
    )
}

/// Emit bytecode to check index uniqueness constraint.
/// Handles partial index predicates, ON REPLACE and UPSERT routing.
#[allow(clippy::too_many_arguments)]
fn emit_index_uniqueness_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    index: &Index,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    if !index.unique {
        return Ok(());
    }
    // find which cursor we opened earlier for this index
    let idx_cursor_id = ctx
        .idx_cursors
        .iter()
        .find(|(name, _, _)| name == index.name.as_str())
        .map(|(_, _, c_id)| *c_id)
        .expect("no cursor found for index");

    let new_row = insertion.row_image();
    let mut cx = Scope::new(program);
    // For partial indexes, evaluate the WHERE clause and skip if false
    let member = cx.run(InIndex {
        index,
        row: RowSource::Image {
            row: &new_row,
            table: ctx.table,
        },
        resolver,
    })?;
    cx.run(SkipUnlessMember(member).over(|cx| -> Result<()> {
        // The key of the new row, in scratch registers: the index columns, and
        // the rowid in the last register.
        let key = cx.run(IndexKey {
            index,
            of: KeyOf::Image {
                row: &new_row,
                table: ctx.table,
                rowid_alias: RowidAliasValue::InRowid,
            },
            resolver,
        })?;
        emit_unique_index_check(
            cx.seam_program(),
            ctx,
            resolver,
            index,
            idx_cursor_id,
            key,
            position,
            upsert_catch_all,
            preflight,
        )
    }))
}

/// Emit bytecode for unique index conflict detection and handling.
#[allow(clippy::too_many_arguments)]
fn emit_unique_index_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    index: &Index,
    idx_cursor_id: usize,
    key: Key,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    Scope::new(program).run(ConvertKey {
        key,
        index,
        table: ctx.table,
        affinities: Affinities::ByPosition,
    });

    let index_cursor = OpenCursor::seam_from_cursor_id(idx_cursor_id);
    let row_done = ctx.row_done();
    let conflict_rowid = ctx.conflict_rowid();
    let upsert = position.or(upsert_catch_all);
    // DO UPDATE and REPLACE need the rowid of the row that has the key.
    let reads_rowid = match upsert {
        Some(position) => matches!(
            &preflight.upsert_actions[position].2.do_clause,
            UpsertDo::Set { .. }
        ),
        None => preflight.on_replace,
    };
    let probe = ProbeUniqueIndex {
        cursor: index_cursor,
        key: key.columns(),
        only_if: None,
        found: if reads_rowid {
            FoundRowid::Into(conflict_rowid)
        } else {
            FoundRowid::NotRead
        },
        own: None,
    };
    Scope::new(program).run(probe.with(|cx, conflict| -> Result<()> {
        if let Some(position) = upsert {
            match &preflight.upsert_actions[position].2.do_clause {
                UpsertDo::Nothing => {
                    // Bail out without writing anything
                    cx.run(Jump(row_done));
                }
                UpsertDo::Set { .. } => {
                    // Route to DO UPDATE: the probe captured the conflicting rowid
                    cx.run(Jump(preflight.upsert_handler(position)));
                }
            }
        } else if preflight.on_replace {
            // REPLACE: delete conflicting row immediately, then insert eagerly.
            emit_replace_delete_conflicting_row(cx.seam_program(), resolver, ctx, preflight)?;
            cx.run(ContinueAfterConflict(conflict));
        } else if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
            // IGNORE: skip this row entirely on unique conflict.
            cx.run(Jump(row_done));
        } else {
            // ABORT/FAIL/ROLLBACK: halt on conflict.
            cx.run(ConstraintHalt {
                failed: Failed::UniqueIndex {
                    table: ctx.table,
                    index,
                    key: key.columns(),
                    resolver,
                },
                on_error: OnError::OfMode(preflight.effective_on_conflict),
            })?;
        }
        Ok(())
    }))
}

// Preflight phase: evaluate each applicable UNIQUE constraint and probe with NoConflict.
// If any probe hits:
// DO NOTHING -> jump to row_done_label.
//
// DO UPDATE (matching target) -> fetch conflicting rowid and jump to `upsert_entry`.
//
// otherwise, raise SQLITE_CONSTRAINT_UNIQUE
fn emit_preflight_constraint_checks(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    constraints: &ConstraintsToCheck,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    let mut seen_replace = false;
    for (constraint, position) in &constraints.constraints_to_check {
        // Compute per-constraint effective conflict resolution:
        // Statement-level OR clause overrides; otherwise use constraint's clause.
        let effective = if ctx.statement_on_conflict.is_some() {
            ctx.on_conflict
        } else {
            match constraint {
                ResolvedUpsertTarget::PrimaryKey => {
                    // Use rowid_alias_conflict_clause from BTreeTable, which is preserved
                    // even for rowid-alias PKs (whose UniqueSet is removed).
                    ctx.table
                        .rowid_alias_conflict_clause
                        .unwrap_or(ResolveType::Abort)
                }
                ResolvedUpsertTarget::Index(index) => {
                    index.on_conflict.unwrap_or(ResolveType::Abort)
                }
                ResolvedUpsertTarget::CatchAll => unreachable!(),
            }
        };
        // An UPSERT clause that handles the constraint takes precedence over REPLACE.
        let on_replace = effective == ResolveType::Replace
            && position.or(constraints.upsert_catch_all_position).is_none();
        // REPLACE constraints must sort after all non-REPLACE ones
        // (schema.rs:add_index, IPK deferral and UPSERT targets sorting first ensure this).
        if on_replace {
            seen_replace = true;
        } else {
            turso_assert!(
                !seen_replace,
                "non-REPLACE constraint after REPLACE constraint — sort order invariant violated"
            );
        }
        preflight.on_replace = on_replace;
        preflight.effective_on_conflict = effective;

        match constraint {
            ResolvedUpsertTarget::PrimaryKey => {
                emit_pk_uniqueness_check(
                    program,
                    ctx,
                    resolver,
                    insertion,
                    *position,
                    constraints.upsert_catch_all_position,
                    preflight,
                )?;
            }
            ResolvedUpsertTarget::Index(index) => {
                emit_index_uniqueness_check(
                    program,
                    ctx,
                    resolver,
                    insertion,
                    index,
                    *position,
                    constraints.upsert_catch_all_position,
                    preflight,
                )?;
            }
            ResolvedUpsertTarget::CatchAll => unreachable!(),
        }
    }
    // Foreign key actions run by a REPLACE delete can insert a row that
    // conflicts with the new row again. When any REPLACE delete ran, check the
    // rowid and every UNIQUE index once more, failing with ABORT on a conflict
    // even for an UPSERT target, like SQLite's `sqlite3GenerateConstraintChecks`.
    if let Some(recheck_reg) = preflight.recheck_after_replace_reg {
        let recheck_done = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: recheck_reg,
            target_pc: recheck_done,
            jump_if_null: true,
        });
        preflight.on_replace = false;
        preflight.effective_on_conflict = ResolveType::Abort;
        emit_pk_uniqueness_check(program, ctx, resolver, insertion, None, None, preflight)?;
        for (constraint, _) in &constraints.constraints_to_check {
            if let ResolvedUpsertTarget::Index(index) = constraint {
                emit_index_uniqueness_check(
                    program, ctx, resolver, insertion, index, None, None, preflight,
                )?;
            }
        }
        program.preassign_label_to_next_insn(recheck_done);
    }
    Ok(())
}

/// Translates an INSERT into a virtual table. Each row is passed to the module's
/// xUpdate through `VUpdate`. As in SQLite, RETURNING is computed before the
/// row is written, the way a BEFORE trigger sees it.
#[allow(clippy::too_many_arguments)]
fn translate_virtual_table_insert(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    virtual_table: Arc<VirtualTable>,
    table_name: &str,
    namespace: NamespaceRef,
    columns: Vec<ast::Name>,
    mut body: InsertBody,
    mut returning: Vec<ResultColumn>,
    ctes: Option<&CteScope>,
    on_conflict: Option<ResolveType>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let allow_dbpage_write = {
        #[cfg(feature = "cli_only")]
        {
            virtual_table.name == crate::dbpage::DBPAGE_TABLE_NAME
                && connection.db.opts.unsafe_testing
        }
        #[cfg(not(feature = "cli_only"))]
        {
            false
        }
    };
    if virtual_table.readonly() && !allow_dbpage_write {
        crate::bail_constraint_error!("Table is read-only: {}", virtual_table.name);
    }
    if matches!(body, InsertBody::Select(_, Some(_))) {
        crate::bail_parse_error!(
            "UPSERT not implemented for virtual table \"{}\"",
            virtual_table.name
        );
    }
    let table = Table::Virtual(virtual_table.clone());
    // The UPSERT actions are not used: a virtual table resolves conflicts itself,
    // from the conflict mode that VUpdate passes to it.
    let BoundInsertResult {
        values,
        inserting_multiple_rows,
        ..
    } = bind_insert(
        program,
        resolver,
        &table,
        &columns,
        &mut body,
        on_conflict.unwrap_or(ResolveType::Abort),
        namespace,
    )?;
    let (table_references, result_columns, mut returning_subqueries) = plan_insert_returning(
        program,
        resolver,
        &table,
        table_name,
        namespace,
        &mut returning,
        ctes,
        connection,
    )?;
    let reads_columns = roles::reads_columns_of(
        table_references.joined_tables()[0].internal_id,
        result_columns.iter().map(|column| &column.expr),
        &returning_subqueries,
    )?;
    check_upsert_privileges(&table_references, &[], reads_columns, resolver, connection)?;

    let returning_buffer = if result_columns.is_empty() {
        None
    } else {
        Some(ReturningBufferCtx::open(
            program,
            &virtual_table.name,
            &result_columns,
            &table_references,
        )?)
    };
    emit_non_from_clause_subqueries_for_eval_at(
        program,
        resolver,
        &mut returning_subqueries,
        &[],
        Some(&table_references),
        EvalAt::BeforeLoop,
        |_| true,
    )?;

    let cursor_id = program.alloc_cursor_id(CursorType::VirtualTable(virtual_table.clone()));
    program.emit_insn(Insn::VOpen { cursor_id });
    if !allow_dbpage_write {
        program.emit_insn(Insn::VBegin { cursor_id });
    }

    let (num_values, rows) = if inserting_multiple_rows {
        let InsertBody::Select(select, _) = body else {
            unreachable!("only a SELECT or VALUES body inserts multiple rows");
        };
        let (producer, row, num_values, _) = emit_insert_select_coroutine(
            &mut Scope::new(program),
            select,
            resolver,
            connection,
            &[],
        )?;
        // As in SQLite, the rows are copied into a temporary table first when
        // the SELECT reads the virtual table that the INSERT writes to.
        let rows = if program.is_table_open(&table) {
            InsertRows::Copied(emit_insert_select_into_temp_table(
                &mut Scope::new(program),
                insert_select_temp_table(&table, &columns, num_values)?,
                producer,
                row,
            )?)
        } else {
            InsertRows::Coroutine { producer, row }
        };
        (num_values, rows)
    } else {
        (values.len(), InsertRows::One)
    };

    /* *
     * Inserts for virtual tables are done in a single step.
     * argv[0] = (NULL for insert)
     */
    let registers_start = program.alloc_register();
    let set_argv0 = |program: &mut ProgramBuilder| {
        program.emit_insn(Insn::Null {
            dest: registers_start,
            dest_end: None,
        });
    };
    // The rows of a copy set argv[0] once, before the loop. The other rows
    // set it in the loop.
    if matches!(rows, InsertRows::Copied(_)) {
        set_argv0(program);
    }
    for_each_insert_row(&mut Scope::new(program), &rows, |cx, _| -> Result<()> {
        let program = cx.seam_program();
        if !matches!(rows, InsertRows::Copied(_)) {
            set_argv0(program);
        }
        /* *
         * argv[1] = (rowid for insert - NULL in most cases)
         * argv[2..] = column values
         * */
        let insertion = build_insertion(program, &table, &columns, num_values, true)?;
        match &rows {
            InsertRows::One => {
                translate_rows_single(program, &values, &insertion, resolver, false)?
            }
            InsertRows::Coroutine { row, .. } => translate_rows_multiple(
                program,
                &insertion,
                SourceRow::Coroutine(*row),
                resolver,
                false,
            )?,
            InsertRows::Copied(copy) => translate_rows_multiple(
                program,
                &insertion,
                SourceRow::Copy(copy.cursor()),
                resolver,
                false,
            )?,
        }

        // Like SQLite, RETURNING reads a copy of the row with column affinity
        // applied and with -1 as the rowid when none was given, and leaves the
        // registers passed to VUpdate as they are.
        if !result_columns.is_empty() {
            let rowid_reg = program.alloc_register();
            program.emit_insn(Insn::Copy {
                src_reg: insertion.key_register(),
                dst_reg: rowid_reg,
                extra_amount: 0,
            });
            let rowid_ready = program.allocate_label();
            program.emit_insn(Insn::NotNull {
                reg: rowid_reg,
                target_pc: rowid_ready,
            });
            program.emit_insn(Insn::Integer {
                value: -1,
                dest: rowid_reg,
            });
            program.preassign_label_to_next_insn(rowid_ready);
            program.emit_insn(Insn::MustBeInt {
                reg: rowid_reg,
                target_pc: None,
            });

            let num_columns = insertion.col_mappings.len();
            let columns_start_reg = program.alloc_registers(num_columns);
            if let Some(count) = NonZeroUsize::new(num_columns) {
                program.emit_insn(Insn::Copy {
                    src_reg: insertion.first_col_register(),
                    dst_reg: columns_start_reg,
                    extra_amount: count.get() - 1,
                });
                program.emit_insn(Insn::Affinity {
                    start_reg: columns_start_reg,
                    count,
                    affinities: insertion
                        .col_mappings
                        .iter()
                        .map(|col_mapping| col_mapping.column.affinity().aff_mask())
                        .collect(),
                });
            }

            emit_insert_returning_row(
                program,
                resolver,
                &table_references,
                &result_columns,
                &mut returning_subqueries,
                columns_start_reg,
                rowid_reg,
                returning_buffer.as_ref(),
                &ColumnLayout::Identity {
                    column_count: num_columns,
                },
            )?;
        }

        // As in SQLite, a rowid given by the INSERT must be an integer; NULL lets
        // the module choose one.
        let rowid_is_null = program.allocate_label();
        program.emit_insn(Insn::IsNull {
            reg: insertion.key_register(),
            target_pc: rowid_is_null,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: insertion.key_register(),
            target_pc: None,
        });
        program.preassign_label_to_next_insn(rowid_is_null);

        let conflict_action = on_conflict.as_ref().map(|c| c.bit_value()).unwrap_or(0) as u16;
        program.emit_insn(Insn::VUpdate {
            cursor_id,
            arg_count: insertion.col_mappings.len() + 2, // +1 for NULL, +1 for rowid
            start_reg: registers_start,
            conflict_action,
        });
        Ok(())
    })?;

    program.emit_insn(Insn::Close { cursor_id });
    if let Some(buf) = &returning_buffer {
        emit_returning_scan_back(program, buf);
    }

    program.result_columns = result_columns;
    program.table_references.extend(table_references);
    Ok(())
}

/// Builds the table references of an INSERT, which hold only the target table,
/// and plans the INSERT's RETURNING clause against them: its CTEs, its
/// subqueries and its result columns.
#[allow(clippy::too_many_arguments)]
fn plan_insert_returning(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    table_name: &str,
    namespace: NamespaceRef,
    returning: &mut [ResultColumn],
    ctes: Option<&CteScope>,
    connection: &Arc<Connection>,
) -> Result<(
    TableReferences,
    Vec<ResultSetColumn>,
    Vec<NonFromClauseSubquery>,
)> {
    let mut table_references = TableReferences::new(
        vec![JoinedTable {
            table: table.clone(),
            identifier: normalize_ident(table_name),
            has_alias: false,
            internal_id: program.table_reference_counter.next(),
            op: Operation::default_scan_for(table),
            unmatched_right_rows_plan: None,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace,
            indexed: None,
            plan_estimate: None,
            row_filter: None,
        }],
        vec![],
    );

    let (result_columns, returning_subqueries) = plan_returning(
        program,
        resolver,
        connection,
        &mut table_references,
        returning,
        ctes,
    )?;
    Ok((table_references, result_columns, returning_subqueries))
}

/// Plans a RETURNING clause against the table references of an INSERT: its
/// subqueries and its result columns.
pub(crate) fn plan_returning(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    table_references: &mut TableReferences,
    returning: &mut [ResultColumn],
    ctes: Option<&CteScope>,
) -> Result<(Vec<ResultSetColumn>, Vec<NonFromClauseSubquery>)> {
    // Plan subqueries in RETURNING expressions before processing
    // (so SubqueryResult nodes are cloned into result_columns)
    let mut returning_subqueries = vec![];
    plan_subqueries_from_returning(
        program,
        &mut returning_subqueries,
        table_references,
        returning,
        &BindScope {
            ctes,
            ..BindScope::default()
        },
        resolver,
        connection,
    )?;
    let result_columns = process_returning_clause(returning, table_references)?;
    Ok((result_columns, returning_subqueries))
}

/// Emits the RETURNING row of an INSERT from the registers that hold the
/// inserted row: the subqueries of the RETURNING clause that read the row,
/// then the result columns.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_insert_returning_row(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table_references: &TableReferences,
    result_columns: &[ResultSetColumn],
    returning_subqueries: &mut [NonFromClauseSubquery],
    columns_start_reg: usize,
    rowid_reg: usize,
    returning_buffer: Option<&ReturningBufferCtx>,
    layout: &ColumnLayout,
) -> Result<()> {
    if !returning_subqueries.is_empty() {
        emit_returning_subqueries(
            program,
            resolver,
            table_references,
            returning_subqueries,
            columns_start_reg,
            rowid_reg,
            layout,
        )?;
    }

    emit_returning_results(
        program,
        table_references,
        result_columns,
        columns_start_reg,
        rowid_reg,
        resolver,
        returning_buffer,
        layout,
    )
}

/// Emits a coroutine that yields the rows of the SELECT, or of the multi-row
/// VALUES, that an INSERT reads. `value_columns` has the column that each
/// value of a row is written to. Returns the coroutine, the registers of its
/// row, the number of columns in each row, and the source type of each value
/// of a row.
fn emit_insert_select_coroutine(
    cx: &mut Scope,
    select: ast::Select,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    value_columns: &[Option<&Column>],
) -> Result<(Producer, Vals, usize, Vec<crate::dialect::CastSource>)> {
    let (selected, producer) = cx.run(Coroutine::new(|cx, definition| {
        cx.seam_program().nested(|program| {
            translate_insert_source_select(
                select,
                resolver,
                program,
                definition.destination(),
                connection,
                value_columns,
            )
        })
    }));
    let (num_result_cols, value_sources) = selected?;
    let row = cx.run(RowOfQuery {
        from: producer,
        count: num_result_cols,
    });
    Ok((producer, row, num_result_cols, value_sources))
}

/// Copies every row that the coroutine of [emit_insert_select_coroutine] yields
/// into a new ephemeral table, so that the INSERT reads its rows from there.
/// An INSERT does this when its SELECT reads the table it writes to.
fn emit_insert_select_into_temp_table(
    cx: &mut Scope,
    temp_table: Arc<BTreeTable>,
    producer: Producer,
    row: Vals,
) -> Result<TempTable> {
    let copy = cx.run(OpenTempTable(temp_table));
    cx.run(Loop::new(Rows::CoroutineOnce(producer), |cx, _| {
        cx.run(CopyRowIn { table: &copy, row });
        Ok(())
    }))?;
    Ok(copy)
}

/// Build the temporary table that holds the rows of an INSERT ... SELECT.
/// Its records hold the SELECT's values in the order of the insert's column
/// list, so each column is named after the target column of its value.
/// EXPLAIN comments then name the value that each column holds.
fn insert_select_temp_table(
    table: &Table,
    columns: &[ast::Name],
    num_values: usize,
) -> Result<Arc<BTreeTable>> {
    let value_columns = (0..num_values)
        .map(|i| {
            let name = insert_target_column(table, columns, i).and_then(|col| col.name.clone());
            Column::new_default_text(name, String::new(), None)
        })
        .try_collect()?;
    Ok(Arc::new(BTreeTable::new(
        0,
        table.legacy_name(),
        crate::alloc::vec![],
        value_columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    )))
}

/// Build the UNIQUE constraint error description to match sqlite
/// columns:     `t.c1` or `t.k, t.c1`
/// expressions: `index 'i'`
pub fn format_unique_violation_desc(table: &BTreeTable, index: &Index) -> String {
    if index.columns.iter().any(|c| c.expression().is_some()) {
        return format!("index '{}'", index.name.as_str());
    }
    index
        .columns
        .iter()
        .map(|c| {
            let column = table.columns()[c.pos_in_table]
                .name
                .as_deref()
                .expect("index column must name a table column");
            format!("{}.{column}", table.name.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

struct ConstraintsToCheck {
    constraints_to_check: Vec<(ResolvedUpsertTarget, Option<usize>)>,
    upsert_catch_all_position: Option<usize>,
}

/// Context for preflight constraint checks
struct PreflightCtx<'a, 'b> {
    /// UPSERT action handlers (target, label, upsert clause)
    upsert_actions: &'a [(ResolvedUpsertTarget, Target, Box<Upsert>)],
    /// Whether ON CONFLICT REPLACE is active globally (without UPSERT).
    /// This is true when the statement has INSERT OR REPLACE (applies to all constraints).
    on_replace: bool,
    /// The effective conflict resolution for the current constraint being checked.
    /// Updated per-constraint in emit_preflight_constraint_checks.
    effective_on_conflict: ResolveType,
    /// Set to 1 by a REPLACE delete in a table with foreign keys, whose
    /// actions may have inserted rows, so the uniqueness checks run again.
    recheck_after_replace_reg: Option<usize>,
    /// Database connection for FK checks
    connection: &'a Arc<Connection>,
    /// Table references for expression evaluation
    table_references: &'b mut TableReferences,
}

impl PreflightCtx<'_, '_> {
    /// The place of the UPSERT handler at `position`, as a handle for
    /// operations.
    fn upsert_handler(&self, position: usize) -> Target {
        self.upsert_actions[position].1
    }
}

#[allow(clippy::too_many_arguments)]
fn build_constraints_to_check(
    table_name: &str,
    upsert_actions: &[(ResolvedUpsertTarget, Target, Box<Upsert>)],
    has_rowid: bool,
    has_user_provided_rowid: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
    rowid_alias_conflict_clause: Option<ResolveType>,
    has_statement_conflict: bool,
) -> ConstraintsToCheck {
    let mut constraints_to_check = Vec::new();
    if !has_rowid || has_user_provided_rowid {
        // Check uniqueness constraint for rowid if it was provided by user.
        // When the DB allocates it there are no need for separate uniqueness checks.
        let position = upsert_actions
            .iter()
            .position(|(target, ..)| matches!(target, ResolvedUpsertTarget::PrimaryKey));
        constraints_to_check.push((ResolvedUpsertTarget::PrimaryKey, position));
    }
    let indices: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table_name).cloned().collect()
    });
    for index in &indices {
        let position = upsert_actions
            .iter()
            .position(|(target, ..)| matches!(target, ResolvedUpsertTarget::Index(x) if Arc::ptr_eq(x, index)));
        constraints_to_check.push((ResolvedUpsertTarget::Index(index.clone()), position));
    }

    constraints_to_check.sort_by(|(_, p1), (_, p2)| match (p1, p2) {
        (Some(p1), Some(p2)) => p1.cmp(p2),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });

    let upsert_catch_all_position =
        if let Some((ResolvedUpsertTarget::CatchAll, ..)) = upsert_actions.last() {
            Some(upsert_actions.len() - 1)
        } else {
            None
        };

    // Defer INTEGER PRIMARY KEY REPLACE to run after all other constraint checks.
    // When IPK has REPLACE and other
    // constraints exist with potentially different modes, the IPK check
    // runs last to avoid premature row deletion before FAIL/IGNORE fires.
    // An UPSERT clause that handles rowid conflicts replaces the REPLACE, so
    // the rowid check then keeps its place, as in SQLite's
    // `sqlite3GenerateConstraintChecks` (`ipkTop`).
    let defer_ipk_replace_after_other_checks = !has_statement_conflict
        && rowid_alias_conflict_clause == Some(ResolveType::Replace)
        && constraints_to_check.len() > 1;
    if defer_ipk_replace_after_other_checks {
        if let Some(pos) = constraints_to_check.iter().position(|(c, position)| {
            matches!(c, ResolvedUpsertTarget::PrimaryKey)
                && position.or(upsert_catch_all_position).is_none()
        }) {
            let pk = constraints_to_check.remove(pos);
            constraints_to_check.push(pk);
        }
    }

    // Post-condition: when no statement-level override exists, all REPLACE
    // constraints (by DDL mode) that no UPSERT clause handles must form a
    // contiguous suffix. When a statement override exists, all constraints get
    // the same effective mode, so the DDL ordering is irrelevant.
    turso_debug_assert!(
        has_statement_conflict || {
            let mut saw_replace = false;
            constraints_to_check.iter().all(|(c, position)| {
                if position.or(upsert_catch_all_position).is_some() {
                    return !saw_replace;
                }
                let mode = match c {
                    ResolvedUpsertTarget::PrimaryKey => {
                        rowid_alias_conflict_clause.unwrap_or(ResolveType::Abort)
                    }
                    ResolvedUpsertTarget::Index(idx) => {
                        idx.on_conflict.unwrap_or(ResolveType::Abort)
                    }
                    ResolvedUpsertTarget::CatchAll => return true,
                };
                if mode == ResolveType::Replace {
                    saw_replace = true;
                    true
                } else {
                    !saw_replace
                }
            })
        },
        "constraints must have all REPLACE entries at the end"
    );

    ConstraintsToCheck {
        constraints_to_check,
        upsert_catch_all_position,
    }
}

/// Flags for the engine's own AUTOINCREMENT write to sqlite_sequence. Like
/// SQLite's autoIncrementEnd (insert.c, OP_Insert with only OPFLAG_APPEND,
/// so neither OPFLAG_NCHANGE nor OPFLAG_LASTROWID), it changes neither
/// changes(), total_changes() nor last_insert_rowid(). A user's INSERT into
/// sqlite_sequence has none of these flags and counts as usual.
pub(crate) fn autoincrement_bookkeeping_insert_flags() -> InsertFlags {
    InsertFlags::new().skip_all_change_counts()
}

fn emit_replace_delete_conflicting_row(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    ctx: &mut InsertEmitCtx,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    let connection = preflight.connection;
    let table_references = &mut *preflight.table_references;
    Scope::new(program).run(SeekRow {
        cursor: ctx.table_cursor(),
        rowid: ctx.conflict_rowid(),
        form: SeekForm::SeekRowid,
        if_missing: ctx.halt(),
    });

    let table = &ctx.table;
    let table_name = table.name.to_ascii_lowercase();
    let indexes: Vec<(Arc<Index>, OpenCursor)> = ctx
        .idx_cursors
        .iter()
        .map(|(name, _, index_cursor_id)| {
            let index = resolver
                .with_schema(ctx.namespace.database_id, |s| {
                    s.get_index(ctx.namespace.id, &table_name, name).cloned()
                })
                .expect("index to exist");
            (index, OpenCursor::seam_from_cursor_id(*index_cursor_id))
        })
        .collect();
    let table_id = table_references.joined_tables()[0].internal_id;
    // The actions of the foreign keys run right after the delete, so the
    // operation leaves nothing to fire here.
    let _fired = Scope::new(program).run(DeleteRow {
        cursor: ctx.table_cursor(),
        table_name: &table_name,
        columns: table.columns(),
        table_id,
        tables: table_references,
        rowid: ctx.conflict_rowid(),
        indexes: &indexes,
        entry_rowid: EntryRowid::Known,
        cdc: ctx.cdc_cursor(),
        counts: DeleteCounts::AsPartOfUpdate,
        foreign_keys: Some(ForeignKeysOnDelete {
            connection,
            namespace: ctx.namespace,
            fire: FireActions::AfterDelete,
        }),
        then_set: preflight
            .recheck_after_replace_reg
            .map(Val::seam_from_register),
        resolver,
    })?;

    Ok(())
}

/// Child-side FK checks for one inserted row:
/// For each outgoing FK on `child_tbl`, if the NEW tuple's FK columns are all non-NULL,
/// verify that the referenced parent key exists.
///
/// A missing parent of a deferred FK or of a multi-row insert counts a
/// violation. For a single-row insert of an immediate FK, it halts, or, when
/// `parent_may_come_later`, counts a violation that keeps the error info of
/// the halt.
#[allow(clippy::too_many_arguments)]
pub fn emit_fk_child_insert_checks(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    new_start_reg: usize,
    new_rowid_reg: usize,
    inserting_multiple_rows: bool,
    parent_may_come_later: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
    layout: &ColumnLayout,
) -> crate::Result<()> {
    let database_id = namespace.database_id;
    for fk_ref in resolver.with_schema(database_id, |s| {
        s.resolved_fks_for_child(namespace.id, child_tbl.name.as_str(), None)
    })? {
        let is_self_ref = fk_ref.fk.parent_namespace == namespace.id
            && child_tbl
                .name
                .eq_ignore_ascii_case(fk_ref.fk.parent_table.as_str());
        let is_deferred = resolver.fk_is_deferred(&fk_ref.fk);

        let key = new_child_key(child_tbl, &fk_ref, layout, new_start_reg, new_rowid_reg);
        let parent_tbl = resolver
            .with_schema(database_id, |s| {
                s.get_btree_table(fk_ref.fk.parent_namespace, fk_ref.fk.parent_table.as_str())
            })
            .expect("parent btree");
        // A self-referential INSERT is checked before the new row has
        // been written to the parent table or index. Without a shortcut, even
        // an exact self-reference would look like a missing parent.
        // SQLite handles that by comparing the pending INSERT registers
        // directly before it builds the affinity-coerced index probe.
        //
        //   CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE,
        //                  pk TEXT REFERENCES t(k));
        //   INSERT INTO t(id, k, pk) VALUES (1, 1, '1');
        //
        // In that INSERT image, the child key is pk=TEXT '1' and this
        // row's parent key is k=INTEGER 1. Those stored values are not
        // the same, so the same-row shortcut must not fire.
        //
        // The normal parent-index probe asks a different question:
        // "after applying the parent key affinity, does this child key
        // match some parent row that is already in the index?" That is
        // why cross-row checks may coerce TEXT '1' to INTEGER 1 before
        // seeking t(k). For this same-row case there is no parent index
        // entry yet, so reusing the coerced probe would invent a match
        // that SQLite rejects.
        //
        // The comparison stays BINARY. Even with
        // `k TEXT COLLATE NOCASE UNIQUE, pk TEXT REFERENCES t(k)`,
        // SQLite rejects same-row INSERT `(k, pk)=('A', 'a')`;
        // NOCASE applies to the later parent-index lookup only.
        let same_row = is_self_ref.then(|| SameRow {
            rowid: Val::seam_from_register(new_rowid_reg),
            parent_key: if fk_ref.parent_uses_rowid {
                Vec::new()
            } else {
                fk_ref
                    .parent_pos
                    .iter()
                    .map(|&parent_pos| {
                        Val::seam_from_register(
                            if child_tbl.columns()[parent_pos].is_rowid_alias() {
                                new_rowid_reg
                            } else {
                                layout.to_register(new_start_reg, parent_pos)
                            },
                        )
                    })
                    .collect()
            },
        });
        // Missing parent: counted, or Halt before Insert.
        let child_key_report = || ForeignKeyReport::ChildKey {
            resolver,
            child_table: child_tbl,
            fk: &fk_ref.fk,
            key: key.clone(),
        };
        let on_missing = if is_deferred || inserting_multiple_rows {
            FkStep::Count {
                deferred: is_deferred,
                report: ForeignKeyReport::TextOnly,
            }
        } else if parent_may_come_later {
            FkStep::Count {
                deferred: false,
                report: child_key_report(),
            }
        } else {
            FkStep::Halt {
                report: child_key_report(),
            }
        };
        Scope::new(program).run(ParentLookup {
            parent: Some(&parent_tbl),
            db: database_id,
            key,
            via: if fk_ref.parent_uses_rowid {
                Via::Rowid
            } else {
                Via::Index {
                    index: fk_ref
                        .parent_unique_index
                        .as_ref()
                        .expect("parent unique index required"),
                    form: IndexLookupForm::CloseOnce {
                        then_goto_end: true,
                    },
                }
            },
            same_row,
            on_missing,
        })?;
    }
    Ok(())
}

/// The values of the child key of `fk_ref` in the new row.
fn new_child_key(
    child_tbl: &BTreeTable,
    fk_ref: &ResolvedFkRef,
    layout: &ColumnLayout,
    new_start_reg: usize,
    new_rowid_reg: usize,
) -> Vec<Val> {
    fk_ref
        .fk
        .child_columns
        .iter()
        .map(|col_name| {
            let (i, col) = child_tbl.get_column(col_name).unwrap();
            Val::seam_from_register(if col.is_rowid_alias() {
                new_rowid_reg
            } else {
                layout.to_register(new_start_reg, i)
            })
        })
        .collect()
}

/// Build NEW parent key image in FK parent-column order into a contiguous register block.
/// A column that is the INTEGER PRIMARY KEY alias reads the insertion key, which
/// holds the rowid also when the INSERT does not give the column.
fn build_parent_key_image_for_insert(
    program: &mut ProgramBuilder,
    parent_table: &BTreeTable,
    pref: &ResolvedFkRef,
    insertion: &Insertion,
) -> crate::Result<(usize, usize)> {
    let parent_cols = &pref.parent_cols;
    let ncols = parent_cols.len();
    let start = program.alloc_registers(ncols);
    // Copy from the would-be parent insertion
    for (i, pname) in parent_cols.iter().enumerate() {
        let src = if pref.parent_is_rowid[i] {
            insertion.key_register()
        } else {
            insertion
                .get_col_mapping_by_name(pname)
                .ok_or_else(|| {
                    crate::LimboError::PlanningError(format!(
                        "Column '{}' not present in INSERT image for parent {}",
                        pname,
                        parent_table.name.to_ascii_lowercase()
                    ))
                })?
                .register
        };
        program.emit_insn(Insn::Copy {
            src_reg: src,
            dst_reg: start + i,
            extra_amount: 0,
        });
    }

    // Apply affinities of the parent columns (or integer for rowid)
    let aff: String = if pref.parent_uses_rowid {
        "i".to_string()
    } else {
        parent_cols
            .iter()
            .map(|name| {
                let (_, col) = parent_table.get_column(name).ok_or_else(|| {
                    crate::LimboError::InternalError(format!("parent col {name} missing"))
                })?;
                Ok::<_, crate::LimboError>(col.affinity().aff_mask())
            })
            .collect::<Result<String, _>>()?
    };
    if let Some(count) = NonZeroUsize::new(ncols) {
        program.emit_insn(Insn::Affinity {
            start_reg: start,
            count,
            affinities: aff,
        });
    }

    Ok((start, ncols))
}

/// Parent-side: when inserting into the parent, decrement the counter
/// if any child rows reference the NEW parent key.
/// We *always* do this for deferred FKs. For an immediate FK, SQLite skips
/// the scan in a statement that cannot have counted a violation before this
/// row, and so does this function unless `immediate_violations_possible`.
///
/// The scan runs before the row is inserted, as in SQLite, so a
/// self-referencing row does not find itself as its own child. Whether it
/// references itself was checked when its child key was checked.
pub fn emit_parent_side_fk_decrement_on_insert(
    program: &mut ProgramBuilder,
    parent_table: &BTreeTable,
    insertion: &Insertion,
    immediate_violations_possible: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
) -> crate::Result<()> {
    let database_id = namespace.database_id;
    for pref in resolver.with_schema(database_id, |s| {
        s.resolved_fks_referencing(namespace.id, parent_table.name.as_str())
    })? {
        let is_deferred = resolver.fk_is_deferred(&pref.fk);
        if !is_deferred && !immediate_violations_possible {
            continue;
        }
        // Nothing to do if the parent counter is 0
        let skip_fk = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            deferred: is_deferred,
            target_pc: skip_fk,
        });

        let (new_pk_start, n_cols) =
            build_parent_key_image_for_insert(program, parent_table, &pref, insertion)?;

        // The lookup does nothing if the key contains NULLs, because a NULL
        // parent key never matches any child row (SQL NULL semantics).
        let child_index = child_index_for_fk(resolver, database_id, &pref);
        // Decrement once per matching child row
        Scope::new(program).run(ChildrenWithKey {
            fk: &pref,
            key: Vals::seam_from_registers(new_pk_start, n_cols),
            index: child_index.as_ref(),
            db: database_id,
            resolver,
            on_match: FkStep::Repair {
                deferred: is_deferred,
            },
        })?;
        program.preassign_label_to_next_insn(skip_fk);
    }
    Ok(())
}

/// The source of the value of each column of the table in a row that an
/// INSERT writes. `value_sources` has the sources in the order of the values.
fn insert_value_sources(
    insertion: &Insertion,
    value_sources: &[crate::dialect::CastSource],
    resolver: &Resolver,
) -> Vec<crate::dialect::CastSource> {
    insertion
        .col_mappings
        .iter()
        .map(|mapping| match mapping.value_index {
            Some(index) => value_sources
                .get(index)
                .cloned()
                .unwrap_or(crate::dialect::CastSource::Unnamed),
            None => {
                let default = column_default_expr(mapping.column, true, resolver);
                crate::translate::expr::expr_type::cast_source_of(
                    &default,
                    &crate::translate::expr::expr_type::TypeEnv::new(None, resolver),
                    resolver.schema(),
                )
            }
        })
        .collect()
}

/// Emit encode expressions for columns with custom types.
/// For each column that has a custom type with an encode expression,
/// evaluates the expression with `value` bound to the column register.
/// Generated columns are skipped: their registers are not computed yet, and
/// `compute_generated_columns` encodes them when it computes them.
fn emit_custom_type_encode(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table_name: &str,
) -> Result<()> {
    let columns: Vec<_> = insertion
        .col_mappings
        .iter()
        .map(|m| m.column.clone())
        .collect();
    let layout = ColumnLayout::from_columns(&columns)?;
    let stored_columns = ColumnMask::try_from_iter(
        columns
            .iter()
            .enumerate()
            .filter(|(_, column)| !column.is_generated())
            .map(|(i, _)| i),
    )?;
    crate::translate::expr::emit_custom_type_encode_columns(
        program,
        resolver,
        &columns,
        insertion.first_col_register(),
        Some(&stored_columns),
        table_name,
        &layout,
    )?;
    if let InsertionKey::RowidAlias(key) = &insertion.key {
        crate::translate::expr::emit_coerce_rowid(program, key.column, key.register, resolver)?;
    }
    Ok(())
}

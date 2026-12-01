//! Statement generation.

use crate::SqlGen;
use crate::ast::{
    AlterTableAction, AlterTableActionKind, AlterTableStmt, BinOp, ColumnDefStmt, ConflictClause,
    CreateIndexStmt, CreateTableStmt, CreateTriggerStmt, DeleteStmt, DropIndexStmt, DropTableStmt,
    DropTriggerStmt, Expr, InsertSelect, InsertStmt, Literal, PragmaForeignKeyListStmt, Stmt,
    TemporaryKeyword, TriggerBodyStmtKind, TriggerEvent, TriggerEventKind, TriggerStmt,
    TriggerTiming, UniqueConstraint, UpdateStmt, UpsertAction, UpsertClause,
};
use crate::capabilities::Capabilities;
use crate::context::{Context, TransactionState};
use crate::error::GenError;
use crate::generate::expr::{generate_condition, generate_expr};
use crate::generate::literal::generate_literal;
use crate::generate::select::{generate_select, generate_with_clause};
use crate::policy::{AlterTableConfig, ConflictAlgorithmWeights};
use crate::schema::{ColumnDef, DataType, Index, Table};
use crate::trace::{Origin, StmtKind};
use sql_gen_macros::trace_gen;

/// Generate a statement respecting capability constraints.
pub fn generate_statement<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let candidates = build_stmt_candidates::<C>(generator, ctx)?;

    let kind = generator
        .policy()
        .select_stmt_kind(ctx, &candidates, generator.schema())?;
    ctx.record_stmt(kind);

    let stmt = dispatch_stmt_generation(generator, ctx, kind)?;
    ctx.transaction_mut().apply(&stmt);
    Ok(stmt)
}

/// Build list of allowed statement kinds based on capabilities, policy weights, and schema validity.
fn build_stmt_candidates<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
) -> Result<Vec<StmtKind>, GenError> {
    let capability_candidates = collect_capability_allowed_stmts::<C>();

    if capability_candidates.is_empty() {
        return Err(GenError::exhausted(
            "statement",
            "no statement types allowed by capabilities",
        ));
    }

    let weighted_candidates = filter_by_policy_weight(generator, capability_candidates);

    let valid_candidates: Vec<StmtKind> = filter_by_schema_validity(generator, weighted_candidates)
        .filter(|kind| is_stmt_valid_for_transaction(*kind, ctx.transaction()))
        .collect();

    if valid_candidates.is_empty() {
        return Err(GenError::exhausted(
            "statement",
            "no statement types valid for current schema state",
        ));
    }

    Ok(valid_candidates)
}

/// Collect statement kinds allowed by the capability type parameter.
fn collect_capability_allowed_stmts<C: Capabilities>() -> Vec<StmtKind> {
    let mut candidates = Vec::new();

    if C::SELECT {
        candidates.push(StmtKind::Select);
    }
    if C::INSERT {
        candidates.push(StmtKind::Insert);
    }
    if C::UPDATE {
        candidates.push(StmtKind::Update);
    }
    if C::DELETE {
        candidates.push(StmtKind::Delete);
    }
    if C::CREATE_TABLE {
        candidates.push(StmtKind::CreateTable);
    }
    if C::DROP_TABLE {
        candidates.push(StmtKind::DropTable);
    }
    if C::ALTER_TABLE {
        candidates.push(StmtKind::AlterTable);
    }
    if C::CREATE_INDEX {
        candidates.push(StmtKind::CreateIndex);
    }
    if C::DROP_INDEX {
        candidates.push(StmtKind::DropIndex);
    }
    if C::PRAGMA {
        candidates.push(StmtKind::PragmaForeignKeyList);
    }
    if C::BEGIN {
        candidates.push(StmtKind::Begin);
    }
    if C::COMMIT {
        candidates.push(StmtKind::Commit);
    }
    if C::ROLLBACK {
        candidates.push(StmtKind::Rollback);
    }
    if C::CREATE_TRIGGER {
        candidates.push(StmtKind::CreateTrigger);
    }
    if C::DROP_TRIGGER {
        candidates.push(StmtKind::DropTrigger);
    }
    // Stubs
    if C::CREATE_VIEW {
        candidates.push(StmtKind::CreateView);
    }
    if C::DROP_VIEW {
        candidates.push(StmtKind::DropView);
    }
    if C::VACUUM {
        candidates.push(StmtKind::Vacuum);
    }
    if C::REINDEX {
        candidates.push(StmtKind::Reindex);
    }
    if C::ANALYZE {
        candidates.push(StmtKind::Analyze);
    }
    if C::SAVEPOINT {
        candidates.push(StmtKind::Savepoint);
    }
    if C::RELEASE {
        candidates.push(StmtKind::Release);
    }

    candidates
}

/// Filter candidates to only those with positive policy weight.
fn filter_by_policy_weight<C: Capabilities>(
    generator: &SqlGen<C>,
    candidates: impl IntoIterator<Item = StmtKind>,
) -> impl Iterator<Item = StmtKind> {
    candidates
        .into_iter()
        .filter(|k| generator.policy().stmt_weights.weight_for(*k) > 0)
}

/// Filter candidates to only those valid for the current schema state.
///
/// This prevents attempting to generate statements that will clearly fail,
/// such as INSERT when there are no tables.
fn filter_by_schema_validity<C: Capabilities>(
    generator: &SqlGen<C>,
    candidates: impl Iterator<Item = StmtKind>,
) -> impl Iterator<Item = StmtKind> {
    let schema = generator.schema();
    let has_tables = !schema.tables.is_empty();
    let has_indexes = !schema.indexes.is_empty();
    let has_triggers = !schema.triggers.is_empty();
    candidates
        .filter(move |kind| is_stmt_valid_for_schema(*kind, has_tables, has_indexes, has_triggers))
}

/// Check if a statement kind is valid given the current schema state.
fn is_stmt_valid_for_schema(
    kind: StmtKind,
    has_tables: bool,
    has_indexes: bool,
    has_triggers: bool,
) -> bool {
    match kind {
        // SELECT is always valid (SELECT 1, SELECT ABS(-5), etc.)
        StmtKind::Select => true,
        // INSERT/DELETE/UPDATE require tables
        StmtKind::Insert | StmtKind::Delete | StmtKind::Update | StmtKind::PragmaForeignKeyList => {
            has_tables
        }
        // DDL that operates on existing tables
        StmtKind::DropTable
        | StmtKind::AlterTable
        | StmtKind::CreateIndex
        | StmtKind::CreateTrigger => has_tables,
        // DROP INDEX requires indexes to exist
        StmtKind::DropIndex => has_indexes,
        // DROP TRIGGER requires triggers to exist
        StmtKind::DropTrigger => has_triggers,
        // These are always valid
        StmtKind::CreateTable => true,
        // Transaction statements depend on the transaction state, not the schema.
        StmtKind::Begin
        | StmtKind::Commit
        | StmtKind::Rollback
        | StmtKind::Savepoint
        | StmtKind::Release => true,
        // Stubs — always valid (would require tables for views but weight is 0 anyway)
        StmtKind::CreateView => has_tables,
        StmtKind::DropView => true,
        StmtKind::Vacuum | StmtKind::Analyze => true,
        StmtKind::Reindex => has_tables || has_indexes,
    }
}

/// Check if a statement kind can succeed in the current transaction state.
fn is_stmt_valid_for_transaction(kind: StmtKind, transaction: &TransactionState) -> bool {
    match kind {
        StmtKind::Begin => !transaction.is_open(),
        StmtKind::Commit | StmtKind::Rollback => transaction.is_open(),
        StmtKind::Release => !transaction.savepoints().is_empty(),
        _ => true,
    }
}

/// Dispatch to the appropriate statement generator.
fn dispatch_stmt_generation<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    kind: StmtKind,
) -> Result<Stmt, GenError> {
    match kind {
        StmtKind::Select => generate_select(generator, ctx),
        StmtKind::Insert => generate_insert(generator, ctx),
        StmtKind::Update => generate_update(generator, ctx),
        StmtKind::Delete => generate_delete(generator, ctx),
        StmtKind::CreateTable => generate_create_table(generator, ctx),
        StmtKind::DropTable => generate_drop_table(generator, ctx),
        StmtKind::AlterTable => generate_alter_table(generator, ctx),
        StmtKind::CreateIndex => generate_create_index(generator, ctx),
        StmtKind::DropIndex => generate_drop_index(generator, ctx),
        StmtKind::PragmaForeignKeyList => generate_pragma_foreign_key_list(generator, ctx),
        StmtKind::Begin => Ok(Stmt::Begin),
        StmtKind::Commit => Ok(Stmt::Commit),
        StmtKind::Rollback => Ok(generate_rollback(ctx)),
        StmtKind::Savepoint => Ok(Stmt::Savepoint(ctx.transaction_mut().new_savepoint_name())),
        StmtKind::Release => generate_release(ctx),
        StmtKind::CreateTrigger => generate_create_trigger(generator, ctx),
        StmtKind::DropTrigger => generate_drop_trigger(generator, ctx),
        // Stubs
        StmtKind::CreateView => todo!("CREATE VIEW generation"),
        StmtKind::DropView => todo!("DROP VIEW generation"),
        StmtKind::Vacuum => todo!("VACUUM generation"),
        StmtKind::Reindex => todo!("REINDEX generation"),
        StmtKind::Analyze => todo!("ANALYZE generation"),
    }
}

/// Generate `ROLLBACK`, or, when a savepoint is open, `ROLLBACK TO` one of the
/// open savepoints half of the time.
fn generate_rollback(ctx: &mut Context) -> Stmt {
    let open_savepoints = ctx.transaction().savepoints().len();
    if open_savepoints > 0 && ctx.gen_bool() {
        let index = ctx.gen_range(open_savepoints);
        return Stmt::Rollback(Some(ctx.transaction().savepoints()[index].clone()));
    }
    Stmt::Rollback(None)
}

/// Generate `RELEASE` of one of the open savepoints.
fn generate_release(ctx: &mut Context) -> Result<Stmt, GenError> {
    let open_savepoints = ctx.transaction().savepoints().len();
    if open_savepoints == 0 {
        return Err(GenError::exhausted("release", "no savepoint is open"));
    }
    let index = ctx.gen_range(open_savepoints);
    Ok(Stmt::Release(ctx.transaction().savepoints()[index].clone()))
}

/// Generate an INSERT statement.
#[trace_gen(Origin::Insert)]
pub fn generate_insert<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let insert_config = &generator.policy().insert_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(insert_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    // Generate column list (all columns or subset)
    let columns: Vec<String> = if ctx.gen_bool_with_prob(insert_config.explicit_columns_probability)
    {
        // All columns
        table.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        // Subset (but always include non-nullable columns)
        table
            .columns
            .iter()
            .filter(|c| !c.nullable || ctx.gen_bool())
            .map(|c| c.name.clone())
            .collect()
    };

    if columns.is_empty() {
        return Err(GenError::exhausted("insert", "no columns to insert"));
    }

    // Generate conflict clause. INSERT applies rows in VALUES order, so OR
    // FAIL's partial result is deterministic and safe to generate.
    let conflict = generate_conflict_clause(
        ctx,
        insert_config.or_replace_probability,
        insert_config.or_ignore_probability,
        true,
        !table.strict,
    );

    // The rows come from VALUES or from a SELECT of another table.
    let (values, select) = if ctx.gen_bool_with_prob(insert_config.insert_select_probability) {
        (
            Vec::new(),
            Some(generate_insert_select(generator, ctx, &table, &columns)?),
        )
    } else {
        // Push the table into scope for expression generation.
        let values = ctx.with_table_scope([(table.clone(), None)], |ctx| {
            generate_insert_values(generator, ctx, &columns)
        });
        (values, None)
    };

    // No upsert on a table whose INTEGER PRIMARY KEY has ON CONFLICT REPLACE:
    //   CREATE TABLE t(a INTEGER PRIMARY KEY ON CONFLICT REPLACE,
    //     b UNIQUE ON CONFLICT IGNORE, c UNIQUE);
    //   INSERT INTO t VALUES (1,'x',1),(2,'y',2);
    //   INSERT INTO t VALUES (2,'x',3) ON CONFLICT(c) DO NOTHING;
    // SQLite 3.50.4 bug, fixed in 3.54.1: 3.50.4 keeps both rows but removes
    // row 2's index entries before the IGNORE on b, so PRAGMA integrity_check
    // reports missing index entries. 3.54.1 checks the rowid after the UNIQUE
    // constraints and keeps both rows with their index entries.
    // Turso bug: Turso replaces row 2 before it checks the UNIQUE constraints,
    // so the IGNORE on b leaves row 2 deleted.
    let upsert = if !table.rowid_conflict_replace
        && ctx.gen_bool_with_prob(insert_config.upsert_probability)
    {
        generate_upsert(generator, ctx, &table)?
    } else {
        Vec::new()
    };

    // --- DEFAULT VALUES (not yet implemented) ---
    if ctx.gen_bool_with_prob(insert_config.default_values_probability) {
        return generate_insert_default_values(generator, ctx);
    }

    // --- RETURNING (not yet implemented) ---
    if ctx.gen_bool_with_prob(insert_config.returning_probability) {
        let _ = generate_insert_returning(generator, ctx);
    }

    Ok(Stmt::Insert(InsertStmt {
        with_clause,
        table: table.qualified_name(),
        columns,
        values,
        select,
        conflict,
        upsert,
    }))
}

/// Generate the VALUES clause for an INSERT statement.
///
/// Each cell may be a literal or a full expression, controlled by
/// `InsertConfig::expression_value_probability`. Expressions use `column_ref: 0`
/// since INSERT VALUES has no implicit table scope for bare column refs.
#[trace_gen(Origin::InsertValues)]
fn generate_insert_values<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    columns: &[String],
) -> Vec<Vec<Expr>> {
    let insert_config = &generator.policy().insert_config;
    let expr_prob = insert_config.expression_value_probability;
    let expr_max_depth = insert_config.expression_value_max_depth;
    let reuse_prob = insert_config.reuse_stored_value_probability;
    let num_rows = ctx.gen_range_inclusive(insert_config.min_rows, insert_config.max_rows);
    let mut values = Vec::with_capacity(num_rows);

    // For INSERT expressions, create a generator with column_ref disabled
    // since bare column refs are invalid in VALUES context.
    let insert_expr_gen = if expr_prob > 0.0 {
        let mut policy = generator.policy().clone();
        policy.expr_weights.column_ref = 0;
        policy.max_expr_depth = expr_max_depth;
        Some(SqlGen::<C>::new(generator.schema().clone(), policy))
    } else {
        None
    };

    // Read table columns from scope
    let table_columns = ctx.tables_in_scope()[0].table.columns.clone();
    let table_name = ctx.tables_in_scope()[0].table.name.clone();

    for _ in 0..num_rows {
        let mut row = Vec::with_capacity(columns.len());
        for col_name in columns {
            let col = table_columns.iter().find(|c| &c.name == col_name).unwrap();
            if let Some(ref expr_gen) = insert_expr_gen {
                if ctx.gen_bool_with_prob(expr_prob) {
                    if let Ok(expr) = generate_expr(expr_gen, ctx, 0) {
                        row.push(expr);
                        continue;
                    }
                }
            }
            let lit = generate_value_literal(generator, ctx, &table_name, col, reuse_prob);
            row.push(Expr::literal(ctx, lit));
        }
        values.push(row);
    }

    values
}

/// Generate the literal that an INSERT or UPDATE writes to `column`, and
/// remember it for later conditions. With probability `reuse_prob` the literal
/// repeats a value written to the column before, so that a PRIMARY KEY or
/// UNIQUE constraint on the column conflicts.
fn generate_value_literal<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table_name: &str,
    column: &ColumnDef,
    reuse_prob: f64,
) -> Literal {
    let stored = if reuse_prob > 0.0 && ctx.gen_bool_with_prob(reuse_prob) {
        ctx.choose_stored_literal(table_name, &column.name)
    } else {
        None
    };
    let lit = stored.unwrap_or_else(|| generate_literal(ctx, column.data_type, generator.policy()));
    ctx.remember_stored_literal(table_name, &column.name, &lit);
    lit
}

/// True while the generator writes the body of a trigger. A trigger body
/// cannot use INDEXED BY or NOT INDEXED.
fn in_trigger_body(ctx: &Context) -> bool {
    ctx.current_origin_path().0.contains(&Origin::TriggerBody)
}

/// Generate an UPDATE statement.
#[trace_gen(Origin::Update)]
pub fn generate_update<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let update_config = &generator.policy().update_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(update_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    if table.columns.is_empty() {
        return Err(GenError::schema_empty("columns"));
    }

    let from_result = if ctx.gen_bool_with_prob(update_config.from_probability) {
        generate_update_from(generator, ctx, &table)?
    } else {
        None
    };

    // Target table alias (UPDATE t AS x SET x.col = ...) — only when FROM is present
    let target_alias = if from_result.is_some()
        && ctx.gen_bool_with_prob(update_config.target_alias_probability)
    {
        Some(ctx.next_table_alias())
    } else {
        None
    };

    // Build the scope: target table (with optional alias), FROM table, JOIN tables
    let mut scope_tables = vec![(table.clone(), target_alias.clone())];
    let mut from_table_for_scope = None;
    let (from_clause, joins) = if let Some(ref result) = from_result {
        from_table_for_scope = Some(result.from_table.clone());
        scope_tables.push((result.from_table.clone(), result.from_clause.alias.clone()));
        // Add any JOIN tables to scope
        for join in &result.joins {
            if let Some(join_table) = generator
                .schema()
                .tables
                .iter()
                .find(|t| t.qualified_name() == join.table)
            {
                scope_tables.push((join_table.clone(), join.alias.clone()));
            }
        }
        (Some(result.from_clause.clone()), result.joins.clone())
    } else {
        (None, vec![])
    };

    let in_trigger = in_trigger_body(ctx);
    ctx.with_table_scope(scope_tables, |ctx| {
        // Unspecified by SQL: the order in which an UPDATE visits rows. With
        // OR FAIL a multi-row UPDATE keeps the rows changed before the
        // conflicting one. Outside a trigger body the statement fixes the
        // order of the rows below, so OR FAIL is allowed there. A trigger body
        // cannot fix the order: it gets no OR FAIL.
        let conflict = generate_conflict_clause(
            ctx,
            update_config.or_replace_probability,
            update_config.or_ignore_probability,
            !in_trigger,
            !table.strict,
        );

        // Generate SET clause
        let sets = generate_update_sets(generator, ctx)?;

        // Generate optional WHERE clause
        let where_clause =
            if let (Some(fc), Some(from_table)) = (&from_clause, &from_table_for_scope) {
                generate_update_from_where_clause(
                    generator,
                    ctx,
                    &table,
                    from_table,
                    fc.alias.as_deref(),
                    update_config.where_probability,
                )?
            } else if ctx.gen_bool_with_prob(update_config.where_probability) {
                Some(generate_condition(generator, ctx)?)
            } else {
                None
            };

        // --- RETURNING ---
        let returning = if ctx.gen_bool_with_prob(update_config.returning_probability) {
            generate_update_returning(generator, ctx).ok()
        } else {
            None
        };

        // Unspecified by SQL: the order in which an UPDATE visits rows. When a
        // constraint resolves conflicts with REPLACE, IGNORE or FAIL, the rows
        // that the UPDATE keeps depend on that order, and the two engines'
        // planners may pick different orders. Fix the order. UPDATE ... FROM
        // already scans NOT INDEXED.
        //
        // Turso bug: an UPDATE with RETURNING gets NOT INDEXED because SQLite
        // collects the rowids of such an UPDATE first and changes the rows in
        // rowid order, while Turso changes them in index order:
        //   CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE, c);
        //   CREATE INDEX ic ON t(c);
        //   INSERT INTO t VALUES (1,1,20),(2,2,10);
        //   UPDATE OR IGNORE t SET b = 5 WHERE c > 0 RETURNING a;
        // SQLite sets b = 5 in row 1; Turso sets it in row 2.
        let depends_on_row_order = conflict.is_some_and(ConflictClause::depends_on_row_order)
            || table.has_order_dependent_conflict;
        let mut indexed_by = None;
        let mut where_clause = where_clause;
        let mut not_indexed = from_clause.is_some();
        if depends_on_row_order && from_clause.is_none() {
            if in_trigger {
                // A trigger body cannot name an index or NOT INDEXED. Limit
                // the UPDATE to at most one row, whose result does not depend
                // on an order.
                let single_row = single_row_condition(generator, ctx, &table);
                where_clause = Some(and_condition(ctx, single_row, where_clause));
            } else if let Some((index, seek)) = returning
                .is_none()
                .then(|| {
                    choose_index_scan(
                        generator,
                        ctx,
                        &table,
                        &sets,
                        update_config.indexed_by_probability,
                    )
                })
                .flatten()
            {
                // Both engines scan the index from the first key that the
                // seek term allows, in index order.
                indexed_by = Some(index);
                where_clause = Some(and_condition(ctx, seek, where_clause));
            } else {
                // Both engines scan the table in rowid order.
                not_indexed = true;
            }
        }

        Ok(Stmt::Update(UpdateStmt {
            with_clause: with_clause.clone(),
            table: table.qualified_name(),
            alias: target_alias.clone(),
            sets,
            from: from_clause.clone(),
            joins: joins.clone(),
            where_clause,
            conflict,
            returning,
            // Unspecified by SQL: which source row an UPDATE ... FROM uses
            // when its join matches a target row against several source rows.
            // The engine picks one by scan order. Force a table
            // scan on the target and sources so SQLite and Turso pick the same
            // one. An UPDATE whose result depends on the order of the rows
            // also gets NOT INDEXED or INDEXED BY (see above).
            not_indexed,
            indexed_by,
        }))
    })
}

/// Returns `left AND right`, or `left` when there is no `right`.
fn and_condition(ctx: &mut Context, left: Expr, right: Option<Expr>) -> Expr {
    match right {
        Some(right) => Expr::binary_op(ctx, left, BinOp::And, right),
        None => left,
    }
}

/// A condition that at most one row of `table` matches: its INTEGER PRIMARY
/// KEY, or else its rowid, equals an integer.
fn single_row_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> Expr {
    let key = table
        .columns
        .iter()
        .find(|c| c.primary_key && c.data_type == DataType::Integer)
        .map_or_else(|| "rowid".to_string(), |c| c.name.clone());
    let column = ColumnDef::new(key.clone(), DataType::Integer);
    let value = loop {
        // NULL matches no row, but keep the condition useful.
        let lit = generate_value_literal(generator, ctx, &table.name, &column, 0.8);
        if !matches!(lit, Literal::Null) {
            break lit;
        }
    };
    let left = Expr::column_ref(ctx, None, key);
    let right = Expr::literal(ctx, value);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// With probability `probability`, pick an index of `table` for `INDEXED BY`
/// and a term that the index can seek on: its first column compared with a
/// literal. Returns `None` otherwise, or when the table has no such index.
///
/// The choice prefers an index that has none of the columns that `sets`
/// writes. An UPDATE that writes a column of the index it scans collects the
/// rowids before it changes rows, and an UPDATE that does not write one can
/// change rows while it scans; the preference keeps the second kind common.
///
/// The term is a plain comparison, not an IN list. Unspecified by SQL: the
/// order in which an engine visits the values of an IN list (list order or
/// sorted order).
fn choose_index_scan<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    sets: &[(String, Expr)],
    probability: f64,
) -> Option<(String, Expr)> {
    if probability <= 0.0 || !ctx.gen_bool_with_prob(probability) {
        return None;
    }
    let candidates: Vec<(&Index, &ColumnDef)> = generator
        .schema()
        .indexes_for_table_in_database(&table.name, table.database.as_deref())
        .into_iter()
        .filter(|index| !index.partial)
        .filter_map(|index| {
            let first = index.columns.first()?;
            let column = table
                .columns
                .iter()
                .find(|c| &c.name == first && !c.data_type.is_array())?;
            Some((index, column))
        })
        .collect();
    let not_written: Vec<(&Index, &ColumnDef)> = candidates
        .iter()
        .filter(|(index, _)| {
            !index
                .columns
                .iter()
                .any(|c| sets.iter().any(|(name, _)| name == c))
        })
        .copied()
        .collect();
    let candidates = if !not_written.is_empty() && ctx.gen_bool_with_prob(0.8) {
        not_written
    } else {
        candidates
    };
    let (index, column) = ctx.choose(&candidates).copied()?;
    let (index_name, column) = (index.name.clone(), column.clone());
    let ops = [BinOp::Eq, BinOp::Lt, BinOp::Le, BinOp::Gt, BinOp::Ge];
    let op = *ctx.choose(&ops).unwrap();
    let value = loop {
        // `x < NULL` matches no row.
        let lit = generate_value_literal(generator, ctx, &table.name, &column, 0.7);
        if !matches!(lit, Literal::Null) {
            break lit;
        }
    };
    let left = Expr::column_ref(ctx, None, column.name.clone());
    let right = Expr::literal(ctx, value);
    Some((index_name, Expr::binary_op(ctx, left, op, right)))
}

/// Generate the SET clause for an UPDATE statement.
///
/// All columns are eligible. Primary key columns are included with lower
/// probability controlled by `UpdateConfig::primary_key_update_probability`.
/// Each assignment value may be an expression (with column refs enabled, so
/// `SET x = x + 1` is valid) controlled by `UpdateConfig::expression_value_probability`.
///
/// When a FROM clause is active (multiple tables in scope), SET values may
/// reference FROM-side columns (e.g. `SET x = src.y`), controlled by
/// `UpdateConfig::from_set_reference_probability`.
#[trace_gen(Origin::UpdateSet)]
fn generate_update_sets<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<(String, Expr)>, GenError> {
    let update_config = &generator.policy().update_config;
    let pk_prob = update_config.primary_key_update_probability;
    let expr_prob = update_config.expression_value_probability;
    let expr_max_depth = update_config.expression_value_max_depth;
    let from_ref_prob = update_config.from_set_reference_probability;
    let reuse_prob = update_config.reuse_stored_value_probability;

    // Read table columns from scope
    let table_columns = ctx.tables_in_scope()[0].table.columns.clone();
    let table_name = ctx.tables_in_scope()[0].table.name.clone();
    let unique_columns: Vec<String> = ctx.tables_in_scope()[0]
        .table
        .unique_constraints
        .iter()
        .flatten()
        .cloned()
        .collect();

    // Collect FROM-side tables for cross-table references
    let from_tables: Vec<_> = if ctx.tables_in_scope().len() > 1 {
        ctx.tables_in_scope()[1..]
            .iter()
            .map(|st| (st.qualifier.clone(), st.table.columns.clone()))
            .collect()
    } else {
        vec![]
    };

    // Build candidate columns: always include non-PK, include PK with probability
    let candidates: Vec<_> = table_columns
        .iter()
        .filter(|c| !c.primary_key || ctx.gen_bool_with_prob(pk_prob))
        .cloned()
        .collect();

    // If all PK columns were filtered out and there are no others, fall back to all columns
    let candidates = if candidates.is_empty() {
        table_columns
    } else {
        candidates
    };

    let max_sets = update_config.max_set_clauses.min(candidates.len());
    let min_sets = update_config.min_set_clauses.min(max_sets);
    let num_sets = ctx.gen_range_inclusive(min_sets, max_sets);
    let mut sets = Vec::with_capacity(num_sets);

    // For UPDATE expressions, create a generator with capped depth.
    // Column refs are valid (e.g. SET x = x + 1).
    let update_expr_gen = if expr_prob > 0.0 {
        let mut policy = generator.policy().clone();
        policy.max_expr_depth = expr_max_depth;
        Some(SqlGen::<C>::new(generator.schema().clone(), policy))
    } else {
        None
    };

    let first_unique = candidates
        .iter()
        .filter(|c| unique_columns.contains(&c.name))
        .cloned()
        .collect::<Vec<_>>();
    for i in 0..num_sets {
        let col = if i == 0
            && !first_unique.is_empty()
            && ctx.gen_bool_with_prob(update_config.unique_column_probability)
        {
            ctx.choose(&first_unique).unwrap()
        } else {
            ctx.choose(&candidates).unwrap()
        };

        // For array columns, 50% chance of read-modify-write expression
        if col.data_type.is_array() && ctx.gen_bool_with_prob(0.5) {
            let col_name = col.name.clone();
            let col_data_type = col.data_type;
            let variant = ctx.gen_range(3);
            let col_ref = Expr::column_ref(ctx, None, col_name.clone());
            let array_expr = match variant {
                0 => {
                    // array_append(col, <literal>)
                    let elem_type = col_data_type
                        .array_element_type()
                        .unwrap_or(DataType::Integer);
                    let lit = generate_literal(ctx, elem_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_APPEND".to_string(), vec![col_ref, lit_expr])
                }
                1 => {
                    // array_remove(col, <literal>)
                    let elem_type = col_data_type
                        .array_element_type()
                        .unwrap_or(DataType::Integer);
                    let lit = generate_literal(ctx, elem_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_REMOVE".to_string(), vec![col_ref, lit_expr])
                }
                _ => {
                    // array_cat(col, <array_literal>)
                    let lit = generate_literal(ctx, col_data_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_CAT".to_string(), vec![col_ref, lit_expr])
                }
            };
            sets.push((col_name, array_expr));
            continue;
        }

        // When FROM is active, try referencing a FROM-side column
        if !from_tables.is_empty() && ctx.gen_bool_with_prob(from_ref_prob) {
            if let Some(expr) = generate_from_column_ref(ctx, col, &from_tables, generator.policy())
            {
                sets.push((col.name.clone(), expr));
                continue;
            }
        }

        if let Some(ref expr_gen) = update_expr_gen {
            if ctx.gen_bool_with_prob(expr_prob) {
                if let Ok(expr) = generate_expr(expr_gen, ctx, 0) {
                    sets.push((col.name.clone(), expr));
                    continue;
                }
            }
        }
        let lit = generate_value_literal(generator, ctx, &table_name, col, reuse_prob);
        sets.push((col.name.clone(), Expr::literal(ctx, lit)));
    }

    Ok(sets)
}

/// Generate a column reference from a FROM-side table for use in a SET clause.
///
/// Tries to find a type-compatible column from one of the FROM tables. Falls back
/// to any column if no exact type match exists. Returns None if no columns available.
fn generate_from_column_ref(
    ctx: &mut Context,
    target_col: &crate::schema::ColumnDef,
    from_tables: &[(String, Vec<crate::schema::ColumnDef>)],
    policy: &crate::policy::Policy,
) -> Option<Expr> {
    // Pick a random FROM table
    let (qualifier, columns) = ctx.choose(from_tables)?;
    if columns.is_empty() {
        return None;
    }

    // Try to find a type-compatible column
    let compatible: Vec<_> = columns
        .iter()
        .filter(|c| c.data_type == target_col.data_type && !c.data_type.is_array())
        .collect();
    let non_array: Vec<_> = columns.iter().filter(|c| !c.data_type.is_array()).collect();
    let source_col = if compatible.is_empty() {
        // Fall back to any non-array column
        ctx.choose(&non_array)?
    } else {
        ctx.choose(&compatible)?
    };

    // 50% bare ref, 50% expression wrapping the ref (e.g. src.col + 1)
    let col_ref = Expr::column_ref(ctx, Some(qualifier.clone()), source_col.name.clone());
    if ctx.gen_bool_with_prob(0.5) {
        Some(col_ref)
    } else {
        let lit = generate_literal(ctx, source_col.data_type, policy);
        let lit_expr = Expr::literal(ctx, lit);
        let op = if source_col.data_type == DataType::Text {
            BinOp::Concat
        } else {
            *ctx.choose(&[BinOp::Add, BinOp::Sub, BinOp::Mul]).unwrap()
        };
        Some(Expr::binary_op(ctx, col_ref, op, lit_expr))
    }
}

/// Generate an optional conflict clause (OR ABORT/FAIL/IGNORE/REPLACE/ROLLBACK).
///
/// Uses the existing `or_replace_probability` and `or_ignore_probability` from the config,
/// plus equal weights for Abort, Fail, and Rollback. If neither or_replace nor or_ignore
/// has any probability, no conflict clause is generated.
///
/// `allow_fail` gates OR FAIL. Unspecified by SQL: the order in which a
/// multi-row UPDATE visits rows. OR FAIL keeps the rows updated before the
/// conflicting one, so the surviving rows depend on that order. Callers whose
/// result would then be order-dependent pass `false`.
///
/// `allow_rollback` gates OR ROLLBACK. Callers pass `false` for a STRICT
/// table.
/// Turso bug: Turso applies OR ROLLBACK to the error for a value of the wrong
/// type in a STRICT column and rolls back the transaction. SQLite ends only
/// the statement for that error, as for ABORT:
///   CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER) STRICT;
///   BEGIN; INSERT INTO t VALUES (1, 1);
///   INSERT OR ROLLBACK INTO t VALUES (2, 'x'); COMMIT;
/// SQLite keeps row 1; Turso loses it and COMMIT fails.
fn generate_conflict_clause(
    ctx: &mut Context,
    or_replace_prob: f64,
    or_ignore_prob: f64,
    allow_fail: bool,
    allow_rollback: bool,
) -> Option<ConflictClause> {
    // Total probability of getting any conflict clause
    let total_prob = or_replace_prob + or_ignore_prob;
    if total_prob <= 0.0 {
        return None;
    }

    // First decide whether to generate a conflict clause at all
    if !ctx.gen_bool_with_prob(total_prob.min(1.0)) {
        return None;
    }

    // Weighted selection among the five variants.
    // Scale replace/ignore to integer weights, give abort/fail/rollback equal share of the remaining space.
    let replace_w = (or_replace_prob * 100.0) as u32;
    let ignore_w = (or_ignore_prob * 100.0) as u32;
    let other_w = ((replace_w + ignore_w) / 3).max(1);
    let fail_w = if allow_fail { other_w } else { 0 };
    let rollback_w = if allow_rollback { other_w } else { 0 };

    let items = [
        (ConflictClause::Replace, replace_w),
        (ConflictClause::Ignore, ignore_w),
        (ConflictClause::Abort, other_w),
        (ConflictClause::Fail, fail_w),
        (ConflictClause::Rollback, rollback_w),
    ];

    let weights: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    ctx.weighted_index(&weights).map(|idx| items[idx].0)
}

/// Generate a DELETE statement.
#[trace_gen(Origin::Delete)]
pub fn generate_delete<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let delete_config = &generator.policy().delete_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(delete_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    ctx.with_table_scope([(table.clone(), None)], |ctx| {
        // Generate optional WHERE clause (almost always have one to avoid deleting everything)
        let where_clause = if ctx.gen_bool_with_prob(delete_config.where_probability) {
            Some(generate_condition(generator, ctx)?)
        } else {
            None
        };

        // --- RETURNING (not yet implemented) ---
        if ctx.gen_bool_with_prob(delete_config.returning_probability) {
            let _ = generate_delete_returning(generator, ctx);
        }

        Ok(Stmt::Delete(DeleteStmt {
            with_clause: with_clause.clone(),
            table: table.qualified_name(),
            where_clause,
        }))
    })
}

/// Generate a CREATE TABLE statement.
pub fn generate_create_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let create_table_config = &generator.policy().create_table_config;

    let attached = &generator.schema().attached_databases;
    let target_db = {
        let mut choices: Vec<Option<&str>> = vec![None];
        choices.push(Some("temp"));
        for db in attached {
            if db == "temp" {
                continue;
            }
            choices.push(Some(db.as_str()));
        }
        ctx.choose(&choices).copied().flatten()
    };

    // Generate a unique table name in the target schema.
    let existing_names = generator.schema().table_names_in_database(target_db);
    let table_name = ctx.gen_unique_name("tbl", &existing_names);

    // Generate columns
    let num_cols = ctx.gen_range_inclusive(
        create_table_config.min_columns,
        create_table_config.max_columns,
    );
    let mut columns = Vec::with_capacity(num_cols);
    let mut col_names: std::collections::HashSet<String> = std::collections::HashSet::new();

    // First column is usually the primary key
    let pk_name = ctx.gen_unique_name("col", &col_names);
    col_names.insert(pk_name.clone());
    let conflict_prob = create_table_config.constraint_conflict_probability;
    let conflict_weights = &create_table_config.constraint_conflict_weights;
    columns.push(ColumnDefStmt {
        name: pk_name,
        data_type: DataType::Integer,
        type_name: None,
        primary_key: true,
        primary_key_conflict: generate_constraint_conflict(ctx, conflict_prob, conflict_weights),
        // An INTEGER PRIMARY KEY is never NULL, and the statement does not
        // write its NOT NULL.
        not_null: true,
        not_null_conflict: None,
        unique: false,
        unique_conflict: None,
        default: None,
        check: None,
        generated: None,
    });

    // Generate additional columns
    for _ in 1..num_cols {
        let data_type = if create_table_config.array_column_probability > 0.0
            && ctx.gen_bool_with_prob(create_table_config.array_column_probability)
        {
            // Pick an array type
            let array_types = [
                DataType::IntegerArray,
                DataType::RealArray,
                DataType::TextArray,
            ];
            *ctx.choose(&array_types).unwrap()
        } else {
            // Pick a non-array type
            let base_types = [
                DataType::Integer,
                DataType::Real,
                DataType::Text,
                DataType::Blob,
                DataType::Numeric,
                DataType::Any,
            ];
            *ctx.choose(&base_types).unwrap()
        };
        let type_name = choose_type_name(ctx, data_type);
        let mut not_null = ctx.gen_bool_with_prob(create_table_config.not_null_probability);
        let mut unique = ctx.gen_bool_with_prob(create_table_config.unique_probability);
        let default = if ctx.gen_bool_with_prob(create_table_config.default_probability) {
            let lit = generate_literal(ctx, data_type, generator.policy());
            Some(Expr::literal(ctx, lit))
        } else {
            None
        };
        let name = ctx.gen_unique_name("col", &col_names);
        col_names.insert(name.clone());

        let check = if ctx.gen_bool_with_prob(create_table_config.check_constraint_probability) {
            generate_check_constraint(generator, ctx, &name, data_type)?
        } else {
            None
        };

        // Generated columns cannot have DEFAULT, NOT NULL, or UNIQUE.
        // A generated column without a declared type is not generated.
        // SQLite bug, in 3.50.4 and still in 3.54.1: an index on such a column
        // stores an integral REAL that the column copies from a REAL column as
        // an INTEGER, so the value read through the index has another type:
        //   CREATE TABLE t(a REAL, c AS (a)); INSERT INTO t(a) VALUES (2.0);
        //   CREATE INDEX i ON t(c);
        //   SELECT typeof(c) FROM t INDEXED BY i WHERE c > 0;
        // SQLite returns 'integer', and 'real' with NOT INDEXED. Turso returns
        // 'real' in both.
        let generated = if default.is_none()
            && !matches!(
                data_type,
                DataType::Any
                    | DataType::Blob
                    | DataType::Null
                    | DataType::IntegerArray
                    | DataType::RealArray
                    | DataType::TextArray
            )
            && ctx.gen_bool_with_prob(create_table_config.generated_column_probability)
        {
            generate_gencol_expr(generator, ctx, &columns).ok()
        } else {
            None
        };
        if generated.is_some() {
            not_null = false;
            unique = false;
        }

        let not_null_conflict = if not_null {
            generate_constraint_conflict(ctx, conflict_prob, conflict_weights)
        } else {
            None
        };
        let unique_conflict = if unique {
            generate_constraint_conflict(ctx, conflict_prob, conflict_weights)
        } else {
            None
        };
        columns.push(ColumnDefStmt {
            name,
            data_type,
            type_name,
            primary_key: false,
            primary_key_conflict: None,
            not_null,
            not_null_conflict,
            unique,
            unique_conflict,
            default,
            check,
            generated,
        });
    }

    // Table-level UNIQUE constraints over columns that are not generated.
    // Array columns cannot be compared, so they are left out.
    let mut unique_constraints = Vec::new();
    let unique_candidates: Vec<String> = columns
        .iter()
        .filter(|c| c.generated.is_none() && !c.data_type.is_array())
        .map(|c| c.name.clone())
        .collect();
    for _ in 0..create_table_config.max_table_unique_constraints {
        if unique_candidates.is_empty()
            || !ctx.gen_bool_with_prob(create_table_config.table_unique_probability)
        {
            continue;
        }
        let mut pool = unique_candidates.clone();
        let count = ctx.gen_range_inclusive(1, pool.len().min(3));
        let mut unique_columns = Vec::with_capacity(count);
        for _ in 0..count {
            unique_columns.push(pool.swap_remove(ctx.gen_range(pool.len())));
        }
        // Turso bug: SQLite merges a UNIQUE constraint over the same columns
        // as an earlier PRIMARY KEY or UNIQUE constraint into the earlier one,
        // and the earlier one takes the ON CONFLICT clause of the later one.
        // Turso keeps the earlier clause: with `CREATE TABLE t(a INTEGER
        // PRIMARY KEY, b UNIQUE, UNIQUE (b) ON CONFLICT IGNORE)`, `INSERT INTO
        // t VALUES (1, 7), (2, 7)` inserts one row in SQLite and fails in
        // Turso. Leave out such a constraint.
        let same_columns = |names: &[String]| {
            let mut a = names.to_vec();
            let mut b = unique_columns.clone();
            a.sort();
            b.sort();
            a == b
        };
        let duplicates_earlier = columns
            .iter()
            .any(|c| (c.unique || c.primary_key) && same_columns(std::slice::from_ref(&c.name)))
            || unique_constraints
                .iter()
                .any(|u: &UniqueConstraint| same_columns(&u.columns));
        if duplicates_earlier {
            continue;
        }
        unique_constraints.push(UniqueConstraint {
            columns: unique_columns,
            conflict: generate_constraint_conflict(ctx, conflict_prob, conflict_weights),
        });
    }

    // --- CREATE TABLE ... AS SELECT (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_table_config.as_select_probability) {
        return generate_create_table_as_select(generator, ctx);
    }

    // --- Table-level constraints (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_table_config.foreign_key_probability) {
        let _ = generate_foreign_key(generator, ctx);
    }

    let temporary = match target_db {
        Some("temp") => Some(if ctx.gen_bool() {
            TemporaryKeyword::Temp
        } else {
            TemporaryKeyword::Temporary
        }),
        _ => None,
    };
    let qualified_table_name = match target_db {
        Some("temp") => table_name,
        Some(db) => format!("{db}.{table_name}"),
        None => table_name,
    };

    // Force STRICT when any column has an array type (arrays require STRICT tables).
    let has_array_column = columns.iter().any(|c| c.data_type.is_array());
    let strict = has_array_column || ctx.gen_bool_with_prob(create_table_config.strict_probability);

    // STRICT tables allow only INT, INTEGER, REAL, TEXT, BLOB and ANY:
    // convert the other types to Integer and declare an untyped column ANY.
    // A STRICT table gets no generated columns.
    // SQLite 3.50.4 bug, fixed in 3.54.1: 3.50.4 does not type-check a
    // generated column of a STRICT table. `CREATE TABLE t(a TEXT, b INTEGER
    // AS (a)) STRICT; INSERT INTO t(a) VALUES ('x')` succeeds in 3.50.4 and
    // fails in 3.54.1 and Turso with "cannot store TEXT value in INTEGER
    // column t.b".
    if strict {
        for col in &mut columns {
            if matches!(col.data_type, DataType::Null | DataType::Numeric) {
                col.data_type = DataType::Integer;
                col.type_name = None;
            }
            if col.data_type == DataType::Any {
                col.type_name = Some("ANY");
            }
            col.generated = None;
        }
    }

    Ok(Stmt::CreateTable(CreateTableStmt {
        table: qualified_table_name,
        columns,
        unique_constraints,
        if_not_exists: ctx.gen_bool_with_prob(create_table_config.if_not_exists_probability),
        strict,
        temporary,
    }))
}

/// With probability `probability`, pick the conflict resolution algorithm of
/// an `ON CONFLICT` clause on a PRIMARY KEY, NOT NULL or UNIQUE constraint.
fn generate_constraint_conflict(
    ctx: &mut Context,
    probability: f64,
    weights: &ConflictAlgorithmWeights,
) -> Option<ConflictClause> {
    if probability <= 0.0 || !ctx.gen_bool_with_prob(probability) {
        return None;
    }
    let items = [
        (ConflictClause::Rollback, weights.rollback),
        (ConflictClause::Abort, weights.abort),
        (ConflictClause::Fail, weights.fail),
        (ConflictClause::Ignore, weights.ignore),
        (ConflictClause::Replace, weights.replace),
    ];
    let item_weights: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    ctx.weighted_index(&item_weights).map(|i| items[i].0)
}

/// Pick the type name to declare a column of type `data_type` with, when it
/// is not the name of the type itself. A NUMERIC column is declared with one
/// of several type names that SQLite gives NUMERIC affinity.
fn choose_type_name(ctx: &mut Context, data_type: DataType) -> Option<&'static str> {
    const NUMERIC_NAMES: [&str; 5] = [
        "NUMERIC",
        "DECIMAL(10,2)",
        "BOOLEAN",
        "DATETIME",
        "NUMERIC(5)",
    ];
    match data_type {
        DataType::Numeric => Some(NUMERIC_NAMES[ctx.gen_range(NUMERIC_NAMES.len())]),
        _ => None,
    }
}

/// Generate a DROP TABLE statement.
pub fn generate_drop_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let drop_table_config = &generator.policy().drop_table_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?;

    Ok(Stmt::DropTable(DropTableStmt {
        table: table.qualified_name(),
        if_exists: ctx.gen_bool_with_prob(drop_table_config.if_exists_probability),
    }))
}

/// Generate an ALTER TABLE statement.
#[trace_gen(Origin::AlterTable)]
pub fn generate_alter_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let alter_config = &generator.policy().alter_table_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    let action = generate_alter_table_action(generator, ctx, &table, alter_config)?;

    Ok(Stmt::AlterTable(AlterTableStmt {
        table: table.qualified_name(),
        action,
    }))
}

/// Generate an ALTER TABLE action.
#[trace_gen(Origin::AlterTableAction)]
fn generate_alter_table_action<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &crate::schema::Table,
    config: &AlterTableConfig,
) -> Result<AlterTableAction, GenError> {
    let weights = &config.action_weights;

    // Check which actions are possible
    let droppable_columns: Vec<_> = table.columns.iter().filter(|c| !c.primary_key).collect();
    let can_drop_column = !droppable_columns.is_empty();
    let can_rename_column = !table.columns.is_empty();

    // Build weights, disabling impossible actions
    let items = [
        (AlterTableActionKind::RenameTo, weights.rename_table),
        (AlterTableActionKind::AddColumn, weights.add_column),
        (
            AlterTableActionKind::DropColumn,
            if can_drop_column {
                weights.drop_column
            } else {
                0
            },
        ),
        (
            AlterTableActionKind::RenameColumn,
            if can_rename_column {
                weights.rename_column
            } else {
                0
            },
        ),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx.weighted_index(&weight_vec).ok_or_else(|| {
        GenError::exhausted(
            "alter_table_action",
            "no valid alter table actions available",
        )
    })?;

    let existing_table_names = generator
        .schema()
        .table_names_in_database(table.database.as_deref());
    let existing_col_names: std::collections::HashSet<String> =
        table.columns.iter().map(|c| c.name.clone()).collect();

    match items[idx].0 {
        AlterTableActionKind::RenameTo => {
            let new_name = ctx.gen_unique_name_excluding("tbl", &existing_table_names, &table.name);
            Ok(AlterTableAction::RenameTo(new_name))
        }
        AlterTableActionKind::AddColumn => {
            let col_name = ctx.gen_unique_name("col", &existing_col_names);

            let types = [
                DataType::Integer,
                DataType::Real,
                DataType::Text,
                DataType::Blob,
                DataType::Numeric,
                DataType::Any,
            ];
            let data_type = *ctx.choose(&types).unwrap();
            let type_name = match data_type {
                DataType::Any if table.strict => Some("ANY"),
                DataType::Numeric if table.strict => Some("INTEGER"),
                _ => choose_type_name(ctx, data_type),
            };
            let not_null = ctx.gen_bool_with_prob(config.not_null_probability);

            Ok(AlterTableAction::AddColumn(Box::new(ColumnDefStmt {
                name: col_name,
                data_type,
                type_name,
                primary_key: false,
                primary_key_conflict: None,
                not_null,
                not_null_conflict: None,
                unique: false,
                unique_conflict: None,
                default: None,
                check: None,
                generated: None,
            })))
        }
        AlterTableActionKind::DropColumn => {
            let col = ctx.choose(&droppable_columns).unwrap();
            Ok(AlterTableAction::DropColumn(col.name.clone()))
        }
        AlterTableActionKind::RenameColumn => {
            let col = ctx.choose(&table.columns).unwrap();
            let new_name = ctx.gen_unique_name("col", &existing_col_names);

            Ok(AlterTableAction::RenameColumn {
                old_name: col.name.clone(),
                new_name,
            })
        }
    }
}

/// Generate a CREATE INDEX statement.
pub fn generate_create_index<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let create_index_config = &generator.policy().create_index_config;

    let tables = &generator.schema().tables;
    let conflict_tables: Vec<&Table> = tables
        .iter()
        .filter(|t| t.has_order_dependent_conflict)
        .collect();
    let table = if !conflict_tables.is_empty()
        && ctx.gen_bool_with_prob(create_index_config.conflict_table_probability)
    {
        (*ctx.choose(&conflict_tables).unwrap()).clone()
    } else {
        ctx.choose(tables)
            .ok_or_else(|| GenError::schema_empty("tables"))?
            .clone()
    };

    // Generate unique index name.
    //
    // Note: SQLite's grammar does NOT accept TEMP/TEMPORARY on
    // CREATE INDEX. Indexes on temp tables are created via either
    // `CREATE INDEX temp.<name>` or by indexing an unqualified temp
    // table; the index implicitly lives in the temp schema.
    let existing_names = generator
        .schema()
        .index_names_in_database(table.database.as_deref());
    let prefix = format!("idx_{}", table.name);
    let index_name = ctx.gen_unique_name(&prefix, &existing_names);
    let qualified_index_name = match table.database.as_deref() {
        Some(db) => format!("{db}.{index_name}"),
        None => index_name,
    };

    // Select columns for the index
    let max_cols = table.columns.len().min(create_index_config.max_columns);
    let num_cols = ctx.gen_range_inclusive(1, max_cols);
    let mut columns: Vec<String> = (0..num_cols)
        .filter_map(|_| ctx.choose(&table.columns).map(|c| c.name.clone()))
        .collect();
    let non_key: Vec<String> = table
        .columns
        .iter()
        .filter(|c| {
            !table
                .unique_constraints
                .iter()
                .flatten()
                .any(|k| k == &c.name)
        })
        .map(|c| c.name.clone())
        .collect();
    if !columns.is_empty()
        && !non_key.is_empty()
        && non_key.len() < table.columns.len()
        && ctx.gen_bool_with_prob(create_index_config.non_key_first_column_probability)
    {
        columns[0].clone_from(ctx.choose(&non_key).unwrap());
    }

    if columns.is_empty() {
        return Err(GenError::exhausted("create_index", "no columns for index"));
    }

    // --- Partial index (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_index_config.partial_index_probability) {
        let _ = generate_partial_index(generator, ctx);
    }

    // --- Expression index (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_index_config.expression_index_probability) {
        let _ = generate_expression_index(generator, ctx);
    }

    Ok(Stmt::CreateIndex(CreateIndexStmt {
        name: qualified_index_name,
        table: table.unqualified_name().to_string(),
        columns,
        unique: ctx.gen_bool_with_prob(create_index_config.unique_probability),
        if_not_exists: ctx.gen_bool_with_prob(create_index_config.if_not_exists_probability),
    }))
}

/// Generate a DROP INDEX statement.
pub fn generate_drop_index<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let drop_index_config = &generator.policy().drop_index_config;
    let ident_config = &generator.policy().identifier_config;

    // Try to use an existing index, or generate a plausible name
    let index_name = if let Some(index) = ctx.choose(&generator.schema().indexes) {
        index.qualified_name()
    } else {
        format!("idx_{}", ctx.gen_range(ident_config.name_suffix_range))
    };

    Ok(Stmt::DropIndex(DropIndexStmt {
        name: index_name,
        if_exists: ctx.gen_bool_with_prob(drop_index_config.if_exists_probability),
    }))
}

/// Generate a PRAGMA foreign_key_list statement.
pub fn generate_pragma_foreign_key_list<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    Ok(Stmt::PragmaForeignKeyList(PragmaForeignKeyListStmt {
        database: table.database.clone(),
        table: table.unqualified_name().to_string(),
    }))
}

/// Generate a CREATE TRIGGER statement.
#[trace_gen(Origin::CreateTrigger)]
pub fn generate_create_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let trigger_config = &generator.policy().trigger_config;
    let ident_config = &generator.policy().identifier_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    // Generate unique trigger name
    let trigger_name = format!(
        "trg_{}_{}",
        table.name,
        ctx.gen_range(ident_config.name_suffix_range)
    );

    // Select timing (BEFORE, AFTER, INSTEAD OF)
    let timing = generate_trigger_timing(ctx, generator)?;

    // Select event (INSERT, UPDATE, DELETE)
    let event = generate_trigger_event(ctx, generator, &table)?;

    // Generate FOR EACH ROW
    let for_each_row = ctx.gen_bool_with_prob(trigger_config.for_each_row_probability);

    // Generate optional WHEN clause
    let when_clause = if ctx.gen_bool_with_prob(trigger_config.when_probability) {
        Some(ctx.with_table_scope([(table.clone(), None)], |ctx| {
            generate_trigger_when(generator, ctx)
        })?)
    } else {
        None
    };

    // Generate trigger body (one or more statements)
    let body = generate_trigger_body(generator, ctx, trigger_config)?;

    // IF NOT EXISTS
    let if_not_exists = ctx.gen_bool_with_prob(trigger_config.if_not_exists_probability);

    // TEMP triggers can target tables in any database; non-temp
    // triggers must target tables in their own schema. Emit
    // `CREATE TEMP TRIGGER` whenever the target lives in the temp
    // schema (required) OR randomly for main-schema tables (so the
    // fuzzer exercises temp-trigger-on-main paths).
    let target_is_temp = matches!(table.database.as_deref(), Some("temp"));
    let temporary = target_is_temp || ctx.gen_bool_with_prob(0.2);

    Ok(Stmt::CreateTrigger(CreateTriggerStmt {
        name: trigger_name,
        // SQLite's grammar does not accept a schema qualifier on the
        // target of CREATE TRIGGER (`ON temp.t` is a parse error).
        // The trigger's schema is determined by the `TEMP` keyword and
        // by any qualifier on the trigger NAME, not the target.
        table: table.unqualified_name().to_string(),
        timing,
        event,
        for_each_row,
        when_clause,
        body,
        if_not_exists,
        temporary,
    }))
}

/// Generate trigger timing (BEFORE, AFTER, INSTEAD OF).
fn generate_trigger_timing<C: Capabilities>(
    ctx: &mut Context,
    generator: &SqlGen<C>,
) -> Result<TriggerTiming, GenError> {
    let weights = &generator.policy().trigger_config.timing_weights;
    let items = [
        (TriggerTiming::Before, weights.before),
        (TriggerTiming::After, weights.after),
        (TriggerTiming::InsteadOf, weights.instead_of),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx
        .weighted_index(&weight_vec)
        .ok_or_else(|| GenError::exhausted("trigger_timing", "no valid trigger timing options"))?;
    Ok(items[idx].0)
}

/// Generate trigger event (INSERT, UPDATE, DELETE).
fn generate_trigger_event<C: Capabilities>(
    ctx: &mut Context,
    generator: &SqlGen<C>,
    table: &crate::schema::Table,
) -> Result<TriggerEvent, GenError> {
    let trigger_config = &generator.policy().trigger_config;
    let weights = &trigger_config.event_weights;
    let items = [
        (TriggerEventKind::Insert, weights.insert),
        (TriggerEventKind::Update, weights.update),
        (TriggerEventKind::Delete, weights.delete),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx
        .weighted_index(&weight_vec)
        .ok_or_else(|| GenError::exhausted("trigger_event", "no valid trigger event options"))?;

    Ok(match items[idx].0 {
        TriggerEventKind::Insert => TriggerEvent::Insert,
        TriggerEventKind::Update => {
            // UPDATE event - optionally with specific columns
            if ctx.gen_bool_with_prob(trigger_config.update_of_columns_probability)
                && !table.columns.is_empty()
            {
                let num_cols = ctx.gen_range_inclusive(
                    1,
                    trigger_config
                        .max_update_of_columns
                        .min(table.columns.len()),
                );
                let columns: Vec<String> = (0..num_cols)
                    .filter_map(|_| ctx.choose(&table.columns).map(|c| c.name.clone()))
                    .collect();
                TriggerEvent::Update(columns)
            } else {
                TriggerEvent::Update(vec![])
            }
        }
        TriggerEventKind::Delete => TriggerEvent::Delete,
    })
}

/// Generate the WHEN clause for a trigger.
#[trace_gen(Origin::TriggerWhen)]
fn generate_trigger_when<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    // Generate a simple condition using NEW or OLD references
    generate_condition(generator, ctx)
}

/// Generate the body of a trigger.
#[trace_gen(Origin::TriggerBody)]
fn generate_trigger_body<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    config: &crate::policy::TriggerConfig,
) -> Result<Vec<TriggerStmt>, GenError> {
    let num_stmts = ctx.gen_range_inclusive(config.min_body_statements, config.max_body_statements);
    let mut body = Vec::with_capacity(num_stmts);

    for _ in 0..num_stmts {
        let stmt = generate_trigger_body_stmt(generator, ctx)?;
        body.push(stmt);
    }

    Ok(body)
}

/// Generate a single statement for a trigger body.
fn generate_trigger_body_stmt<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<TriggerStmt, GenError> {
    let body_weights = &generator.policy().trigger_config.body_stmt_weights;

    let weights = [
        (TriggerBodyStmtKind::Insert, body_weights.insert),
        (TriggerBodyStmtKind::Update, body_weights.update),
        (TriggerBodyStmtKind::Delete, body_weights.delete),
        (TriggerBodyStmtKind::Select, body_weights.select),
    ];

    let weight_vec: Vec<u32> = weights.iter().map(|(_, w)| *w).collect();
    let idx = ctx.weighted_index(&weight_vec).ok_or_else(|| {
        GenError::exhausted(
            "trigger_body_stmt",
            "no valid trigger body statement options",
        )
    })?;

    match weights[idx].0 {
        TriggerBodyStmtKind::Insert => match generate_insert(generator, ctx)? {
            Stmt::Insert(stmt) => Ok(TriggerStmt::Insert(stmt)),
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Update => match generate_update(generator, ctx)? {
            Stmt::Update(stmt) => Ok(TriggerStmt::Update(stmt)),
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Delete => match generate_delete(generator, ctx)? {
            Stmt::Delete(stmt) => Ok(TriggerStmt::Delete(stmt)),
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Select => match generate_select(generator, ctx)? {
            Stmt::Select(stmt) => Ok(TriggerStmt::Select(Box::new(stmt))),
            _ => unreachable!(),
        },
    }
}

/// Generate a DROP TRIGGER statement.
pub fn generate_drop_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let trigger_config = &generator.policy().trigger_config;
    let ident_config = &generator.policy().identifier_config;

    // Generate a plausible trigger name
    let table = ctx.choose(&generator.schema().tables);
    let trigger_name = if let Some(t) = table {
        format!(
            "trg_{}_{}",
            t.name,
            ctx.gen_range(ident_config.name_suffix_range)
        )
    } else {
        format!("trg_{}", ctx.gen_range(ident_config.name_suffix_range))
    };

    Ok(Stmt::DropTrigger(DropTriggerStmt {
        name: trigger_name,
        if_exists: ctx.gen_bool_with_prob(trigger_config.if_exists_probability),
    }))
}

// ---- INSERT features ----

/// Generate the `SELECT` that gives the rows of `INSERT INTO table (columns)
/// SELECT ...`. The rows come from a table in the same database as `table`.
///
/// The SELECT orders the rows by rowid. With OR REPLACE, OR IGNORE, OR FAIL or
/// an upsert, the rows that the INSERT keeps depend on the order in which it
/// inserts them. Unspecified by SQL: the order of the rows of a SELECT without
/// ORDER BY.
#[trace_gen(Origin::InsertSelect)]
fn generate_insert_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    columns: &[String],
) -> Result<InsertSelect, GenError> {
    let reuse_prob = generator
        .policy()
        .insert_config
        .reuse_stored_value_probability;
    let sources: Vec<&Table> = generator
        .schema()
        .tables
        .iter()
        .filter(|t| t.database == table.database && !t.columns.is_empty())
        .collect();
    let source = (*ctx
        .choose(&sources)
        .ok_or_else(|| GenError::schema_empty("tables"))?)
    .clone();

    let mut select_columns = Vec::with_capacity(columns.len());
    for name in columns {
        let target = table
            .columns
            .iter()
            .find(|c| &c.name == name)
            .expect("INSERT column is a column of the table");
        let copyable: Vec<String> = source
            .columns
            .iter()
            .filter(|c| can_copy_column(table, target, &source, c))
            .map(|c| c.name.clone())
            .collect();
        if !copyable.is_empty() && ctx.gen_bool_with_prob(0.7) {
            let column = ctx.choose(&copyable).unwrap().clone();
            select_columns.push(Expr::column_ref(ctx, None, column));
        } else {
            let lit = generate_value_literal(generator, ctx, &table.name, target, reuse_prob);
            select_columns.push(Expr::literal(ctx, lit));
        }
    }
    let order_by = vec![Expr::column_ref(ctx, None, "rowid".to_string())];
    Ok(InsertSelect {
        columns: select_columns,
        table: source.qualified_name(),
        where_clause: None,
        order_by,
    })
}

/// True when an INSERT or upsert may copy a value of column `source` of
/// `source_table` into column `target` of `table`.
///
/// - An INTEGER PRIMARY KEY gets a copy only from itself. Unspecified by SQL:
///   the rowid that an INSERT picks after the largest rowid,
///   9223372036854775807, is used; both engines pick a random one. A copied
///   value can be that largest rowid. The generator does not write that value
///   as an integer literal.
/// - A STRICT table gets a copy only from a column of the same type of a
///   STRICT table. Turso bug: a value of the wrong type makes Turso fail with "cannot
///   store BLOB value in TEXT column" before it checks the rowid, while
///   SQLite first checks the rowid and, with OR IGNORE, skips the row:
///   `CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT) STRICT;
///   INSERT INTO t VALUES (1, 'x'); INSERT OR IGNORE INTO t VALUES (1, X'00');`
///   succeeds in SQLite and fails in Turso.
fn can_copy_column(
    table: &Table,
    target: &ColumnDef,
    source_table: &Table,
    source: &ColumnDef,
) -> bool {
    let target_is_rowid = target.primary_key && target.data_type == DataType::Integer;
    if target_is_rowid
        && !(source_table.name == table.name
            && source_table.database == table.database
            && source.name == target.name)
    {
        return false;
    }
    !table.strict
        || target.data_type == DataType::Any
        || (source_table.strict && source.data_type == target.data_type)
}

/// Generate the `ON CONFLICT ... DO ...` clauses of an INSERT into `table`.
///
/// A conflict target names the columns of the PRIMARY KEY, of a UNIQUE
/// constraint or of a unique index that is not partial. Every clause but the
/// last names a target, as SQLite requires.
#[trace_gen(Origin::Upsert)]
fn generate_upsert<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> Result<Vec<UpsertClause>, GenError> {
    let config = &generator.policy().insert_config.upsert_config;
    let mut targets: Vec<Vec<String>> = table.unique_constraints.clone();
    for index in generator
        .schema()
        .indexes_for_table_in_database(&table.name, table.database.as_deref())
    {
        if index.unique && !index.partial && !targets.contains(&index.columns) {
            targets.push(index.columns.clone());
        }
    }

    let count = ctx.gen_range_inclusive(1, config.max_clauses.max(1));
    let mut clauses = Vec::with_capacity(count);
    for i in 0..count {
        let last = i + 1 == count;
        let target = if targets.is_empty()
            || (last && ctx.gen_bool_with_prob(config.omit_last_target_probability))
        {
            if !last {
                // Only the last clause may omit the target.
                continue;
            }
            None
        } else {
            // A target that an earlier clause names would never be used.
            let index = ctx.gen_range(targets.len());
            Some(targets.swap_remove(index))
        };
        let action = if ctx.gen_bool_with_prob(config.do_nothing_probability) {
            UpsertAction::Nothing
        } else {
            generate_upsert_update(generator, ctx, table)
        };
        clauses.push(UpsertClause { target, action });
        if clauses.last().is_some_and(|c| c.target.is_none()) {
            break;
        }
    }
    Ok(clauses)
}

/// Generate the `DO UPDATE SET ... [WHERE ...]` action of an upsert into
/// `table`. A value is a literal, a column of the existing row, or a column
/// of the `excluded` row that the INSERT tried to insert.
fn generate_upsert_update<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> UpsertAction {
    let config = &generator.policy().insert_config.upsert_config;
    let reuse_prob = generator
        .policy()
        .update_config
        .reuse_stored_value_probability;
    let count = ctx.gen_range_inclusive(1, config.max_set_clauses.max(1).min(table.columns.len()));
    let mut columns: Vec<&ColumnDef> = table.columns.iter().collect();
    let mut sets = Vec::with_capacity(count);
    for _ in 0..count {
        let column = columns.swap_remove(ctx.gen_range(columns.len()));
        let copyable: Vec<String> = table
            .columns
            .iter()
            .filter(|c| can_copy_column(table, column, table, c))
            .map(|c| c.name.clone())
            .collect();
        // An `excluded` value is copied only into a column of the same type,
        // where storing it applies the same affinity again (see
        // `generate_upsert_update_where`).
        let same_type: Vec<String> = table
            .columns
            .iter()
            .filter(|c| c.data_type == column.data_type && copyable.contains(&c.name))
            .map(|c| c.name.clone())
            .collect();
        let value = if !same_type.is_empty()
            && ctx.gen_bool_with_prob(config.excluded_reference_probability)
        {
            let source = ctx.choose(&same_type).unwrap().clone();
            Expr::column_ref(ctx, Some("excluded".to_string()), source)
        } else if !copyable.is_empty() && ctx.gen_bool_with_prob(0.2) {
            let source = ctx.choose(&copyable).unwrap().clone();
            Expr::column_ref(ctx, None, source)
        } else {
            let lit = generate_value_literal(generator, ctx, &table.name, column, reuse_prob);
            Expr::literal(ctx, lit)
        };
        sets.push((column.name.clone(), value));
    }
    let where_clause = if ctx.gen_bool_with_prob(config.where_probability) {
        Some(generate_upsert_update_where(generator, ctx, table))
    } else {
        None
    };
    UpsertAction::Update { sets, where_clause }
}

/// Generate the WHERE of an upsert's DO UPDATE: a column of the existing row
/// compared with a literal, or whether a column of the `excluded` row is NULL.
///
/// The WHERE does not compare the value of an `excluded` column.
/// Turso bug: SQLite keeps that value as the INSERT gave it and compares it
/// with the affinity of the column; Turso applies the affinity to the value
/// and then compares it with no affinity. With `CREATE TABLE t(a INTEGER PRIMARY KEY, d NUMERIC, b)`
/// holding (0, 1, 'x'), `INSERT INTO t VALUES (0, '5', 'y') ON CONFLICT (a)
/// DO UPDATE SET b = typeof(excluded.d)` sets b to 'text' in SQLite and to
/// 'integer' in Turso, and `... DO UPDATE SET d = 99 WHERE excluded.d < '5'`
/// changes no row in SQLite and sets d = 99 in Turso. NULL is the same in
/// both.
fn generate_upsert_update_where<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
) -> Expr {
    let column = ctx.choose(&table.columns).unwrap().clone();
    if ctx.gen_bool() {
        let excluded = Expr::column_ref(ctx, Some("excluded".to_string()), column.name);
        let null = Expr::literal(ctx, Literal::Null);
        let op = if ctx.gen_bool() {
            BinOp::Is
        } else {
            BinOp::IsNot
        };
        return Expr::binary_op(ctx, excluded, op, null);
    }
    let ops = [BinOp::Eq, BinOp::Ne, BinOp::Lt, BinOp::Gt];
    let op = *ctx.choose(&ops).unwrap();
    let left = Expr::column_ref(ctx, None, column.name.clone());
    let lit = generate_value_literal(generator, ctx, &table.name, &column, 0.7);
    let right = Expr::literal(ctx, lit);
    Expr::binary_op(ctx, left, op, right)
}

#[trace_gen(Origin::InsertDefaultValues)]
fn generate_insert_default_values<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Stmt, GenError> {
    todo!("INSERT ... DEFAULT VALUES generation")
}

#[trace_gen(Origin::InsertReturning)]
fn generate_insert_returning<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    todo!("INSERT ... RETURNING generation")
}

// ---- UPDATE features ----

/// Generate the FROM clause for an UPDATE ... FROM statement.
///
/// Supports self-join (target table with mandatory alias), other tables, and
/// optional JOINs after the FROM table. Returns the FromClause, any JoinClauses,
/// and the list of tables to push into scope.
#[trace_gen(Origin::UpdateFrom)]
fn generate_update_from<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    target_table: &crate::schema::Table,
) -> Result<Option<UpdateFromResult>, GenError> {
    let update_config = &generator.policy().update_config;
    let schema_tables = &generator.schema().tables;

    // Decide: self-join (FROM target AS alias) or a different table
    let is_self_join = ctx.gen_bool_with_prob(update_config.self_join_probability);

    let from_table = if is_self_join {
        target_table.clone()
    } else {
        let candidates: Vec<_> = schema_tables
            .iter()
            .filter(|t| t.qualified_name() != target_table.qualified_name())
            .cloned()
            .collect();
        match ctx.choose(&candidates).cloned() {
            Some(t) => t,
            None => return Ok(None),
        }
    };

    // Self-joins and same-name tables require an alias to avoid ambiguity
    let needs_alias = is_self_join
        || from_table.name == target_table.name
        || (generator.policy().identifier_config.generate_table_aliases
            && ctx.gen_bool_with_prob(generator.policy().select_config.table_alias_probability));
    let use_subquery_source = ctx.gen_bool_with_prob(update_config.subquery_from_probability);
    let alias = if needs_alias || use_subquery_source {
        Some(ctx.next_table_alias())
    } else {
        None
    };

    let from_clause = crate::ast::FromClause {
        table: if use_subquery_source {
            format!("(SELECT * FROM {})", from_table.qualified_name())
        } else {
            from_table.qualified_name()
        },
        alias: alias.clone(),
    };

    // Optionally generate JOINs after the FROM table
    let joins = if ctx.gen_bool_with_prob(update_config.join_in_from_probability) {
        // Push the FROM table into scope so generate_join_clauses can see it as [0]
        let from_scope = vec![(from_table.clone(), alias)];
        ctx.with_table_scope(from_scope, |ctx| {
            super::select::generate_join_clauses(generator, ctx)
        })?
    } else {
        vec![]
    };

    Ok(Some(UpdateFromResult {
        from_clause,
        from_table,
        joins,
    }))
}

/// Result of generating an UPDATE ... FROM clause.
struct UpdateFromResult {
    from_clause: crate::ast::FromClause,
    from_table: crate::schema::Table,
    joins: Vec<crate::ast::JoinClause>,
}

fn generate_update_from_where_clause<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    target_table: &crate::schema::Table,
    from_table: &crate::schema::Table,
    from_alias: Option<&str>,
    extra_where_probability: f64,
) -> Result<Option<Expr>, GenError> {
    let target_qualifier = Some(target_table.name.clone());
    let source_qualifier = Some(
        from_alias
            .map(str::to_string)
            .unwrap_or_else(|| from_table.name.clone()),
    );
    let comparable_pairs: Vec<_> = target_table
        .columns
        .iter()
        .filter(|target_col| !target_col.data_type.is_array())
        .flat_map(|target_col| {
            from_table
                .columns
                .iter()
                .filter(move |source_col| {
                    source_col.data_type == target_col.data_type && !source_col.data_type.is_array()
                })
                .map(move |source_col| (target_col, source_col))
        })
        .collect();

    let correlated = ctx
        .choose(&comparable_pairs)
        .map(|(target_col, source_col)| {
            let left = Expr::column_ref(ctx, target_qualifier.clone(), target_col.name.clone());
            let right = Expr::column_ref(ctx, source_qualifier.clone(), source_col.name.clone());
            Expr::binary_op(ctx, left, BinOp::Eq, right)
        });

    let extra = if ctx.gen_bool_with_prob(extra_where_probability) {
        Some(generate_condition(generator, ctx)?)
    } else {
        None
    };

    Ok(match (correlated, extra) {
        (Some(lhs), Some(rhs)) => Some(Expr::binary_op(ctx, lhs, BinOp::And, rhs)),
        (Some(expr), None) | (None, Some(expr)) => Some(expr),
        (None, None) => None,
    })
}

/// Generate a RETURNING clause for an UPDATE statement.
///
/// Produces 1-3 column references from the target table (scope position 0).
#[trace_gen(Origin::UpdateReturning)]
fn generate_update_returning<C: Capabilities>(
    _generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    let columns = ctx.tables_in_scope()[0].table.columns.clone();

    if columns.is_empty() {
        return Err(GenError::schema_empty("returning columns"));
    }

    let num_cols = ctx.gen_range_inclusive(1, columns.len().min(3));
    let mut exprs = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let col = ctx.choose(&columns).unwrap();
        exprs.push(Expr::column_ref(ctx, None, col.name.clone()));
    }
    Ok(exprs)
}

// ---- DELETE features ----

#[trace_gen(Origin::DeleteReturning)]
fn generate_delete_returning<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    todo!("DELETE ... RETURNING generation")
}

// ---- CREATE TABLE features ----

/// Generate a CHECK constraint expression for a column, based on its data type.
/// Mirrors the approach from sql_gen_prop: simple, deterministic, type-appropriate constraints.
#[trace_gen(Origin::CheckConstraint)]
fn generate_check_constraint<C: Capabilities>(
    _generator: &SqlGen<C>,
    ctx: &mut Context,
    col_name: &str,
    data_type: DataType,
) -> Result<Option<Expr>, GenError> {
    match data_type {
        DataType::Integer => {
            let variant = ctx.gen_range(5);
            let expr = match variant {
                // col >= 0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
                // col > 0
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Gt, rhs)
                }
                // col BETWEEN 0 AND 1000
                2 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let low = Expr::literal(ctx, Literal::Integer(0));
                    let high = Expr::literal(ctx, Literal::Integer(1000));
                    Expr::between(ctx, col, low, high, false)
                }
                // col != 0
                3 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Ne, rhs)
                }
                // col >= N (random N in 1..100)
                _ => {
                    let n = ctx.gen_range_inclusive(1, 99) as i64;
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(n));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
            };
            Ok(Some(expr))
        }
        DataType::Real => {
            let variant = ctx.gen_range(3);
            let expr = match variant {
                // col >= 0.0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Real(0.0));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
                // col > 0.0
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Real(0.0));
                    Expr::binary_op(ctx, col, BinOp::Gt, rhs)
                }
                // col BETWEEN 0.0 AND 1000.0
                _ => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let low = Expr::literal(ctx, Literal::Real(0.0));
                    let high = Expr::literal(ctx, Literal::Real(1000.0));
                    Expr::between(ctx, col, low, high, false)
                }
            };
            Ok(Some(expr))
        }
        DataType::Text => {
            let variant = ctx.gen_range(3);
            let expr = match variant {
                // length(col) > 0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let len = Expr::function_call(ctx, "length".to_string(), vec![col]);
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, len, BinOp::Gt, rhs)
                }
                // length(col) <= 100
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let len = Expr::function_call(ctx, "length".to_string(), vec![col]);
                    let rhs = Expr::literal(ctx, Literal::Integer(100));
                    Expr::binary_op(ctx, len, BinOp::Le, rhs)
                }
                // col != ''
                _ => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Text(String::new()));
                    Expr::binary_op(ctx, col, BinOp::Ne, rhs)
                }
            };
            Ok(Some(expr))
        }
        // Blob, Null, Numeric, Any and array types don't have useful check constraints
        DataType::Blob
        | DataType::Null
        | DataType::Numeric
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => Ok(None),
    }
}

#[trace_gen(Origin::ForeignKey)]
fn generate_foreign_key<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("FOREIGN KEY generation")
}

#[trace_gen(Origin::Autoincrement)]
fn generate_autoincrement<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("AUTOINCREMENT generation")
}

/// Generates an expression over the columns declared so far, without subqueries or window functions.
fn generate_gencol_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    existing_cols: &[ColumnDefStmt],
) -> Result<Expr, GenError> {
    let scope_cols: Vec<ColumnDef> = existing_cols
        .iter()
        .filter(|c| {
            !matches!(
                c.data_type,
                DataType::Blob | DataType::IntegerArray | DataType::RealArray | DataType::TextArray
            )
        })
        .map(|c| ColumnDef::new(c.name.clone(), c.data_type))
        .collect();

    if scope_cols.is_empty() {
        return Err(GenError::exhausted("gencol", "no referenceable columns"));
    }

    let scope_table = Table::new("self".to_string(), scope_cols);

    let mut policy = generator.policy().clone();
    policy.expr_weights.subquery = 0;
    policy.expr_weights.in_subquery = 0;
    policy.expr_weights.window_function = 0;
    policy.expr_weights.column_ref = 40;
    policy.max_expr_depth = 3;
    let gencol_gen = SqlGen::<C>::new(generator.schema().clone(), policy);

    ctx.with_table_scope([(scope_table, None)], |ctx| {
        generate_expr(&gencol_gen, ctx, 0)
    })
}

#[trace_gen(Origin::GeneratedColumn)]
fn generate_generated_column<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("generated column generation")
}

#[trace_gen(Origin::CreateTableAsSelect)]
fn generate_create_table_as_select<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Stmt, GenError> {
    todo!("CREATE TABLE ... AS SELECT generation")
}

// ---- Index features ----

#[trace_gen(Origin::PartialIndex)]
fn generate_partial_index<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Expr, GenError> {
    todo!("partial index WHERE generation")
}

#[trace_gen(Origin::ExpressionIndex)]
fn generate_expression_index<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Expr, GenError> {
    todo!("expression index generation")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::{Policy, StmtWeights};
    use crate::schema::{ColumnDef, SchemaBuilder, Table};
    use crate::{DmlOnly, Full, SelectOnly};

    fn test_generator() -> SqlGen<Full> {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        SqlGen::new(schema, Policy::default())
    }

    #[test]
    fn test_generate_statement() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_statement(&generator, &mut ctx);
        assert!(stmt.is_ok());
    }

    #[test]
    fn empty_schema_never_chooses_a_statement_that_needs_a_table() {
        let generator: SqlGen<Full> = SqlGen::new(SchemaBuilder::new().build(), Policy::default());

        for seed in 0..1000 {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_statement(&generator, &mut ctx);
            assert!(stmt.is_ok(), "generation failed for seed {seed}: {stmt:?}");
        }
    }

    #[test]
    fn test_generate_insert() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_insert(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("INSERT INTO"));
    }

    #[test]
    fn test_generate_update() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_update(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("UPDATE"));
    }

    #[test]
    fn test_generate_delete() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_delete(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("DELETE FROM"));
    }

    #[test]
    fn test_select_only_capability() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .build();

        let generator: SqlGen<SelectOnly> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(42);

        // Should only generate SELECT
        for _ in 0..10 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            assert!(matches!(stmt, Stmt::Select(_)));
        }
    }

    #[test]
    fn test_dml_only_capability() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();

        let generator: SqlGen<DmlOnly> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(42);

        // Should only generate DML (SELECT, INSERT, UPDATE, DELETE)
        for _ in 0..20 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            assert!(matches!(
                stmt,
                Stmt::Select(_) | Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_)
            ));
        }
    }

    #[test]
    fn test_generate_create_trigger() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_create_trigger(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(
            sql.starts_with("CREATE TRIGGER") || sql.starts_with("CREATE TEMP TRIGGER"),
            "{sql}"
        );
        assert!(sql.contains("ON users"));
        assert!(sql.contains("BEGIN"));
        assert!(sql.contains("END"));
    }

    #[test]
    fn test_generate_drop_trigger() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_drop_trigger(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("DROP TRIGGER"));
    }

    #[test]
    fn test_trigger_timing_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different timing variants
        for seed in [42, 123, 456, 789, 1000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_create_trigger(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of BEFORE, AFTER, or INSTEAD OF
            let has_timing =
                sql.contains("BEFORE ") || sql.contains("AFTER ") || sql.contains("INSTEAD OF ");
            assert!(has_timing, "Trigger should have timing: {sql}");
        }
    }

    #[test]
    fn test_trigger_event_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different event variants
        for seed in [42, 123, 456, 789, 1000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_create_trigger(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of INSERT, UPDATE, or DELETE
            let has_event = sql.contains(" INSERT ON")
                || sql.contains(" UPDATE ON")
                || sql.contains(" UPDATE OF ")
                || sql.contains(" DELETE ON");
            assert!(has_event, "Trigger should have event: {sql}");
        }
    }

    #[test]
    fn test_generate_alter_table() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_alter_table(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("ALTER TABLE"));
    }

    #[test]
    fn test_alter_table_action_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different action variants
        for seed in [42, 123, 456, 789, 1000, 2000, 3000, 4000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_alter_table(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of RENAME TO, ADD COLUMN, DROP COLUMN, or RENAME COLUMN
            let has_action = sql.contains("RENAME TO ")
                || sql.contains("ADD COLUMN ")
                || sql.contains("DROP COLUMN ")
                || sql.contains("RENAME COLUMN ");
            assert!(has_action, "ALTER TABLE should have action: {sql}");
        }
    }

    #[test]
    fn test_insert_with_cte() {
        let policy = Policy::default().with_insert_config(crate::policy::InsertConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_insert(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("INSERT") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate INSERT with CTE");
    }

    #[test]
    fn test_update_with_cte() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("UPDATE") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate UPDATE with CTE");
    }

    #[test]
    fn test_update_with_from() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_from = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("UPDATE") && sql.contains(" FROM ") {
                    found_from = true;
                    break;
                }
            }
        }
        assert!(found_from, "Should generate UPDATE with FROM");
    }

    #[test]
    fn test_update_with_from_one_table_can_self_join() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            self_join_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_self_join = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_update(&generator, &mut ctx)
                .expect("single-table schemas should still generate UPDATE");
            if let Stmt::Update(update) = stmt {
                if update.from.is_some() {
                    // Self-join: FROM same table with alias
                    assert!(
                        update.from.as_ref().unwrap().alias.is_some(),
                        "Self-join FROM must have an alias"
                    );
                    found_self_join = true;
                }
            }
        }
        assert!(
            found_self_join,
            "Should generate UPDATE FROM with self-join on single-table schema"
        );
    }

    #[test]
    fn test_update_with_from_can_alias_source_table() {
        let policy = Policy::default()
            .with_update_config(crate::policy::UpdateConfig {
                from_probability: 1.0,
                ..Default::default()
            })
            .with_select_config(crate::policy::SelectConfig {
                table_alias_probability: 1.0,
                ..Default::default()
            });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_alias = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.contains(" FROM ") && sql.contains(" AS t") {
                    found_alias = true;
                    break;
                }
            }
        }
        assert!(
            found_alias,
            "Should generate UPDATE FROM with a source alias"
        );
    }

    #[test]
    fn test_update_with_from_generates_correlated_where_clause() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            where_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_correlated_where = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(Stmt::Update(update)) = generate_update(&generator, &mut ctx) {
                if update.from.is_some()
                    && update.where_clause.as_ref().is_some_and(|expr| {
                        let rendered = expr.to_string();
                        rendered.contains("users.") && rendered.contains("posts.")
                    })
                {
                    found_correlated_where = true;
                    break;
                }
            }
        }
        assert!(
            found_correlated_where,
            "Should generate UPDATE FROM with a correlated WHERE clause"
        );
    }

    #[test]
    fn test_update_with_from_can_use_subquery_source() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            subquery_from_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_subquery_source = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.contains(" FROM (SELECT ") {
                    found_subquery_source = true;
                    break;
                }
            }
        }
        assert!(
            found_subquery_source,
            "Should generate UPDATE FROM with a subquery source when configured"
        );
    }

    #[test]
    fn test_delete_with_cte() {
        let policy = Policy::default().with_delete_config(crate::policy::DeleteConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_delete(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("DELETE") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate DELETE with CTE");
    }

    /// Check the generated transaction statements against SQLite's rules,
    /// tracked here independently of `TransactionState`.
    #[test]
    fn transaction_statements_are_well_formed() {
        let weights = StmtWeights {
            select: 2,
            begin: 3,
            commit: 2,
            rollback: 3,
            savepoint: 4,
            release: 3,
            ..StmtWeights::select_only()
        };
        let generator = SqlGen::<Full>::new(
            test_generator().schema().clone(),
            Policy::default().with_stmt_weights(weights),
        );
        let mut ctx = Context::new_with_seed(7);
        let mut open = false;
        let mut opened_by_savepoint = false;
        let mut savepoints: Vec<String> = Vec::new();
        let mut rollbacks_to = 0;
        for _ in 0..2000 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            match &stmt {
                Stmt::Begin => {
                    assert!(!open, "BEGIN inside a transaction");
                    open = true;
                }
                Stmt::Commit | Stmt::Rollback(None) => {
                    assert!(open, "{stmt} without a transaction");
                    open = false;
                    opened_by_savepoint = false;
                    savepoints.clear();
                }
                Stmt::Rollback(Some(name)) => {
                    let position = savepoints.iter().rposition(|s| s == name);
                    assert!(position.is_some(), "{stmt} of an unknown savepoint");
                    savepoints.truncate(position.unwrap() + 1);
                    rollbacks_to += 1;
                }
                Stmt::Savepoint(name) => {
                    if !open {
                        open = true;
                        opened_by_savepoint = true;
                    }
                    savepoints.push(name.clone());
                }
                Stmt::Release(name) => {
                    let position = savepoints.iter().rposition(|s| s == name);
                    assert!(position.is_some(), "{stmt} of an unknown savepoint");
                    savepoints.truncate(position.unwrap());
                    if savepoints.is_empty() && opened_by_savepoint {
                        open = false;
                        opened_by_savepoint = false;
                    }
                }
                _ => {}
            }
        }
        assert!(rollbacks_to > 0, "no ROLLBACK TO was generated");
    }
}

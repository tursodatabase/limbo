//! Oracle implementations for validating database behavior.
//!
//! Oracles are predicates that verify properties of database execution.
//! The primary oracle is the DifferentialOracle which compares Turso
//! results against SQLite.

use std::sync::{Arc, OnceLock};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use anyhow::Result;
use query_result_oracle::{
    ChosenValue, ChosenValueCollation, diff_result_sets, diff_result_sets_with_chosen_values,
};
pub use query_result_oracle::{ResultSet, Row, Value as QueryValue};
use sql_gen::Schema;
use turso_core::SubqueryUnnestingMode;
use turso_core::ast::{
    As, Cmd, CompoundOperator, Expr, FromClause, JoinConstraint, JoinOperator, JoinType, Literal,
    Name, OneSelect, Operator, ResultColumn, Select, SelectBody, SelectDistinctness, SelectTable,
    Stmt, UnaryOperator, With,
};
use turso_core::{Numeric, Value};

use crate::generate::GeneratedStatement;
use crate::schema::SchemaIntrospector;

/// Result of an oracle check.
#[derive(Debug, Clone)]
pub enum OracleResult {
    /// The oracle check passed.
    Pass,
    /// The oracle passed after comparing distinct forced and disabled plans.
    PassWithUnnestingInvariant,
    /// EXPLAIN failed in at least one engine, so neither engine ran the statement.
    Skipped(String),
    /// The oracle check passed but with a warning (e.g., LIMIT without ORDER BY).
    Warning(String),
    /// The oracle check failed with a reason.
    Fail(String),
}

impl OracleResult {
    pub fn is_pass(&self) -> bool {
        matches!(
            self,
            OracleResult::Pass | OracleResult::PassWithUnnestingInvariant
        )
    }

    pub fn is_skipped(&self) -> bool {
        matches!(self, OracleResult::Skipped(_))
    }

    pub fn is_warning(&self) -> bool {
        matches!(self, OracleResult::Warning(_))
    }

    pub fn is_fail(&self) -> bool {
        matches!(self, OracleResult::Fail(_))
    }
}

/// Trait for oracles that can check database properties.
pub trait Oracle {
    /// Check the oracle after executing a statement.
    ///
    /// Returns Pass if the property holds, Warning for non-fatal issues,
    /// or Fail with a reason otherwise.
    fn check(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
    ) -> OracleResult;
}

/// Result of executing a query on a database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryResult {
    /// A statement with a result schema, including an empty SELECT.
    Rows(ResultSet),
    /// A statement with no result columns (e.g., INSERT, UPDATE, DELETE).
    Ok,
    /// Query failed with an error.
    Error(String),
}

impl QueryResult {
    pub fn is_error(&self) -> bool {
        matches!(self, QueryResult::Error(_))
    }
}

/// Differential oracle that compares Turso results with SQLite.
///
/// This oracle verifies that Turso produces the same results as SQLite
/// for all queries. It's the primary correctness check for the fuzzer.
pub struct DifferentialOracle;

impl Oracle for DifferentialOracle {
    fn check(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
    ) -> OracleResult {
        self.check_with_chosen_values(stmt, turso_result, sqlite_result, &[])
    }
}

impl DifferentialOracle {
    /// Like `Oracle::check`, but in each result column `i` with
    /// `chosen[i] == Some(chosen_value)` any two values equal under
    /// `chosen_value` match. See `chosen_value_columns`.
    pub fn check_with_chosen_values(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
        chosen: &[Option<ChosenValue>],
    ) -> OracleResult {
        let has_unordered_limit = stmt.has_unordered_limit;

        match (turso_result, sqlite_result) {
            (QueryResult::Rows(turso_rows), QueryResult::Rows(sqlite_rows)) => {
                let diff = diff_result_sets_with_chosen_values(turso_rows, sqlite_rows, chosen);
                if !diff.is_empty() {
                    // For non-deterministic LIMIT queries, the result set may legitimately differ
                    // since the chosen rows are not stable across engines. Return a warning instead
                    // of failure.
                    if has_unordered_limit {
                        return OracleResult::Warning(format_nondet_limit_warning(
                            stmt,
                            "row_set_mismatch",
                            turso_rows.len(),
                            sqlite_rows.len(),
                            diff.total_only_in_left as usize,
                            diff.total_only_in_right as usize,
                        ));
                    }
                    return OracleResult::Fail(format!(
                        "Row set mismatch:\n  SQL: {stmt}\n{}",
                        diff.describe("Turso", "SQLite", 20)
                    ));
                }

                OracleResult::Pass
            }
            (QueryResult::Ok, QueryResult::Ok) => OracleResult::Pass,
            (QueryResult::Error(turso_err), QueryResult::Error(_sqlite_err)) => {
                // Both errored - this is acceptable (both rejected invalid SQL)
                tracing::debug!("Both databases errored on: {stmt}: {turso_err}");
                OracleResult::Pass
            }
            (QueryResult::Error(turso_err), _) => OracleResult::Fail(format!(
                "Turso errored but SQLite succeeded:\n  SQL: {stmt}\n  Error: {turso_err}"
            )),
            (_, QueryResult::Error(sqlite_err)) => OracleResult::Fail(format!(
                "SQLite errored but Turso succeeded:\n  SQL: {stmt}\n  Error: {sqlite_err}"
            )),
            (QueryResult::Rows(rows), QueryResult::Ok) => {
                if stmt.is_ddl && rows.is_empty() {
                    // SQLite can expose result metadata for a schema change even
                    // though it returns no rows. The runner compares the resulting
                    // schemas after every successful DDL statement.
                    OracleResult::Pass
                } else if has_unordered_limit {
                    OracleResult::Warning(format_nondet_limit_warning(
                        stmt,
                        "rows_vs_ok",
                        rows.len(),
                        0,
                        rows.len(),
                        0,
                    ))
                } else {
                    OracleResult::Fail(format!(
                        "Turso returned a {}-column result with {} rows but SQLite returned no result columns:\n  SQL: {stmt}",
                        rows.column_count(),
                        rows.len(),
                    ))
                }
            }
            (QueryResult::Ok, QueryResult::Rows(rows)) => {
                if stmt.is_ddl && rows.is_empty() {
                    // Keep the normalization symmetric in case either engine
                    // reports metadata for a zero-row schema change.
                    OracleResult::Pass
                } else if has_unordered_limit {
                    OracleResult::Warning(format_nondet_limit_warning(
                        stmt,
                        "ok_vs_rows",
                        0,
                        rows.len(),
                        0,
                        rows.len(),
                    ))
                } else {
                    OracleResult::Fail(format!(
                        "SQLite returned a {}-column result with {} rows but Turso returned no result columns:\n  SQL: {stmt}",
                        rows.column_count(),
                        rows.len(),
                    ))
                }
            }
        }
    }
}

fn sql_hash(sql: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    sql.hash(&mut hasher);
    hasher.finish()
}

fn short_sql(sql: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in sql.chars().enumerate() {
        if i >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

fn format_skipped_statement(
    stmt: &GeneratedStatement,
    turso_error: Option<&str>,
    sqlite_error: Option<&str>,
) -> String {
    let error_prefix = |error: &str| {
        let error = error
            .find(&stmt.sql)
            .map(|sql_start| error[..sql_start].trim_end_matches(" in ").trim())
            .unwrap_or(error);
        short_sql(error, 240)
    };
    let turso_error = turso_error.map(error_prefix);
    let sqlite_error = sqlite_error.map(error_prefix);
    format!(
        "Statement skipped because EXPLAIN failed: sql_hash={:016x} Turso error={turso_error:?} SQLite error={sqlite_error:?}\n  SQL: {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

fn format_nondet_limit_warning(
    stmt: &GeneratedStatement,
    kind: &str,
    turso_rows: usize,
    sqlite_rows: usize,
    only_in_turso: usize,
    only_in_sqlite: usize,
) -> String {
    let reason = stmt
        .unordered_limit_reason
        .as_deref()
        .unwrap_or("unordered_limit");
    format!(
        "NONDET_LIMIT_WARNING reason={reason} kind={kind} sql_hash={:016x} turso_rows={turso_rows} sqlite_rows={sqlite_rows} only_in_turso={only_in_turso} only_in_sqlite={only_in_sqlite}\n  SQL(prefix): {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

impl DifferentialOracle {
    /// Execute a query on Turso and return the result.
    pub fn execute_turso(conn: &Arc<turso_core::Connection>, sql: &str) -> QueryResult {
        let execute = || {
            let mut stmt = conn.prepare(sql)?;
            let column_count = stmt.num_columns();

            let mut rows = Vec::new();
            stmt.run_with_row_callback(|row| {
                let mut values = Vec::new();
                for i in 0..row.len() {
                    let value = Self::convert_turso_value(row.get_value(i).clone());
                    values.push(value);
                }
                rows.push(Row(values));
                Ok(())
            })?;

            let res =
                if column_count == 0 {
                    QueryResult::Ok
                } else {
                    QueryResult::Rows(ResultSet::new(column_count, rows).map_err(|error| {
                        turso_core::LimboError::InternalError(error.to_string())
                    })?)
                };
            Ok(res)
        };
        let result: Result<QueryResult, turso_core::LimboError> = execute();
        match result {
            Ok(res) => res,
            Err(e) => QueryResult::Error(e.to_string()),
        }
    }

    /// Execute a query on SQLite and return the result.
    pub fn execute_sqlite(conn: &rusqlite::Connection, sql: &str) -> QueryResult {
        // First try as a query that returns rows
        let execute = || {
            let mut stmt = conn.prepare(sql)?;
            let column_count = stmt.column_count();
            let res =
                if column_count == 0 {
                    // Statement doesn't return rows (INSERT, UPDATE, DELETE, etc.)
                    stmt.execute([])?;
                    QueryResult::Ok
                } else {
                    let mut query_rows = stmt.query([])?;
                    let mut rows = Vec::new();
                    while let Some(row) = query_rows.next()? {
                        let mut values = Vec::new();
                        for i in 0..column_count {
                            let value = Self::convert_sqlite_value(row.get_ref(i).ok());
                            values.push(value);
                        }
                        rows.push(Row(values));
                    }
                    QueryResult::Rows(ResultSet::new(column_count, rows).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?)
                };
            stmt.finalize()?;
            Ok(res)
        };
        let result: Result<QueryResult, rusqlite::Error> = execute();
        match result {
            Ok(res) => res,
            Err(e) => QueryResult::Error(e.to_string()),
        }
    }

    fn convert_turso_value(value: Value) -> QueryValue {
        match value {
            Value::Null => QueryValue::Null,
            Value::Numeric(Numeric::Integer(i)) => QueryValue::Integer(i),
            Value::Numeric(Numeric::Float(f)) => QueryValue::Real(f64::from(f)),
            Value::Text(s) => QueryValue::Text(s.as_str().to_string()),
            Value::Blob(b) => QueryValue::Blob(b),
        }
    }

    fn convert_sqlite_value(value: Option<rusqlite::types::ValueRef<'_>>) -> QueryValue {
        match value {
            None => QueryValue::Null,
            Some(rusqlite::types::ValueRef::Null) => QueryValue::Null,
            Some(rusqlite::types::ValueRef::Integer(i)) => QueryValue::Integer(i),
            Some(rusqlite::types::ValueRef::Real(f)) => QueryValue::Real(f),
            Some(rusqlite::types::ValueRef::Text(s)) => {
                QueryValue::Text(String::from_utf8_lossy(s).to_string())
            }
            Some(rusqlite::types::ValueRef::Blob(b)) => QueryValue::Blob(b.to_vec()),
        }
    }

    fn snapshot_query(table: &sql_gen::Table) -> String {
        format!(
            "SELECT rowid, * FROM {} ORDER BY rowid",
            table.qualified_name()
        )
    }

    fn verify_table_snapshots(
        turso_conn: &Arc<turso_core::Connection>,
        sqlite_conn: &rusqlite::Connection,
        schema: &Schema,
        stmt: &GeneratedStatement,
    ) -> OracleResult {
        for table in &schema.tables {
            let snapshot_sql = Self::snapshot_query(table);
            let turso_rows = Self::execute_turso(turso_conn, &snapshot_sql);
            let sqlite_rows = Self::execute_sqlite(sqlite_conn, &snapshot_sql);
            match (turso_rows, sqlite_rows) {
                (QueryResult::Rows(turso_rows), QueryResult::Rows(sqlite_rows)) => {
                    let diff = diff_result_sets(&turso_rows, &sqlite_rows);
                    if !diff.is_empty() {
                        return OracleResult::Fail(format!(
                            "Post-DML table snapshot mismatch for {}:\n  SQL: {stmt}\n{}",
                            table.qualified_name(),
                            diff.describe("Turso", "SQLite", 20),
                        ));
                    }
                }
                (QueryResult::Ok, QueryResult::Ok) => {}
                (QueryResult::Error(turso_err), QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(format!(
                        "Post-DML snapshot failed on both engines for {}:\n  SQL: {stmt}\n  Turso: {turso_err}\n  SQLite: {sqlite_err}",
                        table.qualified_name()
                    ));
                }
                (QueryResult::Error(turso_err), _) => {
                    return OracleResult::Fail(format!(
                        "Turso snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {turso_err}",
                        table.qualified_name()
                    ));
                }
                (_, QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(format!(
                        "SQLite snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {sqlite_err}",
                        table.qualified_name()
                    ));
                }
                (QueryResult::Rows(turso_rows), QueryResult::Ok) => {
                    return OracleResult::Fail(format!(
                        "Turso snapshot returned a {}-column result for {} but SQLite returned no result columns:\n  SQL: {stmt}",
                        turso_rows.column_count(),
                        table.qualified_name()
                    ));
                }
                (QueryResult::Ok, QueryResult::Rows(sqlite_rows)) => {
                    return OracleResult::Fail(format!(
                        "SQLite snapshot returned a {}-column result for {} but Turso returned no result columns:\n  SQL: {stmt}",
                        sqlite_rows.column_count(),
                        table.qualified_name()
                    ));
                }
            }
        }

        OracleResult::Pass
    }
}

struct RestoreAutomaticUnnesting<'a>(&'a turso_core::Connection);

impl Drop for RestoreAutomaticUnnesting<'_> {
    fn drop(&mut self) {
        self.0
            .set_subquery_unnesting_mode(SubqueryUnnestingMode::Auto);
    }
}

fn format_explain_query_plan(result: &QueryResult) -> String {
    match result {
        QueryResult::Rows(rows) => rows
            .rows()
            .iter()
            .map(|row| match row.0.get(3) {
                Some(QueryValue::Text(detail)) => detail.clone(),
                _ => format!("{row:?}"),
            })
            .collect::<Vec<_>>()
            .join("\n    "),
        QueryResult::Ok => "OK".to_string(),
        QueryResult::Error(error) => format!("ERROR: {error}"),
    }
}

fn check_subquery_unnesting_invariant(
    conn: &Arc<turso_core::Connection>,
    stmt: &GeneratedStatement,
) -> Option<OracleResult> {
    let _restore = RestoreAutomaticUnnesting(conn);
    let explain_sql = format!("EXPLAIN QUERY PLAN {}", stmt.sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
    let rewritten_plan = DifferentialOracle::execute_turso(conn, &explain_sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
    let correlated_plan = DifferentialOracle::execute_turso(conn, &explain_sql);
    let rewritten_plan_output = format_explain_query_plan(&rewritten_plan);
    let correlated_plan_output = format_explain_query_plan(&correlated_plan);
    if rewritten_plan_output == correlated_plan_output {
        return None;
    }
    tracing::debug!(
        target: "subquery_unnesting",
        "Checking distinct subquery plans:\n  SQL: {}\n  Forced EQP:\n    {}\n  Disabled EQP:\n    {}",
        stmt.sql,
        rewritten_plan_output,
        correlated_plan_output
    );

    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
    let rewritten = DifferentialOracle::execute_turso(conn, &stmt.sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
    let correlated = DifferentialOracle::execute_turso(conn, &stmt.sql);

    Some(match (&rewritten, &correlated) {
        (QueryResult::Rows(rewritten), QueryResult::Rows(correlated)) => {
            let diff = diff_result_sets(rewritten, correlated);
            if diff.is_empty() {
                OracleResult::Pass
            } else {
                OracleResult::Fail(format!(
                    "Subquery unnesting changed the result:\n  SQL: {stmt}\n{}",
                    diff.describe("forced unnesting", "unnesting disabled", 20)
                ))
            }
        }
        (QueryResult::Ok, QueryResult::Ok) => OracleResult::Pass,
        (QueryResult::Error(_), QueryResult::Error(_)) => OracleResult::Pass,
        (QueryResult::Rows(rows), QueryResult::Ok) | (QueryResult::Ok, QueryResult::Rows(rows))
            if rows.is_empty() =>
        {
            OracleResult::Pass
        }
        _ => OracleResult::Fail(format!(
            "Subquery unnesting changed success or result shape:\n  SQL: {stmt}\n  Forced unnesting: {rewritten:?}\n  Unnesting disabled: {correlated:?}"
        )),
    })
}

/// Execute a statement on both databases and check the differential oracle.
/// With `reexecution_check`, a SELECT that both engines answered is also run
/// again on Turso by `check_reexecution`.
pub fn check_differential(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    schema: &Schema,
    stmt: &GeneratedStatement,
    reexecution_check: bool,
) -> OracleResult {
    // Generated SQL can contain an error in a branch that never runs. SQLite
    // may remove that branch before checking it, while Turso may reject it.
    // If the accepted statement writes data, running it in only one database
    // would spoil every comparison that follows. EXPLAIN asks each engine to
    // prepare the statement without changing data. Run it only if both agree
    // that it can run.
    let explain_sql = format!("EXPLAIN {}", stmt.sql);
    let turso_explain = DifferentialOracle::execute_turso(turso_conn, &explain_sql);
    let sqlite_explain = DifferentialOracle::execute_sqlite(sqlite_conn, &explain_sql);
    match (&turso_explain, &sqlite_explain) {
        (QueryResult::Error(turso_error), QueryResult::Error(sqlite_error)) => {
            return OracleResult::Skipped(format_skipped_statement(
                stmt,
                Some(turso_error),
                Some(sqlite_error),
            ));
        }
        (QueryResult::Error(turso_error), _) => {
            return OracleResult::Skipped(format_skipped_statement(stmt, Some(turso_error), None));
        }
        (_, QueryResult::Error(sqlite_error)) => {
            return OracleResult::Skipped(format_skipped_statement(stmt, None, Some(sqlite_error)));
        }
        _ => {}
    }

    let transaction_was_open = !turso_conn.get_auto_commit();
    let turso_result = DifferentialOracle::execute_turso(turso_conn, &stmt.sql);
    let sqlite_result = DifferentialOracle::execute_sqlite(sqlite_conn, &stmt.sql);

    let chosen = match (&turso_result, &sqlite_result) {
        (QueryResult::Rows(_), QueryResult::Rows(_)) => {
            chosen_value_columns(sqlite_conn, &stmt.sql)
        }
        _ => Vec::new(),
    };
    let direct_result =
        DifferentialOracle.check_with_chosen_values(stmt, &turso_result, &sqlite_result, &chosen);
    if !direct_result.is_pass() {
        return direct_result;
    }

    // A conflict resolved with ROLLBACK, an error that ends the transaction, or
    // a COMMIT that fails all change whether a transaction is open. The table
    // contents can match while the transaction state differs, and every later
    // statement then runs under different rules on the two engines.
    let turso_autocommit = turso_conn.get_auto_commit();
    let sqlite_autocommit = sqlite_conn.is_autocommit();
    if turso_autocommit != sqlite_autocommit {
        return OracleResult::Fail(format!(
            "Transaction state differs after the statement:\n  SQL: {stmt}\n  Turso autocommit: {turso_autocommit}\n  SQLite autocommit: {sqlite_autocommit}"
        ));
    }

    if reexecution_check && !stmt.mutates_data && !stmt.is_ddl && !stmt.has_unordered_limit {
        if let QueryResult::Rows(turso_rows) = &turso_result {
            let result = check_reexecution(turso_conn, stmt, turso_rows);
            if !result.is_pass() {
                return result;
            }
        }
    }

    if stmt.check_unnesting_invariant
        && !stmt.is_ddl
        && !stmt.mutates_data
        && !stmt.has_unordered_limit
    {
        if let Some(invariant_result) = check_subquery_unnesting_invariant(turso_conn, stmt) {
            if !invariant_result.is_pass() {
                return invariant_result;
            }
            return OracleResult::PassWithUnnestingInvariant;
        }
    }

    if !stmt.mutates_data {
        return direct_result;
    }

    // A rollback inside a transaction can undo CREATE TABLE and DROP TABLE.
    // That is a generated ROLLBACK or ROLLBACK TO (marked as DDL), or a
    // statement that ended the transaction. Then the tables to compare are
    // those of the current schema, not those of the schema the statement was
    // generated for.
    let schema_may_have_changed = (transaction_was_open && stmt.is_ddl)
        || transaction_ended(turso_conn, transaction_was_open);
    if schema_may_have_changed {
        return match SchemaIntrospector::from_turso_with_attached(turso_conn) {
            Ok(current_schema) => DifferentialOracle::verify_table_snapshots(
                turso_conn,
                sqlite_conn,
                &current_schema,
                stmt,
            ),
            Err(error) => OracleResult::Fail(format!(
                "Reading the Turso schema after a rollback failed:\n  SQL: {stmt}\n  Error: {error:#}"
            )),
        };
    }

    DifferentialOracle::verify_table_snapshots(turso_conn, sqlite_conn, schema, stmt)
}

/// Whether the last statement on `turso_conn` ended the transaction that was
/// open before it (`transaction_was_open`). A statement can end a transaction
/// with a rollback that its text does not show, for example a conflict
/// resolved with ROLLBACK, and that rollback can undo DDL.
pub fn transaction_ended(
    turso_conn: &Arc<turso_core::Connection>,
    transaction_was_open: bool,
) -> bool {
    transaction_was_open && turso_conn.get_auto_commit()
}

/// Per result column of the SELECT `sql`, how to compare the column when the
/// statement shows in it one value chosen from several that compare equal;
/// `None` when the value is exact.
///
/// DISTINCT, GROUP BY and the compound operators UNION, INTERSECT and EXCEPT
/// keep one member of each class of equal values, and SQL leaves open which
/// one: under RTRIM 'x' or 'x  ', and in a column without type affinity the
/// integer 2 or the real 2.0. Two engines whose plans read the rows in
/// different orders keep different members. Such a construct chooses values
/// in the result columns of the top-level SELECT, and in the columns of a
/// FROM subquery or CTE that has one. A top-level result column shows such a
/// value only when it reads that column of the subquery or CTE, by its name
/// or through `*`; a column that reads a table directly shows the table's
/// value, also when a subquery reads the same table. SQLite, the reference
/// engine, names the table column behind each result column, with its
/// declared type and collation. An expression has none, so it compares
/// exactly.
pub fn chosen_value_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Vec<Option<ChosenValue>> {
    let Some(select) = parse_select(sql) else {
        return Vec::new();
    };
    chosen_columns(sqlite_conn, sql, &select, &mut Vec::new())
}

/// Per result column of `select`, which SQLite prepares from `sql`: how to
/// compare the column when `select`, or a FROM subquery or CTE whose column
/// it reads, chose its value, otherwise `None`. `open_ctes` names the CTEs
/// whose definitions are being read, so that a recursive CTE is read once.
///
/// A chosen column compares with the comparison that SQLite uses to find
/// equal values in it: the collation of the result expression for DISTINCT,
/// of the compound for UNION, INTERSECT and EXCEPT, and of the GROUP BY term
/// for a column that shows a grouped value. When two of these choose in the
/// same column, each keeps any member of its class, so the column compares
/// with the coarser collation. When the oracle cannot tell a collation, the
/// column compares exactly. A column of a grouped query that no GROUP BY
/// term groups by shows a value of some row of the group; it is not one of
/// several equal values, and it compares exactly.
fn chosen_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    select: &Select,
    open_ctes: &mut Vec<String>,
) -> Vec<Option<ChosenValue>> {
    let Some(columns) = origin_columns(sqlite_conn, sql) else {
        return Vec::new();
    };

    let arms: Vec<&OneSelect> = std::iter::once(&select.body.select)
        .chain(
            select
                .body
                .compounds
                .iter()
                .map(|compound| &compound.select),
        )
        .collect();
    let is_compound = !select.body.compounds.is_empty();
    // The collation and the numbers of each result column as SQLite compares
    // it for DISTINCT or a compound operator.
    let (collations, integer_matches_real) = if is_compound {
        (
            compound_collations(sqlite_conn, select, &arms, columns.len()),
            compound_integer_matches_real(sqlite_conn, select, &arms, columns.len()),
        )
    } else {
        result_column_comparisons(sqlite_conn, select, &columns, open_ctes)
    };

    let mut distinct_chosen = select
        .body
        .compounds
        .iter()
        .any(|compound| compound.operator != CompoundOperator::UnionAll);
    // Per result column, the collation of each GROUP BY term that groups by
    // it; `None` for a collation the oracle cannot tell.
    let mut group_collations: Vec<Vec<Option<ChosenValueCollation>>> =
        vec![Vec::new(); columns.len()];
    // A FROM subquery or CTE that chose a value passes it on in the result
    // columns that read that column of it.
    let mut fed: Vec<Option<ChosenValue>> = vec![None; columns.len()];
    for arm in &arms {
        let OneSelect::Select {
            distinctness,
            columns: result_columns,
            from,
            group_by,
            ..
        } = arm
        else {
            continue;
        };
        if distinctness == &Some(SelectDistinctness::Distinct)
            && !distinct_reads_a_unique_key(
                sqlite_conn,
                select,
                from.as_ref(),
                result_columns,
                &columns,
            )
        {
            distinct_chosen = true;
        }
        let items = match from {
            Some(from) => from_items(sqlite_conn, select.with.as_ref(), from, open_ctes),
            None => Vec::new(),
        };
        if let Some(group_by) = group_by {
            let scope = ArmScope::new(sqlite_conn, select.with.as_ref(), from.as_ref());
            // A `*` lists the columns of the FROM items, which GROUP BY can
            // name like any other result column.
            if let Some(expanded) = expand_result_columns(result_columns, &items) {
                for (position, collations_here) in group_collations.iter_mut().enumerate() {
                    for term in &group_by.exprs {
                        if !groups_by_result_column(term, &expanded, position) {
                            continue;
                        }
                        let collation = if is_compound {
                            collations.get(position).copied().flatten()
                        } else {
                            group_term_collation(
                                &scope,
                                term,
                                &expanded[position],
                                collations.get(position).copied().flatten(),
                            )
                        };
                        collations_here.push(collation);
                    }
                }
            }
        }
        for (fed, read) in fed.iter_mut().zip(read_columns(result_columns, &items)) {
            if let Some(read) = read {
                let fed = fed.get_or_insert(read);
                fed.integer_matches_real |= read.integer_matches_real;
            }
        }
    }

    columns
        .iter()
        .enumerate()
        .map(|(position, column)| {
            let mut choices = Vec::new();
            if distinct_chosen {
                choices.push(collations.get(position).copied().flatten());
            }
            let groups = &group_collations[position];
            if !groups.is_empty() {
                choices.push(finest_collation(groups));
            }
            let fed = fed[position];
            if fed.is_some() {
                choices.push(
                    column
                        .as_ref()
                        .and_then(|column| ChosenValueCollation::from_name(&column.collation)),
                );
            }
            if choices.is_empty() {
                return None;
            }
            Some(ChosenValue {
                collation: coarsest_collation(&choices)?,
                integer_matches_real: integer_matches_real.get(position).copied().unwrap_or(false)
                    || fed.is_some_and(|fed| fed.integer_matches_real),
            })
        })
        .collect()
}

/// The collation under which two values are equal when each of several
/// GROUP BY terms, with the collations `collations`, groups them together:
/// the one collation when all agree, otherwise BINARY, which is finer than
/// NOCASE and RTRIM. `None` when the oracle cannot tell one of them.
fn finest_collation(collations: &[Option<ChosenValueCollation>]) -> Option<ChosenValueCollation> {
    let first = collations[0]?;
    for collation in &collations[1..] {
        if (*collation)? != first {
            return Some(ChosenValueCollation::Binary);
        }
    }
    Some(first)
}

/// The collation under which a value chosen in turn by constructs that each
/// keep any member of a class under one of `collations` can differ: the one
/// collation when all agree, or the one besides BINARY, which is finer than
/// both others. `None` when the oracle cannot tell one of them, or when
/// NOCASE and RTRIM both choose, since no built-in collation covers both.
fn coarsest_collation(collations: &[Option<ChosenValueCollation>]) -> Option<ChosenValueCollation> {
    let mut coarsest = ChosenValueCollation::Binary;
    for collation in collations {
        match ((*collation)?, coarsest) {
            (collation, ChosenValueCollation::Binary) => coarsest = collation,
            (ChosenValueCollation::Binary, _) => {}
            (collation, coarsest) if collation == coarsest => {}
            _ => return None,
        }
    }
    Some(coarsest)
}

/// Per result column of the SELECT `select` without a compound operator,
/// whose columns have the origins `columns`: the collation SQLite compares
/// the column with under DISTINCT, and whether the column can hold both the
/// integer 2 and the real 2.0. A table column has its declared collation and
/// the numbers of its type affinity; an expression has the collation that
/// SQLite gives it (see `expr_collation`). The collation is `None` when the
/// oracle cannot tell it.
fn result_column_comparisons(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    columns: &[Option<OriginColumn>],
    open_ctes: &mut Vec<String>,
) -> (Vec<Option<ChosenValueCollation>>, Vec<bool>) {
    let expanded = match &select.body.select {
        OneSelect::Select {
            columns: result_columns,
            from,
            ..
        } => {
            let items = match from {
                Some(from) => from_items(sqlite_conn, select.with.as_ref(), from, open_ctes),
                None => Vec::new(),
            };
            expand_result_columns(result_columns, &items).map(|expanded| (expanded, from.as_ref()))
        }
        OneSelect::Values(_) => None,
    };
    let scope = expanded
        .as_ref()
        .map(|(_, from)| ArmScope::new(sqlite_conn, select.with.as_ref(), *from));
    columns
        .iter()
        .enumerate()
        .map(|(position, column)| {
            if let Some(column) = column {
                return (
                    ChosenValueCollation::from_name(&column.collation),
                    declared_type_numbers(&column.declared_type) == Numbers::BOTH,
                );
            }
            let expr = expanded
                .as_ref()
                .and_then(|(expanded, _)| match expanded.get(position) {
                    Some(ResultColumn::Expr(expr, _)) => Some(expr),
                    _ => None,
                });
            match (expr, &scope) {
                (Some(expr), Some(scope)) => (
                    expr_collation(expr, scope).or_binary(),
                    result_expression_numbers(expr, scope) == Numbers::BOTH,
                ),
                _ => (None, false),
            }
        })
        .unzip()
}

/// The collation of GROUP BY `term`, which groups by the result column
/// `result_column` whose collation under DISTINCT is `column_collation`. A
/// COLLATE operator on the term sets it. Otherwise the term names the result
/// column, so it has the column's collation, unless the column has a COLLATE
/// operator that the term leaves out; then the term has its own collation.
fn group_term_collation(
    scope: &ArmScope,
    term: &Expr,
    result_column: &ResultColumn,
    column_collation: Option<ChosenValueCollation>,
) -> Option<ChosenValueCollation> {
    let term_has_collate = matches!(without_parentheses(term), Expr::Collate(..));
    let column_has_collate = match result_column {
        ResultColumn::Expr(expr, _) => has_collate(expr) != Some(false),
        _ => false,
    };
    if term_has_collate || (column_has_collate && !is_result_column_name(term, result_column)) {
        expr_collation(term, scope).or_binary()
    } else {
        column_collation
    }
}

/// Whether GROUP BY `term` names `result_column` by its position or alias,
/// so that SQLite groups by the result expression itself.
fn is_result_column_name(term: &Expr, result_column: &ResultColumn) -> bool {
    match (term, result_column) {
        (Expr::Literal(Literal::Numeric(_)), _) => true,
        (Expr::Id(name), ResultColumn::Expr(_, Some(alias))) => {
            name.as_str().eq_ignore_ascii_case(alias.name().as_str())
        }
        _ => false,
    }
}

/// `expr` without the parentheses around it.
fn without_parentheses(expr: &Expr) -> &Expr {
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => without_parentheses(&exprs[0]),
        _ => expr,
    }
}

/// Per result column of the compound SELECT `select` with the arms `arms`,
/// the collation that SQLite compares it with: that of the leftmost arm
/// whose expression in the column has a collation, else BINARY. `None` when
/// the oracle cannot tell the collation of an arm that SQLite looks at.
fn compound_collations(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    arms: &[&OneSelect],
    width: usize,
) -> Vec<Option<ChosenValueCollation>> {
    let arm_collations: Vec<Vec<ExprCollation>> = arms
        .iter()
        .map(|arm| arm_collations(sqlite_conn, select, arm, width))
        .collect();
    (0..width)
        .map(|position| {
            for collations in &arm_collations {
                match collations[position] {
                    ExprCollation::Undefined => continue,
                    collation => return collation.or_binary(),
                }
            }
            Some(ChosenValueCollation::Binary)
        })
        .collect()
}

/// Per result column of the compound arm `arm` of `select`, the collation
/// of its expression.
fn arm_collations(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    arm: &OneSelect,
    width: usize,
) -> Vec<ExprCollation> {
    match arm {
        // A VALUES row is an arm of its own, so a collation in any row
        // counts; the oracle only tells rows without one.
        OneSelect::Values(rows) => {
            let scope = ArmScope::new(sqlite_conn, None, None);
            (0..width)
                .map(|position| {
                    let undefined = rows.iter().all(|row| {
                        row.get(position).is_some_and(|expr| {
                            expr_collation(expr, &scope) == ExprCollation::Undefined
                        })
                    });
                    if undefined {
                        ExprCollation::Undefined
                    } else {
                        ExprCollation::Unknown
                    }
                })
                .collect()
        }
        OneSelect::Select {
            columns: result_columns,
            from,
            ..
        } => {
            let Some(origins) = origin_columns(sqlite_conn, &arm_select(select, arm).to_string())
            else {
                return vec![ExprCollation::Unknown; width];
            };
            let only_expressions = result_columns
                .iter()
                .all(|column| matches!(column, ResultColumn::Expr(..)));
            let scope = ArmScope::new(sqlite_conn, select.with.as_ref(), from.as_ref());
            (0..width)
                .map(
                    |position| match (origins.get(position), result_columns.get(position)) {
                        (Some(Some(origin)), _) => {
                            ChosenValueCollation::from_name(&origin.collation)
                                .map_or(ExprCollation::Unknown, ExprCollation::Defined)
                        }
                        (Some(None), Some(ResultColumn::Expr(expr, _))) if only_expressions => {
                            expr_collation(expr, &scope)
                        }
                        _ => ExprCollation::Unknown,
                    },
                )
                .collect()
        }
    }
}

/// The compound arm `arm` of `select` as a SELECT of its own, with the CTEs
/// of `select` in scope.
fn arm_select(select: &Select, arm: &OneSelect) -> Select {
    Select {
        with: select.with.clone(),
        body: SelectBody {
            select: arm.clone(),
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    }
}

/// `result_columns`, which read `items`, with each `*` replaced by a
/// reference to each column it lists; `None` where SQLite could not list
/// the columns of a `*`.
fn expand_result_columns(
    result_columns: &[ResultColumn],
    items: &[FromItem],
) -> Option<Vec<ResultColumn>> {
    let reference = |item: &FromItem, column: &str| {
        let column = Name::from_string(column);
        let expr = match &item.name {
            Some(name) => Expr::Qualified(Name::from_string(name), column),
            None => Expr::Id(column),
        };
        ResultColumn::Expr(Box::new(expr), None)
    };
    let mut expanded = Vec::new();
    for result_column in result_columns {
        match result_column {
            ResultColumn::Expr(..) => expanded.push(result_column.clone()),
            ResultColumn::Star => {
                let item_columns = items
                    .iter()
                    .map(|item| item.columns.as_ref())
                    .collect::<Option<Vec<_>>>()?;
                for (position, (item, columns)) in items.iter().zip(&item_columns).enumerate() {
                    for column in columns.iter() {
                        let merged = item.using.contains(column)
                            || (item.natural
                                && item_columns[..position]
                                    .iter()
                                    .any(|left| left.contains(column)));
                        if !merged {
                            expanded.push(reference(item, column));
                        }
                    }
                }
            }
            ResultColumn::TableStar(name) => {
                let item = items.iter().find(|item| item.is_named(name))?;
                for column in item.columns.as_ref()? {
                    expanded.push(reference(item, column));
                }
            }
        }
    }
    Some(expanded)
}

/// The collation that SQLite gives an expression, by the rules of its
/// function sqlite3ExprCollSeq.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExprCollation {
    /// A COLLATE operator or a column reference gives the expression this
    /// collation.
    Defined(ChosenValueCollation),
    /// Nothing gives the expression a collation. It compares with BINARY,
    /// and in a compound, a later arm can give the column a collation.
    Undefined,
    /// The oracle cannot tell the collation.
    Unknown,
}

impl ExprCollation {
    /// The collation that the expression compares with; `None` when the
    /// oracle cannot tell it.
    fn or_binary(self) -> Option<ChosenValueCollation> {
        match self {
            ExprCollation::Defined(collation) => Some(collation),
            ExprCollation::Undefined => Some(ChosenValueCollation::Binary),
            ExprCollation::Unknown => None,
        }
    }
}

/// The FROM clause of one SELECT, to look up the table columns that the
/// expressions of the SELECT reference.
struct ArmScope<'a> {
    sqlite_conn: &'a rusqlite::Connection,
    with: Option<&'a With>,
    from: Option<&'a FromClause>,
    /// Whether every item of `from` is a table, not a view, a CTE, a
    /// subquery or a table function. A column of a view, CTE or subquery
    /// has the collation of the expression that defines it, which SQLite's
    /// column metadata does not report, so the oracle reads only columns of
    /// tables.
    reads_only_tables: bool,
}

impl<'a> ArmScope<'a> {
    fn new(
        sqlite_conn: &'a rusqlite::Connection,
        with: Option<&'a With>,
        from: Option<&'a FromClause>,
    ) -> Self {
        let reads_only_tables = from.is_none_or(|from| {
            std::iter::once(from.select.as_ref())
                .chain(from.joins.iter().map(|join| join.table.as_ref()))
                .all(|table| is_plain_table(sqlite_conn, with, table))
        });
        ArmScope {
            sqlite_conn,
            with,
            from,
            reads_only_tables,
        }
    }

    /// The table column that the column reference `expr` reads, as SQLite
    /// reports it; `None` when the scope does not read only tables or SQLite
    /// cannot resolve the reference.
    fn column_origin(&self, expr: &Expr) -> Option<OriginColumn> {
        if !self.reads_only_tables {
            return None;
        }
        let select = Select {
            with: self.with.cloned(),
            body: SelectBody {
                select: OneSelect::Select {
                    distinctness: None,
                    columns: vec![ResultColumn::Expr(Box::new(expr.clone()), None)],
                    from: self.from.cloned(),
                    where_clause: None,
                    group_by: None,
                    window_clause: Vec::new(),
                },
                compounds: Vec::new(),
            },
            order_by: Vec::new(),
            limit: None,
        };
        origin_columns(self.sqlite_conn, &select.to_string())?
            .into_iter()
            .next()?
    }
}

/// Whether the FROM item `table` is a table: not a CTE of `with`, a view, a
/// subquery or a table function.
fn is_plain_table(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    table: &SelectTable,
) -> bool {
    let SelectTable::Table(qualified, ..) = table else {
        return false;
    };
    let name = qualified.name.as_str();
    let is_cte = with.is_some_and(|with| {
        with.ctes
            .iter()
            .any(|cte| cte.tbl_name.as_str().eq_ignore_ascii_case(name))
    });
    if is_cte {
        return false;
    }
    // Every schema's object with this name is a table, so the name reads a
    // table whichever schema it resolves to.
    sqlite_conn
        .query_row(
            "SELECT count(*) > 0 AND count(*) = sum(type = 'table') \
             FROM pragma_table_list WHERE name = ?1 COLLATE NOCASE",
            [name],
            |row| row.get(0),
        )
        .unwrap_or(false)
}

/// The collation that SQLite gives the expression `expr`, by the rules of
/// sqlite3ExprCollSeq: a COLLATE operator gives its collation; a column
/// reference, also under CAST or a unary `+`, gives the column's collation;
/// another expression with a COLLATE operator in an operand takes the
/// collation from its leftmost such operand; any other expression has none.
/// The oracle cannot tell the collation of an expression with a subquery, a
/// FILTER, OVER or ORDER BY clause, or a column of a view, CTE or subquery.
fn expr_collation(expr: &Expr, scope: &ArmScope) -> ExprCollation {
    match expr {
        Expr::Collate(_, name) => ChosenValueCollation::from_name(name.as_str())
            .map_or(ExprCollation::Unknown, ExprCollation::Defined),
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => scope
            .column_origin(expr)
            .and_then(|origin| ChosenValueCollation::from_name(&origin.collation))
            .map_or(ExprCollation::Unknown, ExprCollation::Defined),
        Expr::Cast { expr, .. } | Expr::Unary(UnaryOperator::Positive, expr) => {
            expr_collation(expr, scope)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => expr_collation(&exprs[0], scope),
        _ => match has_collate(expr) {
            Some(false) => ExprCollation::Undefined,
            Some(true) => match collated_operand(expr) {
                Some(operand) => expr_collation(operand, scope),
                None => ExprCollation::Unknown,
            },
            None => ExprCollation::Unknown,
        },
    }
}

/// The operand of `expr` that SQLite takes the collation from: the first,
/// in SQLite's order of operands, that has a COLLATE operator in it. SQLite
/// calls LIKE, GLOB, REGEXP and MATCH with the pattern first.
fn collated_operand(expr: &Expr) -> Option<&Expr> {
    operands(expr)?
        .into_iter()
        .find(|operand| has_collate(operand) == Some(true))
}

/// Whether `expr` has a COLLATE operator in it; `None` when the oracle
/// cannot see into it (see `operands`).
fn has_collate(expr: &Expr) -> Option<bool> {
    if let Expr::Collate(..) = expr {
        return Some(true);
    }
    let mut found = false;
    for operand in operands(expr)? {
        found |= has_collate(operand)?;
    }
    Some(found)
}

/// The operands of `expr` in SQLite's order: the left operand, then the
/// arguments or list, then the right operand. `None` for a subquery, a
/// function with a FILTER, OVER or ORDER BY clause, and other expressions
/// whose collation the oracle does not follow.
fn operands(expr: &Expr) -> Option<Vec<&Expr>> {
    Some(match expr {
        Expr::Literal(_)
        | Expr::Id(_)
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::DoublyQualified(..)
        | Expr::Variable(_)
        | Expr::FunctionCallStar { .. } => Vec::new(),
        Expr::Collate(operand, _)
        | Expr::Unary(_, operand)
        | Expr::IsNull(operand)
        | Expr::NotNull(operand)
        | Expr::Cast { expr: operand, .. } => vec![operand],
        Expr::Binary(left, _, right) => vec![left, right],
        Expr::Parenthesized(exprs) => exprs.iter().map(|expr| &**expr).collect(),
        Expr::Between {
            lhs, start, end, ..
        } => vec![lhs, start, end],
        Expr::InList { lhs, rhs, .. } => std::iter::once(&**lhs)
            .chain(rhs.iter().map(|expr| &**expr))
            .collect(),
        Expr::Like {
            lhs, rhs, escape, ..
        } => std::iter::once(&**rhs)
            .chain(std::iter::once(&**lhs))
            .chain(escape.as_deref())
            .collect(),
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => base
            .as_deref()
            .into_iter()
            .chain(
                when_then_pairs
                    .iter()
                    .flat_map(|(when, then)| [&**when, &**then]),
            )
            .chain(else_expr.as_deref())
            .collect(),
        Expr::FunctionCall {
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } if order_by.is_empty()
            && within_group.is_empty()
            && filter_over.filter_clause.is_none()
            && filter_over.over_clause.is_none() =>
        {
            args.iter().map(|expr| &**expr).collect()
        }
        _ => return None,
    })
}

/// Which numbers with an integer value the result column `expr` can hold.
/// A reference to a table column holds what its type affinity stores, also
/// under a unary `+` or COLLATE, which keep the value; `||` holds text; see
/// `expression_numbers` for other expressions.
fn result_expression_numbers(expr: &Expr, scope: &ArmScope) -> Numbers {
    match expr {
        Expr::Unary(UnaryOperator::Positive, operand) | Expr::Collate(operand, _) => {
            result_expression_numbers(operand, scope)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            result_expression_numbers(&exprs[0], scope)
        }
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => {
            scope.column_origin(expr).map_or(Numbers::BOTH, |origin| {
                declared_type_numbers(&origin.declared_type)
            })
        }
        Expr::Binary(_, Operator::Concat, _) => Numbers::NONE,
        _ => expression_numbers(expr),
    }
}

/// Per result column of the SELECT `sql`, the table column behind it as
/// SQLite reports it, or `None` for an expression; `None` in all when SQLite
/// cannot prepare `sql`.
fn origin_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Option<Vec<Option<OriginColumn>>> {
    let prepared = sqlite_conn.prepare(sql).ok()?;
    Some(
        (0..prepared.column_count())
            .map(|column| {
                let (_, table, origin, declared_type, collation, not_null, primary_key, _) =
                    prepared.column_metadata(column).ok()??;
                Some(OriginColumn {
                    table: table.to_str().ok()?.to_ascii_lowercase(),
                    declared_type: declared_type
                        .and_then(|declared_type| declared_type.to_str().ok())
                        .unwrap_or("")
                        .to_ascii_uppercase(),
                    collation: collation
                        .and_then(|collation| collation.to_str().ok())?
                        .to_string(),
                    unique: !origin.is_empty()
                        && primary_key
                        && (not_null || declared_type_is_integer(declared_type)),
                })
            })
            .collect(),
    )
}

/// The table column behind a result column, as SQLite reports it.
struct OriginColumn {
    /// Table name, in lowercase.
    table: String,
    /// Declared type, in uppercase; empty when the column has none.
    declared_type: String,
    collation: String,
    /// Whether the column alone is a primary key that holds no NULL, so no
    /// two rows of the table share its value.
    unique: bool,
}

fn declared_type_is_integer(declared_type: Option<&std::ffi::CStr>) -> bool {
    declared_type
        .and_then(|declared_type| declared_type.to_str().ok())
        .is_some_and(|declared_type| declared_type.eq_ignore_ascii_case("INTEGER"))
}

/// Which kinds of number with an integer value a result column can hold: the
/// integer 2, the real 2.0, or both.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Numbers {
    integer: bool,
    real: bool,
}

impl Numbers {
    const NONE: Numbers = Numbers {
        integer: false,
        real: false,
    };
    const INTEGER: Numbers = Numbers {
        integer: true,
        real: false,
    };
    const REAL: Numbers = Numbers {
        integer: false,
        real: true,
    };
    const BOTH: Numbers = Numbers {
        integer: true,
        real: true,
    };

    fn union(self, other: Numbers) -> Numbers {
        Numbers {
            integer: self.integer || other.integer,
            real: self.real || other.real,
        }
    }
}

/// Which numbers with an integer value a column with `declared_type` (in
/// uppercase) holds, by its affinity, determined by the rules in
/// <https://sqlite.org/datatype3.html#determination_of_column_affinity>.
/// INTEGER and NUMERIC affinity store the real 2.0 as the integer 2, REAL
/// affinity stores the integer 2 as the real 2.0, TEXT affinity stores both
/// as text, and only BLOB affinity keeps each value's storage class.
fn declared_type_numbers(declared_type: &str) -> Numbers {
    let has = |part| declared_type.contains(part);
    if has("INT") {
        Numbers::INTEGER
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        Numbers::NONE
    } else if declared_type.is_empty() || has("BLOB") {
        Numbers::BOTH
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        Numbers::REAL
    } else {
        Numbers::INTEGER
    }
}

/// Which numbers with an integer value the result column `expr` without a
/// table column behind it can hold. A numeric literal holds its own kind; a
/// text, blob or NULL literal holds none; any other expression may hold both.
fn expression_numbers(expr: &Expr) -> Numbers {
    match expr {
        Expr::Literal(Literal::Numeric(number)) => {
            let is_hex = number.starts_with("0x") || number.starts_with("0X");
            if !is_hex && number.contains(['.', 'e', 'E']) {
                Numbers::REAL
            } else {
                Numbers::INTEGER
            }
        }
        Expr::Literal(Literal::True | Literal::False) => Numbers::INTEGER,
        Expr::Literal(Literal::String(_) | Literal::Blob(_) | Literal::Null) => Numbers::NONE,
        Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, operand) => {
            expression_numbers(operand)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => expression_numbers(&exprs[0]),
        _ => Numbers::BOTH,
    }
}

/// Per result column of the compound SELECT `select` with the arms `arms`,
/// whether the operator may compare an integer and a real with the same
/// value as equal: some arm holds both in the column, or one arm holds an
/// integer and another a real.
fn compound_integer_matches_real(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    arms: &[&OneSelect],
    width: usize,
) -> Vec<bool> {
    let mut numbers = vec![Numbers::NONE; width];
    for arm in arms {
        let arm_numbers: Vec<Numbers> = match arm {
            OneSelect::Values(rows) => (0..width)
                .map(|position| {
                    rows.iter()
                        .map(|row| {
                            row.get(position)
                                .map_or(Numbers::BOTH, |expr| expression_numbers(expr))
                        })
                        .fold(Numbers::NONE, Numbers::union)
                })
                .collect(),
            OneSelect::Select {
                columns: result_columns,
                ..
            } => {
                let only_expressions = result_columns
                    .iter()
                    .all(|column| matches!(column, ResultColumn::Expr(..)));
                match origin_columns(sqlite_conn, &arm_select(select, arm).to_string()) {
                    Some(origins) => origins
                        .iter()
                        .enumerate()
                        .map(
                            |(position, origin)| match (origin, result_columns.get(position)) {
                                (Some(origin), _) => declared_type_numbers(&origin.declared_type),
                                (None, Some(ResultColumn::Expr(expr, _))) if only_expressions => {
                                    expression_numbers(expr)
                                }
                                (None, _) => Numbers::BOTH,
                            },
                        )
                        .collect(),
                    None => vec![Numbers::BOTH; width],
                }
            }
        };
        for (numbers, arm_numbers) in numbers.iter_mut().zip(arm_numbers) {
            *numbers = numbers.union(arm_numbers);
        }
    }
    numbers
        .into_iter()
        .map(|numbers| numbers == Numbers::BOTH)
        .collect()
}

/// Whether the DISTINCT of `select` keeps every row, because `select` reads
/// one table without joins and a result column that is a plain reference to
/// a column of that table is a unique key of it. Then no two rows compare
/// equal and DISTINCT chooses no value.
fn distinct_reads_a_unique_key(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    from: Option<&FromClause>,
    result_columns: &[ResultColumn],
    columns: &[Option<OriginColumn>],
) -> bool {
    let Some(from) = from else {
        return false;
    };
    let SelectTable::Table(table, ..) = from.select.as_ref() else {
        return false;
    };
    if !select.body.compounds.is_empty() || !from.joins.is_empty() {
        return false;
    }
    let table = table.name.as_str().to_ascii_lowercase();
    let reads_a_cte = select.with.as_ref().is_some_and(|with| {
        with.ctes
            .iter()
            .any(|cte| cte.tbl_name.as_str().eq_ignore_ascii_case(&table))
    });
    if reads_a_cte {
        return false;
    }
    let primary_key_columns: i64 = sqlite_conn
        .query_row(
            "SELECT count(*) FROM pragma_table_info(?1) WHERE pk > 0",
            [&table],
            |row| row.get(0),
        )
        .unwrap_or(0);
    if primary_key_columns != 1 {
        return false;
    }
    // Each `*` lists every column of the one table.
    let stars = result_columns
        .iter()
        .filter(|column| !matches!(column, ResultColumn::Expr(..)))
        .count();
    let star_width = match stars {
        0 => 0,
        _ => columns.len().saturating_sub(result_columns.len() - stars) / stars,
    };
    let reads_a_column = result_columns.iter().flat_map(|column| match column {
        ResultColumn::Expr(expr, _) => vec![is_column_reference(expr)],
        ResultColumn::Star | ResultColumn::TableStar(_) => vec![true; star_width],
    });
    reads_a_column.zip(columns).any(|(reads_a_column, column)| {
        reads_a_column
            && column
                .as_ref()
                .is_some_and(|column| column.unique && column.table == table)
    })
}

/// Whether `expr` is a plain reference to a column.
fn is_column_reference(expr: &Expr) -> bool {
    match expr {
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => true,
        Expr::Parenthesized(exprs) if exprs.len() == 1 => is_column_reference(&exprs[0]),
        _ => false,
    }
}

/// Whether GROUP BY `term` groups by the result column at `position` of
/// `result_columns`, which list no `*`: it names the column's position or
/// alias, has the same text, or names the same column, leaving out the
/// parentheses, COLLATE operators and unary `+` around either, which keep
/// the value.
fn groups_by_result_column(term: &Expr, result_columns: &[ResultColumn], position: usize) -> bool {
    let Some(ResultColumn::Expr(expr, alias)) = result_columns.get(position) else {
        return false;
    };
    if let Expr::Literal(Literal::Numeric(number)) = term {
        return number.parse::<usize>() == Ok(position + 1);
    }
    if let (Expr::Id(name), Some(alias)) = (term, alias) {
        if name.as_str().eq_ignore_ascii_case(alias.name().as_str()) {
            return true;
        }
    }
    let term = grouped_value(term);
    let expr = grouped_value(expr);
    if term.to_string() == expr.to_string() {
        return true;
    }
    match (term, expr) {
        (Expr::Qualified(term_table, term_column), Expr::Qualified(table, column)) => {
            term_table.as_str().eq_ignore_ascii_case(table.as_str())
                && term_column.as_str().eq_ignore_ascii_case(column.as_str())
        }
        _ => match (column_name(term), column_name(expr)) {
            (Some(term), Some(expr)) => term.eq_ignore_ascii_case(expr),
            _ => false,
        },
    }
}

/// `expr` without the parentheses, COLLATE operators and unary `+` around
/// it, which keep its value.
fn grouped_value(expr: &Expr) -> &Expr {
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => grouped_value(&exprs[0]),
        Expr::Collate(operand, _) | Expr::Unary(UnaryOperator::Positive, operand) => {
            grouped_value(operand)
        }
        _ => expr,
    }
}

/// The column name of a column reference, without its table qualifier.
fn column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Id(name) | Expr::Qualified(_, name) | Expr::DoublyQualified(_, _, name) => {
            Some(name.as_str())
        }
        _ => None,
    }
}

/// A table, table function, FROM subquery or CTE of a FROM clause, as the
/// result columns of the SELECT read it.
struct FromItem {
    /// The name that qualifies its columns, in lowercase: the alias, else
    /// the table name. A subquery without an alias has none.
    name: Option<String>,
    /// Its column names in lowercase, in the order `*` lists them; `None`
    /// when SQLite cannot prepare a SELECT of it alone.
    columns: Option<Vec<String>>,
    /// Per column, how to compare it when the subquery or CTE chose its
    /// value; empty for a table.
    chosen: Vec<Option<ChosenValue>>,
    /// The columns in the USING clause of its join, in lowercase.
    using: Vec<String>,
    /// Whether its join is NATURAL.
    natural: bool,
}

impl FromItem {
    fn chosen_at(&self, index: usize) -> Option<ChosenValue> {
        self.chosen.get(index).copied().flatten()
    }

    fn is_named(&self, name: &Name) -> bool {
        self.name
            .as_deref()
            .is_some_and(|own| own.eq_ignore_ascii_case(name.as_str()))
    }
}

/// The items of `from`, in order, with the chosen columns of each FROM
/// subquery and of each CTE of `with` that `from` reads. A parenthesized
/// join is one item whose columns no subquery chose.
fn from_items(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    from: &FromClause,
    open_ctes: &mut Vec<String>,
) -> Vec<FromItem> {
    let tables = std::iter::once((from.select.as_ref(), None)).chain(
        from.joins
            .iter()
            .map(|join| (join.table.as_ref(), Some(join))),
    );
    let mut items = Vec::new();
    for (table, join) in tables {
        let lowercase = |name: &Name| name.as_str().to_ascii_lowercase();
        let alias = |alias: &Option<As>| alias.as_ref().map(|alias| lowercase(alias.name()));
        let (name, chosen) = match table {
            SelectTable::Select {
                select, alias: as_, ..
            } => {
                let source = with_scope(select, with);
                (
                    alias(as_),
                    chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes),
                )
            }
            SelectTable::Table(qualified, as_, _) => {
                let table_name = lowercase(&qualified.name);
                let cte = with
                    .filter(|_| qualified.namespace.is_none())
                    .and_then(|with| {
                        with.ctes
                            .iter()
                            .find(|cte| lowercase(&cte.tbl_name) == table_name)
                    });
                let chosen = match cte {
                    Some(cte) if !open_ctes.contains(&table_name) => {
                        open_ctes.push(table_name.clone());
                        let source = with_scope(&cte.select, with);
                        let chosen =
                            chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes);
                        open_ctes.pop();
                        chosen
                    }
                    _ => Vec::new(),
                };
                (alias(as_).or(Some(table_name)), chosen)
            }
            SelectTable::TableCall(qualified, _, as_) => (
                alias(as_).or_else(|| Some(lowercase(&qualified.name))),
                Vec::new(),
            ),
            SelectTable::Sub(_, as_) => (alias(as_), Vec::new()),
        };
        items.push(FromItem {
            name,
            columns: star_columns(sqlite_conn, with, table),
            chosen,
            using: match join.and_then(|join| join.constraint.as_ref()) {
                Some(JoinConstraint::Using(names)) => names.iter().map(lowercase).collect(),
                _ => Vec::new(),
            },
            natural: join.is_some_and(|join| {
                matches!(join.operator, JoinOperator::TypedJoin(Some(join_type))
                    if join_type.contains(JoinType::NATURAL))
            }),
        });
    }
    items
}

/// The column names, in lowercase, of `SELECT * FROM table` with the CTEs
/// of `with` in scope; `None` when SQLite cannot prepare it.
fn star_columns(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    table: &SelectTable,
) -> Option<Vec<String>> {
    let select = Select {
        with: with.cloned(),
        body: SelectBody {
            select: OneSelect::Select {
                distinctness: None,
                columns: vec![ResultColumn::Star],
                from: Some(FromClause {
                    select: Box::new(table.clone()),
                    joins: Vec::new(),
                }),
                where_clause: None,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    };
    let prepared = sqlite_conn.prepare(&select.to_string()).ok()?;
    Some(
        prepared
            .column_names()
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect(),
    )
}

/// Per result column of `result_columns`, which read `items`, the chosen
/// value of the subquery or CTE column that it reads; `None` for a column
/// that reads a table or no column. The list ends early where SQLite could
/// not list the columns of a `*`.
fn read_columns(result_columns: &[ResultColumn], items: &[FromItem]) -> Vec<Option<ChosenValue>> {
    let mut read = Vec::new();
    for result_column in result_columns {
        match result_column {
            ResultColumn::Expr(expr, _) => read.push(read_column(expr, items)),
            ResultColumn::Star => {
                // `*` leaves out the column of the right item of a USING or
                // NATURAL join that the join merges with a column to its left.
                let Some(item_columns) = items
                    .iter()
                    .map(|item| item.columns.as_ref())
                    .collect::<Option<Vec<_>>>()
                else {
                    return read;
                };
                for (position, (item, columns)) in items.iter().zip(&item_columns).enumerate() {
                    for (index, column) in columns.iter().enumerate() {
                        let merged = item.using.contains(column)
                            || (item.natural
                                && item_columns[..position]
                                    .iter()
                                    .any(|left| left.contains(column)));
                        if !merged {
                            read.push(item.chosen_at(index));
                        }
                    }
                }
            }
            ResultColumn::TableStar(name) => {
                let Some(item) = items.iter().find(|item| item.is_named(name)) else {
                    return read;
                };
                let Some(columns) = &item.columns else {
                    return read;
                };
                read.extend((0..columns.len()).map(|index| item.chosen_at(index)));
            }
        }
    }
    read
}

/// The chosen value of the subquery or CTE column of `items` that the
/// result column `expr` reads. A qualified column reads the item with that
/// name; an unqualified one reads the leftmost item that has the column.
fn read_column(expr: &Expr, items: &[FromItem]) -> Option<ChosenValue> {
    match expr {
        Expr::Id(column) | Expr::Name(column) => {
            for item in items {
                let index = item
                    .columns
                    .as_ref()?
                    .iter()
                    .position(|own| own.eq_ignore_ascii_case(column.as_str()));
                if let Some(index) = index {
                    return item.chosen_at(index);
                }
            }
            None
        }
        Expr::Qualified(table, column) => {
            let item = items.iter().find(|item| item.is_named(table))?;
            let index = item
                .columns
                .as_ref()?
                .iter()
                .position(|own| own.eq_ignore_ascii_case(column.as_str()))?;
            item.chosen_at(index)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => read_column(&exprs[0], items),
        _ => None,
    }
}

/// `select` with the CTEs of `with` in scope, so that SQLite can prepare it
/// alone. A SELECT with its own WITH clause keeps it.
fn with_scope(select: &Select, with: Option<&With>) -> Select {
    let mut select = select.clone();
    if select.with.is_none() {
        select.with = with.cloned();
    }
    select
}

/// The lowercase `name(` of every function that sql_gen or sql_gen_prop defines
/// as non-deterministic. A call to one can return a different value on each
/// run of the same statement, so `check_reexecution` skips a statement that
/// contains one. The list is read from the generators' function definitions so
/// that a new non-deterministic function needs no edit here.
/// The date and time functions are defined as deterministic. They depend on the
/// clock only with the argument 'now', and no generator writes that literal or
/// the CURRENT_TIME, CURRENT_DATE and CURRENT_TIMESTAMP keywords.
fn nondeterministic_call_prefixes() -> &'static [String] {
    static PREFIXES: OnceLock<Vec<String>> = OnceLock::new();
    PREFIXES.get_or_init(|| {
        let prop_registry = sql_gen_prop::function::builtin_functions();
        let prop_names = prop_registry
            .all()
            .iter()
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name);
        sql_gen::functions::scalar_functions()
            .chain(sql_gen::functions::aggregate_functions())
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name)
            .chain(prop_names)
            .map(|name| format!("{}(", name.to_ascii_lowercase()))
            .collect()
    })
}

/// Run a SELECT on one prepared statement, stop after a few rows, reset the
/// statement and run it to the end again. Do this twice. Every complete run must
/// return the rows of the first run: the same sequence when the ORDER BY covers
/// every result column, otherwise the same multiset.
fn check_reexecution(
    turso_conn: &Arc<turso_core::Connection>,
    stmt: &GeneratedStatement,
    first_run: &ResultSet,
) -> OracleResult {
    if is_nondeterministic(&stmt.sql) {
        return OracleResult::Pass;
    }
    let ordered = parse_select(&stmt.sql).is_some_and(|select| order_by_is_total(&select));
    let mut prepared = match turso_conn.prepare(&stmt.sql) {
        Ok(prepared) => prepared,
        Err(error) => {
            return OracleResult::Fail(format!(
                "Turso prepared the statement once but not again:\n  SQL: {stmt}\n  Error: {error}"
            ));
        }
    };
    let column_count = prepared.num_columns();
    for attempt in 0..2u64 {
        // The number of rows read before the reset is derived from the
        // statement text, so that a failing seed reproduces.
        let rows_before_reset =
            (sql_hash(&format!("{attempt}:{}", stmt.sql)) % (first_run.len() as u64 + 2)) as usize;
        let rerun = match run_partially_then_fully(&mut prepared, rows_before_reset, column_count) {
            Ok(rerun) => rerun,
            Err(error) => {
                return OracleResult::Fail(format!(
                    "Re-executing after a reset failed (attempt {attempt}, reset after {rows_before_reset} rows):\n  SQL: {stmt}\n  Error: {error}"
                ));
            }
        };
        let same = if ordered {
            rerun.rows() == first_run.rows()
        } else {
            diff_result_sets(&rerun, first_run).is_empty()
        };
        if !same {
            let compared = if ordered {
                "sequence compared"
            } else {
                "multiset compared"
            };
            return OracleResult::Fail(format!(
                "Re-execution after a reset returned different rows (attempt {attempt}, reset after {rows_before_reset} rows, {compared}):\n  SQL: {stmt}\n  First run: {} rows\n  Rerun: {} rows\n{}",
                first_run.len(),
                rerun.len(),
                diff_result_sets(&rerun, first_run).describe("Rerun", "First run", 20),
            ));
        }
    }
    OracleResult::Pass
}

fn is_nondeterministic(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    nondeterministic_call_prefixes()
        .iter()
        .any(|prefix| lower.contains(prefix.as_str()))
}

fn parse_select(sql: &str) -> Option<Select> {
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    match parser.next()?.ok()? {
        Cmd::Stmt(Stmt::Select(select)) => Some(select),
        _ => None,
    }
}

/// Whether the ORDER BY fixes the order of the result completely. That holds
/// when every result column appears as an ORDER BY term (by position or by
/// identical text). Two rows can still tie and differ, for example 'a' and 'A'
/// under NOCASE, or 1 and 1.0. Their order is not fixed by SQL, but the same
/// prepared statement runs the same plan each time, so `check_reexecution`
/// still compares such results as sequences.
/// A `*` column, a compound SELECT, or a missing ORDER BY is not total.
fn order_by_is_total(select: &Select) -> bool {
    if select.order_by.is_empty() || !select.body.compounds.is_empty() {
        return false;
    }
    let OneSelect::Select { columns, .. } = &select.body.select else {
        return false;
    };
    let mut result_columns = Vec::new();
    for column in columns {
        match column {
            ResultColumn::Expr(expr, _) => result_columns.push(expr.to_string()),
            _ => return false,
        }
    }
    let mut covered = vec![false; result_columns.len()];
    for term in &select.order_by {
        match term.expr.as_ref() {
            Expr::Literal(Literal::Numeric(n)) => {
                if let Ok(position) = n.parse::<usize>() {
                    if (1..=covered.len()).contains(&position) {
                        covered[position - 1] = true;
                    }
                }
            }
            expr => {
                let text = expr.to_string();
                for (i, column) in result_columns.iter().enumerate() {
                    if *column == text {
                        covered[i] = true;
                    }
                }
            }
        }
    }
    covered.iter().all(|c| *c)
}

/// Read up to `rows_before_reset` rows, reset the statement, and return every
/// row of a complete run.
fn run_partially_then_fully(
    prepared: &mut turso_core::Statement,
    rows_before_reset: usize,
    column_count: usize,
) -> Result<ResultSet, String> {
    for _ in 0..rows_before_reset {
        let row = prepared
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .map_err(|error| error.to_string())?;
        if row.is_none() {
            break;
        }
    }
    prepared.reset().map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    prepared
        .run_with_row_callback(|row| {
            rows.push(Row(row
                .get_values()
                .map(|value| DifferentialOracle::convert_turso_value(value.clone()))
                .collect()));
            Ok(())
        })
        .map_err(|error| error.to_string())?;
    ResultSet::new(column_count, rows).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use turso_core::{ConnectOpts, SessionRole};
    use turso_sqlite::SqliteDialect;

    use core::f64;

    use super::*;
    use crate::memory::MemorySimIO;
    use sql_gen::{ColumnDef, DataType, SchemaBuilder, Table};
    use turso_core::Database;

    #[test]
    fn test_query_value_equality() {
        assert_eq!(QueryValue::Null, QueryValue::Null);
        assert_eq!(QueryValue::Integer(42), QueryValue::Integer(42));
        assert_ne!(QueryValue::Integer(42), QueryValue::Integer(43));
        assert_eq!(
            QueryValue::Text("hello".into()),
            QueryValue::Text("hello".into())
        );
        assert_eq!(
            QueryValue::Real(f64::consts::PI),
            QueryValue::Real(f64::consts::PI)
        );
    }

    #[test]
    fn test_oracle_result() {
        assert!(OracleResult::Pass.is_pass());
        assert!(!OracleResult::Pass.is_fail());
        assert!(!OracleResult::Pass.is_skipped());
        assert!(!OracleResult::Pass.is_warning());
        assert!(OracleResult::PassWithUnnestingInvariant.is_pass());

        assert!(OracleResult::Skipped("test".into()).is_skipped());
        assert!(!OracleResult::Skipped("test".into()).is_pass());
        assert!(!OracleResult::Skipped("test".into()).is_fail());
        assert!(!OracleResult::Skipped("test".into()).is_warning());

        assert!(OracleResult::Warning("test".into()).is_warning());
        assert!(!OracleResult::Warning("test".into()).is_pass());
        assert!(!OracleResult::Warning("test".into()).is_fail());

        assert!(OracleResult::Fail("test".into()).is_fail());
        assert!(!OracleResult::Fail("test".into()).is_pass());
        assert!(!OracleResult::Fail("test".into()).is_warning());
    }

    #[test]
    fn test_nondet_warning_is_structured_and_reasoned() {
        let stmt = GeneratedStatement {
            sql: "SELECT 1 LIMIT 1".to_string(),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: true,
            unordered_limit_reason: Some("limit_order_by_scalar_subquery".to_string()),
            check_unnesting_invariant: false,
        };
        let turso =
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![QueryValue::Integer(1)])]).unwrap());
        let sqlite =
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![QueryValue::Integer(2)])]).unwrap());

        let oracle = DifferentialOracle;
        let res = oracle.check(&stmt, &turso, &sqlite);
        match res {
            OracleResult::Warning(msg) => {
                assert!(msg.contains("NONDET_LIMIT_WARNING"));
                assert!(msg.contains("reason=limit_order_by_scalar_subquery"));
                assert!(msg.contains("kind=row_set_mismatch"));
                assert!(msg.contains("sql_hash="));
                assert!(msg.contains("SQL(prefix): SELECT 1 LIMIT 1"));
            }
            other => panic!("expected warning, got {other:?}"),
        }
    }

    #[test]
    fn empty_result_schema_normalization_is_ddl_only() {
        let empty_rows = || QueryResult::Rows(ResultSet::new(1, Vec::new()).unwrap());
        let mut stmt = GeneratedStatement {
            sql: "ALTER TABLE t ADD COLUMN b TEXT".to_string(),
            is_ddl: true,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
        };
        let oracle = DifferentialOracle;

        assert!(
            oracle
                .check(&stmt, &QueryResult::Ok, &empty_rows())
                .is_pass()
        );
        assert!(
            oracle
                .check(&stmt, &empty_rows(), &QueryResult::Ok)
                .is_pass()
        );

        stmt.sql = "SELECT b FROM t WHERE 0".to_string();
        stmt.is_ddl = false;
        assert!(
            oracle
                .check(&stmt, &QueryResult::Ok, &empty_rows())
                .is_fail()
        );
        assert!(
            oracle
                .check(&stmt, &empty_rows(), &QueryResult::Ok)
                .is_fail()
        );
    }

    #[test]
    fn test_check_differential_fails_on_hidden_table_state_mismatch() {
        let io = Arc::new(MemorySimIO::new(123));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-state-mismatch.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();

        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO t VALUES (1, 10)",
        ] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&turso_conn, sql),
                QueryResult::Ok
            ));
            assert!(matches!(
                DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
                QueryResult::Ok
            ));
        }

        assert!(matches!(
            DifferentialOracle::execute_turso(&turso_conn, "UPDATE t SET v = 11 WHERE id = 1"),
            QueryResult::Ok
        ));

        let stmt = GeneratedStatement {
            sql: "UPDATE t SET v = v WHERE id = 999".to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
        };

        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, true);
        assert!(
            result.is_fail(),
            "post-DML state verification should catch hidden row mismatches"
        );
    }

    /// A Turso connection and a SQLite connection, each on an empty database.
    fn engine_pair(name: &str) -> (Arc<turso_core::Connection>, rusqlite::Connection) {
        let io = Arc::new(MemorySimIO::new(123));
        let turso_db = Database::open_file_with_flags(
            io,
            name,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (turso_conn, rusqlite::Connection::open_in_memory().unwrap())
    }

    fn select_stmt(sql: &str) -> GeneratedStatement {
        GeneratedStatement {
            sql: sql.to_string(),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
        }
    }

    fn chosen(collation: ChosenValueCollation, integer_matches_real: bool) -> Option<ChosenValue> {
        Some(ChosenValue {
            collation,
            integer_matches_real,
        })
    }

    /// DISTINCT keeps one member of each class of equal values and SQL leaves
    /// open which one. Here Turso reads the rows through an ephemeral index
    /// and SQLite in rowid order, so they keep different members of the RTRIM
    /// class {'x', 'x  '} and, in a column without type affinity, of the
    /// class {2, 2.0}. That is not a mismatch, but keeping one row too many
    /// still is.
    #[test]
    fn distinct_may_keep_any_member_of_a_class_of_equal_values() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-chosen-values.db");
        for sql in [
            "CREATE TABLE p (id INTEGER PRIMARY KEY, rtrim_key TEXT COLLATE RTRIM, \
             plain_key TEXT, mix_num BLOB, real_num REAL)",
            "CREATE TABLE q (id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1, 'x', 'a', 2, 1), (2, 'x  ', 'A', 2.0, 1)",
            "INSERT INTO q VALUES (1)",
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        let schema = SchemaBuilder::new().build();

        let stmt = select_stmt(
            "SELECT DISTINCT p.rtrim_key, p.mix_num FROM q LEFT JOIN p ON 1 <= p.plain_key",
        );
        let turso_rows = DifferentialOracle::execute_turso(&turso_conn, &stmt.sql);
        let sqlite_rows = DifferentialOracle::execute_sqlite(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check(&stmt, &turso_rows, &sqlite_rows)
                .is_fail(),
            "the engines should keep different members, or this test checks nothing: \
             Turso {turso_rows:?}, SQLite {sqlite_rows:?}"
        );
        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, false);
        assert!(result.is_pass(), "{result:?}");

        use ChosenValueCollation::{Binary, RTrim};
        assert_eq!(
            chosen_value_columns(
                &sqlite_conn,
                "SELECT DISTINCT rtrim_key, plain_key, mix_num, real_num, rtrim_key || '' FROM p"
            ),
            [
                chosen(RTrim, false),
                chosen(Binary, false),
                chosen(Binary, true),
                chosen(Binary, false),
                chosen(Binary, false),
            ]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT rtrim_key FROM p"),
            [None]
        );

        let rtrim = [chosen(RTrim, false)];
        let rows = |values: &[&str]| {
            QueryResult::Rows(
                ResultSet::new(
                    1,
                    values
                        .iter()
                        .map(|value| Row(vec![QueryValue::Text(value.to_string())]))
                        .collect(),
                )
                .unwrap(),
            )
        };
        let stmt = select_stmt("SELECT DISTINCT rtrim_key FROM p");
        assert!(
            DifferentialOracle
                .check_with_chosen_values(&stmt, &rows(&["x", "x  "]), &rows(&["x"]), &rtrim)
                .is_fail()
        );
    }

    /// Only the result columns that DISTINCT, GROUP BY or a deduplicating
    /// compound operator chooses compare up to their collation, whatever
    /// words the SQL text contains. The engines hold different rows that
    /// compare equal, and no query here chooses between them.
    #[test]
    fn a_query_that_chooses_no_value_compares_exactly() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-no-chosen-values.db");
        let create = "CREATE TABLE t (id INTEGER PRIMARY KEY, a, \
                      b TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM)";
        for (conn_sql, sqlite_sql) in [
            (create, create),
            (
                "INSERT INTO t VALUES (1, 2, 'a', 'x')",
                "INSERT INTO t VALUES (1, 2.0, 'A', 'x   ')",
            ),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, conn_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in [
            "SELECT a, b, r FROM t",
            "SELECT a, b, r FROM t UNION ALL SELECT 9, 'z', 'z'",
            "SELECT a, b, r FROM t WHERE id NOT IN (SELECT DISTINCT 5)",
            "SELECT a, b, r FROM t WHERE a IN (SELECT DISTINCT a FROM t)",
            "SELECT a, b, r FROM t WHERE 'group by' <> 'except'",
            "SELECT DISTINCT id, a, b, r FROM t",
            "SELECT id, a, b, r FROM t GROUP BY id",
        ] {
            let result =
                check_differential(&turso_conn, &sqlite_conn, &schema, &select_stmt(sql), false);
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
    }

    /// The constructs that choose a value relax only the columns they choose,
    /// also when they sit in a FROM subquery or a CTE that the top-level
    /// SELECT reads, or in one arm of a UNION ALL.
    #[test]
    fn chosen_columns_follow_the_construct_that_chooses_them() {
        let (_, sqlite_conn) = engine_pair("oracle-chosen-columns.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a, \
                 b TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM);\
                 CREATE TABLE u (id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE);",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase, RTrim};
        for (sql, expected) in [
            (
                "SELECT a, b, r FROM t GROUP BY b",
                vec![None, chosen(NoCase, false), None],
            ),
            (
                "SELECT t.b, r FROM t GROUP BY 2",
                vec![None, chosen(RTrim, false)],
            ),
            (
                "SELECT r AS key, a FROM t GROUP BY key",
                vec![chosen(RTrim, false), None],
            ),
            (
                "SELECT a, b FROM t EXCEPT SELECT a, b FROM t WHERE id = 1",
                vec![chosen(Binary, true), chosen(NoCase, false)],
            ),
            (
                "SELECT b FROM t UNION ALL SELECT DISTINCT b FROM u",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT r, a FROM (SELECT DISTINCT r, 1 AS a FROM t)",
                vec![chosen(RTrim, false), None],
            ),
            (
                "WITH c AS (SELECT b FROM t GROUP BY b) SELECT a, c.b FROM c JOIN t USING (b)",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "WITH c AS (SELECT r FROM t) SELECT r FROM c WHERE r IN (SELECT DISTINCT r FROM t)",
                vec![None],
            ),
            ("SELECT DISTINCT id, b FROM t", vec![None, None]),
            (
                "SELECT DISTINCT t.id, u.b FROM t JOIN u USING (id)",
                vec![chosen(Binary, false), chosen(NoCase, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// DISTINCT over an expression keeps one member of each class of values
    /// that compare equal under the expression's collation, and SQLite
    /// compares the integer 2 and the real 2.0 as equal. Here Turso reads the
    /// rows in another order than SQLite and keeps 2.0 where SQLite keeps 2.
    #[test]
    fn distinct_over_an_expression_may_keep_any_member_of_a_class_of_equal_values() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-chosen-expression.db");
        for sql in [
            "CREATE TABLE p (id INTEGER PRIMARY KEY, plain_key TEXT, i INTEGER, r REAL)",
            "CREATE TABLE q (id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1, 'a', 2, NULL), (2, 'A', NULL, 2.0)",
            "INSERT INTO q VALUES (1)",
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        let stmt = select_stmt(
            "SELECT DISTINCT coalesce(p.i, p.r) FROM q LEFT JOIN p ON 1 <= p.plain_key",
        );
        let turso_rows = DifferentialOracle::execute_turso(&turso_conn, &stmt.sql);
        let sqlite_rows = DifferentialOracle::execute_sqlite(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check(&stmt, &turso_rows, &sqlite_rows)
                .is_fail(),
            "the engines should keep different members, or this test checks nothing: \
             Turso {turso_rows:?}, SQLite {sqlite_rows:?}"
        );
        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, false);
        assert!(result.is_pass(), "{result:?}");

        // The expression has no collation, so it compares with BINARY: 'a'
        // and 'A' are different values, and a DISTINCT that merged them is
        // a bug.
        let stmt = select_stmt("SELECT DISTINCT coalesce(p.plain_key, '') FROM p");
        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, false);
        assert!(result.is_pass(), "{result:?}");
        let rows = |values: &[&str]| {
            QueryResult::Rows(
                ResultSet::new(
                    1,
                    values
                        .iter()
                        .map(|value| Row(vec![QueryValue::Text(value.to_string())]))
                        .collect(),
                )
                .unwrap(),
            )
        };
        let chosen = chosen_value_columns(&sqlite_conn, &stmt.sql);
        for (turso, sqlite) in [(&["a"][..], &["a", "A"][..]), (&["a", "a"], &["a", "A"])] {
            assert!(
                DifferentialOracle
                    .check_with_chosen_values(&stmt, &rows(turso), &rows(sqlite), &chosen)
                    .is_fail(),
                "{turso:?} passed against {sqlite:?}"
            );
        }
    }

    /// A result column that is an expression, a `*` column of a grouped
    /// query, and a column grouped by a term with a COLLATE operator compare
    /// with the comparison that SQLite uses to choose their value: the
    /// collation that SQLite gives the expression or the GROUP BY term, and
    /// 2 equal to 2.0 when the expression can hold both.
    #[test]
    fn chosen_expressions_compare_under_the_collation_sqlite_gives_them() {
        let (_, sqlite_conn) = engine_pair("oracle-chosen-expressions.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, x, i INTEGER, r REAL, \
                 plain TEXT, n TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM);\
                 CREATE TABLE u (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE);\
                 CREATE VIEW v AS SELECT plain COLLATE NOCASE AS w FROM t;",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase, RTrim};
        for (sql, expected) in [
            // An expression without a COLLATE operator or a column at its
            // root has no collation, also when it reads a NOCASE column.
            (
                "SELECT DISTINCT coalesce(i, r), coalesce(n, '') FROM t",
                vec![chosen(Binary, true), chosen(Binary, true)],
            ),
            ("SELECT DISTINCT -x FROM t", vec![chosen(Binary, true)]),
            ("SELECT DISTINCT x + 0 FROM t", vec![chosen(Binary, true)]),
            ("SELECT DISTINCT -r FROM t", vec![chosen(Binary, true)]),
            (
                "SELECT DISTINCT n || 'z' FROM t",
                vec![chosen(Binary, false)],
            ),
            // A unary `+` or CAST keeps the column's collation, and `+` its
            // numbers.
            (
                "SELECT DISTINCT +rt, +i, +x, CAST(n AS TEXT) FROM t",
                vec![
                    chosen(RTrim, false),
                    chosen(Binary, false),
                    chosen(Binary, true),
                    chosen(NoCase, true),
                ],
            ),
            // An explicit COLLATE wins, also inside a larger expression,
            // where the leftmost operand with one gives it.
            (
                "SELECT DISTINCT plain COLLATE NOCASE, n COLLATE BINARY, \
                 plain || (rt COLLATE RTRIM), (plain COLLATE NOCASE) || (rt COLLATE RTRIM) FROM t",
                vec![
                    chosen(NoCase, false),
                    chosen(Binary, false),
                    chosen(RTrim, false),
                    chosen(NoCase, false),
                ],
            ),
            (
                "SELECT DISTINCT t.n, u.n FROM t JOIN u ON t.id = u.id",
                vec![chosen(NoCase, false), chosen(NoCase, false)],
            ),
            // GROUP BY chooses the grouped column under the term's collation.
            (
                "SELECT plain, count(*) FROM t GROUP BY plain COLLATE NOCASE",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT plain COLLATE NOCASE FROM t GROUP BY plain",
                vec![chosen(Binary, false)],
            ),
            (
                "SELECT plain COLLATE NOCASE FROM t GROUP BY 1",
                vec![chosen(NoCase, false)],
            ),
            ("SELECT +rt FROM t GROUP BY rt", vec![chosen(RTrim, false)]),
            // Two terms on one column group only values equal under both.
            (
                "SELECT plain FROM t GROUP BY plain, plain COLLATE NOCASE",
                vec![chosen(Binary, false)],
            ),
            // DISTINCT over a grouped value keeps any member of the group.
            (
                "SELECT DISTINCT plain FROM t GROUP BY plain COLLATE NOCASE",
                vec![chosen(NoCase, false)],
            ),
            // `*` lists the grouped column, which is chosen; the other
            // columns show a value of some row of the group and compare
            // exactly.
            (
                "SELECT * FROM t GROUP BY n",
                vec![None, None, None, None, None, chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM t GROUP BY rt COLLATE NOCASE",
                vec![None, None, None, None, None, None, chosen(NoCase, false)],
            ),
            (
                "SELECT t.*, u.id FROM t JOIN u ON t.id = u.id GROUP BY u.n",
                vec![None; 8],
            ),
            // A compound takes the collation of the leftmost arm whose
            // column has one.
            (
                "SELECT x + 0 FROM t UNION SELECT n FROM t",
                vec![chosen(NoCase, true)],
            ),
            (
                "SELECT rt FROM t INTERSECT SELECT n FROM t",
                vec![chosen(RTrim, false)],
            ),
            (
                "SELECT 1 UNION SELECT plain COLLATE NOCASE FROM t",
                vec![chosen(NoCase, true)],
            ),
            // UNION ALL chooses nothing.
            ("SELECT x + 0 FROM t UNION ALL SELECT n FROM t", vec![None]),
            // A column of a view, CTE or subquery has the collation of the
            // expression that defines it, which the oracle does not read, so
            // an expression over it compares exactly.
            ("SELECT DISTINCT +w FROM v", vec![None]),
            (
                "SELECT DISTINCT +w FROM (SELECT plain COLLATE NOCASE AS w FROM t)",
                vec![None],
            ),
            (
                "WITH c AS (SELECT n AS w FROM t) SELECT DISTINCT +w FROM c",
                vec![None],
            ),
            // So does an expression with a subquery.
            ("SELECT DISTINCT (SELECT n FROM u) || '' FROM t", vec![None]),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// In a REAL column both engines must return the real 2.0. Only a column
    /// without type affinity can hold the integer 2 and the real 2.0 as
    /// different values, so only there may DISTINCT return either.
    #[test]
    fn distinct_over_a_real_column_does_not_accept_an_integer() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-real-column.db");
        // Turso's column has no type, so it keeps the integer 2 that a buggy
        // engine could return from a REAL column.
        for (turso_sql, sqlite_sql) in [
            (
                "CREATE TABLE u (id INTEGER PRIMARY KEY, n)",
                "CREATE TABLE u (id INTEGER PRIMARY KEY, n REAL)",
            ),
            ("INSERT INTO u VALUES (1, 2)", "INSERT INTO u VALUES (1, 2)"),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, turso_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in ["SELECT DISTINCT n FROM u", "SELECT n FROM u GROUP BY n"] {
            let result =
                check_differential(&turso_conn, &sqlite_conn, &schema, &select_stmt(sql), false);
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
    }

    /// A FROM subquery that chooses a value from a table column relaxes only
    /// the result columns that read the subquery. A result column that reads
    /// the same table directly holds the table's value and compares exactly.
    #[test]
    fn a_column_that_reads_the_table_beside_a_choosing_subquery_compares_exactly() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-table-beside-subquery.db");
        for (turso_sql, sqlite_sql) in [
            (
                "CREATE TABLE t (a TEXT COLLATE NOCASE)",
                "CREATE TABLE t (a TEXT COLLATE NOCASE)",
            ),
            ("INSERT INTO t VALUES ('A')", "INSERT INTO t VALUES ('a')"),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, turso_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in [
            "SELECT t.a FROM (SELECT DISTINCT a FROM t) s, t",
            "SELECT t.a FROM t, (SELECT DISTINCT a FROM t) s",
            "WITH c AS (SELECT DISTINCT a FROM t) SELECT t.a FROM c, t",
            "SELECT t.a FROM t JOIN (SELECT DISTINCT a FROM t) s USING (a)",
            "SELECT a FROM t JOIN (SELECT DISTINCT a FROM t) s USING (a)",
        ] {
            let result =
                check_differential(&turso_conn, &sqlite_conn, &schema, &select_stmt(sql), false);
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
        use ChosenValueCollation::NoCase;
        for (sql, expected) in [
            (
                "SELECT s.a, t.a FROM (SELECT DISTINCT a FROM t) s, t",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM (SELECT DISTINCT a FROM t) s, t",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM t, (SELECT DISTINCT a FROM t) s",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "SELECT * FROM (SELECT DISTINCT a FROM t) s JOIN t USING (a)",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT t.*, s.* FROM (SELECT DISTINCT a FROM t) s, t",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "WITH c AS (SELECT DISTINCT a FROM t) SELECT c.a, t.a FROM c, t",
                vec![chosen(NoCase, false), None],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// A scalar subquery that reads the primary key is not a column of the
    /// table that DISTINCT reads, so it does not make the rows unique.
    #[test]
    fn distinct_over_a_scalar_subquery_of_the_primary_key_chooses_values() {
        let (_, sqlite_conn) = engine_pair("oracle-distinct-scalar-subquery.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE);\
                 INSERT INTO t VALUES (1, 'a'), (2, 'A');",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        assert_eq!(
            chosen_value_columns(
                &sqlite_conn,
                "SELECT DISTINCT b, (SELECT id FROM t ORDER BY id LIMIT 1) FROM t"
            ),
            [chosen(NoCase, false), chosen(Binary, false)]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT DISTINCT b, id FROM t"),
            [None, None]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT DISTINCT * FROM t"),
            [None, None]
        );
    }

    /// A compound operator compares the values of every arm. When one arm
    /// reads an INTEGER column and another a column without type affinity or
    /// a REAL column, the integer 2 and the real 2.0 compare equal and the
    /// operator may keep either.
    #[test]
    fn compound_accepts_an_integer_for_a_real_when_some_arm_holds_either() {
        let (_, sqlite_conn) = engine_pair("oracle-compound-numeric-forms.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE ti (a INTEGER); CREATE TABLE ti2 (a INT);\
                 CREATE TABLE tu (b); CREATE TABLE tr (r REAL); CREATE TABLE tt (s TEXT);",
            )
            .unwrap();
        use ChosenValueCollation::Binary;
        for (sql, integer_matches_real) in [
            ("SELECT a FROM ti UNION SELECT b FROM tu", true),
            ("SELECT a FROM ti UNION SELECT r FROM tr", true),
            ("SELECT a FROM ti UNION SELECT 2.0", true),
            ("SELECT a FROM ti INTERSECT SELECT a FROM ti2", false),
            ("SELECT a FROM ti UNION SELECT s FROM tt", false),
            ("SELECT a FROM ti UNION SELECT 2", false),
            ("SELECT r FROM tr EXCEPT SELECT 2.5", false),
        ] {
            assert_eq!(
                chosen_value_columns(&sqlite_conn, sql),
                [chosen(Binary, integer_matches_real)],
                "{sql}"
            );
        }

        let stmt = select_stmt("SELECT a FROM ti UNION SELECT b FROM tu");
        let rows = |value: QueryValue| {
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![value])]).unwrap())
        };
        let chosen_values = chosen_value_columns(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &stmt,
                    &rows(QueryValue::Integer(2)),
                    &rows(QueryValue::Real(2.0)),
                    &chosen_values,
                )
                .is_pass()
        );
    }

    #[test]
    fn statement_rejected_by_one_engine_is_skipped() {
        let io = Arc::new(MemorySimIO::new(456));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-validation-skip.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![ColumnDef::new("a", DataType::Integer)],
            ))
            .build();

        for sql in ["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&turso_conn, sql),
                QueryResult::Ok
            ));
            assert!(matches!(
                DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
                QueryResult::Ok
            ));
        }

        let stmt = GeneratedStatement {
            sql: "WITH cte(x) AS (SELECT 1, 2) \
                  UPDATE t SET a = 2 WHERE 0 AND EXISTS (SELECT * FROM cte)"
                .to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
        };

        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, true);
        match result {
            OracleResult::Skipped(reason) => {
                assert!(reason.contains("Statement skipped because EXPLAIN failed"));
                assert!(reason.contains("Turso error=Some"));
                assert!(reason.contains("SQLite error=None"));
            }
            other => panic!("expected skipped statement, got {other:?}"),
        }
    }

    #[test]
    fn every_supported_unnesting_form_returns_the_same_rows() {
        let io = Arc::new(MemorySimIO::new(789));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-subquery-unnesting.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for sql in [
            "CREATE TABLE outer_rows(id INTEGER, key1 INTEGER, amount INTEGER)",
            "CREATE TABLE inner_rows(key1 INTEGER, amount INTEGER)",
            "INSERT INTO outer_rows VALUES (1, 1, 15), (2, 2, 5), (3, 3, NULL)",
            "INSERT INTO inner_rows VALUES (1, 7), (1, 8), (2, NULL), (3, 2)",
        ] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&conn, sql),
                QueryResult::Ok
            ));
        }
        let queries = [
            (
                "scalar aggregate",
                "SELECT o.id FROM outer_rows o
                 WHERE o.amount >= (
                     SELECT sum(i.amount) FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "EXISTS",
                "SELECT o.id FROM outer_rows o
                 WHERE EXISTS (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "NOT EXISTS",
                "SELECT o.id FROM outer_rows o
                 WHERE NOT EXISTS (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "IN",
                "SELECT o.id FROM outer_rows o
                 WHERE o.amount IN (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
        ];

        for (form, sql) in queries {
            let stmt = GeneratedStatement {
                sql: sql.to_string(),
                is_ddl: false,
                mutates_data: false,
                has_unordered_limit: false,
                unordered_limit_reason: None,
                check_unnesting_invariant: true,
            };
            assert!(
                check_subquery_unnesting_invariant(&conn, &stmt)
                    .is_some_and(|result| result.is_pass()),
                "expected a passing {form} invariant"
            );

            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
            let forced_plan =
                DifferentialOracle::execute_turso(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
            let correlated_plan =
                DifferentialOracle::execute_turso(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Auto);
            let forced_plan_output = format_explain_query_plan(&forced_plan);
            let correlated_plan_output = format_explain_query_plan(&correlated_plan);
            assert_ne!(
                forced_plan_output, correlated_plan_output,
                "the {form} test must compare distinct plan forms:\n\
                 forced:\n{forced_plan_output}\n\
                 disabled:\n{correlated_plan_output}"
            );
        }

        let non_equality = GeneratedStatement {
            sql: queries[0].1.replace("i.key1 = o.key1", "i.key1 < o.key1"),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: true,
        };
        assert!(
            check_subquery_unnesting_invariant(&conn, &non_equality).is_none(),
            "an unsupported correlation must not count as a rewrite invariant"
        );
    }

    #[test]
    fn order_by_is_total_only_when_every_result_column_is_ordered() {
        let total = |sql: &str| order_by_is_total(&parse_select(sql).unwrap());
        assert!(total("SELECT a, b FROM t ORDER BY a, b"));
        assert!(total("SELECT a, b FROM t ORDER BY 2, 1"));
        assert!(!total("SELECT a, b FROM t ORDER BY a"));
        assert!(!total("SELECT * FROM t ORDER BY id"));
        assert!(!total("SELECT a FROM t"));
    }

    #[test]
    fn reexecution_check_skips_every_nondeterministic_function() {
        let prop_registry = sql_gen_prop::function::builtin_functions();
        let prop_names = prop_registry
            .all()
            .iter()
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name);
        let names: Vec<&str> = sql_gen::functions::scalar_functions()
            .chain(sql_gen::functions::aggregate_functions())
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name)
            .chain(prop_names)
            .collect();
        for expected in [
            "RANDOM",
            "RANDOMBLOB",
            "CHANGES",
            "TOTAL_CHANGES",
            "LAST_INSERT_ROWID",
        ] {
            assert!(
                names.contains(&expected),
                "{expected} is not defined as non-deterministic"
            );
        }
        for name in names {
            assert!(
                is_nondeterministic(&format!("SELECT {name}(1) FROM t")),
                "{name} is not skipped"
            );
            assert!(
                is_nondeterministic(&format!(
                    "SELECT a FROM t WHERE a > {}()",
                    name.to_ascii_lowercase()
                )),
                "lowercase {name} is not skipped"
            );
        }
        assert!(!is_nondeterministic("SELECT abs(a), date(b) FROM t"));
    }

    #[test]
    fn reexecution_check_passes_on_a_correct_select() {
        let io = Arc::new(MemorySimIO::new(7));
        let db = Database::open_file_with_flags(
            io,
            "oracle-reexecution.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("a", DataType::Integer),
                ],
            ))
            .build();
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER)",
            "INSERT INTO t VALUES (1, 10), (2, 20), (3, 10)",
        ] {
            DifferentialOracle::execute_turso(&turso_conn, sql);
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql);
        }
        for sql in [
            "SELECT id, a FROM t ORDER BY a, id",
            "SELECT a FROM t WHERE a = 10",
        ] {
            let stmt = GeneratedStatement {
                sql: sql.to_string(),
                is_ddl: false,
                mutates_data: false,
                has_unordered_limit: false,
                unordered_limit_reason: None,
                check_unnesting_invariant: false,
            };
            let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, true);
            assert!(result.is_pass(), "{result:?}");
        }
    }
}

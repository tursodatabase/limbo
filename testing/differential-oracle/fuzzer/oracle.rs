//! Oracle implementations for validating database behavior.
//!
//! Oracles are predicates that verify properties of database execution.
//! The primary oracle is the DifferentialOracle which compares Turso
//! results against SQLite.

use std::sync::Arc;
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
    Cmd, CompoundOperator, Expr, FromClause, Literal, OneSelect, ResultColumn, Select,
    SelectDistinctness, SelectTable, Stmt, With,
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
    // That is a generated ROLLBACK or ROLLBACK TO (marked as DDL), or a DML
    // statement whose conflict resolution ROLLBACK ended the transaction.
    // Then the tables to compare are those of the current schema, not those
    // of the schema the statement was generated for.
    let schema_may_have_changed =
        transaction_was_open && (stmt.is_ddl || turso_conn.get_auto_commit());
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

/// Per result column of the SELECT `sql`, how to compare the column when the
/// statement shows in it one value chosen from several that compare equal;
/// `None` when the value is exact.
///
/// DISTINCT, GROUP BY and the compound operators UNION, INTERSECT and EXCEPT
/// keep one member of each class of equal values, and SQL leaves open which
/// one: under RTRIM 'x' or 'x  ', and in a column without type affinity the
/// integer 2 or the real 2.0. Two engines whose plans read the rows in
/// different orders keep different members. Such a construct chooses values
/// in the result columns of the top-level SELECT, and in the columns that the
/// top-level SELECT reads from a FROM subquery or CTE that has one. SQLite,
/// the reference engine, names the table column behind each result column,
/// with its declared type and collation. An expression has none, so it
/// compares exactly.
pub fn chosen_value_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Vec<Option<ChosenValue>> {
    let Some(select) = parse_select(sql) else {
        return Vec::new();
    };
    chosen_columns(sqlite_conn, sql, &select, &mut Vec::new())
        .into_iter()
        .map(|column| column.map(|column| column.value))
        .collect()
}

/// A result column whose value a query chose among several that compare
/// equal, with the table column it reads.
struct ChosenColumn {
    table: String,
    column: String,
    value: ChosenValue,
}

/// Per result column of `select`, which SQLite prepares from `sql`: the
/// column when `select` or a FROM subquery or CTE it reads chose its value,
/// otherwise `None`. `open_ctes` names the CTEs whose definitions are being
/// read, so that a recursive CTE is read once.
fn chosen_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    select: &Select,
    open_ctes: &mut Vec<String>,
) -> Vec<Option<ChosenColumn>> {
    let Ok(prepared) = sqlite_conn.prepare(sql) else {
        return Vec::new();
    };
    let columns: Vec<_> = (0..prepared.column_count())
        .map(|column| {
            let (_, table, origin, declared_type, collation, not_null, primary_key, _) =
                prepared.column_metadata(column).ok()??;
            Some(OriginColumn {
                table: table.to_str().ok()?.to_ascii_lowercase(),
                column: origin.to_str().ok()?.to_ascii_lowercase(),
                declared_type: declared_type
                    .and_then(|declared_type| declared_type.to_str().ok())
                    .unwrap_or("")
                    .to_ascii_uppercase(),
                collation: collation
                    .and_then(|collation| collation.to_str().ok())?
                    .to_string(),
                unique: primary_key && (not_null || declared_type_is_integer(declared_type)),
            })
        })
        .collect();

    let mut chosen = vec![false; columns.len()];
    let arms = std::iter::once(&select.body.select).chain(
        select
            .body
            .compounds
            .iter()
            .map(|compound| &compound.select),
    );
    if select
        .body
        .compounds
        .iter()
        .any(|compound| compound.operator != CompoundOperator::UnionAll)
    {
        chosen.fill(true);
    }
    for arm in arms.clone() {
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
            && !distinct_reads_a_unique_key(sqlite_conn, select, from.as_ref(), &columns)
        {
            chosen.fill(true);
        }
        if let Some(group_by) = group_by {
            for (position, chosen) in chosen.iter_mut().enumerate() {
                *chosen |= group_by
                    .exprs
                    .iter()
                    .any(|term| groups_by_result_column(term, result_columns, position));
            }
        }
    }

    // A FROM subquery or CTE that chose a value passes it on in the result
    // columns that read the same table column.
    let mut fed = Vec::new();
    for arm in arms {
        if let OneSelect::Select {
            from: Some(from), ..
        } = arm
        {
            collect_chosen_from(sqlite_conn, select.with.as_ref(), from, open_ctes, &mut fed);
        }
    }

    columns
        .into_iter()
        .zip(chosen)
        .map(|(column, chosen)| {
            let column = column?;
            let chosen = chosen
                || fed.iter().any(|fed: &ChosenColumn| {
                    fed.table == column.table && fed.column == column.column
                });
            if !chosen {
                return None;
            }
            Some(ChosenColumn {
                value: ChosenValue {
                    collation: ChosenValueCollation::from_name(&column.collation)?,
                    integer_matches_real: declared_type_has_blob_affinity(&column.declared_type),
                },
                table: column.table,
                column: column.column,
            })
        })
        .collect()
}

/// The table column behind a result column, as SQLite reports it.
struct OriginColumn {
    /// Table name, in lowercase.
    table: String,
    /// Column name, in lowercase.
    column: String,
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

/// Whether a column with `declared_type` (in uppercase) has BLOB affinity,
/// by the rules in <https://sqlite.org/datatype3.html#determination_of_column_affinity>.
/// Only such a column stores the integer 2 and the real 2.0 as different
/// values. INTEGER, REAL and NUMERIC affinity convert one into the other, and
/// TEXT affinity stores both as text.
fn declared_type_has_blob_affinity(declared_type: &str) -> bool {
    let has = |part| declared_type.contains(part);
    !has("INT")
        && !has("CHAR")
        && !has("CLOB")
        && !has("TEXT")
        && (declared_type.is_empty() || has("BLOB"))
}

/// Whether the DISTINCT of `select` keeps every row, because `select` reads
/// one table without joins and a result column is a unique key of it. Then
/// no two rows compare equal and DISTINCT chooses no value.
fn distinct_reads_a_unique_key(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    from: Option<&FromClause>,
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
    let primary_key_columns = |table: &str| -> i64 {
        sqlite_conn
            .query_row(
                "SELECT count(*) FROM pragma_table_info(?1) WHERE pk > 0",
                [table],
                |row| row.get(0),
            )
            .unwrap_or(0)
    };
    columns
        .iter()
        .flatten()
        .any(|column| column.unique && column.table == table && primary_key_columns(&table) == 1)
}

/// Whether GROUP BY `term` groups by the result column at `position` of
/// `result_columns`: it names the column's position or alias, has the same
/// text, or names the same column.
fn groups_by_result_column(term: &Expr, result_columns: &[ResultColumn], position: usize) -> bool {
    if result_columns
        .iter()
        .any(|column| !matches!(column, ResultColumn::Expr(..)))
    {
        return false;
    }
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
    if term.to_string() == expr.to_string() {
        return true;
    }
    match (column_name(term), column_name(expr)) {
        (Some(term), Some(expr)) => term.eq_ignore_ascii_case(expr),
        _ => false,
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

/// Add to `chosen` the chosen columns of each FROM subquery in `from`, and of
/// each CTE of `with` that `from` reads.
fn collect_chosen_from(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    from: &FromClause,
    open_ctes: &mut Vec<String>,
    chosen: &mut Vec<ChosenColumn>,
) {
    let tables = std::iter::once(from.select.as_ref())
        .chain(from.joins.iter().map(|join| join.table.as_ref()));
    for table in tables {
        match table {
            SelectTable::Select { select, .. } => {
                let source = with_scope(select, with);
                chosen.extend(
                    chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes)
                        .into_iter()
                        .flatten(),
                );
            }
            SelectTable::Sub(from, _) => {
                collect_chosen_from(sqlite_conn, with, from, open_ctes, chosen);
            }
            SelectTable::Table(name, ..) => {
                let name = name.name.as_str().to_ascii_lowercase();
                let Some(cte) = with.and_then(|with| {
                    with.ctes
                        .iter()
                        .find(|cte| cte.tbl_name.as_str().eq_ignore_ascii_case(&name))
                }) else {
                    continue;
                };
                if open_ctes.contains(&name) {
                    continue;
                }
                open_ctes.push(name);
                let source = with_scope(&cte.select, with);
                chosen.extend(
                    chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes)
                        .into_iter()
                        .flatten(),
                );
                open_ctes.pop();
            }
            SelectTable::TableCall(..) => {}
        }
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

/// Substrings of SQL whose result can differ between two runs of the same
/// statement, so `check_reexecution` skips it.
const NONDETERMINISTIC_MARKERS: &[&str] = &[
    "random(",
    "randomblob(",
    "changes(",
    "last_insert_rowid(",
    "current_",
    "'now'",
];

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
    NONDETERMINISTIC_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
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
                None,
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

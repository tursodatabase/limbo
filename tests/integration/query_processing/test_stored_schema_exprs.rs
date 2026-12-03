//! Databases whose stored schema has an expression that does not bind: a
//! CHECK constraint, an index expression, a partial index WHERE clause or a
//! generated column that calls a function that the connection does not have,
//! or that names a column that the table does not have. SQLite writes such a
//! schema with `PRAGMA writable_schema`, and an extension can add functions
//! that a later connection does not have.

use crate::common::{limbo_exec_rows, sqlite_exec_rows, ExecRows, TempDatabase};
use tempfile::TempDir;

/// Makes a database with SQLite: runs `create`, then replaces `from` with `to`
/// in the SQL of the schema row named `name`.
fn sqlite_database(dir: &TempDir, create: &str, name: &str, from: &str, to: &str) -> TempDatabase {
    let path = dir.path().join("stored_schema_exprs.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite.execute_batch(create).unwrap();
    sqlite
        .execute_batch(&format!(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, '{from}', '{to}') WHERE name = '{name}';"
        ))
        .unwrap();
    drop(sqlite);
    TempDatabase::new_with_existent(&path)
}

/// As in SQLite, ALTER TABLE DROP COLUMN works on a table whose index
/// expression, partial index WHERE clause or CHECK constraint calls a function
/// that the connection does not have, when the dropped column is not in the
/// expression. DROP COLUMN of a column in the expression fails.
#[test]
fn test_drop_column_with_unknown_function_in_schema() {
    let cases = [
        (
            "CREATE TABLE t(a, b, c); CREATE INDEX ie ON t(abs(a)); INSERT INTO t VALUES (1, 2, 3);",
            "ie",
        ),
        (
            "CREATE TABLE t(a, b, c, CHECK(abs(a) >= 0)); INSERT INTO t VALUES (1, 2, 3);",
            "t",
        ),
        (
            "CREATE TABLE t(a, b, c); CREATE INDEX ip ON t(b) WHERE abs(a) > 0;
             INSERT INTO t VALUES (1, 2, 3);",
            "ip",
        ),
    ];
    for (create, name) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, name, "abs(a)", "nofunc(a)");

        // SQLite, which does not have the function either, makes the same
        // decisions.
        let copy = dir.path().join("sqlite_copy.db");
        std::fs::copy(dir.path().join("stored_schema_exprs.db"), &copy).unwrap();
        let sqlite = rusqlite::Connection::open(&copy).unwrap();
        assert!(sqlite.execute_batch("ALTER TABLE t DROP COLUMN a").is_err());
        sqlite.execute_batch("ALTER TABLE t DROP COLUMN c").unwrap();
        drop(sqlite);

        let conn = db.connect_limbo();
        let err = conn.execute("ALTER TABLE t DROP COLUMN a").unwrap_err();
        assert!(err.to_string().contains("drop column"), "{create}: {err}");

        let rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t");
        assert_eq!(rows, vec![(1, 2, 3)], "{create}");
        let err = conn.execute("INSERT INTO t VALUES (4, 5, 6)").unwrap_err();
        assert!(err.to_string().contains("nofunc"), "{create}: {err}");

        conn.execute("ALTER TABLE t DROP COLUMN c")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT * FROM t");
        assert_eq!(rows, vec![(1, 2)], "{create}");
    }
}

/// As in SQLite, an UPDATE runs only the CHECK constraints that read a column
/// it changes. So an UPDATE of another column works on a table whose CHECK
/// calls a function that the connection does not have, or calls a function in
/// a way that it refuses. An UPDATE of a column that the CHECK reads fails,
/// and so does an INSERT. SQLite refuses to open the likelihood() schema.
#[test]
fn test_update_with_unknown_function_in_check() {
    // (CHECK, error of an UPDATE of column a and of an INSERT, if any)
    let cases = [
        ("nofunc(a)", Some("no such function: nofunc")),
        ("likelihood(a, 2)", Some("likelihood")),
        // Reads no column, so no UPDATE runs it.
        ("sqlite_compileoption_used(''X'')", None),
    ];
    for (check, update_a_error) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(
            &dir,
            "CREATE TABLE t(a, b, CHECK(abs(a))); INSERT INTO t VALUES (1, 1);",
            "t",
            "abs(a)",
            check,
        );
        let conn = db.connect_limbo();

        conn.execute("UPDATE t SET b = 2")
            .unwrap_or_else(|err| panic!("{check}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        assert_eq!(rows, vec![(1, 2)], "{check}");
        match update_a_error {
            Some(expected) => {
                let err = conn.execute("UPDATE t SET a = 7").unwrap_err();
                assert!(err.to_string().contains(expected), "{check}: {err}");
                let err = conn.execute("INSERT INTO t VALUES (3, 5)").unwrap_err();
                assert!(err.to_string().contains(expected), "{check}: {err}");
            }
            None => {
                conn.execute("UPDATE t SET a = 7")
                    .unwrap_or_else(|err| panic!("{check}: {err}"));
                let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
                assert_eq!(rows, vec![(7, 2)], "{check}");
            }
        }
    }
}

/// As on main, a write that evaluates an index key or a partial index WHERE
/// clause with likelihood(a, 2) fails. SQLite refuses to open the schema.
#[test]
fn test_write_with_bad_likelihood_in_index() {
    let cases = [
        "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a)); INSERT INTO t VALUES (1, 1);",
        "CREATE TABLE t(a, b); CREATE INDEX i ON t(a) WHERE abs(a); INSERT INTO t VALUES (1, 1);",
    ];
    for create in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, "i", "abs(a)", "likelihood(a, 2)");
        let conn = db.connect_limbo();
        let err = conn.execute("INSERT INTO t VALUES (3, 5)").unwrap_err();
        assert!(err.to_string().contains("likelihood"), "{create}: {err}");
        let err = conn.execute("UPDATE t SET a = 7").unwrap_err();
        assert!(err.to_string().contains("likelihood"), "{create}: {err}");
    }
}

/// As in SQLite, an UPDATE works on a table whose index key or partial index
/// WHERE clause calls a function that the connection does not have, when the
/// UPDATE does not change a column that the expression reads. A query that
/// reads the index still gives the rows that SQLite gives.
#[test]
fn test_update_with_unknown_function_in_index() {
    // (index, UPDATE, rows after the UPDATE, query that reads the index and
    // its rows)
    let cases = [
        (
            "CREATE INDEX ti ON t(b) WHERE abs(a)",
            "UPDATE t SET c = 9",
            vec![(1, 1, 9), (2, 2, 9)],
            None,
        ),
        (
            "CREATE INDEX ti ON t(b) WHERE abs(c)",
            "UPDATE t SET a = 9",
            vec![(9, 1, 1), (9, 2, 2)],
            Some(("SELECT count(*) FROM t INDEXED BY ti", vec![(2,)])),
        ),
        (
            "CREATE INDEX ti ON t(abs(a))",
            "UPDATE t SET c = 9",
            vec![(1, 1, 9), (2, 2, 9)],
            Some(("SELECT a FROM t INDEXED BY ti ORDER BY a", vec![(1,), (2,)])),
        ),
    ];
    for (index, update, expected, index_query) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(
            &dir,
            &format!(
                "CREATE TABLE t(a, b, c); {index}; INSERT INTO t VALUES (1, 1, 1), (2, 2, 2);"
            ),
            "ti",
            "abs(",
            "foo(",
        );
        let conn = db.connect_limbo();

        conn.execute(update)
            .unwrap_or_else(|err| panic!("{index}: {err}"));
        let rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t ORDER BY a, b, c");
        assert_eq!(rows, expected, "{index}");
        if let Some((query, expected)) = index_query {
            let rows: Vec<(i64,)> = conn.exec_rows(query);
            assert_eq!(rows, expected, "{index}: {query}");
        }
    }
}

/// A database whose CHECK constraint or partial index WHERE clause names a
/// column that the table does not have still opens, and reads of the table
/// work. A statement that must evaluate the expression fails. SQLite refuses
/// to read such a schema, but older Turso versions open it.
#[test]
fn test_check_and_partial_index_with_missing_column_open() {
    let cases = [
        (
            "CREATE TABLE t(a, b CHECK(a >= 0)); INSERT INTO t VALUES (1, 2);",
            "t",
            "a >= 0",
            "zz >= 0",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX ip ON t(b) WHERE a > 0;
             INSERT INTO t VALUES (1, 2);",
            "ip",
            "a > 0",
            "zz > 0",
        ),
    ];
    for (create, name, from, to) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, name, from, to);
        let conn = db.connect_limbo();

        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        assert_eq!(rows, vec![(1, 2)], "{create}");
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT b FROM t WHERE b = 2");
        assert_eq!(rows, vec![(2,)], "{create}");
        let err = conn.execute("INSERT INTO t VALUES (4, 5)").unwrap_err();
        assert!(
            err.to_string().contains("no such column: zz"),
            "{create}: {err}"
        );
    }
}

/// As in SQLite, a statement that does not evaluate a CHECK constraint, an
/// index expression or a partial index WHERE clause works when that
/// expression calls a function that the connection does not have: an UPDATE
/// of another column, and ADD COLUMN and DROP COLUMN of another column.
#[test]
fn test_unknown_function_in_schema_not_evaluated() {
    let cases = [
        (
            "CREATE TABLE t(a, b, CHECK(abs(a) > 0)); INSERT INTO t VALUES (1, 2);",
            "t",
            "UPDATE t SET b = 3",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX ip ON t(a) WHERE abs(a) > 0;
             INSERT INTO t VALUES (1, 2);",
            "ip",
            "UPDATE t SET b = 3",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX ie ON t(abs(b)); INSERT INTO t VALUES (1, 2);",
            "ie",
            "UPDATE t SET a = 1",
        ),
    ];
    for (create, name, update) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, name, "abs(", "nofunc(");
        let conn = db.connect_limbo();

        conn.execute(update)
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        conn.execute("ALTER TABLE t ADD COLUMN u")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        conn.execute("ALTER TABLE t DROP COLUMN u")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        let expected = if update.contains("SET b") { 3 } else { 2 };
        assert_eq!(rows, vec![(1, expected)], "{create}");
    }
}

/// In MVCC mode, a connection that loads the schema at open and a connection
/// that sees a schema change from another connection both use the CHECK
/// constraints and index expressions of the table.
#[test]
fn test_mvcc_schema_expressions_after_reopen_and_schema_change() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("mvcc_schema_exprs.db");
    let open = || {
        crate::common::TempDatabase::builder()
            .with_db_path(&path)
            .with_mvcc(true)
            .build()
    };
    {
        let db = open();
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(a, b, CHECK(a >= 0))").unwrap();
        conn.execute("CREATE INDEX ie ON t(a + b)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
        conn.close().unwrap();
    }
    let db = open();
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn2.execute("SELECT 1").unwrap();
    conn1
        .execute("CREATE INDEX ip ON t(b) WHERE a > 0")
        .unwrap();
    for conn in [&conn1, &conn2] {
        let err = conn.execute("INSERT INTO t VALUES (-1, 5)").unwrap_err();
        assert!(err.to_string().contains("CHECK constraint failed"), "{err}");
        conn.execute("UPDATE t SET b = b + 1").unwrap();
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t WHERE a + b = a + b");
        assert_eq!(rows, vec![(1,)]);
        let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(rows, vec![("ok".to_string(),)]);
    }
}

/// Makes, with SQLite, a table with rows and the indexes `ie` (one key), `ic`
/// (a column and a key) and `ip` (a partial index), with abs(). Then changes
/// abs() in the schema text to `key`. Turso reads that file. SQLite reads it
/// too when `sqlite_reads_change` is true, and else a copy made before the
/// change. Checks that the planner queries give the rows that SQLite gives on
/// ORDER BY, WHERE, GROUP BY, a covering index and a partial index.
fn planner_matches_sqlite(
    dir: &TempDir,
    key: &str,
    sqlite_reads_change: bool,
) -> (rusqlite::Connection, TempDatabase) {
    let path = dir.path().join("index_keys.db");
    let copy = dir.path().join("sqlite_copy.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE t(a, b);
             INSERT INTO t VALUES (3, 'x'), (1, 'y'), (2, 'x');
             CREATE INDEX ie ON t(abs(b));
             CREATE INDEX ic ON t(a, abs(a));
             CREATE INDEX ip ON t(b) WHERE abs(a) > 0;",
        )
        .unwrap();
    if !sqlite_reads_change {
        std::fs::copy(&path, &copy).unwrap();
    }
    sqlite
        .execute_batch(&format!(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(b)', '{key}') WHERE name = 'ie';
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a))', '{key})') WHERE name = 'ic';
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a) > 0', '{key} > ''2000''')
                 WHERE name = 'ip';"
        ))
        .unwrap();
    drop(sqlite);
    if sqlite_reads_change {
        std::fs::copy(&path, &copy).unwrap();
    }
    let sqlite = rusqlite::Connection::open(&copy).unwrap();
    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for query in [
        // ORDER BY: ie has only the key; ic has a column before the key.
        "SELECT a FROM t ORDER BY a",
        "SELECT a FROM t ORDER BY a DESC",
        "SELECT a, b FROM t ORDER BY a, b",
        "SELECT a FROM t INDEXED BY ic ORDER BY a, b",
        "SELECT a FROM t ORDER BY date('now'), a",
        // WHERE on the column and on the expression.
        "SELECT a FROM t WHERE a = 2",
        "SELECT a FROM t WHERE a > 1 ORDER BY a",
        "SELECT a FROM t WHERE date('now') > '2000' ORDER BY a",
        "SELECT a FROM t INDEXED BY ic WHERE a = 1",
        // GROUP BY.
        "SELECT a, count(*) FROM t GROUP BY a",
        "SELECT a, b, count(*) FROM t GROUP BY a, b",
        "SELECT b, count(*) FROM t GROUP BY b",
        "SELECT date('now') > '2000', count(*) FROM t GROUP BY date('now')",
        // A covering index: ic holds a and the key.
        "SELECT a, date('now') > '2000' FROM t WHERE a = 1",
        "SELECT a, date('now') > '2000' FROM t ORDER BY a",
        // The partial index.
        "SELECT b FROM t WHERE b = 'x' AND date('now') > '2000' ORDER BY b",
        "SELECT count(*) FROM t WHERE b = 'x'",
        "SELECT DISTINCT a FROM t ORDER BY a",
        "SELECT max(a), min(a), count(*) FROM t",
    ] {
        let expected = sqlite_exec_rows(&sqlite, query);
        let rows = limbo_exec_rows(&conn, query);
        assert_eq!(rows, expected, "{key}: {query}");
    }
    (sqlite, db)
}

/// SQLite binds `date('now')` in an index, and the planner uses such a key as
/// it uses any other key. Only a statement that computes a key fails.
#[test]
fn test_planner_uses_index_key_with_date_now() {
    let dir = TempDir::new().unwrap();
    let (sqlite, db) = planner_matches_sqlite(&dir, "date(''now'')", true);
    let conn = db.connect_limbo();
    for write in [
        "INSERT INTO t VALUES (5, 'z')",
        "UPDATE t SET b = b",
        "DELETE FROM t WHERE a = 1",
    ] {
        let sqlite_err = sqlite.execute_batch(write).unwrap_err().to_string();
        assert_eq!(sqlite_err, "non-deterministic use of date() in an index");
        let err = conn.execute(write).unwrap_err();
        assert_eq!(err.to_string(), sqlite_err, "{write}");
    }
}

/// A key with a wrong argument count, which Turso wrote before 256dc14014.
/// SQLite does not load such a schema. Turso opens it so that older databases
/// still open, but the planner does not use the index, and a write to the
/// table returns the bind error. Before, ORDER BY read such a key as a table
/// column and panicked.
#[test]
fn test_planner_skips_index_that_does_not_bind() {
    let dir = TempDir::new().unwrap();
    let (_sqlite, db) = planner_matches_sqlite(&dir, "lpad(a, 3, 0, 0)", false);
    let conn = db.connect_limbo();
    let err = conn.execute("INSERT INTO t VALUES (5, 'z')").unwrap_err();
    assert!(
        err.to_string()
            .contains("wrong number of arguments to function lpad()"),
        "{err}"
    );
}

/// The schema that SQLite makes with `CREATE INDEX i ON t(date('now'))` on an
/// empty table. Before, `ORDER BY a` read the key of `i` as a table column
/// and panicked. PRAGMA integrity_check computes no key, so it gives ok, as
/// in SQLite.
#[test]
fn test_order_by_with_index_on_non_deterministic_function() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("date_now_index.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch("CREATE TABLE t(a, b); CREATE INDEX i ON t(date('now'));")
        .unwrap();
    drop(sqlite);
    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(rows, vec![]);
    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
}

/// Makes a database whose stored schema has `bad` in place of `abs(a)` in the
/// schema row `name`. Returns the error of SQLite on the first statement and
/// the error of Turso when it opens the file.
fn malformed_schema_errors(create: &str, name: &str, bad: &str) -> (String, String) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("malformed.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(&format!(
            "{create}
             INSERT INTO t(a, b) VALUES (1, 2);
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a)', '{bad}') WHERE name = '{name}';"
        ))
        .unwrap();
    drop(sqlite);
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    let sqlite_err = sqlite.prepare("SELECT 1").unwrap_err().to_string();
    drop(sqlite);
    let result = turso_core::Database::open_file_with_flags(
        std::sync::Arc::new(turso_core::PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new(),
        None,
        std::sync::Arc::new(turso_sqlite::SqliteDialect),
    );
    let Err(turso_core::LimboError::Corrupt(turso_err)) = result else {
        panic!("{bad} in {name}: expected a malformed schema error at open");
    };
    (sqlite_err, turso_err)
}

/// A generated column refuses a qualified column name. The schema qualifier
/// is the "." operator when it names the database of the table, and another
/// schema name is a column that does not exist. SQLite does not load a stored
/// schema with either, and Turso does not open it.
#[test]
fn test_stored_generated_column_with_qualified_name() {
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    for bad in ["t.a", "main.t.a", "temp.t.a"] {
        let (sqlite_err, turso_err) = malformed_schema_errors(generated, "t", bad);
        assert!(
            sqlite_err.starts_with("malformed database schema (t) - "),
            "{bad}: {sqlite_err}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// While SQLite reads the stored schema, a call of an unknown function is not
/// an error, but FILTER, OVER and ORDER BY on it are, and on a known function
/// that is not an aggregate. Then SQLite does not load the schema, and each
/// statement fails with "malformed database schema". Turso loads the schema
/// when it opens the file, so the open fails with the same message. A wrong
/// argument count fails too, except on a scalar function without these
/// clauses, which older Turso versions wrote. Turso ignores FILTER and ORDER
/// BY on a known scalar function, because older Turso versions wrote them (see
/// test_stored_schema_with_ignored_filter_or_order_by).
#[test]
fn test_non_aggregate_function_with_filter_over_or_order_by_in_schema() {
    let check = "CREATE TABLE t(a, b, CHECK(abs(a) > 0));";
    let index = "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));";
    let partial = "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;";
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    let cases = [
        (generated, "t", "nosuchfn(a ORDER BY b)"),
        (generated, "t", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (generated, "t", "nosuchfn(a) OVER ()"),
        (check, "t", "nosuchfn(a ORDER BY b)"),
        (check, "t", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (check, "t", "nosuchfn(a) OVER ()"),
        (check, "t", "nosuchfn(a ORDER BY b) FILTER (WHERE b > 0)"),
        (index, "i", "nosuchfn(a ORDER BY b)"),
        (index, "i", "nosuchfn(a) OVER ()"),
        (partial, "i", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (partial, "i", "nosuchfn(a ORDER BY b)"),
        (generated, "t", "abs(a) OVER ()"),
        (check, "t", "abs(a) FILTER (WHERE b > 0) OVER ()"),
        (generated, "t", "abs(a, b) OVER ()"),
        (generated, "t", "count(a, b)"),
    ];
    for (create, name, bad) in cases {
        let (sqlite_err, turso_err) = malformed_schema_errors(create, name, bad);
        assert!(
            sqlite_err.starts_with(&format!("malformed database schema ({name}) - ")),
            "{bad}: {sqlite_err}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// Older Turso versions accepted FILTER and ORDER BY on a known function that
/// is not an aggregate in a generated column, and ignored them. SQLite refuses
/// such a schema, but these databases must still open, and the columns keep
/// the values that those versions computed. CREATE TABLE refuses the clauses.
#[test]
fn test_stored_generated_column_with_ignored_filter_or_order_by() {
    let dir = TempDir::new().unwrap();
    let db = sqlite_database(
        &dir,
        "CREATE TABLE t(a, b, c AS (abs(a)), d AS (upper(b)));
         INSERT INTO t VALUES (-1, 'x');",
        "t",
        "abs(a)), d AS (upper(b))",
        "abs(a) FILTER (WHERE a > 0)), d AS (upper(b ORDER BY a))",
    );
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (-2, 'y')").unwrap();
    let rows: Vec<(i64, String, i64, String)> = conn.exec_rows("SELECT * FROM t ORDER BY a");
    assert_eq!(
        rows,
        vec![
            (-2, "y".to_string(), 2, "Y".to_string()),
            (-1, "x".to_string(), 1, "X".to_string()),
        ]
    );
    let err = conn
        .execute("CREATE TABLE u(a, b AS (abs(a) FILTER (WHERE a > 0)))")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("FILTER may not be used with non-aggregate abs()"),
        "{err}"
    );
}

/// Older Turso versions accepted FILTER and ORDER BY on a known function that
/// is not an aggregate in a CHECK constraint, an index expression and a
/// partial index WHERE clause, and ignored them. SQLite refuses such a schema,
/// but these databases must still open, and the expressions keep the values
/// that those versions computed.
#[test]
fn test_stored_schema_with_ignored_filter_or_order_by() {
    let cases = [
        (
            "CREATE TABLE t(a, b, CHECK(abs(a) >= 1));",
            "t",
            "abs(a) >= 1",
            "abs(a) FILTER (WHERE a > 0) >= 1",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));",
            "i",
            "abs(a)",
            "abs(a ORDER BY b)",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;",
            "i",
            "abs(a) > 0",
            "abs(a) FILTER (WHERE a > 0) > 0",
        ),
    ];
    for (create, name, from, to) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(
            &dir,
            &format!("{create} INSERT INTO t VALUES (-1, 1);"),
            name,
            from,
            to,
        );
        let conn = db.connect_limbo();
        conn.execute("INSERT INTO t VALUES (-2, 2)").unwrap();
        // The CHECK constraint is abs(a) >= 1, also for a negative a.
        let check = conn.execute("INSERT INTO t VALUES (0, 3)");
        assert_eq!(check.is_err(), name == "t", "{to}");
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t ORDER BY a");
        assert_eq!(rows[..2], [(-2, 2), (-1, 1)], "{to}");
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT b FROM t WHERE abs(a) > 0 ORDER BY b");
        assert_eq!(rows, vec![(1,), (2,)], "{to}");
        let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(rows, vec![("ok".to_string(),)], "{to}");
    }
}

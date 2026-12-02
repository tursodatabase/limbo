//! Databases whose stored schema has an expression that does not bind: a
//! CHECK constraint, an index expression, a partial index WHERE clause or a
//! generated column that calls a function that the connection does not have,
//! or that names a column that the table does not have. SQLite writes such a
//! schema with `PRAGMA writable_schema`, and an extension can add functions
//! that a later connection does not have.

use crate::common::{ExecRows, TempDatabase};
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
/// expression or CHECK constraint calls a function that the connection does
/// not have, when the dropped column is not in the expression.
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
        let conn = db.connect_limbo();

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

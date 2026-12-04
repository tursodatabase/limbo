use crate::common::{limbo_exec_rows_fallible, TempDatabase};

const PAGE_SIZE: usize = 512;

/// The root page number of the b-tree `name` in sqlite_schema.
fn root_page_of(path: &std::path::Path, name: &str) -> u32 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(
        "SELECT rootpage FROM sqlite_schema WHERE name = ?1",
        [name],
        |r| r.get(0),
    )
    .unwrap()
}

/// Returns true when `err` is a corruption error.
fn is_corrupt(err: &turso_core::LimboError) -> bool {
    matches!(err, turso_core::LimboError::Corrupt(_))
}

/// A scan of a table whose root page in sqlite_schema is the root page of an
/// index must return a corruption error, as SQLite does in moveToRoot. Before
/// the fix, only a seek checked the kind of the root page, so a full scan and
/// count(*) read the index cells as table rows.
#[test]
fn scan_of_table_with_index_root_page_is_corrupt() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("wrong-kind-root.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
             CREATE INDEX tb ON t(b);
             INSERT INTO t VALUES (1, 'x'), (2, 'y');",
        )
        .unwrap();
    }
    let index_root = root_page_of(&path, "tb");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
            .unwrap();
        conn.execute_batch("PRAGMA writable_schema = ON;").unwrap();
        conn.execute(
            "UPDATE sqlite_schema SET rootpage = ?1 WHERE name = 't'",
            [index_root],
        )
        .unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for sql in [
        "SELECT * FROM t",
        "SELECT count(*) FROM t",
        "SELECT max(a) FROM t",
        "SELECT DISTINCT b FROM t",
    ] {
        match limbo_exec_rows_fallible(&db, &conn, sql) {
            Ok(rows) => panic!("`{sql}` must fail on a table root of the wrong kind, got {rows:?}"),
            Err(err) => assert!(is_corrupt(&err), "`{sql}`: expected Corrupt, got {err}"),
        }
    }
}

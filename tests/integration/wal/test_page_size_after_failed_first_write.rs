//! Regression tests for https://github.com/tursodatabase/turso/issues/12941
//!
//! When the write or the fsync of page 1 of a new database fails, the database
//! stays empty. `PRAGMA page_size` can then still change the page size, as in
//! SQLite, and the retry must write page 1 again with that page size.

use std::sync::Arc;

use turso_core::{ConnectOpts, Connection, Database, SessionRole};
use turso_sqlite::SqliteDialect;

use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::unreliable_io::UnreliableIo;

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Result<Vec<String>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let rows = stmt.run_collect_rows().map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row.iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

fn create_table(conn: &Arc<Connection>) -> turso_core::Result<()> {
    conn.execute("CREATE TABLE t(x)")
}

/// Runs [`retry_after_failed_first_write`] with the default page size and
/// with a smaller and a larger one.
fn retry_with_each_page_size(
    name: &str,
    inject_fault: fn(&QueuedIo),
    first_write: fn(&Arc<Connection>) -> turso_core::Result<()>,
) {
    for page_size in [None, Some(1024), Some(8192)] {
        retry_after_failed_first_write(name, inject_fault, first_write, page_size);
    }
}

/// `inject_fault` makes the write or the fsync of page 1 fail in `first_write`.
/// Then the test sets the page size (if `page_size` is given), retries, and
/// checks the database before and after a power loss.
fn retry_after_failed_first_write(
    name: &str,
    inject_fault: fn(&QueuedIo),
    first_write: fn(&Arc<Connection>) -> turso_core::Result<()>,
    page_size: Option<u32>,
) {
    let path = format!("retry_after_{name}_{page_size:?}.db");
    let unreliable = Arc::new(UnreliableIo::new());
    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
    let conn = connect(&db);
    conn.execute("PRAGMA synchronous = FULL").unwrap();
    inject_fault(&queued);
    first_write(&conn).unwrap_err();
    if let Some(page_size) = page_size {
        conn.execute(format!("PRAGMA page_size = {page_size}"))
            .unwrap();
    }
    let page_size = page_size.unwrap_or(4096);
    // The database is still empty, so the retry creates it with the new page size.
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(rows(&conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
    assert_eq!(
        rows(&conn, "PRAGMA page_size"),
        Ok(vec![page_size.to_string()])
    );
    assert_eq!(
        rows(&conn, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_string()])
    );
    let conn2 = connect(&db);
    assert_eq!(rows(&conn2, "SELECT x FROM t"), Ok(vec!["1".to_string()]));

    // The retry wrote and fsynced page 1 before the first commit to the WAL.
    let durable_db = unreliable
        .durable_files()
        .get(&path)
        .map_or(0, |bytes| bytes.len());
    assert!(
        durable_db >= page_size as usize,
        "page 1 is not durable in the database file: {durable_db} bytes"
    );
    let (dir, recovered) = unreliable.crash_now_and_recover(&path).unwrap();
    assert_eq!(
        rows(&recovered, "SELECT x FROM t"),
        Ok(vec!["1".to_string()])
    );
    assert_eq!(
        rows(&recovered, "PRAGMA page_size"),
        Ok(vec![page_size.to_string()])
    );
    assert_eq!(
        rows(&recovered, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_string()])
    );
    let sqlite = rusqlite::Connection::open(dir.path().join("recovered.db")).unwrap();
    let x: i64 = sqlite
        .query_row("SELECT x FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(x, 1);
}

/// The write of page 1 fails when it completes.
#[test]
fn retry_after_failed_page_1_write() {
    retry_with_each_page_size(
        "failed_write",
        |io| io.fail_next_request(QueuedIoOpKind::Pwrite),
        create_table,
    );
}

/// The write of page 1 fails when it is submitted.
#[test]
fn retry_after_failed_page_1_write_submit() {
    retry_with_each_page_size(
        "failed_write_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Pwrite),
        create_table,
    );
}

/// The fsync of page 1 fails.
#[test]
fn retry_after_failed_page_1_fsync() {
    retry_with_each_page_size(
        "failed_fsync",
        |io| io.fail_next_request(QueuedIoOpKind::Sync),
        create_table,
    );
}

/// The fsync of page 1 fails when it is submitted, after the write of page 1
/// completed.
#[test]
fn retry_after_failed_page_1_fsync_submit() {
    retry_with_each_page_size(
        "failed_fsync_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Sync),
        create_table,
    );
}

/// The write or the fsync of page 1 fails in `wal_insert_begin`, which does not
/// roll back. The retry must still write page 1 again.
#[test]
fn retry_after_failed_page_1_write_in_wal_insert_begin() {
    let wal_insert_begin = |conn: &Arc<Connection>| conn.wal_insert_begin();
    retry_with_each_page_size(
        "wal_insert_begin_failed_write",
        |io| io.fail_next_request(QueuedIoOpKind::Pwrite),
        wal_insert_begin,
    );
    retry_with_each_page_size(
        "wal_insert_begin_failed_fsync",
        |io| io.fail_next_request(QueuedIoOpKind::Sync),
        wal_insert_begin,
    );
    retry_with_each_page_size(
        "wal_insert_begin_failed_fsync_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Sync),
        wal_insert_begin,
    );
}

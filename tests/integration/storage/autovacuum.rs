use crate::common::ExecRows;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::{Connection, Database, DatabaseOpts, OpenFlags, PlatformIO};
use turso_sqlite::SqliteDialect;

#[test]
fn test_autovacuum_readonly_behavior() {
    // (autovacuum_mode, enable_autovacuum_flag, expected_readonly)
    // TODO: Add encrypted case ("NONE", false, false) after fixing https://github.com/tursodatabase/turso/issues/4519
    let test_cases = [
        ("NONE", false, false),
        ("NONE", true, false),
        ("FULL", false, true),
        ("FULL", true, false),
        ("INCREMENTAL", false, true),
        ("INCREMENTAL", true, false),
    ];

    for (autovacuum_mode, enable_autovacuum_flag, expected_readonly) in test_cases {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("test.db");

        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.pragma_update(None, "auto_vacuum", autovacuum_mode)
                .unwrap();
        }

        let io = Arc::new(PlatformIO::new().unwrap()) as Arc<dyn turso_core::IO>;
        let opts = DatabaseOpts::new().with_autovacuum(enable_autovacuum_flag);
        let db = Database::open_file_with_flags(
            io,
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();

        assert_eq!(
            db.is_readonly(),
            expected_readonly,
            "autovacuum={autovacuum_mode}, flag={enable_autovacuum_flag}: expected readonly={expected_readonly}"
        );
    }
}

/// A pointer-map page holds entries only in the usable part of the page, as in SQLite. With
/// encryption, the reserved bytes at the end of each page hold the nonce and the tag. The pointer
/// map was sized from the full page size, so the entries of some root pages were put in those
/// bytes, and a debug build stopped at the assertion that they are zero before encryption.
#[test]
fn test_autovacuum_pointer_map_excludes_reserved_bytes() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("encrypted-autovacuum.db");
    let uri = format!(
        "file:{}?cipher=aegis256&hexkey={}",
        path.display(),
        "01".repeat(32)
    );
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_autovacuum(true);
    let (_io, conn) = Connection::from_uri(&uri, opts, Arc::new(SqliteDialect))?;
    conn.execute("PRAGMA auto_vacuum = FULL")?;
    conn.execute("CREATE TABLE bulk(x BLOB)")?;

    // 4096-byte pages with 48 reserved bytes leave 4048 usable bytes, so pointer-map page 2 maps
    // pages 3 to 811. Sized from the full page, it mapped pages up to 821, and the entries of
    // pages 812 to 821 reached into the reserved bytes. Grow the file to just below that range,
    // then create tables: each one adds its root page at the end of the file.
    while page_count(&conn) < 790 {
        conn.execute("INSERT INTO bulk SELECT randomblob(3000) FROM generate_series(1, 10)")?;
    }
    assert!(page_count(&conn) < 812);
    let mut tables = 0;
    while page_count(&conn) < 830 {
        conn.execute(format!("CREATE TABLE t{tables}(x)"))?;
        conn.execute(format!("INSERT INTO t{tables} VALUES ({tables})"))?;
        tables += 1;
    }

    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    drop(conn);

    let (_io, conn) = Connection::from_uri(&uri, opts, Arc::new(SqliteDialect))?;
    let last = tables - 1;
    let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT x FROM t{last}"));
    assert_eq!(rows, vec![(last,)]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

/// An encrypted database can have less than 480 usable bytes on a page: 512-byte pages with an
/// AEGIS-256 cipher leave 464. The pointer map works with such pages too. Each table root adds
/// a pointer-map entry, so 120 tables also reach the second pointer-map page, page 95.
#[test]
fn test_autovacuum_pointer_map_with_small_usable_space() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let main_path = dir.path().join("main.db");
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_attach(true)
        .with_autovacuum(true);
    let (_io, conn) =
        Connection::from_uri(main_path.to_str().unwrap(), opts, Arc::new(SqliteDialect))?;
    conn.execute("PRAGMA page_size = 512")?;
    let uri = format!(
        "file:{}?cipher=aegis256&hexkey={}",
        dir.path().join("small.db").display(),
        "01".repeat(32)
    );
    conn.execute(format!("ATTACH '{uri}' AS small"))?;
    conn.execute("PRAGMA small.auto_vacuum = FULL")?;
    for i in 0..120 {
        conn.execute(format!("CREATE TABLE small.t{i}(a)"))?;
    }
    conn.execute("INSERT INTO small.t0 SELECT value FROM generate_series(1, 300)")?;
    conn.execute("DELETE FROM small.t0 WHERE a % 3 = 0")?;

    let page_size: Vec<(i64,)> = conn.exec_rows("PRAGMA small.page_size");
    assert_eq!(page_size, vec![(512,)]);
    let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM small.t0");
    assert_eq!(count, vec![(200,)]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA small.integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

fn page_count(conn: &Arc<Connection>) -> i64 {
    let rows: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    rows[0].0
}

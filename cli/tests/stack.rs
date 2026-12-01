use std::process::Command;

/// A cascade through 1000 rows of one table executes one foreign key action
/// program for each row, which is the trigger depth limit. Of the statements at
/// the limits, it needs the most stack in a debug build: about 20 MiB, more
/// than the 8 MiB main-thread stack of Linux and macOS.
#[test]
fn cascade_at_the_trigger_depth_limit_completes() {
    let sql = "PRAGMA foreign_keys = ON;
        CREATE TABLE t(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES t(id) ON DELETE CASCADE);
        WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 1000)
        INSERT INTO t SELECT x, nullif(x - 1, 0) FROM s;
        DELETE FROM t WHERE id = 1;
        SELECT count(*) FROM t;";
    let output = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .args(["-q", "-m", "list", ":memory:", sql])
        .output()
        .expect("failed to run tursodb");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "0");
}

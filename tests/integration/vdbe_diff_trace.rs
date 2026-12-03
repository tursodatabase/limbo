//! `TURSO_VDBE_DIFF_TRACE` writes a program line and a run line for each
//! statement. The setting is read one time for each process, so the queries
//! run in a child process.

use crate::common::{limbo_exec_rows, TempDatabase};

const CHILD: &str = "vdbe_diff_trace::write_trace_child";

#[test]
fn trace_has_program_and_run_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.jsonl");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([CHILD, "--exact", "--test-threads=1"])
        .env("TURSO_VDBE_DIFF_TRACE", &path)
        .status()
        .unwrap();
    assert!(status.success());
    let trace = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = trace.lines().collect();
    let prog = lines
        .iter()
        .find(|l| l.starts_with("{\"prog\"") && l.contains("SELECT a+1 FROM t"))
        .expect("program line of the SELECT");
    let id = &prog[9..25];
    assert!(prog.contains("\"nregs\":") && prog.contains("\"insns\":[{\"d\":"));
    let run = lines
        .iter()
        .find(|l| l.starts_with(&format!("{{\"run\":\"{id}\"")))
        .expect("run line of the SELECT");
    assert!(run.contains("\"init\":[]"), "{run}");
    assert!(run.ends_with("\"end\":\"halt\"}"), "{run}");
    // Init is at pc 0 and writes no register.
    assert!(run.contains("\"steps\":[[0,[]]"), "{run}");
    // `Integer 1` (the constant of `a>1`) writes an integer into a register.
    let integer_pc = prog
        .split("{\"d\":")
        .skip(1)
        .position(|d| d.starts_with("\"Integer { value: 1,"))
        .expect("Integer 1 in the program");
    assert!(
        run.contains(&format!("[{integer_pc},[[")) && run.contains(",1]]]"),
        "{run}"
    );
    // A register that the program never writes stays undefined, and the
    // trace never shows it in a step.
    assert!(!run.contains("\"u\""), "{run}");
}

#[test]
fn write_trace_child() {
    if std::env::var_os("TURSO_VDBE_DIFF_TRACE").is_none() {
        return;
    }
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    limbo_exec_rows(&conn, "CREATE TABLE t(a)");
    limbo_exec_rows(&conn, "INSERT INTO t VALUES (1), (2), (3)");
    let rows = limbo_exec_rows(&conn, "SELECT a+1 FROM t WHERE a>1");
    assert_eq!(rows.len(), 2);
}

const MVCC_CHILD: &str = "vdbe_diff_trace::mvcc_drop_table_child";

/// `DROP TABLE` reads `former_root_reg` of `Destroy` in `IfNot`. With MVCC,
/// `Destroy` must also write the register (0: no root page moved).
#[test]
fn mvcc_destroy_writes_former_root_reg() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.jsonl");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([MVCC_CHILD, "--exact", "--test-threads=1"])
        .env("TURSO_VDBE_DIFF_TRACE", &path)
        .status()
        .unwrap();
    assert!(status.success());
    let trace = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = trace.lines().collect();
    let prog = lines
        .iter()
        .find(|l| l.starts_with("{\"prog\"") && l.contains("\"sql\":\"DROP TABLE t\""))
        .expect("program line of the DROP TABLE");
    let id = &prog[9..25];
    let (destroy_pc, d) = prog
        .split("{\"d\":")
        .skip(1)
        .enumerate()
        .find(|(_, d)| d.starts_with("\"Destroy {"))
        .expect("Destroy in the program");
    let reg: usize = d
        .split("former_root_reg: ")
        .nth(1)
        .and_then(|s| s.split(',').next())
        .and_then(|s| s.parse().ok())
        .expect("former_root_reg of Destroy");
    let run = lines
        .iter()
        .find(|l| l.starts_with(&format!("{{\"run\":\"{id}\"")))
        .expect("run line of the DROP TABLE");
    assert!(
        run.contains(&format!("[{destroy_pc},[[{reg},0]]]")),
        "Destroy at pc {destroy_pc} does not write 0 to r{reg}: {run}"
    );
}

#[test]
fn mvcc_drop_table_child() {
    if std::env::var_os("TURSO_VDBE_DIFF_TRACE").is_none() {
        return;
    }
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn = db.connect_limbo();
    limbo_exec_rows(&conn, "CREATE TABLE t(a)");
    limbo_exec_rows(&conn, "INSERT INTO t VALUES (1)");
    limbo_exec_rows(&conn, "DROP TABLE t");
}

/// The trace puts a sentinel in each register that the program has not
/// written. An INSERT into a virtual table without a rowid must write NULL
/// to the rowid argument of `VUpdate`, so these tests pass with the trace.
#[test]
fn native_extension_tests_pass_with_trace() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.jsonl");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["native_extension::", "--test-threads=1"])
        .env("TURSO_VDBE_DIFF_TRACE", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

const NOT_NULL_CHILD: &str = "vdbe_diff_trace::not_null_with_generated_column_child";

/// SQLite computes the stored generated columns after the NOT NULL checks of
/// the other columns. The error of such a check must not read the registers
/// of the generated columns, because no instruction wrote them yet.
#[test]
fn not_null_error_reads_only_written_registers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.jsonl");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([NOT_NULL_CHILD, "--exact", "--test-threads=1"])
        .env("TURSO_VDBE_DIFF_TRACE", &path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn not_null_with_generated_column_child() {
    if std::env::var_os("TURSO_VDBE_DIFF_TRACE").is_none() {
        return;
    }
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    limbo_exec_rows(
        &conn,
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b NOT NULL, c AS (a+1) STORED)",
    );
    limbo_exec_rows(&conn, "INSERT INTO t(a, b) VALUES (1, 1)");
    for sql in [
        "INSERT INTO t(a, b) VALUES (2, NULL)",
        "INSERT INTO t(a, b) VALUES (1, 1) ON CONFLICT(a) DO UPDATE SET b = NULL",
        "UPDATE t SET b = NULL",
    ] {
        let err = conn.execute(sql).unwrap_err().to_string();
        assert!(
            err.contains("NOT NULL constraint failed: t.b"),
            "{sql}: {err}"
        );
    }
}

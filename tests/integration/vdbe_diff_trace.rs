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

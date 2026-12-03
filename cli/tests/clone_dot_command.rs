use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn run_tursodb(db: &Path, input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(db)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to run tursodb");

    child
        .stdin
        .take()
        .expect("piped stdin must be available")
        .write_all(input)
        .expect("failed to write CLI input");

    child.wait_with_output().expect("failed to wait")
}

#[test]
fn clone_preserves_text_containing_semicolon_newline() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-clone-")
        .tempdir()
        .expect("failed to create temp dir");
    let src = temp_dir.path().join("src.db");
    let dst = temp_dir.path().join("dst.db");

    let script = format!(
        "CREATE TABLE t(a);\nINSERT INTO t VALUES('x;' || char(10) || 'y');\n.clone \"{}\"\n",
        dst.display()
    );
    let output = run_tursodb(&src, script.as_bytes());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {stdout} stderr: {stderr}"
    );
    assert!(
        !stdout.contains("I/O error") && !stderr.contains("I/O error"),
        "clone should not fail, stdout: {stdout} stderr: {stderr}"
    );
    assert!(dst.exists(), "clone should create the destination file");

    let verify = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(&dst)
        .arg("SELECT a FROM t;")
        .output()
        .expect("failed to run tursodb");
    let verify_stdout = String::from_utf8_lossy(&verify.stdout);
    let verify_stderr = String::from_utf8_lossy(&verify.stderr);

    assert_eq!(
        verify.status.code(),
        Some(0),
        "stdout: {verify_stdout} stderr: {verify_stderr}"
    );
    assert!(
        verify_stdout.contains("x;"),
        "cloned row should keep the semicolon, stdout: {verify_stdout}"
    );
    assert!(
        verify_stdout.contains("y"),
        "cloned row should keep the embedded newline, stdout: {verify_stdout}"
    );
}

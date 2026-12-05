//! Writes `postgres/catalog/src/generated.rs` from
//! `postgres/catalog/upstream/postgres.bki` and
//! `postgres/catalog/upstream/initdb.bki`.
//!
//!     cargo run -p turso_pg_catalog_gen
//!
//! The three paths can be given as arguments: `postgres.bki`, `initdb.bki`,
//! then the output.

use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let catalog_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut args = std::env::args_os().skip(1);
    let mut path = |default: &str| {
        args.next()
            .map(PathBuf::from)
            .unwrap_or_else(|| catalog_dir.join(default))
    };
    let bki_path = path("upstream/postgres.bki");
    let initdb_path = path("upstream/initdb.bki");
    let output = path("src/generated.rs");

    let read = |path: &PathBuf| {
        std::fs::read_to_string(path)
            .map_err(|error| eprintln!("error: cannot read {}: {error}", path.display()))
    };
    let (Ok(bki), Ok(initdb)) = (read(&bki_path), read(&initdb_path)) else {
        return ExitCode::FAILURE;
    };
    let code = match turso_pg_catalog_gen::generate(&bki, &initdb) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = std::fs::write(&output, code) {
        eprintln!("error: cannot write {}: {error}", output.display());
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

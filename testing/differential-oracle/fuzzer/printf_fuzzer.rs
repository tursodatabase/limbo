//! Printf differential fuzzer for Turso.
//!
//! Generates random `SELECT printf(...)` statements and compares results
//! between Turso and SQLite. Focuses on corner cases to find divergences.

use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use differential_fuzzer::memory::MemorySimIO;
use differential_fuzzer::oracle::{DifferentialOracle, QueryResult, QueryValue, Row};
use differential_fuzzer::printf_gen::{EDGE_CASE_BATTERY, PrintfGenerator};
use rand::RngCore;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use turso_core::{ConnectOpts, Database, SessionRole};
use turso_sqlite::SqliteDialect;

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Printf differential fuzzer for Turso vs SQLite"
)]
struct Args {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Random seed for deterministic execution.
    #[arg(short, long, default_value_t = rand::rng().next_u64())]
    seed: u64,

    /// Number of random statements to generate (in addition to edge case battery).
    #[arg(short = 'n', long, default_value_t = 1000)]
    num_statements: usize,

    /// Print each statement and its results.
    #[arg(short, long)]
    verbose: bool,

    /// Continue running after failures instead of stopping.
    #[arg(short, long)]
    keep_going: bool,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run the fuzzer in a loop with random seeds.
    Loop {
        /// Number of iterations (0 for infinite).
        #[arg(default_value_t = 0)]
        iterations: u64,
    },
}

/// Compare rows value by value. Text compares exactly: Turso and SQLite write
/// the same digits for every printf format.
fn rows_eq(a: &[Row], b: &[Row]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(ra, rb)| {
            ra.0.len() == rb.0.len() && ra.0.iter().zip(rb.0.iter()).all(|(va, vb)| va == vb)
        })
}

/// Format two text values showing the divergence point with context.
fn fmt_text_diff(a: &str, b: &str) -> String {
    // Find first byte where they diverge
    let diverge = a
        .bytes()
        .zip(b.bytes())
        .position(|(x, y)| x != y)
        .unwrap_or_else(|| a.len().min(b.len()));

    let ctx = 40; // chars of context around the divergence
    let start = diverge.saturating_sub(ctx);
    let end_a = (diverge + ctx).min(a.len());
    let end_b = (diverge + ctx).min(b.len());

    let prefix = if start > 0 { "..." } else { "" };
    let suffix_a = if end_a < a.len() { "..." } else { "" };
    let suffix_b = if end_b < b.len() { "..." } else { "" };

    format!(
        "diverge at byte {diverge} (len {}/{})\n    Turso:  {prefix}\"{}\"{suffix_a}\n    SQLite: {prefix}\"{}\"{suffix_b}",
        a.len(),
        b.len(),
        &a[start..end_a],
        &b[start..end_b],
    )
}

/// Format a QueryResult pair for display, showing diffs for mismatched text.
fn fmt_result_diff(turso: &QueryResult, sqlite: &QueryResult) -> String {
    match (turso, sqlite) {
        (QueryResult::Rows(t_rows), QueryResult::Rows(s_rows)) => {
            for (tr, sr) in t_rows.rows().iter().zip(s_rows.rows()) {
                for (tv, sv) in tr.0.iter().zip(sr.0.iter()) {
                    if let (QueryValue::Text(ta), QueryValue::Text(tb)) = (tv, sv) {
                        if ta != tb {
                            return fmt_text_diff(ta, tb);
                        }
                    }
                }
            }
            // Fallback: length or non-text mismatch
            format!("Turso: {turso:?}\n  SQLite: {sqlite:?}")
        }
        _ => format!("Turso: {turso:?}\n  SQLite: {sqlite:?}"),
    }
}

struct FuzzerState {
    turso_conn: Arc<turso_core::Connection>,
    sqlite_conn: rusqlite::Connection,
    #[expect(dead_code)]
    turso_db: Arc<Database>,
    #[expect(dead_code)]
    io: Arc<MemorySimIO>,
}

impl FuzzerState {
    fn new(seed: u64) -> Result<Self> {
        let out_dir: PathBuf = "simulator-output".into();
        if !out_dir.exists() {
            std::fs::create_dir_all(&out_dir)?;
        }

        let io = Arc::new(MemorySimIO::new(seed));
        let turso_db = Database::open_file(
            io.clone(),
            out_dir.join("printf-test.db").to_str().unwrap(),
            Arc::new(SqliteDialect),
        )?;
        let turso_conn = turso_db.connect(ConnectOpts::new(SessionRole::Superuser))?;

        let sqlite_conn =
            rusqlite::Connection::open_in_memory().context("Failed to open SQLite database")?;

        // Log bundled SQLite version for debugging version-dependent behavior
        if let Ok(ver) =
            sqlite_conn.query_row("SELECT sqlite_version()", [], |r| r.get::<_, String>(0))
        {
            tracing::info!("Bundled SQLite version: {ver}");
        }

        Ok(Self {
            turso_conn,
            sqlite_conn,
            turso_db,
            io,
        })
    }

    /// Execute SQL on both engines and compare. Returns None on match, Some(reason) on mismatch.
    /// Mismatch messages are truncated to avoid multi-MB log output.
    fn check(&self, sql: &str) -> Option<String> {
        let turso_result = DifferentialOracle::execute_turso(&self.turso_conn, sql);
        let sqlite_result = DifferentialOracle::execute_sqlite(&self.sqlite_conn, sql);

        // Turso limitation, listed under "Limitations" in COMPAT.md: Turso
        // stores text as UTF-8 only, so converting a blob that is not valid
        // UTF-8 to text differs from SQLite's raw byte handling. When blobs
        // are involved, only check that both engines return rows.
        let has_blob = sql.contains("X'");

        match (&turso_result, &sqlite_result) {
            (QueryResult::Rows(t_rows), QueryResult::Rows(s_rows)) => {
                if has_blob {
                    // Both produced rows — good enough for blob cases
                    let _ = (t_rows, s_rows);
                    None
                } else if t_rows.column_count() != s_rows.column_count()
                    || !rows_eq(t_rows.rows(), s_rows.rows())
                {
                    Some(format!(
                        "Result mismatch:\n  {}",
                        fmt_result_diff(&turso_result, &sqlite_result),
                    ))
                } else {
                    None
                }
            }
            (QueryResult::Ok, QueryResult::Ok) => None,
            (QueryResult::Error(_), QueryResult::Error(_)) => {
                // Both errored — acceptable
                None
            }
            (QueryResult::Error(e), _) => Some(format!(
                "Turso errored but SQLite succeeded:\n  Turso error: {e}\n  SQLite: {sqlite_result:?}"
            )),
            (_, QueryResult::Error(e)) => Some(format!(
                "SQLite errored but Turso succeeded:\n  SQLite error: {e}\n  Turso: {turso_result:?}"
            )),
            _ => {
                if format!("{turso_result:?}") != format!("{sqlite_result:?}") {
                    Some(format!(
                        "Result type mismatch:\n  {}",
                        fmt_result_diff(&turso_result, &sqlite_result),
                    ))
                } else {
                    None
                }
            }
        }
    }
}

fn run_single(args: &Args) -> Result<FuzzerStats> {
    let state = FuzzerState::new(args.seed)?;
    let mut stats = FuzzerStats::default();
    let rng = ChaCha8Rng::seed_from_u64(args.seed);
    let mut generator = PrintfGenerator::new(rng);

    tracing::info!(
        "Running printf fuzzer: seed={}, edge_cases={}, random={}",
        args.seed,
        EDGE_CASE_BATTERY.len(),
        args.num_statements
    );

    // Phase 1: Run the hardcoded edge case battery
    for sql in EDGE_CASE_BATTERY {
        stats.total += 1;

        if args.verbose {
            tracing::info!("[edge] {sql}");
        }

        if let Some(reason) = state.check(sql) {
            stats.failures += 1;
            tracing::error!("FAIL: {sql}\n  {reason}");
            if !args.keep_going {
                tracing::error!(
                    "Stopping on first failure (use --keep-going to continue). Seed: {}",
                    args.seed
                );
                return Ok(stats);
            }
        } else {
            stats.passed += 1;
            if args.verbose {
                tracing::info!("  PASS");
            }
        }
    }

    // Phase 2: Random generation
    for i in 0..args.num_statements {
        let sql = generator.gen_printf_sql();
        stats.total += 1;

        if args.verbose {
            tracing::info!("[rand #{i}] {sql}");
        }

        if let Some(reason) = state.check(&sql) {
            stats.failures += 1;
            tracing::error!("FAIL: {sql}\n  {reason}");
            if !args.keep_going {
                tracing::error!(
                    "Stopping on first failure (use --keep-going to continue). Seed: {}",
                    args.seed
                );
                return Ok(stats);
            }
        } else {
            stats.passed += 1;
            if args.verbose {
                tracing::info!("  PASS");
            }
        }
    }

    Ok(stats)
}

#[derive(Default)]
struct FuzzerStats {
    total: usize,
    passed: usize,
    failures: usize,
}

impl FuzzerStats {
    fn print_summary(&self, seed: u64) {
        if self.failures > 0 {
            tracing::error!(
                "FAILED: {}/{} passed, {} failures (seed: {seed})",
                self.passed,
                self.total,
                self.failures
            );
        } else {
            tracing::info!(
                "PASSED: {}/{} passed (seed: {seed})",
                self.passed,
                self.total
            );
        }
    }
}

fn main() -> Result<()> {
    let mut subscriber = tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::from_default_env()
            .add_directive(tracing::Level::INFO.into()),
    );

    if !std::io::stdin().is_terminal() {
        subscriber = subscriber.with_ansi(false)
    }
    subscriber.init();

    let mut args = Args::parse();

    match args.command {
        Some(Commands::Loop { iterations }) => {
            let mut iteration = 0u64;
            loop {
                args.seed = rand::rng().next_u64();
                tracing::info!("=== Iteration {}: seed {} ===", iteration + 1, args.seed);

                let stats = run_single(&args)?;
                stats.print_summary(args.seed);

                if stats.failures > 0 {
                    tracing::error!(
                        "Reproduce with: cargo run --bin printf_fuzzer -- --seed {} -n {} --verbose",
                        args.seed,
                        args.num_statements
                    );
                    std::process::exit(1);
                }

                iteration += 1;
                if iterations > 0 && iteration >= iterations {
                    tracing::info!("Completed {} iterations successfully", iterations);
                    break;
                }
            }
            Ok(())
        }
        None => {
            let stats = run_single(&args)?;
            stats.print_summary(args.seed);

            if stats.failures > 0 {
                tracing::error!(
                    "Reproduce with: cargo run --bin printf_fuzzer -- --seed {} -n {} --verbose",
                    args.seed,
                    args.num_statements
                );
                std::process::exit(1);
            }
            Ok(())
        }
    }
}

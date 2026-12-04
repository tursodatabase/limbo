//! Property tests: B-tree operations on a corrupt database file terminate and
//! use a bounded quantity of memory.
//!
//! Each case builds a valid database with SQLite, changes some bytes of the
//! file (mostly page numbers: child pointers, overflow pointers, freelist
//! pointers, header fields), opens the file with Turso and runs a fixed set of
//! reads and writes. A statement can return an error or panic. A statement
//! must not:
//!
//! - run for longer than `OP_TIMEOUT`,
//! - step more than `MAX_STEPS` times,
//! - allocate more than `MEMORY_BUDGET` bytes that it does not free.
//!
//! This target has its own binary because it installs a `#[global_allocator]`
//! that counts the bytes each thread allocates.
//!
//! Environment variables:
//!
//! - `CORRUPTION_SEED`: the seed of the run. The default is a random seed.
//! - `CORRUPTION_CASES`: the number of cases. The default is `DEFAULT_CASES`.
//! - `CORRUPTION_CASE`: run only this case of the seed.

mod dbfile;
mod mutate;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use turso_core::{ConnectOpts, Database, OpenFlags, SessionRole, StepResult};
use turso_sqlite::SqliteDialect;

use crate::dbfile::DbLayout;
use crate::mutate::Mutation;

const DEFAULT_CASES: u64 = 150;
const OP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_STEPS: u64 = 1_000_000;
/// The test databases are smaller than 1 MiB. An operation that needs more
/// than this quantity of memory reads data that the file does not contain.
const MEMORY_BUDGET: isize = 256 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Allocator that keeps a per-thread budget.
// ---------------------------------------------------------------------------

struct BudgetAllocator;

thread_local! {
    /// Bytes that this thread allocated and did not free, since the budget
    /// was armed. Frees of memory from other threads can make it go down.
    static LIVE: Cell<isize> = const { Cell::new(0) };
    /// When set, an allocation that makes `LIVE` larger than this value fails.
    static BUDGET: Cell<Option<isize>> = const { Cell::new(None) };
    /// Set when an allocation failed because of the budget.
    static OVER_BUDGET: Cell<bool> = const { Cell::new(false) };
    /// Describes the case and statement for the failure message.
    static LABEL: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Returns false if the allocation must fail.
fn account_alloc(size: usize) -> bool {
    let Ok(Some(budget)) = BUDGET.try_with(Cell::get) else {
        let _ = LIVE.try_with(|l| l.set(l.get() + size as isize));
        return true;
    };
    let live = LIVE.with(Cell::get) + size as isize;
    if live > budget {
        // Disarm first: printing the message allocates.
        BUDGET.with(|b| b.set(None));
        OVER_BUDGET.with(|o| o.set(true));
        LABEL.with(|l| {
            eprintln!(
                "memory budget of {budget} bytes exceeded by an allocation of {size} bytes in: {}",
                l.borrow()
            )
        });
        return false;
    }
    LIVE.with(|l| l.set(live));
    true
}

fn account_free(size: usize) {
    let _ = LIVE.try_with(|l| l.set(l.get() - size as isize));
}

unsafe impl GlobalAlloc for BudgetAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !account_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !account_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        System.alloc_zeroed(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        account_free(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() && !account_alloc(new_size - layout.size()) {
            return std::ptr::null_mut();
        }
        let new_ptr = System.realloc(ptr, layout, new_size);
        if new_ptr.is_null() {
            if new_size > layout.size() {
                account_free(new_size - layout.size());
            }
        } else if new_size < layout.size() {
            account_free(layout.size() - new_size);
        }
        new_ptr
    }
}

#[global_allocator]
static GLOBAL: BudgetAllocator = BudgetAllocator;

/// Arms the budget of the current thread for the duration of `f`. Returns
/// true if an allocation went over the budget.
fn with_memory_budget<T>(label: &str, f: impl FnOnce() -> T) -> (T, bool) {
    LABEL.with(|l| {
        let mut l = l.borrow_mut();
        l.clear();
        l.push_str(label);
    });
    OVER_BUDGET.with(|o| o.set(false));
    let base = LIVE.with(Cell::get);
    BUDGET.with(|b| b.set(Some(base + MEMORY_BUDGET)));
    /// Disarms the budget also when `f` panics.
    struct Disarm;
    impl Drop for Disarm {
        fn drop(&mut self) {
            BUDGET.with(|b| b.set(None));
        }
    }
    let disarm = Disarm;
    let out = f();
    drop(disarm);
    (out, OVER_BUDGET.with(Cell::get))
}

/// The budget must catch an allocation that is too large, else the main
/// test can pass without checking anything.
#[test]
fn memory_budget_catches_large_allocation() {
    let (result, over) = with_memory_budget("self test", || {
        Vec::<u8>::new().try_reserve_exact(MEMORY_BUDGET as usize + 1)
    });
    assert!(result.is_err());
    assert!(over);
    let (result, over) =
        with_memory_budget("self test", || Vec::<u8>::new().try_reserve_exact(1024));
    assert!(result.is_ok());
    assert!(!over);
}

// ---------------------------------------------------------------------------
// The workload.
// ---------------------------------------------------------------------------

/// Statements that each case runs, in this order, on one connection. Together
/// they read every B-tree forward, backward and by seek, read overflow chains,
/// and write: insert with balance, update with overflow, delete, clear and
/// destroy B-trees, and read the freelist.
const OPS: &[&str] = &[
    "PRAGMA integrity_check",
    "PRAGMA quick_check",
    "SELECT count(*) FROM t1",
    "SELECT a, length(b), substr(b, 300, 8), c FROM t1",
    "SELECT a, length(b), c FROM t1 ORDER BY a DESC",
    "SELECT * FROM t1 WHERE a = 77",
    "SELECT a FROM t1 WHERE a > 120 AND a < 140",
    "SELECT c FROM t1 WHERE c >= 'c-0050' ORDER BY c",
    "SELECT c FROM t1 WHERE c = 'c-0123'",
    "SELECT count(*) FROM t2",
    "SELECT x, length(y) FROM t2 ORDER BY x DESC",
    "SELECT * FROM t2 WHERE x = 'key-0042-0042-0042-0042'",
    "SELECT count(*) FROM t3",
    "INSERT INTO t1(b, c) VALUES (randomblob(3000), 'new')",
    "INSERT INTO t1(b, c) SELECT b, c || '-copy' FROM t1 WHERE a % 9 = 0",
    "INSERT INTO t2 VALUES ('key-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz', randomblob(2000))",
    "UPDATE t1 SET b = randomblob(1500) WHERE a % 7 = 0",
    "UPDATE t2 SET y = zeroblob(10) WHERE x < 'key-0100'",
    "DELETE FROM t1 WHERE a % 5 = 0",
    "CREATE INDEX t1_b ON t1(b)",
    "DROP INDEX t1_c",
    "DELETE FROM t3",
    "DROP TABLE t2",
    "PRAGMA integrity_check",
    "VACUUM",
    "DROP TABLE t1",
];

#[derive(Debug)]
enum OpFailure {
    Steps,
    Memory,
}

#[derive(Debug)]
struct Failure {
    case: u64,
    mutations: String,
    op: &'static str,
    kind: OpFailure,
}

/// Messages from the worker thread of a case to the test thread.
enum Event {
    Start(&'static str),
    Panicked(&'static str),
    Failed(Failure),
    Done { panicked: Option<&'static str> },
}

/// Steps the statement to the end. Returns `Err` if it steps more than
/// `MAX_STEPS` times, else the error of the statement, if any.
fn drain(stmt: &mut turso_core::Statement) -> Result<Option<String>, u64> {
    let mut steps = 0u64;
    loop {
        steps += 1;
        if steps > MAX_STEPS {
            return Err(steps);
        }
        match stmt.step() {
            Ok(StepResult::IO) => {
                if let Err(e) = stmt._io().step() {
                    return Ok(Some(e.to_string()));
                }
            }
            Ok(StepResult::Row | StepResult::Yield | StepResult::Sleep { .. }) => {}
            Ok(StepResult::Done) => return Ok(None),
            Ok(r @ (StepResult::Interrupt | StepResult::Busy)) => {
                return Ok(Some(format!("{r:?}")))
            }
            Err(e) => return Ok(Some(e.to_string())),
        }
    }
}

fn open(
    path: &std::path::Path,
) -> turso_core::Result<(Arc<Database>, Arc<turso_core::Connection>)> {
    let io: Arc<dyn turso_core::IO + Send> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        OpenFlags::default(),
        turso_core::DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    Ok((db, conn))
}

/// Runs `OPS` on the valid file and requires each statement to succeed, so
/// that the corrupt cases run the same code as a normal workload.
fn check_workload_on_valid_file(path: &std::path::Path) {
    let (_db, conn) = open(path).unwrap();
    for op in OPS {
        let mut stmt = conn
            .prepare(*op)
            .unwrap_or_else(|e| panic!("`{op}` on the valid file: {e}"));
        match drain(&mut stmt) {
            Ok(None) => {}
            Ok(Some(e)) => panic!("`{op}` on the valid file: {e}"),
            Err(steps) => panic!("`{op}` on the valid file: more than {steps} steps"),
        }
    }
}

/// Opens the corrupt file and runs `OPS`. An error from opening the file or
/// from a statement is a valid result.
fn run_case(
    path: &std::path::Path,
    case: u64,
    mutations: &str,
    tx: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let fail = |op, kind| {
        let _ = tx.send(Event::Failed(Failure {
            case,
            mutations: mutations.to_string(),
            op,
            kind,
        }));
    };
    let mut handles = None;
    for op in OPS {
        if handles.is_none() {
            // Open the file again after a panic, so that a panic in one
            // statement does not stop the test of the next statements.
            let _ = tx.send(Event::Start("<open>"));
            let label = format!("case {case} [{mutations}] open");
            let opened = std::panic::catch_unwind(AssertUnwindSafe(|| {
                with_memory_budget(&label, || open(path))
            }));
            match opened {
                Ok((_, true)) => {
                    fail("<open>", OpFailure::Memory);
                    return Err(());
                }
                Ok((Ok(h), false)) => handles = Some(h),
                Ok((Err(_), false)) => return Ok(()),
                Err(_) => {
                    let _ = tx.send(Event::Panicked("<open>"));
                    return Ok(());
                }
            }
        }
        let (_, conn) = handles.as_ref().unwrap();
        let _ = tx.send(Event::Start(op));
        let label = format!("case {case} [{mutations}] `{op}`");
        let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
            with_memory_budget(&label, || match conn.prepare(*op) {
                Ok(mut stmt) => drain(&mut stmt),
                Err(_) => Ok(None),
            })
        }));
        match run {
            Ok((_, true)) => {
                fail(op, OpFailure::Memory);
                return Err(());
            }
            Ok((Err(_), false)) => {
                fail(op, OpFailure::Steps);
                return Err(());
            }
            Ok((Ok(_), false)) => {}
            Err(_) => {
                let _ = tx.send(Event::Panicked(op));
                // Dropping the handles can panic again.
                let h = handles.take();
                let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(h)));
            }
        }
    }
    Ok(())
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned integer, got {v:?}"))
    })
}

#[test]
fn btree_operations_on_corrupt_file_terminate_with_bounded_memory() {
    let seed = env_u64("CORRUPTION_SEED").unwrap_or_else(|| rand::rng().random());
    let cases = env_u64("CORRUPTION_CASES").unwrap_or(DEFAULT_CASES);
    let only_case = env_u64("CORRUPTION_CASE");
    eprintln!("CORRUPTION_SEED={seed} CORRUPTION_CASES={cases}");
    let result = sweep(seed, cases, only_case);
    if !result.failures.is_empty() {
        let mut msg = format!(
            "CORRUPTION_SEED={seed}: {} cases did not terminate or used too much memory:\n",
            result.failures.len()
        );
        for f in &result.failures {
            msg.push_str(&format!(
                "  CORRUPTION_CASE={} {:?} in `{}` after: {}\n",
                f.case, f.kind, f.op, f.mutations
            ));
        }
        panic!("{msg}");
    }
}

/// Cases that panicked before a fix. Each fix of a panic on a corrupt file
/// adds the `(CORRUPTION_SEED, CORRUPTION_CASE)` that found it.
const CASES_THAT_MUST_NOT_PANIC: &[(u64, u64)] = &[
    (1, 5),
    (1, 10),
    (1, 47),
    (1, 72),
    (1, 77),
    (1, 79),
    (1, 90),
    (1, 93),
    (1, 108),
    (1, 109),
    (1, 117),
    (1, 118),
    (1, 148),
    (2, 2),
    (2, 17),
    (2, 24),
    (2, 31),
    (2, 41),
    (2, 50),
    (2, 57),
    (2, 63),
    (2, 78),
    (2, 80),
    (2, 88),
    (2, 93),
    (2, 97),
    (2, 107),
    (2, 125),
    (2, 135),
    (2, 136),
    (2, 144),
    (2, 148),
    (3, 0),
    (3, 3),
    (3, 4),
    (3, 13),
    (3, 15),
    (3, 16),
    (3, 17),
    (3, 46),
    (3, 48),
    (3, 51),
    (3, 69),
    (3, 78),
    (3, 81),
    (3, 89),
    (3, 96),
    (3, 108),
    (3, 111),
    (3, 132),
    (4, 1),
    (4, 14),
    (4, 28),
    (4, 73),
    (4, 92),
    (4, 109),
    (4, 119),
    (4, 134),
    (4, 137),
    (4, 138),
    (4, 140),
    (4, 142),
    (4, 143),
    (5, 40),
    (5, 82),
    (5, 133),
    (6, 1),
    (6, 4),
    (6, 5),
    (6, 18),
    (6, 23),
    (6, 39),
    (6, 41),
    (6, 56),
    (6, 63),
    (6, 80),
    (6, 100),
    (6, 111),
    (6, 130),
    (7, 7),
    (7, 23),
    (7, 54),
    (7, 70),
    (7, 77),
    (7, 97),
    (7, 103),
    (7, 115),
    (7, 144),
    (8, 1),
    (8, 16),
    (8, 18),
    (8, 21),
    (8, 32),
    (8, 38),
    (8, 43),
    (8, 45),
    (8, 49),
    (8, 51),
    (8, 56),
    (8, 68),
    (8, 81),
    (8, 91),
    (8, 126),
];

#[test]
fn fixed_corruption_cases_do_not_panic() {
    let mut panicked = Vec::new();
    for &(seed, case) in CASES_THAT_MUST_NOT_PANIC {
        let result = sweep(seed, case + 1, Some(case));
        assert!(
            result.failures.is_empty(),
            "CORRUPTION_SEED={seed} CORRUPTION_CASE={case}"
        );
        for cause in result.panic_causes.keys() {
            panicked.push(format!(
                "CORRUPTION_SEED={seed} CORRUPTION_CASE={case}: {cause}"
            ));
        }
    }
    assert!(panicked.is_empty(), "panics:\n{}", panicked.join("\n"));
}

/// The result of [sweep].
struct SweepResult {
    failures: Vec<Failure>,
    /// For each panic cause: the number of panics and the first case that had it.
    panic_causes: BTreeMap<String, (usize, String)>,
}

/// The panic hook is global to the process, so only one sweep runs at a time.
static SWEEP_LOCK: Mutex<()> = Mutex::new(());

/// Runs cases `0..cases` of `seed`, or only `only_case`. Panics when a
/// statement does not finish in time.
fn sweep(seed: u64, cases: u64, only_case: Option<u64>) -> SweepResult {
    let _serial = SWEEP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::TempDir::new().unwrap();
    let base_path = tmp.path().join("base.db");
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    dbfile::build_base_db(&base_path, &mut rng);
    let base = std::fs::read(&base_path).unwrap();
    let layout = DbLayout::parse(&base);
    let control_path = tmp.path().join("control.db");
    std::fs::write(&control_path, &base).unwrap();
    check_workload_on_valid_file(&control_path);
    eprintln!(
        "base database: {} pages, {} interior, {} leaf, {} overflow, {} freelist",
        layout.page_count,
        layout.interior.len(),
        layout.leaves.len(),
        layout.overflow_pages().count(),
        layout.freelist.len()
    );

    // Statements are allowed to panic. In place of the default panic message,
    // count the panics by location and message, so that the summary shows
    // each different panic once.
    let default_hook = std::panic::take_hook();
    // For each cause: the number of panics and the first case that had it.
    let panic_causes: Arc<Mutex<BTreeMap<String, (usize, String)>>> = Arc::default();
    let hook_causes = panic_causes.clone();
    std::panic::set_hook(Box::new(move |info| {
        let message = info
            .payload()
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| info.payload().downcast_ref::<&str>().copied())
            .unwrap_or("<no message>");
        let first_line = message.lines().next().unwrap_or("");
        let short: String = first_line.chars().take(160).collect();
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_default();
        // The callers in core show which code reached a shared helper.
        let repo_root = format!(
            "{}/",
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap()
                .display()
        );
        let backtrace = std::backtrace::Backtrace::force_capture().to_string();
        let callers: Vec<&str> = backtrace
            .lines()
            .filter_map(|line| line.trim().strip_prefix("at "))
            .filter_map(|at| at.strip_prefix(repo_root.as_str()))
            .filter(|path| path.starts_with("core/") && !path.starts_with(&format!("{location}:")))
            .take(3)
            .collect();
        let case = std::thread::current()
            .name()
            .and_then(|n| n.strip_prefix("corruption-case-"))
            .unwrap_or("?")
            .to_string();
        let key = format!("{location}: {short}\n         via {}", callers.join(" <- "));
        hook_causes
            .lock()
            .unwrap()
            .entry(key)
            .or_insert((0, case))
            .0 += 1;
    }));

    let mut failures = Vec::new();
    let mut panics = Vec::new();
    for case in 0..cases {
        if only_case.is_some_and(|c| c != case) {
            continue;
        }
        let mut case_rng =
            ChaCha8Rng::seed_from_u64(seed ^ case.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let n = case_rng.random_range(1..=3);
        let mutations: Vec<Mutation> = (0..n)
            .map(|_| Mutation::generate(&layout, &mut case_rng))
            .collect();
        let mut bytes = base.clone();
        for m in &mutations {
            m.apply(&layout, &mut bytes);
        }
        let desc = mutations
            .iter()
            .map(|m| format!("{m:?}"))
            .collect::<Vec<_>>()
            .join("; ");
        let path = tmp.path().join(format!("case-{case}.db"));
        std::fs::write(&path, &bytes).unwrap();

        let (tx, rx) = mpsc::channel();
        let thread_desc = desc.clone();
        let thread_path = path.clone();
        std::thread::Builder::new()
            .name(format!("corruption-case-{case}"))
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    run_case(&thread_path, case, &thread_desc, &tx)
                }));
                let panicked = match result {
                    Ok(_) => None,
                    Err(_) => Some("panic"),
                };
                let _ = tx.send(Event::Done { panicked });
            })
            .unwrap();

        let mut current_op = "<open>";
        let mut last_event = Instant::now();
        loop {
            match rx.recv_timeout(OP_TIMEOUT.saturating_sub(last_event.elapsed())) {
                Ok(Event::Start(op)) => {
                    current_op = op;
                    last_event = Instant::now();
                }
                Ok(Event::Panicked(op)) => panics.push((case, op)),
                Ok(Event::Failed(f)) => failures.push(f),
                Ok(Event::Done { panicked }) => {
                    if panicked.is_some() {
                        panics.push((case, current_op));
                    }
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // The worker thread does not stop. Fail now so that it
                    // does not use CPU for the next cases.
                    std::panic::set_hook(default_hook);
                    panic!(
                        "CORRUPTION_SEED={seed} CORRUPTION_CASE={case}: `{current_op}` did not \
                         finish in {OP_TIMEOUT:?} after these changes to the file: {desc}"
                    );
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let _ = std::fs::remove_file(&path);
    }
    std::panic::set_hook(default_hook);

    eprintln!(
        "{} cases, {} with a panic (allowed), {} failures",
        if only_case.is_some() { 1 } else { cases },
        panics.len(),
        failures.len()
    );
    for (case, op) in &panics {
        eprintln!("  panic: case {case} in `{op}`");
    }
    for (cause, (count, first_case)) in panic_causes.lock().unwrap().iter() {
        eprintln!("  {count:>4} x (first CORRUPTION_CASE={first_case}) {cause}");
    }
    let panic_causes = std::mem::take(&mut *panic_causes.lock().unwrap());
    SweepResult {
        failures,
        panic_causes,
    }
}

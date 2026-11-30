//! A page read that fails with `Busy` in the middle of a B-tree scan. After
//! `Busy`, an application retries the same `step()`. The scan must then return
//! every row exactly once, as a scan with no `Busy` does.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use turso_core::{
    io::{FileId, FileSyncType},
    Buffer, Clock, Completion, ConnectOpts, Database, File, LimboError, MemoryIO, MonotonicInstant,
    OpenFlags, OpenOptions, SessionRole, StepResult, WallClockInstant, IO,
};
use turso_sqlite::SqliteDialect;

const ROWS: i64 = 200;

#[derive(Default)]
struct BusyRead {
    /// The Nth `pread` from now returns `Err(Busy)`. 0 means no fault.
    countdown: AtomicU64,
    fired: AtomicBool,
}

struct BusyReadIo {
    inner: Arc<dyn IO>,
    fault: Arc<BusyRead>,
}

impl Clock for BusyReadIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for BusyReadIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        Ok(Arc::new(BusyReadFile {
            inner: self.inner.open_file(path, flags, direct)?,
            fault: self.fault.clone(),
        }))
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
    fn cancel(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.cancel(completions)
    }
    fn drain_completions(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }
    fn is_memory(&self) -> bool {
        self.inner.is_memory()
    }
    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }
    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }
}

struct BusyReadFile {
    inner: Arc<dyn File>,
    fault: Arc<BusyRead>,
}

impl File for BusyReadFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        let hit = self
            .fault
            .countdown
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok_and(|previous| previous == 1);
        if hit {
            self.fault.fired.store(true, Ordering::SeqCst);
            return Err(LimboError::Busy);
        }
        self.inner.pread(pos, c)
    }
    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        self.inner.pwrite(pos, buffer, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        self.inner.sync(c, sync_type)
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.truncate(len, c)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
}

/// Runs `sql` on a cold page cache. The `busy_at`-th page read of the scan
/// fails with `Busy`, and the scan retries the step. Returns the ids, or
/// `None` if the scan has fewer than `busy_at` page reads.
fn scan_with_busy_read(sql: &str, busy_at: u64) -> Option<Vec<i64>> {
    let fault = Arc::new(BusyRead::default());
    let io: Arc<dyn IO> = Arc::new(BusyReadIo {
        inner: Arc::new(MemoryIO::new()),
        fault: fault.clone(),
    });
    let db = Database::open(
        io,
        "busy-read.db",
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX tk ON t(k)").unwrap();
    for i in 1..=ROWS {
        // 100-byte keys put about 35 rows on a page, so the scans cross
        // several leaf pages and descend from interior pages.
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{i:0>100}')"))
            .unwrap();
    }
    // Move the pages to the database file. A new connection has a cold page
    // cache, so its scan reads each page with `pread`.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut stmt = reader.prepare(sql).unwrap();

    fault.countdown.store(busy_at, Ordering::SeqCst);
    let mut ids = Vec::new();
    for _ in 0..10_000 {
        match stmt.step() {
            Ok(StepResult::Row) => ids.push(stmt.row().unwrap().get_value(0).as_int().unwrap()),
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
            Ok(StepResult::Done) => return fault.fired.load(Ordering::SeqCst).then_some(ids),
            other => panic!("{sql}: unexpected {other:?}"),
        }
    }
    panic!("{sql}: the scan did not finish");
}

#[test]
fn test_scan_returns_all_rows_after_a_retried_busy_page_read() {
    let scans = [
        ("SELECT id FROM t ORDER BY id", false),
        ("SELECT id FROM t ORDER BY id DESC", true),
        (
            "SELECT id FROM t INDEXED BY tk WHERE k >= '' ORDER BY k",
            false,
        ),
        (
            "SELECT id FROM t INDEXED BY tk WHERE k >= '' ORDER BY k DESC",
            true,
        ),
    ];
    for (sql, descending) in scans {
        let mut want: Vec<i64> = (1..=ROWS).collect();
        if descending {
            want.reverse();
        }
        let mut faults = 0;
        for busy_at in 1..=8 {
            let Some(ids) = scan_with_busy_read(sql, busy_at) else {
                continue;
            };
            faults += 1;
            assert_eq!(ids, want, "{sql}: page read {busy_at} failed with Busy");
        }
        assert!(faults > 0, "{sql}: no page read failed with Busy");
    }
}

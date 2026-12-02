// Small hand model of the tursodb WAL crash protocol. One writer, one checkpointer, no
// readers (a checkpoint picks any max frame in nbackfills..max_frame, which covers the
// read-mark limits). The I/O order follows core/storage/{pager.rs,wal.rs}.
// WAL slot 0 holds the header generation (salt). Frame f uses slots 2f and 2f+1, and both
// hold the frame id (wid). A frame is whole when both slots hold the same wid.
// DB slot p holds the txn that wrote page p last. Txn numbers grow, so "value >= t" means
// "the data of txn t or newer".
module small {
  pure val MAXF = 3
  pure val WS = 0.to(2 * MAXF + 1)
  pure val PAGES = Set(1, 2)
  pure val MAXW = 5
  pure val WIDS0 = 0.to(MAXW)
  pure val MAXT = 3
  pure val TXNS0 = 0.to(MAXT)
  pure val MAXG = 4
  pure val NOCUT = 99

  // ---- file system ----
  var wc: int -> int        // WAL page cache
  var wd: int -> int        // WAL durable
  var wdirty: Set[int]
  var wtcut: int            // pending truncation of the WAL (NOCUT: none); it is atomic
  var dc: int -> int        // DB page cache
  var dd: int -> int        // DB durable
  var ddirty: Set[int]
  // ---- shared WAL state ----
  var mx: int               // max_frame
  var nb: int               // nbackfills
  var winit: bool           // initialized: the header of hgen is on disk
  var hgen: int             // in-memory header generation
  var lockw: str            // "none", "w" (writer) or "c" (Restart/Truncate checkpoint)
  // ---- writer ----
  var wph: str              // idle, hdr, hdr_sync, append, sync
  var wtxn: int
  // ---- checkpointer ----
  var cph: str              // idle, syncwal, backfill, determine, syncdb, publish, restart, trunc, truncsync, final
  var cmode: str            // P, R, T
  var cmin: int
  var cmax: int
  // ---- ghost ----
  var nw: int
  var fpage: int -> int
  var ftxn: int -> int
  var fcommit: int -> bool
  var fgen: int -> int
  var fprev: int -> int
  var ntxn: int
  var ngen: int
  var tpages: int -> Set[int]
  var acked: Set[int]
  var lost: bool

  // ---- fs helpers ----
  pure def min2(a: int, b: int): int = if (a < b) a else b
  def in_cut(k: int): bool = k >= wtcut and wdirty.contains(k) and wc.get(k) == 0
  // A crash or a failed fsync keeps all the cut slots or none of them.
  def closed(ks: Set[int]): bool = WS.forall(a => WS.forall(b =>
    not(in_cut(a) and in_cut(b)) or ks.contains(a) == ks.contains(b)))
  def wback(ks: Set[int]): int -> int = WS.mapBy(k => if (ks.contains(k)) wc.get(k) else wd.get(k))
  def dback(ks: Set[int]): int -> int = PAGES.mapBy(k => if (ks.contains(k)) dc.get(k) else dd.get(k))
  // Removes every WAL slot >= n from the cache.
  action wal_truncate(n: int, hdr: int): bool = all {
    wc' = WS.mapBy(k => if (k == 0 and hdr > 0) hdr else if (k >= n) 0 else wc.get(k)),
    wdirty' = wdirty.union(WS.filter(k => k >= n and wc.get(k) != 0)).union(if (hdr > 0) Set(0) else Set()),
    wtcut' = min2(wtcut, n),
  }
  action wal_sync_ok: bool = all { wc' = wc, wd' = wback(wdirty), wdirty' = Set(), wtcut' = NOCUT }
  action wal_sync_err: bool = {
    nondet ks = wdirty.powerset().oneOf()
    all { closed(ks), wc' = wc, wd' = wback(ks), wdirty' = Set(), wtcut' = NOCUT }
  }
  action db_sync_ok: bool = all { dc' = dc, dd' = dback(ddirty), ddirty' = Set() }
  action db_sync_err: bool = {
    nondet ks = ddirty.powerset().oneOf()
    all { dc' = dc, dd' = dback(ks), ddirty' = Set() }
  }

  // ---- recovery ----
  def valid(W: int -> int, h: int, f: int): bool = {
    val w = W.get(2 * f)
    all { w != 0, W.get(2 * f + 1) == w, fgen.get(w) == h,
          fprev.get(w) == (if (f == 1) 0 else W.get(2 * f - 2)) }
  }
  def commit_at(W: int -> int, h: int, f: int): bool =
    1.to(MAXF).forall(g => g > f or valid(W, h, g)) and fcommit.get(W.get(2 * f))
  // Recovered max_frame: the last commit frame of the valid prefix.
  def rec_max(W: int -> int): int =
    1.to(MAXF).fold(0, (a, f) => if (W.get(0) != 0 and commit_at(W, W.get(0), f) and f > a) f else a)
  // Value of page p seen through frames 1..c over DB value dv.
  def page_val(W: int -> int, c: int, p: int, dv: int): int = {
    val lf = 1.to(MAXF).fold(0, (a, f) => if (f <= c and fpage.get(W.get(2 * f)) == p and f > a) f else a)
    if (lf > 0) ftxn.get(W.get(2 * lf)) else dv
  }
  def loses(W: int -> int, D: int -> int): bool = {
    val c = rec_max(W)
    acked.exists(t => tpages.get(t).exists(p => page_val(W, c, p, D.get(p)) < t))
  }

  // ---- unchanged groups ----
  action keep_fs_w = all { wc' = wc, wd' = wd, wdirty' = wdirty, wtcut' = wtcut }
  action keep_fs_d = all { dc' = dc, dd' = dd, ddirty' = ddirty }
  action keep_shared = all { mx' = mx, nb' = nb, winit' = winit, hgen' = hgen }
  action keep_writer = all { wph' = wph, wtxn' = wtxn }
  action keep_ckpt = all { cph' = cph, cmode' = cmode, cmin' = cmin, cmax' = cmax }
  action keep_ghost = all { nw' = nw, fpage' = fpage, ftxn' = ftxn, fcommit' = fcommit, fgen' = fgen,
                            fprev' = fprev, ntxn' = ntxn, ngen' = ngen, tpages' = tpages, acked' = acked, lost' = lost }
  action keep_frames = all { nw' = nw, fpage' = fpage, ftxn' = ftxn, fcommit' = fcommit, fgen' = fgen, fprev' = fprev }

  action init = all {
    wc' = WS.mapBy(_ => 0), wd' = WS.mapBy(_ => 0), wdirty' = Set(), wtcut' = NOCUT,
    dc' = PAGES.mapBy(_ => 0), dd' = PAGES.mapBy(_ => 0), ddirty' = Set(),
    mx' = 0, nb' = 0, winit' = false, hgen' = 1, lockw' = "none",
    wph' = "idle", wtxn' = 0,
    cph' = "idle", cmode' = "P", cmin' = 0, cmax' = 0,
    nw' = 0, fpage' = WIDS0.mapBy(_ => 0), ftxn' = WIDS0.mapBy(_ => 0), fcommit' = WIDS0.mapBy(_ => false),
    fgen' = WIDS0.mapBy(_ => 0), fprev' = WIDS0.mapBy(_ => -1),
    ntxn' = 0, ngen' = 1, tpages' = TXNS0.mapBy(_ => Set()), acked' = Set(), lost' = false,
  }

  // ---- Rust code that this model does not describe ----
  // check_bindings.py does not go into these functions and types. The model
  // assumes that they are correct.
  // Multi-process WAL coordination (the model has one process):
  // @opaque ShmWalCoordination MappedSharedWalCoordination ProcessLocalOwnershipState
  // @opaque SharedOwnerRecord AtomicSlotBitmap unix_shared_wal_map unix_shared_wal_lock_byte
  // Other File and IO implementations (the model uses UnixFile on Linux), and clocks:
  // @opaque MemoryFile DiskTempFile VfsFileImpl VfsMod MemoryIO MemStore Clock
  // @opaque UnixIO StatementClock DefaultClock
  // Page cache, page buffers and memory pools:
  // @opaque PageCache PageCacheEntry PageCacheKey Page PageInner PinGuard PageStack
  // @opaque BufferPool PoolInner Arena SpinLock SpinLockGuard BlobCellCache Node NodeRef
  // @opaque OverflowFallbackCoverage Pager::maybe_allocate_page1
  // Encryption and checksums of page contents:
  // @opaque IOContext EncryptionPageCodec ChecksumContext PageCodecContext CipherMode
  // @opaque page_codec_encryption_context
  // DB page reads and the btree (the model writes DB pages only in a backfill):
  // @opaque begin_read_page finish_read_page btree_init_page Subjournal

  // ---- writer ----
  // begin_write_tx + try_restart_log_before_write.
  // @code core/storage/pager.rs Pager::begin_write_tx
  // @code core/storage/wal.rs WalFile::begin_write_tx
  // @code core/storage/wal.rs WalFile::try_restart_log_before_write
  // @code core/storage/wal.rs InProcessWalCoordination::try_restart_log_for_write
  action w_begin = {
    nondet P = Set(Set(1), Set(2), Set(1, 2)).oneOf()
    val rs = nb > 0 and mx == nb and ngen < MAXG
    all {
      wph == "idle", lockw == "none", ntxn < MAXT,
      lockw' = "w", wph' = "hdr", wtxn' = ntxn + 1,
      mx' = if (rs) 0 else mx, nb' = if (rs) 0 else nb, winit' = if (rs) false else winit,
      hgen' = if (rs) ngen + 1 else hgen,
      ntxn' = ntxn + 1, ngen' = if (rs) ngen + 1 else ngen, tpages' = tpages.set(ntxn + 1, P),
      acked' = acked, lost' = lost, keep_frames, keep_fs_w, keep_fs_d, keep_ckpt,
    }
  }
  // prepare_wal_start: write the header and truncate the WAL to the header.
  // @code core/storage/wal.rs WalFile::ensure_header_if_needed
  // @code core/storage/wal.rs WalFile::write_wal_header
  // @code core/storage/wal.rs InProcessWalCoordination::prepare_wal_header
  action w_hdr = all {
    wph == "hdr",
    if (winit) all { wph' = "append", wc' = wc, wdirty' = wdirty, wtcut' = wtcut }
    else all { wph' = "hdr_sync", wal_truncate(1, hgen) },
    wd' = wd,
    wtxn' = wtxn, lockw' = lockw, keep_shared, keep_fs_d, keep_ckpt, keep_ghost,
  }
  // @code core/storage/wal.rs WalFile::prepare_wal_finish
  action w_hdr_sync = all {
    wph == "hdr_sync",
    any {
      all { wal_sync_ok, wph' = "append", winit' = true, lockw' = lockw },
      all { wal_sync_err, wph' = "idle", winit' = winit, lockw' = "none" },
    },
    wtxn' = wtxn, mx' = mx, nb' = nb, hgen' = hgen, keep_fs_d, keep_ckpt, keep_ghost,
  }
  // prepare_frames + append: one frame per page, the last frame is the commit frame.
  // @code core/storage/wal.rs WalFile::append_frames_vectored
  // @code core/storage/wal.rs WalFile::prepare_frames
  // @code core/storage/wal.rs WalFile::commit_prepared_frames
  action w_append = {
    val P = tpages.get(wtxn)
    val n = P.size()
    val s = mx + 1
    val w1 = nw + 1
    val w2 = nw + 2
    val pg1 = if (n == 2 or P.contains(1)) 1 else 2
    val prev1 = if (s == 1) 0 else wc.get(2 * s - 2)
    all {
      wph == "append", s + n - 1 <= MAXF, nw + n <= MAXW,
      wph' = "sync", nw' = nw + n,
      fpage' = if (n == 2) fpage.set(w1, 1).set(w2, 2) else fpage.set(w1, pg1),
      ftxn' = if (n == 2) ftxn.set(w1, wtxn).set(w2, wtxn) else ftxn.set(w1, wtxn),
      fcommit' = if (n == 2) fcommit.set(w1, false).set(w2, true) else fcommit.set(w1, true),
      fgen' = if (n == 2) fgen.set(w1, hgen).set(w2, hgen) else fgen.set(w1, hgen),
      fprev' = if (n == 2) fprev.set(w1, prev1).set(w2, w1) else fprev.set(w1, prev1),
      wc' = if (n == 2) wc.set(2 * s, w1).set(2 * s + 1, w1).set(2 * s + 2, w2).set(2 * s + 3, w2)
            else wc.set(2 * s, w1).set(2 * s + 1, w1),
      wdirty' = wdirty.union(if (n == 2) Set(2 * s, 2 * s + 1, 2 * s + 2, 2 * s + 3) else Set(2 * s, 2 * s + 1)),
      wd' = wd, wtcut' = wtcut,
      wtxn' = wtxn, lockw' = lockw, keep_shared, keep_fs_d, keep_ckpt,
      ntxn' = ntxn, ngen' = ngen, tpages' = tpages, acked' = acked, lost' = lost,
    }
  }
  // wait_sync + wal_commit_done: publish max_frame and ack, or roll back.
  // @code core/storage/pager.rs Pager::commit_phase_wait_sync
  // @code core/storage/pager.rs Pager::sync_commit_wal
  // @code core/storage/wal.rs WalFile::sync
  // @code core/storage/wal.rs WalFile::finish_append_frames_commit
  action w_sync = all {
    wph == "sync",
    any {
      all { wal_sync_ok, mx' = mx + tpages.get(wtxn).size(), acked' = acked.union(Set(wtxn)) },
      all { wal_sync_err, mx' = mx, acked' = acked },
    },
    wph' = "idle", lockw' = "none", wtxn' = wtxn,
    nb' = nb, winit' = winit, hgen' = hgen, keep_fs_d, keep_ckpt,
    keep_frames, ntxn' = ntxn, ngen' = ngen, tpages' = tpages, lost' = lost,
  }
  // A failed pwrite: commit_failed and rollback.
  // @code core/storage/wal.rs WalFile::rollback
  // @code core/storage/pager.rs Pager::rollback_tx
  action w_abort = all {
    Set("hdr", "append").contains(wph),
    wph' = "idle", lockw' = "none", wtxn' = wtxn,
    keep_shared, keep_fs_w, keep_fs_d, keep_ckpt, keep_ghost,
  }

  // ---- checkpointer ----
  // @code core/storage/pager.rs Pager::checkpoint_phase_start
  // @code core/storage/wal.rs WalFile::checkpoint_start
  // @code core/storage/wal.rs InProcessWalCoordination::acquire_checkpoint_guard
  action c_start = {
    nondet m = Set("P", "R", "T").oneOf()
    nondet cm = nb.to(mx).oneOf()
    all {
      cph == "idle",
      m != "P" or mx > nb,
      m == "P" or lockw == "none",
      lockw' = if (m == "P") lockw else "c",
      cph' = "syncwal", cmode' = m, cmin' = nb + 1, cmax' = cm,
      keep_shared, keep_writer, keep_fs_w, keep_fs_d, keep_ghost,
    }
  }
  // @code core/storage/wal.rs WalFile::checkpoint_sync_wal
  action c_syncwal = all {
    cph == "syncwal",
    if (cmax >= cmin) any {
      all { wal_sync_ok, cph' = "backfill", lockw' = lockw },
      all { wal_sync_err, cph' = "idle", lockw' = if (lockw == "c") "none" else lockw },
    } else all { keep_fs_w, cph' = "backfill", lockw' = lockw },
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_d, keep_ghost,
  }
  // Copies frames cmin..cmax from the WAL cache to the DB cache.
  // @code core/storage/wal.rs WalFile::checkpoint_backfill_batch
  // @code core/storage/wal.rs WalFile::frames_to_checkpoint
  action c_backfill = {
    val lf = PAGES.mapBy(p => 1.to(MAXF).fold(0, (a, f) =>
      if (f >= cmin and f <= cmax and fpage.get(wc.get(2 * f)) == p and f > a) f else a))
    all {
      cph == "backfill",
      dc' = PAGES.mapBy(p => if (lf.get(p) > 0) ftxn.get(wc.get(2 * lf.get(p))) else dc.get(p)),
      ddirty' = ddirty.union(PAGES.filter(p => lf.get(p) > 0)),
      dd' = dd,
      cph' = "determine", cmode' = cmode, cmin' = cmin, cmax' = cmax, lockw' = lockw,
      keep_shared, keep_writer, keep_fs_w, keep_ghost,
    }
  }
  // @code core/storage/wal.rs WalFile::checkpoint_determine_result
  // @code core/storage/wal.rs InProcessWalCoordination::determine_max_safe_checkpoint_frame
  action c_determine = {
   val busy = cmode != "P" and cmax < mx
   all {
    cph == "determine",
    cph' = if (busy) "idle"
           else if (cmax >= cmin) "syncdb"
           else if (cmode == "P") "final" else "restart",
    lockw' = if (busy and lockw == "c") "none" else lockw,
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_w, keep_fs_d, keep_ghost,
   }
  }
  // @code core/storage/pager.rs Pager::checkpoint_phase_sync_db_file
  action c_syncdb = all {
    cph == "syncdb",
    any {
      all { db_sync_ok, cph' = "publish", lockw' = lockw },
      all { db_sync_err, cph' = "idle", lockw' = if (lockw == "c") "none" else lockw },
    },
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_w, keep_ghost,
  }
  // publish_backfill asserts nbackfills <= cmax <= max_frame; a failed assert is a crash.
  // @code core/storage/pager.rs Pager::checkpoint_phase_publish_backfill
  // @code core/storage/wal.rs WalFile::publish_backfill
  // @code core/storage/wal.rs InProcessWalCoordination::publish_backfill
  action c_publish = all {
    cph == "publish", nb <= cmax, cmax <= mx,
    nb' = cmax, cph' = if (cmode == "P") "final" else "restart",
    mx' = mx, winit' = winit, hgen' = hgen, lockw' = lockw,
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_writer, keep_fs_w, keep_fs_d, keep_ghost,
  }
  // restart_log_after_checkpoint: asserts that the checkpoint holds the writer lock.
  // @code core/storage/pager.rs Pager::checkpoint_phase_restart_log
  // @code core/storage/wal.rs WalFile::restart_log_after_checkpoint
  // @code core/storage/wal.rs InProcessWalCoordination::begin_restart
  action c_restart = all {
    cph == "restart", lockw == "c", ngen < MAXG,
    hgen' = ngen + 1, ngen' = ngen + 1, mx' = 0, nb' = 0, winit' = false,
    cph' = if (cmode == "T") "trunc" else "final", lockw' = lockw,
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_writer, keep_fs_w, keep_fs_d, keep_frames,
    ntxn' = ntxn, tpages' = tpages, acked' = acked, lost' = lost,
  }
  // @code core/storage/pager.rs Pager::checkpoint_phase_truncate_wal_file
  // @code core/storage/wal.rs WalFile::truncate_log
  // @code core/storage/wal.rs WalFile::truncate_wal_file
  action c_trunc = all {
    cph == "trunc", wal_truncate(0, 0), wd' = wd,
    cph' = "truncsync", lockw' = lockw, cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_d, keep_ghost,
  }
  // @code core/storage/wal.rs WalFile::sync_truncated_wal_file
  action c_truncsync = all {
    cph == "truncsync",
    any { wal_sync_ok, wal_sync_err },
    cph' = "final", lockw' = lockw, cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_d, keep_ghost,
  }
  // @code core/storage/pager.rs Pager::checkpoint_phase_finalize
  // @code core/storage/wal.rs WalFile::checkpoint_finalize
  action c_final = all {
    cph == "final",
    cph' = "idle", lockw' = if (lockw == "c") "none" else lockw,
    cmode' = cmode, cmin' = cmin, cmax' = cmax,
    keep_shared, keep_writer, keep_fs_w, keep_fs_d, keep_ghost,
  }

  // ---- crash and recovery ----
  // @code core/storage/sqlite3_ondisk.rs build_shared_wal
  action crash = {
    nondet kw = wdirty.powerset().oneOf()
    nondet kd = ddirty.powerset().oneOf()
    val W = wback(kw)
    val D = dback(kd)
    val h = W.get(0)
    all {
      closed(kw), h != 0 or ngen < MAXG,
      wc' = W, wd' = W, wdirty' = Set(), wtcut' = NOCUT,
      dc' = D, dd' = D, ddirty' = Set(),
      mx' = rec_max(W), nb' = 0, winit' = h != 0,
      hgen' = if (h != 0) h else ngen + 1, ngen' = if (h != 0) ngen else ngen + 1,
      lockw' = "none", wph' = "idle", wtxn' = wtxn,
      cph' = "idle", cmode' = cmode, cmin' = cmin, cmax' = cmax,
      lost' = (lost or loses(W, D)),
      keep_frames, ntxn' = ntxn, tpages' = tpages, acked' = acked,
    }
  }

  action step = any {
    w_begin, w_hdr, w_hdr_sync, w_append, w_sync, w_abort,
    c_start, c_syncwal, c_backfill, c_determine, c_syncdb, c_publish, c_restart, c_trunc, c_truncsync, c_final,
    crash,
  }

  val AckedSurvivesCrash = not(lost)

  // Witnesses: each must be violated by some run.
  val NoAck = acked.size() < 2
  val NoRestartAck = not(ngen >= 3 and acked.size() >= 2 and nb == 0 and mx > 0)
  val NoTruncAck = not(cph == "truncsync" and acked.size() >= 1)
  val NoCrashAfterAck = not(acked.size() >= 2 and wph == "idle" and cph == "idle" and mx > 0 and nb == 0 and ngen >= 2 and wd.get(0) == 0)
  val NoRestart = cph != "restart"
  val NoTrunc = cph != "trunc"
  val NoDetT = not(cmode == "T" and cph == "determine")
  val NoSyncdbT = not(cmode == "T" and cph == "syncdb")
}

import TursoProtocols.Funs

/-! # One-process system model of the WAL commit and checkpoint cores

N connections run `CommitCore.step_once` (the Aeneas translation of
`protocols/src/wal_commit.rs`) and the two checkpoint cores `WalCkptCore` and
`PagerCkptCore` (the translation of `protocols/src/wal_checkpoint.rs`) over one
shared WAL state. The leaves (the WAL file, the database file, the kernel fsync
behavior, the shared-memory locks) are small hand models. `succs` lists every next state; the bounded search
(`TursoProtocols/System/Search.lean`) and the proofs use the same `succs`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

namespace TursoProtocols.System

instance {ty} : Hashable (UScalar ty) := ⟨fun x => hash x.bv.toNat⟩
instance {ty} : Repr (UScalar ty) := ⟨fun x _ => repr x.bv.toNat⟩

deriving instance BEq, Hashable, Repr for IoError
deriving instance BEq, Hashable, Repr for FrameRange
deriving instance BEq, Hashable, Repr for Mode
deriving instance BEq, Hashable, Repr for CommitCfg
deriving instance BEq, Hashable, Repr for Effect
deriving instance BEq, Hashable, Repr for EffectResult
deriving instance BEq, Hashable, Repr for CommitError
deriving instance BEq, Hashable, Repr for Outcome
deriving instance BEq, Hashable, Repr for Step
deriving instance BEq, Hashable, Repr for Phase
deriving instance BEq, Hashable, Repr for CommitCore
deriving instance BEq, Hashable, Repr for wal_checkpoint.CkptMode
deriving instance BEq, Hashable, Repr for wal_checkpoint.CkptError
deriving instance BEq, Hashable, Repr for wal_checkpoint.CkptResult
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptCfg
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptPhase
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptEffect
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptEffectResult
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptStep
deriving instance BEq, Hashable, Repr for wal_checkpoint.WalCkptCore
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptCfg
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptPhase
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptEffect
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptEffectResult
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptStep
deriving instance BEq, Hashable, Repr for wal_checkpoint.PagerCkptCore

def u32 (n : Nat) : Std.U32 := ⟨BitVec.ofNat _ n⟩
def u64 (n : Nat) : Std.U64 := ⟨BitVec.ofNat _ n⟩

/-- The durability of a WAL frame. `lost`: a failed writeback dropped it; the
page cache still holds its bytes, but a crash loses them. -/
inductive FSt | durable | volatile | lost
  deriving BEq, Hashable, Repr

/-- A WAL frame. `seq` is a unique write number and `prev` is the `seq` of the
frame before it at write time: recovery uses them as the checksum chain. -/
structure Frame where
  page : Nat
  val : Nat
  commit : Bool
  seq : Nat
  prev : Nat
  st : FSt
  deriving BEq, Hashable, Repr

/-- A write transaction. `spill` pages go out first as an append run (a cache
spill); `pages` go out with the commit. Each page gets the value `id`. -/
structure Tx where
  id : Nat
  spill : List Nat
  pages : List Nat
  deriving BEq, Hashable, Repr

def Tx.writes (t : Tx) : List Nat := t.spill ++ t.pages

/-- An in-flight WAL fsync. `upto`: the WAL length when it was submitted.
`res`: none until the kernel checks the writeback error state. -/
structure Op where
  owner : Nat
  upto : Nat
  res : Option Bool
  deriving BEq, Hashable, Repr

inductive Job
  | idle
  /-- The connection runs a core for `tx`; `spill` when the core is the append run.
  `waiting`: its `SyncWal` is in flight. -/
  | core (tx : Tx) (spill : Bool) (c : CommitCore) (waiting : Bool)
  /-- The WAL part of a checkpoint (`WalFile::checkpoint_inner`). `waiting`: its
  `SyncWal` is in flight. `ret`: the commit core that emitted `Effect::Checkpoint`. -/
  | wck (c : WalCkptCore) (waiting : Bool) (ret : Option (Tx × CommitCore))
  /-- The pager tail of a checkpoint (`Pager::checkpoint`, `CheckpointPhase::Step`). -/
  | pck (c : PagerCkptCore) (ret : Option (Tx × CommitCore))
  deriving BEq, Hashable, Repr

structure Conn where
  script : List Tx
  job : Job
  /-- The WAL position of this connection (WalFile.max_frame). -/
  localMax : Std.U64
  /-- Frames of this connection that no successful fsync covered (WalFile.dirty). -/
  dirty : Bool
  deriving BEq, Hashable, Repr

structure Sys where
  conns : List Conn
  wal : List Frame
  seq : Nat
  ops : List Op
  /-- A writeback error that no fsync reported yet (Linux errseq on the shared fd). -/
  errPending : Bool
  /-- The number of I/O errors that the environment can still inject. -/
  errs : Nat
  /-- The database file: durable value and page-cache value of each page. -/
  dbDur : List Nat
  dbVol : List (Option Nat)
  /-- Shared committed max frame (WalSharedRuntime snapshot). -/
  maxFrame : Std.U64
  nbackfill : Nat
  syncFailed : Bool
  writer : Option Nat
  /-- The checkpoint lock (a part of the checkpoint guard). -/
  ckptLock : Bool
  /-- The checkpoint guard holds the WAL write lock (FULL, RESTART, TRUNCATE). -/
  ckW : Bool
  /-- The read marks of the read slots 0..4. -/
  marks : List Std.U32
  /-- The exclusive lock of each read slot. The model has no reader connections,
  so only a checkpoint takes these locks. -/
  slotW : List Bool
  /-- Standalone checkpoints that idle connections can still start. -/
  ckpts : Nat
  /-- The connection that runs `step_once` now: the shared-state methods use it. -/
  cur : Nat
  /-- Transactions that wrote their commit frame, in write order. -/
  written : List Nat
  /-- Transactions whose commit returned `Done`. -/
  acked : List Nat
  deriving BEq, Hashable, Repr

/-- Choices of the model. The defaults model Turso; the other values are the
mutations and the candidate fixes. -/
structure Opts where
  /-- The completion of a failed checkpoint WAL fsync calls `mark_sync_failed`
  (`start_sync`, core/storage/wal.rs:4898-4902). -/
  ckptMarks : Bool := true
  /-- The kernel error check and the completion callback are separate steps
  (two threads, or io_uring). With false, they are one atomic step. -/
  splitCheck : Bool := true
  /-- The fix: a process-wide WAL fsync gate. One WAL fsync (commit or
  checkpoint) holds the gate at a time; waiters take it in any order. The fsync
  checks `sync_failed` when it takes the gate and is refused (Err) when it is
  set. A failed fsync sets `sync_failed`. The completion releases the gate.
  Taking the gate and the kernel check are one step: between the two, no other
  WAL fsync can run and nothing sets `sync_failed`. -/
  serialSync : Bool := false
  /-- The mutation: when the WAL checkpoint core ends with the restart slots
  held, the shell restarts the WAL (and truncates the file for TRUNCATE) at once,
  before the pager core syncs the database file. -/
  restartEarly : Bool := false
  deriving BEq, Hashable, Repr

def setAt {α} (l : List α) (i : Nat) (f : α → α) : List α :=
  l.modify i f

def Sys.conn (s : Sys) (i : Nat) : Conn :=
  s.conns.getD i ⟨[], .idle, ⟨0⟩, false⟩

def Sys.updConn (s : Sys) (i : Nat) (f : Conn → Conn) : Sys :=
  { s with conns := setAt s.conns i f }

/-- The shared WAL state as the core sees it. -/
def inst : WalCommitShared Sys where
  wal_initialized s := ok (true, s)
  mark_initialized s := ok s
  local_max_frame s := ok ((s.conn s.cur).localMax, s)
  is_dirty s := ok ((s.conn s.cur).dirty, s)
  clear_dirty s := ok (s.updConn s.cur fun c => { c with dirty := false })
  publish_frames s r := ok (s.updConn s.cur fun c => { c with localMax := r.last })
  publish_commit s := ok { s with maxFrame := (s.conn s.cur).localMax }
  release_locks s := ok { s with writer := none }
  -- core/storage/wal.rs:4263-4269
  should_checkpoint s t := ok (t.bv.toNat > 0 && s.maxFrame.bv.toNat > t.bv.toNat + s.nbackfill, s)
  sync_failed s := ok (s.syncFailed, s)
  mark_sync_failed s := ok { s with syncFailed := true }

/-! ## The shared state of the checkpoint cores

The shell side of `protocols/src/wal_checkpoint.rs`: `WalCkptShell`,
`RestartShell` and `PagerCkptShell` (core/storage/wal.rs:385-490,
core/storage/pager.rs:1267-1285) over the in-process coordination. -/

/-- The part of `Sys` that the checkpoint cores read and write. The cores run
on this part only, so they cannot change the WAL file, the fsyncs or the
database file. -/
structure CkSh where
  maxFrame : Std.U64
  nbackfill : Nat
  writer : Option Nat
  ckptLock : Bool
  ckW : Bool
  marks : List Std.U32
  slotW : List Bool

def Sys.ck (s : Sys) : CkSh :=
  ⟨s.maxFrame, s.nbackfill, s.writer, s.ckptLock, s.ckW, s.marks, s.slotW⟩

/-- Writes back the checkpoint part. The cores only read `writer`. -/
def Sys.setCk (s : Sys) (c : CkSh) : Sys :=
  { s with maxFrame := c.maxFrame, nbackfill := c.nbackfill, ckptLock := c.ckptLock,
           ckW := c.ckW, marks := c.marks, slotW := c.slotW }

/-- The read marks after a WAL restart (`restart_wal_header`,
core/storage/wal.rs:6253-6279): slot 0 and slot 1 are 0, the others unused. -/
def restartMarks : List Std.U32 :=
  [u32 0, u32 0, wal_read.READMARK_NOT_USED, wal_read.READMARK_NOT_USED, wal_read.READMARK_NOT_USED]

/-- Releases the exclusive locks of read slots 1..4 (`end_restart`). -/
def unlockRestart (s : CkSh) : CkSh :=
  { s with slotW := s.slotW.mapIdx fun i b => if i == 0 then b else false }

def slotsInst : wal_read.ReadSlotsShared CkSh where
  try_read_slot s i := ok (!(s.slotW.getD i.val false), s)
  try_write_slot s i :=
    if s.slotW.getD i.val false then ok (false, s)
    else ok (true, { s with slotW := s.slotW.set i.val true })
  unlock_slot s i := ok { s with slotW := s.slotW.set i.val false }
  slot_mark s i := ok (s.marks.getD i.val wal_read.READMARK_NOT_USED, s)
  set_slot_mark s i m := ok { s with marks := s.marks.set i.val m }
  snapshot_unchanged s := ok (true, s)
  register_reader s _ := ok (true, s)

def ckSlotsInst : wal_checkpoint.CkptSlotsShared CkSh where
  wal_readReadSlotsSharedInst := slotsInst
  extra_reader_limit s m := ok (m, s)
  cross_process_wal_readers s := ok (false, s)
  restart_clears_marks s := ok (true, s)

def releaseGuard (s : CkSh) : CkSh := { s with ckptLock := false, ckW := false }

def walCkInst : wal_checkpoint.WalCkptShared CkSh where
  CkptSlotsSharedInst := ckSlotsInst
  max_frame s := ok (s.maxFrame, s)
  nbackfills s := ok (u64 s.nbackfill, s)
  -- `CheckpointLocks::new` (core/storage/wal.rs:1400): the checkpoint lock, then
  -- the WAL write lock when `writer`.
  acquire_guard s w :=
    if s.ckptLock || (w && s.writer.isSome) then ok (false, s)
    else ok (true, { s with ckptLock := true, ckW := w })
  release_guard s := ok (releaseGuard s)
  frame_cap s := ok (none, s)
  end_restart s := ok (unlockRestart s)
  bump_epoch s := ok s

/-- `apply_restart` (core/storage/wal.rs:1469, `restart_wal_header`
:6253-6279): a new WAL generation in memory. The frames of the WAL file stay;
the next commit writes from position 1 and starts a new checksum chain. -/
def applyRestart (s : CkSh) : CkSh :=
  { s with maxFrame := u64 0, nbackfill := 0, marks := restartMarks }

def restartInst : wal_checkpoint.RestartShared CkSh where
  apply_restart s := ok (applyRestart s)
  bump_epoch s := ok s
  end_restart s := ok (unlockRestart s)

def pagerCkInst : wal_checkpoint.PagerCkptShared CkSh where
  finish_restart s := wal_checkpoint.finish_restart restartInst s
  end_restart s := ok (unlockRestart s)
  -- `WalFile::publish_backfill` (core/storage/wal.rs:4442-4454) asserts the range.
  publish_backfill s m :=
    if s.nbackfill ≤ m.bv.toNat && m.bv.toNat ≤ s.maxFrame.bv.toNat then
      ok { s with nbackfill := m.bv.toNat }
    else fail .panic
  -- `CheckpointResult::release_guard` (core/storage/wal.rs:144-147) drops the
  -- restart slots and the guard.
  release_guard s := ok (releaseGuard (unlockRestart s))

def commitCfg : CommitCfg :=
  { mode := .Commit, sync_full := true, data_sync_retry := true, ckpt_threshold := u32 1,
    auto_ckpt := true, release_locks := true }

def appendCfg : CommitCfg :=
  { mode := .Append, sync_full := false, data_sync_retry := true, ckpt_threshold := u32 0,
    auto_ckpt := false, release_locks := false }

/-- A fresh core. `CommitCore.new` is the translation; it only fails on the
append assertion, which these configurations meet. -/
def newCore (cfg : CommitCfg) : CommitCore :=
  match (CommitCore.new cfg).match with
  | .ok c => c
  | _ => { phase := .Failed .Aborted, cfg, range := none, pages := u32 0, result := none }

/-! ## Leaves -/

/-- Writes `pages` (values `v`) as frames from position `first` (1-based). The
last frame has the commit mark when `commit`. -/
def writeFrames (s : Sys) (first : Nat) (pages : List Nat) (v : Nat) (commit : Bool) : Sys :=
  let n := pages.length
  (List.range n).foldl (fun s j =>
    let pos := first + j
    let prev := if pos ≤ 1 then 0 else (s.wal.getD (pos - 2) default).seq
    let f : Frame := { page := pages.getD j 0, val := v, commit := commit && j + 1 == n,
                       seq := s.seq + 1, prev, st := .volatile }
    let wal := if pos - 1 < s.wal.length then s.wal.set (pos - 1) f else s.wal ++ [f]
    { s with wal, seq := s.seq + 1 }) s
where
  default : Frame := ⟨0, 0, false, 0, 0, .lost⟩

def dropVolatile (w : List Frame) : List Frame :=
  w.map fun f => if f.st == .volatile then { f with st := .lost } else f

def makeDurable (w : List Frame) (upto : Nat) : List Frame :=
  w.mapIdx fun i f => if i < upto && f.st == .volatile then { f with st := .durable } else f

/-- Recovery: the longest prefix of durable frames whose chain matches, cut at
its last commit frame, applied over the durable database file. -/
def recover (s : Sys) : List Nat :=
  let rec valid : List Frame → Nat → List Frame
    | [], _ => []
    | f :: fs, prev => if f.st == .durable && f.prev == prev then f :: valid fs f.seq else []
  let pre := valid s.wal 0
  let m := (pre.zipIdx.filter (·.1.commit)).foldl (fun _ x => x.2 + 1) 0
  (pre.take m).foldl (fun db f => db.set f.page f.val) s.dbDur

def applyTxs (db : List Nat) (txs : List Tx) : List Nat :=
  txs.foldl (fun db t => t.writes.foldl (fun db p => db.set p t.id) db) db

/-- The durability property at a state, for a crash at that state: the
recovered database is the result of some subsequence of the transactions that
wrote a commit frame, in write order, that contains every acked one. -/
def durableOk (txs : List Tx) (pages : Nat) (s : Sys) : Bool :=
  let rec subs : List Nat → List (List Nat)
    | [] => [[]]
    | x :: xs => let r := subs xs; r.map (x :: ·) ++ r
  let rec_ := recover s
  (subs s.written).any fun S =>
    s.acked.all (S.contains ·) &&
    applyTxs (List.replicate pages 0) (S.filterMap fun i => txs.find? (·.id == i)) == rec_

/-! ## Steps -/

inductive Label
  | begin (i : Nat) | core (i : Nat) (e : String) | ckptStart (i : Nat) (m : CkptMode)
  | kfail (j : Nat) | kcheck (j : Nat) | deliver (j : Nat) | wck (i : Nat) (e : String)
  | pck (i : Nat) (e : String) | ckDb (i : Nat) (ok : Bool) | panic (i : Nat)
  deriving BEq, Hashable, Repr

def complete (c : CommitCore) (r : EffectResult) : CommitCore :=
  match (CommitCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed .Aborted }

def inFlight (s : Sys) : Bool := !s.ops.isEmpty

/-- Ends the checkpoint of connection `i` with result `ok`. The cores release
the checkpoint guard themselves. -/
def ckptEnd (s : Sys) (i : Nat) (ret : Option (Tx × CommitCore)) (ok : Bool) : Sys :=
  s.updConn i fun c => { c with job := match ret with
    | some (tx, core) => .core tx false (complete core (if ok then .Ok else .Err .Effect)) false
    | none => .idle }

/-- Submits a WAL fsync for connection `i`. `none`: the shell refuses it
because an earlier WAL fsync failed (`sync_wal_file`, core/storage/wal.rs:5526-5539). -/
def submitSync (s : Sys) (i : Nat) : Option Sys :=
  if s.syncFailed then none
  else some { s with ops := s.ops ++ [⟨i, s.wal.length, none⟩] }

/-- A fresh WAL checkpoint core (`checkpoint_inner`, core/storage/wal.rs:5192-5197). -/
def newWck (m : CkptMode) : WalCkptCore :=
  { phase := .Start, cfg := { mode := m, sync_off := false, held_lock := false },
    min_frame := u64 0, max_frame := u64 0, wal_max := u64 0, guard_held := false,
    restart_held := false, result := none }

/-- Starts a checkpoint in mode `m` on connection `i`. -/
def ckptStart (s : Sys) (i : Nat) (m : CkptMode) (ret : Option (Tx × CommitCore)) : Sys :=
  s.updConn i fun c => { c with job := .wck (newWck m) false ret }

def completeW (c : WalCkptCore) (r : wal_checkpoint.WalCkptEffectResult) : WalCkptCore :=
  match (WalCkptCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed }

def completeP (c : PagerCkptCore) (r : wal_checkpoint.PagerCkptEffectResult) : PagerCkptCore :=
  match (PagerCkptCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed }

/-- The frames at positions `mn..mx` (1-based). -/
def frameRange (s : Sys) (mn mx : Nat) : List Frame := (s.wal.take mx).drop (mn - 1)

/-- Handles effect `e` that the WAL checkpoint core of connection `i` emitted
(`run_checkpoint_effect`, core/storage/wal.rs:5249-5292). -/
def wckEffect (s : Sys) (i : Nat) (c : WalCkptCore) (ret : Option (Tx × CommitCore))
    (e : wal_checkpoint.WalCkptEffect) : Sys :=
  let set (s : Sys) (c : WalCkptCore) (w : Bool) := s.updConn i fun k => { k with job := .wck c w ret }
  match e with
  | .PrepareBackfill mn mx =>
    -- `try_iter_latest_frames`: the latest frame of each page in the range.
    let n := ((frameRange s mn.bv.toNat mx.bv.toNat).map (·.page)).eraseDups.length
    set s (completeW c (.Pages (u64 n))) false
  | .SyncWal =>
    match submitSync s i with
    | none => set s (completeW c .Err) false
    | some s => set s c true
  | .Backfill =>
    -- `backfill_step` writes the frames into the database file (page cache).
    let db := (frameRange s c.min_frame.bv.toNat c.max_frame.bv.toNat).foldl
      (fun db f => db.set f.page (some f.val)) s.dbVol
    set { s with dbVol := db } (completeW c .Ok) false

/-- A fresh pager checkpoint core (`Pager::checkpoint`, core/storage/pager.rs:5081-5087). -/
def newPck (m : CkptMode) (r : wal_checkpoint.CkptResult) : PagerCkptCore :=
  { phase := .Start, cfg := { mode := m, sync_off := false }, wal := r, result := none }

/-- One `step_once` of the WAL checkpoint core of connection `i`. -/
def wckStep (o : Opts) (s : Sys) (i : Nat) (c : WalCkptCore) (ret : Option (Tx × CommitCore)) :
    Label × Sys :=
  match (WalCkptCore.step_once walCkInst c s.ck).match with
  | .ok (none, c', k) => (.wck i "", (s.setCk k).updConn i fun k => { k with job := .wck c' false ret })
  | .ok (some (.Emit e), c', k) => (.wck i (reprStr e), wckEffect (s.setCk k) i c' ret e)
  | .ok (some (.Done r), _, k) =>
    -- The mutation `restartEarly` starts the new WAL generation (and truncates
    -- the WAL file) before the pager syncs the database file.
    let (r, s') :=
      if o.restartEarly && r.restart_held then
        match (wal_checkpoint.finish_restart restartInst k).match with
        | .ok k2 =>
          let s2 := s.setCk k2
          ({ r with restart_held := false },
           if c.cfg.mode matches .Truncate _ then { s2 with wal := [] } else s2)
        | _ => (r, s.setCk k)
      else (r, s.setCk k)
    (.wck i "done", s'.updConn i fun k => { k with job := .pck (newPck c.cfg.mode r) ret })
  | .ok (some (.Failed _), _, k) => (.wck i "failed", ckptEnd (s.setCk k) i ret false)
  | _ => (.panic i, s)

/-- One `step_once` of the pager checkpoint core of connection `i`, with the
effect leaves (`checkpoint_effect_phase`, core/storage/pager.rs:5197-5231). -/
def pckStep (s : Sys) (i : Nat) (c : PagerCkptCore) (ret : Option (Tx × CommitCore)) :
    List (Label × Sys) :=
  let set (s : Sys) (c : PagerCkptCore) := s.updConn i fun k => { k with job := .pck c ret }
  match (PagerCkptCore.step_once pagerCkInst c s.ck).match with
  | .ok (none, c', k) => [(.pck i "", set (s.setCk k) c')]
  | .ok (some (.Emit .SyncDb), c', k) =>
    let s' := s.setCk k
    let okS := { s' with dbDur := s'.dbDur.zipWith (fun d v => v.getD d) s'.dbVol,
                         dbVol := s'.dbVol.map fun _ => none }
    let errS := { s' with dbVol := s'.dbVol.map fun _ => none, errs := s'.errs - 1 }
    [(.ckDb i true, set okS (completeP c' .Ok))] ++
      (if s'.errs > 0 then [(.ckDb i false, set errS (completeP c' .Err))] else [])
  | .ok (some (.Emit .TruncateWal), c', k) =>
    -- `checkpoint_truncate_wal_file`: truncate the WAL file to 0 and sync it.
    [(.pck i "TruncateWal", set { s.setCk k with wal := [] } (completeP c' .Ok))]
  | .ok (some (.Emit e), c', k) =>
    -- `TruncateDb`: the database file has a fixed size in the model.
    -- `PublishProof`: reads the database header.
    [(.pck i (reprStr e), set (s.setCk k) (completeP c' .Ok))]
  | .ok (some .Done, _, k) => [(.pck i "done", ckptEnd (s.setCk k) i ret true)]
  | .ok (some (.Failed _), _, k) => [(.pck i "failed", ckptEnd (s.setCk k) i ret false)]
  | _ => [(.panic i, s)]

/-- Handles effect `e` that the core of connection `i` emitted. -/
def effect (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (e : Effect) : Sys :=
  let setCore (s : Sys) (c : CommitCore) (w : Bool) := s.updConn i fun k => { k with job := .core tx sp c w }
  let pages := if sp then tx.spill else tx.pages
  match e with
  | .ReadDbSize => setCore s (complete c (.DbSize (u32 1))) false
  | .LoadDirtyPages => setCore s (complete c (.Pages (u32 pages.length))) false
  | .WriteFrames r _ =>
    let s := writeFrames s r.first.bv.toNat pages tx.id (!sp)
    let s := if sp then s else { s with written := s.written ++ [tx.id] }
    let s := s.updConn i fun k => { k with dirty := true }
    setCore s (complete c .Ok) false
  | .SyncWal =>
    match submitSync s i with
      | none => setCore s (complete c (.Err .SyncFailed)) false
      | some s => setCore s c true
  -- The auto-checkpoint after a commit is PASSIVE.
  | .Checkpoint => ckptStart s i (.Passive none) (some (tx, c))
  | _ => setCore s (complete c .Ok) false

/-- One `step_once` of the core of connection `i`. -/
def coreStep (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) : Label × Sys :=
  match (CommitCore.step_once inst c { s with cur := i }).match with
  | .ok (none, c', s') => (.core i "", s'.updConn i fun k => { k with job := .core tx sp c' false })
  | .ok (some (.Emit e), c', s') => (.core i (reprStr e), effect s' i tx sp c' e)
  | .ok (some (.Done _), _, s') =>
    if sp then
      (.core i "spill done", s'.updConn i fun k => { k with job := .core tx false (newCore commitCfg) false })
    else
      (.core i "ACK", { s' with acked := s'.acked ++ [tx.id] }.updConn i fun k =>
        { k with job := .idle, script := k.script.drop 1 })
  | .ok (some (.Failed err), _, s') =>
    (.core i s!"failed {reprStr err}", { s' with writer := none }.updConn i fun k =>
      { k with job := .idle, script := k.script.drop 1 })
  | _ => (.panic i, s)

/-- Connection `i` takes the write lock and starts `tx`. -/
def beginTx (s : Sys) (i : Nat) (tx : Tx) : Sys :=
  let cfg := if tx.spill.isEmpty then commitCfg else appendCfg
  let job := Job.core tx (!tx.spill.isEmpty) (newCore cfg) false
  let s := s.updConn i fun k => { k with localMax := s.maxFrame, job }
  { s with writer := some i }

/-- The modes of a standalone checkpoint. -/
def ckModes : List CkptMode := [.Passive none, .Full, .Restart, .Truncate none]

def Job.isCkpt : Job → Bool
  | .wck .. | .pck .. => true
  | _ => false

/-- Every next state of `s`. -/
def succs (o : Opts) (s : Sys) : List (Label × Sys) :=
  let perConn := (List.range s.conns.length).flatMap fun i =>
    let k := s.conn i
    match k.job with
    | .idle =>
      (match k.script with
        | tx :: _ =>
          if s.writer.isNone && !s.ckW then
            [(.begin i, beginTx s i tx)]
          else []
        | [] => []) ++
      (if s.ckpts > 0 then
        ckModes.map fun m => (.ckptStart i m, ckptStart { s with ckpts := s.ckpts - 1 } i m none)
       else [])
    | .core tx sp c false => [coreStep o s i tx sp c]
    | .core _ _ _ true => []
    | .wck _ true _ => []
    | .wck c false ret => [wckStep o s i c ret]
    | .pck c ret => pckStep s i c ret
  -- With the gate, an op with `res = some _` holds the gate until its completion.
  let gateFree := s.ops.all (·.res.isNone)
  let perOp := (List.range s.ops.length).flatMap fun j =>
    let op := s.ops.getD j ⟨0, 0, none⟩
    let deliver (s : Sys) (ok : Bool) : Sys :=
      let s := { s with ops := s.ops.eraseIdx j }
      let s := if !ok && (o.ckptMarks || !(s.conn op.owner).job.isCkpt) then
        { s with syncFailed := true } else s
      match (s.conn op.owner).job with
      | .core tx sp c _ =>
        s.updConn op.owner fun k => { k with job := .core tx sp (complete c (if ok then .Ok else .Err .Effect)) false }
      | .wck c true ret =>
        s.updConn op.owner fun k => { k with job := .wck (completeW c (if ok then .Ok else .Err)) false ret }
      | _ => s
    let check (s : Sys) : Bool × Sys :=
      if s.errPending then (false, { s with errPending := false })
      else (true, { s with wal := makeDurable s.wal op.upto })
    match op.res with
    | none =>
      let fail := if s.errs > 0 then
        [(.kfail j, { s with wal := dropVolatile s.wal, errPending := true, errs := s.errs - 1 })]
        else []
      let (b, s2) := check s
      let run := if o.splitCheck then [(.kcheck j, { s2 with ops := s2.ops.set j { op with res := some b } })]
                 else [(.deliver j, deliver s2 b)]
      fail ++ (if !o.serialSync then run
               else if !gateFree then []
               else if s.syncFailed then [(.deliver j, deliver s false)]
               else run)
    | some b => [(.deliver j, deliver s b)]
  perConn ++ perOp

def init (scripts : List (List Tx)) (pages errs ckpts : Nat) : Sys :=
  { conns := scripts.map fun sc => ⟨sc, .idle, ⟨0⟩, false⟩, wal := [], seq := 0, ops := [],
    errPending := false, errs, dbDur := List.replicate pages 0,
    dbVol := List.replicate pages none, maxFrame := ⟨0⟩, nbackfill := 0, syncFailed := false,
    writer := none, ckptLock := false, ckW := false, marks := restartMarks,
    slotW := List.replicate 5 false, ckpts, cur := 0, written := [], acked := [] }

end TursoProtocols.System

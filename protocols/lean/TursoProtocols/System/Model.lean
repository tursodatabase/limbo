import TursoProtocols.Funs

/-! # One-process system model of the WAL commit core

N connections run `CommitCore.step_once` (the Aeneas translation of
`protocols/src/wal_commit.rs`) over one shared WAL state. The leaves (the WAL
file, the database file, the kernel fsync behavior, the checkpoint) are small
hand models. `succs` lists every next state; the bounded search
(`TursoProtocols/System/Search.lean`) and the proofs use the same `succs`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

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

def u32 (n : Nat) : Std.U32 := ⟨BitVec.ofNat _ n⟩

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

/-- The phases of the checkpoint leaf (PASSIVE). `b`: the last frame to backfill. -/
inductive Ck
  | syncWal (b : Nat)
  | copy (b : Nat)
  | syncDb (b : Nat)
  deriving BEq, Hashable, Repr

inductive Job
  | idle
  /-- The connection runs a core for `tx`; `spill` when the core is the append run.
  `waiting`: its `SyncWal` is in flight. -/
  | core (tx : Tx) (spill : Bool) (c : CommitCore) (waiting : Bool)
  /-- A checkpoint. `ret`: the commit core that emitted `Effect::Checkpoint`. -/
  | ckpt (k : Ck) (ret : Option (Tx × CommitCore))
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
  ckptLock : Bool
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
  | begin (i : Nat) | core (i : Nat) (e : String) | ckptStart (i : Nat) | kfail (j : Nat)
  | kcheck (j : Nat) | deliver (j : Nat) | ckCopy (i : Nat) | ckDb (i : Nat) (ok : Bool)
  | panic (i : Nat)
  deriving BEq, Hashable, Repr

def complete (c : CommitCore) (r : EffectResult) : CommitCore :=
  match (CommitCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed .Aborted }

def inFlight (s : Sys) : Bool := !s.ops.isEmpty

/-- Ends the checkpoint of connection `i` with result `ok`. -/
def ckptEnd (s : Sys) (i : Nat) (ret : Option (Tx × CommitCore)) (ok : Bool) : Sys :=
  let s := { s with ckptLock := false }
  s.updConn i fun c => { c with job := match ret with
    | some (tx, core) => .core tx false (complete core (if ok then .Ok else .Err .Effect)) false
    | none => .idle }

/-- Submits a WAL fsync for connection `i`. `none`: the shell refuses it
because an earlier WAL fsync failed (`sync_wal_file`, core/storage/wal.rs:5526-5539). -/
def submitSync (s : Sys) (i : Nat) : Option Sys :=
  if s.syncFailed then none
  else some { s with ops := s.ops ++ [⟨i, s.wal.length, none⟩] }

/-- Starts a checkpoint on connection `i` (`CheckpointState::Start`, then
`CheckpointState::SyncWal`, core/storage/wal.rs:5184). -/
def ckptStart (o : Opts) (s : Sys) (i : Nat) (ret : Option (Tx × CommitCore)) : Sys :=
  if s.ckptLock then ckptEnd s i ret false
  else
    let b := s.maxFrame.bv.toNat
    if b ≤ s.nbackfill then ckptEnd { s with ckptLock := true } i ret true
    else
      let s := { s with ckptLock := true }
      match submitSync s i with
      | none => ckptEnd s i ret false
      | some s => s.updConn i fun c => { c with job := .ckpt (.syncWal b) ret }

/-- Handles effect `e` that the core of connection `i` emitted. -/
def effect (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (e : Effect) : Sys :=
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
  | .Checkpoint => ckptStart o s i (some (tx, c))
  | _ => setCore s (complete c .Ok) false

/-- One `step_once` of the core of connection `i`. -/
def coreStep (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) : Label × Sys :=
  match (CommitCore.step_once inst c { s with cur := i }).match with
  | .ok (none, c', s') => (.core i "", s'.updConn i fun k => { k with job := .core tx sp c' false })
  | .ok (some (.Emit e), c', s') => (.core i (reprStr e), effect o s' i tx sp c' e)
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

def Job.isCkpt : Job → Bool
  | .ckpt .. => true
  | _ => false

/-- Every next state of `s`. -/
def succs (o : Opts) (s : Sys) : List (Label × Sys) :=
  let perConn := (List.range s.conns.length).flatMap fun i =>
    let k := s.conn i
    match k.job with
    | .idle =>
      (match k.script with
        | tx :: _ =>
          if s.writer.isNone then
            [(.begin i, beginTx s i tx)]
          else []
        | [] => []) ++
      (if s.ckpts > 0 then [(.ckptStart i, ckptStart o { s with ckpts := s.ckpts - 1 } i none)] else [])
    | .core tx sp c false => [coreStep o s i tx sp c]
    | .core _ _ _ true => []
    | .ckpt (.syncWal _) _ => []
    | .ckpt (.copy b) ret =>
      let db := ((s.wal.take b).drop s.nbackfill).foldl (fun db f => db.set f.page (some f.val)) s.dbVol
      [(.ckCopy i, { s with dbVol := db }.updConn i fun k => { k with job := .ckpt (.syncDb b) ret })]
    | .ckpt (.syncDb b) ret =>
      let okS := { s with dbDur := s.dbDur.zipWith (fun d v => v.getD d) s.dbVol,
                          dbVol := s.dbVol.map fun _ => none, nbackfill := b }
      let errS := { s with dbVol := s.dbVol.map fun _ => none, errs := s.errs - 1 }
      [(.ckDb i true, ckptEnd okS i ret true)] ++
        (if s.errs > 0 then [(.ckDb i false, ckptEnd errS i ret false)] else [])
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
      | .ckpt (.syncWal b) ret =>
        if ok then s.updConn op.owner fun k => { k with job := .ckpt (.copy b) ret }
        else ckptEnd s op.owner ret false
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
    writer := none, ckptLock := false, ckpts, cur := 0, written := [], acked := [] }

end TursoProtocols.System

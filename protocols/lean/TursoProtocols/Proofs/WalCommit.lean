import TursoProtocols.Funs

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.Proofs

/-! # Model of the shared WAL state -/

/-- A call that the core made on the shared WAL state. -/
inductive Call where
  | markInitialized
  | clearDirty
  | publishFrames (r : FrameRange)
  | publishCommit
  | releaseLocks
  | markSyncFailed
  /-- The shell ran the effect `e` and got `r`. -/
  | effect (e : Effect) (r : EffectResult)

/-- The shared WAL state. The oracle fields are free in every theorem. -/
structure St where
  initialized : Bool
  localMax : Std.U64
  dirty : Bool
  syncFailed : Bool
  ckpt : Std.U32 → Bool
  log : List Call

/-- Each method is a pure function of `St` and records its changes in `log`. -/
def inst : WalCommitShared St where
  wal_initialized s := ok (s.initialized, s)
  mark_initialized s := ok { s with initialized := true, log := s.log ++ [.markInitialized] }
  local_max_frame s := ok (s.localMax, s)
  is_dirty s := ok (s.dirty, s)
  clear_dirty s := ok { s with dirty := false, log := s.log ++ [.clearDirty] }
  publish_frames s r := ok { s with log := s.log ++ [.publishFrames r] }
  publish_commit s := ok { s with log := s.log ++ [.publishCommit] }
  release_locks s := ok { s with log := s.log ++ [.releaseLocks] }
  should_checkpoint s t := ok (s.ckpt t, s)
  sync_failed s := ok (s.syncFailed, s)
  mark_sync_failed s := ok { s with syncFailed := true, log := s.log ++ [.markSyncFailed] }

/-! # Driver -/

/-- The results that the shell can give for an effect. Any other result hits a
`panic!` arm of `step_once`. -/
def valid : Effect → EffectResult → Bool
  | .WriteHeader, .Ok | .WriteHeader, .Err _ => true
  | .SyncHeader, .Ok | .SyncHeader, .Err _ => true
  | .ReadDbSize, .DbSize _ => true
  | .LoadDirtyPages, .Pages _ | .LoadDirtyPages, .Err _ => true
  | .WriteFrames _ _, .Ok | .WriteFrames _ _, .Err _ => true
  | .SyncWal, .Ok | .SyncWal, .Err _ => true
  | .MarkPagesClean _, .Ok => true
  | .MarkPagesSpilled _, .Ok => true
  | .Checkpoint, .Ok | .Checkpoint, .Err _ => true
  | _, _ => false

/-- Runs the shell loop for at most `fuel` effects. `env l e` is the result of
the effect `e` when `l` is the log so far. The driver records each effect and
its result in the log. Returns the last step when it is `Done` or `Failed`
(`none` when the fuel ran out) and the state. -/
def run (env : List Call → Effect → EffectResult) :
    Nat → CommitCore → St → Result (Option Step × St)
  | fuel, c, s => do
    let (t, c1, s1) ← CommitCore.step inst c s
    match t with
    | .Emit e =>
      match fuel with
      | 0 => ok (none, s1)
      | n + 1 =>
        let r := env s1.log e
        let c2 ← CommitCore.complete c1 r
        run env n c2 { s1 with log := s1.log ++ [.effect e r] }
    | t => ok (some t, s1)

end TursoProtocols.Proofs

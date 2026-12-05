import TursoProtocols.System.Model
import Std.Data.HashMap

/-! # Bounded search (BFS) over `succs`

Checks `durableOk` (a crash at the state) and the absence of core panics at
every reachable state. Prints the first counterexample trace. -/

open TursoProtocols.System

namespace TursoProtocols.System

structure Config where
  title : String
  opts : Opts
  scripts : List (List Tx)
  pages : Nat
  errs : Nat
  ckpts : Nat

def phaseStr (k : Conn) : String :=
  match k.job with
  | .idle => "idle"
  | .core tx sp c w => s!"tx{tx.id}{if sp then "/spill" else ""}:{reprStr c.phase}{if w then " (fsync in flight)" else ""}"
  | .wck c w _ => s!"wck {reprStr c.cfg.mode}:{reprStr c.phase}{if w then " (fsync in flight)" else ""}"
  | .pck c _ => s!"pck {reprStr c.cfg.mode}:{reprStr c.phase}"

def showWal (w : List Frame) : String :=
  String.intercalate " " (w.map fun f =>
    s!"[p{f.page}={f.val}{if f.commit then "C" else ""} {reprStr f.st}]")

def showSys (s : Sys) : String :=
  s!"  conns: {(s.conns.map phaseStr)}\n  wal: {showWal s.wal}\n  db durable: {s.dbDur} maxFrame={s.maxFrame.bv.toNat} nbackfill={s.nbackfill} syncFailed={s.syncFailed} errPending={s.errPending} ops={reprStr s.ops}\n  written={s.written} acked={s.acked} recovered={recover s}"

def bad (c : Config) (l : Label) (s : Sys) : Bool :=
  (l matches .panic _) || !durableOk (c.scripts.flatten) c.pages s

/-- BFS. Returns (states, counterexample trace). -/
def bfs (c : Config) (limit : Nat := 5000000) : Nat × Option (List (Label × Sys)) := Id.run do
  let s0 := init c.scripts c.pages c.errs c.ckpts
  let mut parent : Std.HashMap Sys (Option (Sys × Label)) := {}
  parent := parent.insert s0 none
  let mut frontier : Array Sys := #[s0]
  let mut found : Option Sys := none
  while !frontier.isEmpty && found.isNone && parent.size < limit do
    let mut next : Array Sys := #[]
    for s in frontier do
      if found.isSome then break
      for (l, s') in succs c.opts s do
        if !parent.contains s' then
          parent := parent.insert s' (some (s, l))
          if bad c l s' then
            found := some s'
            break
          next := next.push s'
    frontier := next
  match found with
  | none => return (parent.size, none)
  | some s =>
    let mut tr : List (Label × Sys) := []
    let mut cur := s
    for _ in [0:10000] do
      match parent.getD cur none with
      | none => break
      | some (p, l) => tr := (l, cur) :: tr; cur := p
    return (parent.size, some tr)

def labelStr : Label → String
  | .begin i => s!"conn{i}: begin write tx"
  | .core i e => s!"conn{i}: step_once {e}"
  | .ckptStart i m => s!"conn{i}: start checkpoint {reprStr m}"
  | .kfail j => s!"kernel: writeback of in-flight WAL fsync #{j} fails, volatile WAL frames dropped"
  | .kcheck j => s!"kernel: fsync #{j} checks the errseq and returns"
  | .deliver j => s!"shell: completion of WAL fsync #{j} delivered (callback)"
  | .wck i e => s!"conn{i}: WalCkptCore.step_once {e}"
  | .pck i e => s!"conn{i}: PagerCkptCore.step_once {e}"
  | .ckDb i ok => s!"conn{i}: checkpoint DB fsync {if ok then "Ok" else "Err"}"
  | .panic i => s!"conn{i}: CORE PANIC"

def runOne (c : Config) : IO Bool := do
  let (n, r) := bfs c
  match r with
  | none =>
    IO.println s!"{c.title}: no counterexample, {n} states"
    return true
  | some tr =>
    IO.println s!"{c.title}: COUNTEREXAMPLE after {n} states, {tr.length} steps"
    for (l, s) in tr do
      IO.println (labelStr l)
      IO.println (showSys s)
    return false

/-- conn0: tx1 spills page 0, commits page 1; tx3 commits page 0.
conn1: tx2 commits page 0. -/
def scripts3 : List (List Tx) :=
  [[⟨1, [0], [1]⟩, ⟨3, [], [0]⟩], [⟨2, [], [0]⟩]]

def scripts2 : List (List Tx) := [[⟨1, [], [0]⟩], [⟨2, [], [1]⟩]]

def configs : List Config :=
  [ { title := "turso, no errors", opts := {}, scripts := scripts3, pages := 2, errs := 0, ckpts := 1 },
    { title := "turso, 1 error", opts := {}, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "turso, 1 error, atomic check", opts := { splitCheck := false }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 1 error", opts := { serialSync := true }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 1 error, 3 tx", opts := { serialSync := true }, scripts := scripts3, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 2 errors, 3 tx, 2 ckpt", opts := { serialSync := true }, scripts := scripts3, pages := 2, errs := 2, ckpts := 2 },
    { title := "mutation restartEarly, gate", opts := { serialSync := true, restartEarly := true }, scripts := scripts2, pages := 2, errs := 0, ckpts := 1 },
    { title := "mutation ckptMarks=false, gate", opts := { serialSync := true, ckptMarks := false }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "mutation ckptMarks=false, gate, 3 tx", opts := { serialSync := true, ckptMarks := false }, scripts := scripts3, pages := 2, errs := 1, ckpts := 1 } ]

end TursoProtocols.System

def main (args : List String) : IO UInt32 := do
  let sel := args.headD ""
  let mut ok := true
  for c in configs do
    if sel == "" || (c.title.splitOn sel).length > 1 then
      ok := (← runOne c) && ok
  return if ok then 0 else 1

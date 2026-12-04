import Vdbe.Spec.Model
import Std.Data.HashMap

/-!
# Replay of a differential trace

A run from Turso is a list of steps. Each step gives the pc of an instruction
that completed and the registers that it changed. `replay` checks that each
step is a step of the model: some branch of `Program.branches p pc` has a
condition (`Cond.holds`) that holds, register operations that can change the
store as Turso did, and a target that is the pc of the next step.

The trace does not contain the flags (`ended`, `once`, cursor flags). So the
replay keeps a set of the flag stores that are possible. The model operations
set flags only to constants, so the set stays small.
-/

namespace Vdbe.Trace

/-- The value of a register during the replay of the operations of a branch.
A marker is one choice of the model. `id` identifies the choice: `Op.copy`
copies the marker, so all registers with the same `id` hold the same value. -/
inductive Sym where
  /-- This exact value. -/
  | conc (v : Option Val)
  /-- Any defined value. -/
  | anyDef (id : Nat)
  /-- Any value or `none`. -/
  | any (id : Nat)
  deriving BEq, Inhabited

def Sym.defined : Sym → Bool
  | .conc v => v.isSome
  | .anyDef _ => true
  | .any _ => false

/-- Whether the observed value `w` is a value that `s` allows, without the
check that markers with the same `id` agree. -/
def Sym.allows : Sym → Option Val → Bool
  | .conc v, w => v == w
  | .anyDef _, w => w.isSome
  | .any _, _ => true

def Sym.id? : Sym → Option Nat
  | .anyDef k | .any k => some k
  | .conc _ => none

/-- A store of flags: each location that is not a register and holds `some`. -/
abbrev Flags := List (Loc × Val)

def Flags.get (F : Flags) (l : Loc) : Option Val := (F.find? (·.1 == l)).map (·.2)

def Flags.put (F : Flags) (l : Loc) (c : Option Val) : Flags :=
  let F := F.filter (·.1 != l)
  match c with
  | some v => (l, v) :: F
  | none => F

def Flags.same (F G : Flags) : Bool :=
  F.length == G.length && F.all fun (l, v) => G.get l == some v

abbrev Regs := Std.HashMap Nat Val

/-- The model store of registers `R` and flags `F`. -/
def store (R : Regs) (F : Flags) : Store := fun l =>
  match l with
  | .reg r => R[r]?
  | l => F.get l

structure Run where
  init : Array (Nat × Option Val)
  /-- The pc and the changed registers of each step. -/
  steps : Array (Nat × Array (Nat × Option Val))
  /-- "halt", "error", "reset" or "trunc". -/
  fin : String

structure Fail where
  step : Nat
  pc : Nat
  reason : String
  /-- The register, its value before the step and its value after the step. -/
  regs : Array (Nat × Option Val × Option Val) := #[]

/-- The state of the operations of one branch: changed registers and flags. -/
structure OpsState where
  ov : Std.HashMap Nat Sym := {}
  F : Flags
  /-- A register that a sink reads when it is surely undefined. -/
  undef : Option Nat := none
  /-- The `id` of the next marker. -/
  fresh : Nat := 0

def OpsState.get (R : Regs) (s : OpsState) (r : Nat) : Sym :=
  s.ov.getD r (.conc R[r]?)

def OpsState.setReg (s : OpsState) (r : Nat) (v : Sym) : OpsState :=
  { s with ov := s.ov.insert r v }

/-- Sets `r` to the marker `mk` with a new `id`. -/
def OpsState.setFresh (s : OpsState) (r : Nat) (mk : Nat → Sym) : OpsState :=
  { s with ov := s.ov.insert r (mk s.fresh), fresh := s.fresh + 1 }

/-- Replays one operation as `OpStep` allows it, with a symbolic value for
each choice. -/
def stepOp (R : Regs) (s : OpsState) : Op → OpsState
  | .sink r =>
    if s.get R r == .conc none && s.undef.isNone then { s with undef := some r } else s
  | .write r => s.setFresh r .anyDef
  | .derive d srcs =>
    s.setFresh d (if srcs.all fun x => (s.get R x).defined then .anyDef else .any)
  | .set (.reg r) c => s.setReg r (.conc c)
  | .set l c => { s with F := s.F.put l c }
  | .when _ (.reg r) _ | .when _ (.ended r) _ => s.setFresh r .any
  | .when cs l c => if cs.all (·.holds (store R s.F)) then { s with F := s.F.put l c } else s
  | .copy d x => s.setReg d (s.get R x)
  | .dec r d => match s.get R r with
    | .conc (some (.int k)) => s.setReg r (.conc (some (.int (k - d))))
    | _ => s.setFresh r .anyDef
  | .clearOnce lo hi =>
    { s with F := s.F.filter fun (l, _) => match l with
        | .once p => !(lo < p && p < hi)
        | _ => true }

/-- The pc that target `t` gives in the store `R`, or `none` for `halt`. -/
def targetPc (R : Regs) : Target → Option (Option Nat)
  | .pc n => some (some n)
  | .halt => some none
  | .dyn r off => match R[r]? with
    | some (.int k) => if k + off ≥ 0 then some (some (k + off).toNat) else none
    | _ => none

/-- Whether the changes of the operations agree with the observed post store:
each register holds a value that its symbol allows, the registers with the
same marker hold the same value, and the other registers do not change. -/
def regsMatch (R : Regs) (post : Regs) (diff : Array (Nat × Option Val)) (s : OpsState) : Bool :=
  let ov := s.ov.toList
  let seen : Std.HashMap Nat (Option Val) :=
    ov.foldl (fun m (r, v) => match v.id? with
      | some k => if m.contains k then m else m.insert k post[r]?
      | none => m) {}
  ov.all (fun (r, v) => v.allows post[r]? &&
      match v.id? with
      | some k => seen[k]? == some post[r]?
      | none => true) &&
    diff.all fun (r, _) => s.ov.contains r || R[r]? == post[r]?

def applyDiff (R : Regs) (diff : Array (Nat × Option Val)) : Regs :=
  diff.foldl (fun R (r, v) => match v with
    | some x => R.insert r x
    | none => R.erase r) R

/-- The registers that the branches of an instruction name. -/
def named (bs : List Branch) : List Nat :=
  bs.flatMap fun b =>
    (match b.cond.loc with | some (.reg r) => [r] | _ => []) ++
    (match b.tgt with | .dyn r _ => [r] | _ => []) ++
    b.ops.flatMap fun
      | .sink r | .write r | .set (.reg r) _ | .dec r _ | .when _ (.reg r) _ => [r]
      | .derive d xs => d :: xs
      | .copy d x => [d, x]
      | _ => []

def flagCap : Nat := 64

/-- Whether a branch to `t` agrees with the next pc. `next = none` means no
check. `some none` means the run halts here. -/
def targetOk (p : Program) (got : Option Nat) : Option (Option Nat) → Bool
  | none => true
  | some (some n) => got == some n
  | some none => match got with
    | none => true
    | some n => (p.branches n).any fun b => b.tgt == .halt

/-- Replays a run. Returns the number of steps, or the first failure. -/
def replay (p : Program) (run : Run) : Except Fail Nat := do
  if !run.init.isEmpty then
    throw { step := 0, pc := 0, reason := "init",
            regs := run.init.map fun (r, v) => (r, none, v) }
  if let some (pc, _) := run.steps[0]? then
    if pc != 0 then throw { step := 0, pc, reason := "init" }
  let mut R : Regs := {}
  let mut fs : List Flags := [[]]
  for h : i in [0:run.steps.size] do
    let (pc, diff) := run.steps[i]
    let post := applyDiff R diff
    let next : Option (Option Nat) :=
      match run.steps[i + 1]? with
      | some (n, _) => some (some n)
      | none => if run.fin == "halt" then some none else none
    let bs := p.branches pc
    let shown := fun (extra : List Nat) =>
      let rs := (extra ++ named bs ++ diff.toList.map (·.1)).eraseDups
      rs.toArray.map fun r => (r, R[r]?, post[r]?)
    if bs.isEmpty then throw { step := i, pc, reason := "bad-pc" }
    let mut nfs : List Flags := []
    let mut opsOk := false
    for F in fs do
      for b in bs do
        if !b.cond.holds (store R F) then continue
        let s := b.ops.foldl (stepOp R) { F := F }
        if let some r := s.undef then
          throw { step := i, pc, reason := "undef-read", regs := shown [r] }
        if !regsMatch R post diff s then continue
        opsOk := true
        let some got := targetPc R b.tgt | continue
        if !targetOk p got next then continue
        if !nfs.any (·.same s.F) then nfs := s.F :: nfs
    if nfs.isEmpty then
      throw { step := i, pc, reason := if opsOk then "target" else "no branch matches", regs := shown [] }
    if nfs.length > flagCap then throw { step := i, pc, reason := "flags overflow" }
    R := post
    fs := nfs
  return run.steps.size

end Vdbe.Trace

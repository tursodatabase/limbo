import Vdbe.Spec.Cursors

/-!
# Program

Decodes a whole program: `insn` for each instruction, then the cursor flags.
-/

namespace Vdbe.Decode
open Debug

/-- The registers that one branch names. -/
def branchRegs (b : Branch) : List Nat :=
  let c := match b.cond.loc with
    | some (.reg r) | some (.ended r) => [r]
    | _ => []
  let t := match b.tgt with
    | .dyn r _ => [r]
    | _ => []
  let o := b.ops.flatMap fun
    | .sink r | .write r | .set (.reg r) _ | .set (.ended r) _ | .dec r _ => [r]
    | .derive d s => d :: s
    | .copy d s => [d, s]
    | .when cs l _ => (l :: cs.filterMap (·.loc)).filterMap fun
      | .reg r | .ended r => some r
      | _ => none
    | _ => []
  c ++ t ++ o

/-- Decodes a program. A register at or above `nregs` is an error. `kinds`
gives the kind of each cursor as the dump writes it. A missing or unknown kind
gives no fact. -/
def program (nregs : Nat) (kinds : Array String) (insns : Array ByteArray) :
    Except String Program := do
  let mut ts : Array Tree := Array.mkEmpty insns.size
  for h : pc in [0:insns.size] do
    match Debug.parse insns[pc] with
      | .ok t => ts := ts.push t
      | .error e => throw s!"?: parse error at pc {pc}: {e}"
  let tr := tracked ts
  let tr := { tr with unpos := unposCursors tr kinds ts }
  let hi := hashInfo ts
  let noRowid := noRowidCursors kinds ts
  let pseudo := pseudoRegs ts
  let mut code := Array.mkEmpty insns.size
  for h : pc in [0:ts.size] do
    let t := ts[pc]
    let bs ← curFlags tr pc t (← insn hi noRowid pseudo pc t)
    for b in bs do
      for r in branchRegs b do
        if r ≥ nregs then throw s!"!reg: register {r} at pc {pc} is not below nregs {nregs}"
    code := code.push bs
  return { nregs, code }

end Vdbe.Decode

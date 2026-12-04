import Vdbe.Spec.Model
import Std.Data.HashMap
import Std.Data.HashSet
import Std.Data.TreeSet

/-!
# The decider

`check` has two parts. `search` and `buildCtx` are not trusted: they compute
a context and an abstract state for each pc by a fixpoint iteration.
`checkCert` is the trusted part (`Vdbe/Proof/Sound/` proves it): the context is
well formed, the initial state is in the invariant, each sink in a reachable
branch reads a defined register, and the transfer of each edge is entailed by
the invariant at its successor. The functions that `checkCert` calls use
structural recursion only, so that the proofs and the kernel can unfold them.

The abstract state has a set `defs` of registers that are surely defined, and
for each guard `g` a set `pv` of the possible values of `g`. Each possible
value `i` has a set `ex[i]` of registers that are defined when `g` holds `i`.
A guard is a location that a condition or a dynamic jump reads. The values of a
guard are `undef`, `any` (each defined value) and the constants that the
program stores in it. The register of a coroutine and its "ended" flag are one
guard, with values that are pairs, because `Yield` and `EndCoroutine` relate
them. Each register guard has both values of the flag. A concrete store is in the abstract state when each register in `defs`
is defined and, for each guard, some `i ∈ pv` matches the value of the guard
and each register in each `ex` pair of `i` is defined. `any` matches each
defined value.
-/

namespace Vdbe.Decider
open Vdbe

inductive AV where
  | undef
  | any
  | val (v : Val)
  deriving DecidableEq, Hashable, Repr, Inhabited

structure Ctx where
  nregs : Nat
  /-- The bitset of all registers. -/
  all : Nat
  guards : Array Loc
  /-- The entries of each guard: a value and the "ended" flag. Entry 0 is
  `(undef, false)`. -/
  dom : Array (Array (AV × Bool))
  /-- The entries of each guard with the value `undef`. -/
  undefM : Array Nat
  /-- The entries of each guard with the flag set. -/
  flagM : Array Nat
  /-- All entries of each guard. -/
  fullM : Array Nat
  /-- For each register `r`, `g + 1` when guard `g` is `reg r`, else `0`. -/
  regG : Array Nat
  deriving Repr

/-- `ex` is sparse and sorted by entry: `(i, x)` with `i ∈ pv` and `x ≠ 0`.
A missing entry means `0`. -/
structure GE where
  pv : Nat
  ex : Array (Nat × Nat)
  deriving BEq, Repr, Inhabited

structure Abs where
  defs : Nat
  ge : Array GE
  deriving BEq, Repr, Inhabited

@[inline] def bit (i : Nat) : Nat := 1 <<< i
@[inline] def tb (n i : Nat) : Bool := n.testBit i
@[inline] def andNot (a b : Nat) : Nat := a ^^^ (a &&& b)
@[inline] def subset (a b : Nat) : Bool := andNot a b == 0

/-- The indices of the set bits of `n`, in increasing order. -/
def bits (n : Nat) : Array Nat := Id.run do
  let mut out := #[]
  let mut n := n
  let mut base := 0
  while n != 0 do
    let mut w := (n % 18446744073709551616).toUInt64
    while w != 0 do
      let t := w &&& (0 - w)
      out := out.push (base + t.toNat.log2)
      w := w ^^^ t
    n := n >>> 64
    base := base + 64
  return out

/-- The value of `ex[i]` in a sparse sorted array. -/
def exGet (ex : Array (Nat × Nat)) (i : Nat) : Nat := go ex.size 0 ex.size
where
  go : Nat → Nat → Nat → Nat
  | 0, _, _ => 0
  | f + 1, lo, hi =>
    if lo < hi then
      let mid := (lo + hi) / 2
      let kx := ex[mid]!
      if kx.1 == i then kx.2 else if kx.1 < i then go f (mid + 1) hi else go f lo mid
    else 0

/-- The first index of `x` in `xs`. -/
def findA {α : Type} [DecidableEq α] (xs : Array α) (x : α) : Option Nat := go xs.size 0
where
  go : Nat → Nat → Option Nat
  | 0, _ => none
  | k + 1, i => if h : i < xs.size then (if xs[i] = x then some i else go k (i + 1)) else none

/-- The entries `i < d.size` that are in `pv`, in increasing order. -/
def entries {α : Type} (d : Array α) (pv : Nat) : List Nat :=
  (List.range d.size).filter (tb pv)

/-- The bitset of the indices of the elements of `d` that satisfy `q`. -/
def maskOf {α : Type} (d : Array α) (q : α → Bool) : Nat := go d.toList 0
where
  go : List α → Nat → Nat
  | [], _ => 0
  | e :: es, i => (if q e then bit i else 0) ||| go es (i + 1)

/-- Builds a sparse array from pairs in any order; drops zeros. Pairs with the
same entry must have the same value. -/
def exOf (xs : Array (Nat × Nat)) : Array (Nat × Nat) :=
  let xs := (xs.toList.filter (·.2 != 0)).mergeSort (fun a b => a.1 ≤ b.1)
  xs.foldl (fun acc x => if acc.back?.map (·.1) == some x.1 then acc else acc.push x) #[]

/-- The guard location of `l`: the flag `ended r` belongs to the guard `reg r`. -/
def gloc : Loc → Loc
  | .ended r => .reg r
  | l => l

def guardLocs (b : Branch) : List Loc :=
  let c := match b.cond.loc with | some l => [gloc l] | none => []
  let w := b.ops.flatMap fun
    | .when cs _ _ => cs.filterMap fun cd => cd.loc.map gloc
    | _ => []
  match b.tgt with
  | .dyn r _ => .reg r :: c ++ w
  | _ => c ++ w

/-- The cursor flags that need a guard: the flags that a branch condition reads,
and the flags that a condition of `.when cs l _` reads when `l` is not a cursor
flag or is in the set. Other cursor flags change no branch and no register,
because only conditions read a cursor flag. -/
def liveCur (p : Program) : Std.HashSet Loc := Id.run do
  let mut deps : Std.HashMap Loc (Array Loc) := {}
  let mut work : Array Loc := #[]
  for bs in p.code do
    for b in bs do
      if let some l := b.cond.loc then work := work.push l
      for o in b.ops do
        if let .when cs l _ := o then
          let ls := cs.filterMap (·.loc)
          if l matches .cur _ _ then deps := deps.insert l ((deps.getD l #[]) ++ ls)
          else work := work ++ ls
  let mut live : Std.HashSet Loc := {}
  while h : work.size > 0 do
    let l := work[work.size - 1]
    work := work.pop
    if !live.contains l then
      live := live.insert l
      work := work ++ deps.getD l #[]
  return live

/-- The context of `p`. With `cur := false` it has no cursor flags: a search
with it is fast for a program with many cursors, and it is enough when no
proof needs a cursor flag. -/
def buildCtx (p : Program) (cur : Bool := true) : Ctx := Id.run do
  let live := if cur then liveCur p else {}
  let mut guards : Array Loc := #[]
  let mut gidx : Std.HashMap Loc Nat := {}
  for bs in p.code do
    for b in bs do
      for l in guardLocs b do
        if (!(l matches .cur _ _) || live.contains l) && !gidx.contains l then
          gidx := gidx.insert l guards.size
          guards := guards.push l
  let mut vals : Array (Array AV) := Array.replicate guards.size #[.undef, .any]
  let mut seen : Array (Std.HashMap AV Unit) := Array.replicate guards.size {}
  let flagged : Array Bool := guards.map (· matches .reg _)
  for bs in p.code do
    for b in bs do
      for o in b.ops do
        let lv : Option (Loc × Val) := match o with
          | .set l (some v) | .when _ l (some v) => some (l, v)
          | _ => none
        if let some (l, v) := lv then
          if !(l matches .ended _) then
            if let some g := gidx[l]? then
              if !seen[g]!.contains (.val v) then
                seen := seen.modify g (·.insert (.val v) ())
                vals := vals.modify g (·.push (.val v))
  let dom := (vals.zip flagged).map fun (vs, f) =>
    (if f then [false, true] else [false]).toArray.flatMap fun fl => vs.map (·, fl)
  let mask (d : Array (AV × Bool)) (q : AV × Bool → Bool) : Nat :=
    (d.mapIdx fun i e => if q e then bit i else 0).foldl (· ||| ·) 0
  let mut regG := Array.replicate p.nregs 0
  for h : g in [0:guards.size] do
    if let .reg r := guards[g] then regG := regG.set! r (g + 1)
  return { nregs := p.nregs, all := bit p.nregs - 1, guards, dom,
           undefM := dom.map (mask · (·.1 == .undef)),
           flagM := dom.map (mask · (·.2)),
           fullM := dom.map fun d => bit d.size - 1, regG }

/-- The guard of register `r`, from `regG`. -/
def Ctx.regGOf (c : Ctx) (r : Nat) : Option Nat :=
  let k := c.regG[r]?.getD 0
  if k != 0 && c.guards[k - 1]? == some (.reg r) then some (k - 1) else none

def Ctx.gOf (c : Ctx) (l : Loc) : Option Nat :=
  match gloc l with
  | .reg r => c.regGOf r
  | _ => findA c.guards (gloc l)

def Ctx.idx (c : Ctx) (g : Nat) (v : AV) (fl : Bool) : Nat :=
  (findA c.dom[g]! (v, fl)).getD 0

/-- The abstract value of `v` in guard `g`. -/
def Ctx.av (c : Ctx) (g : Nat) : Option Val → AV
  | none => .undef
  | some v => if (findA c.dom[g]! (.val v, false)).isSome then .val v else .any

/-- The entries `(v, fl)` for each flag `fl` of an entry in `pv`. -/
def Ctx.withVal (c : Ctx) (g pv : Nat) (v : AV) : Nat :=
  let fm := c.flagM[g]!
  let f := if pv &&& fm != 0 then bit (c.idx g v true) else 0
  if andNot pv fm != 0 || f == 0 then f ||| bit (c.idx g v false) else f

def init (c : Ctx) : Abs :=
  { defs := 0, ge := c.dom.map fun _ => { pv := bit 0, ex := #[] } }

/-- Removes `undef` from the values `pv` of a guard register that is in
`defs`, and adds a guard register without `undef` to `defs`. -/
@[inline] def normReg (c : Ctx) (g pv defs : Nat) (changed : Bool) : Nat × Nat × Bool :=
  match c.guards[g]! with
  | .reg r =>
    let um := c.undefM[g]!
    if tb defs r then (andNot pv um, defs, changed)
    else if pv != 0 && pv &&& um == 0 then (pv, defs ||| bit r, true)
    else (pv, defs, changed)
  | _ => (pv, defs, changed)

/-- `(present, m)`: the entries of `pv` that have a pair in `ex`, and the meet
of the `ex` values of these entries. -/
def meetEx (pv : Nat) (ex : Array (Nat × Nat)) : Nat × Nat :=
  ex.foldl (fun (pm : Nat × Nat) (ix : Nat × Nat) =>
    if tb pv ix.1 then (pm.1 ||| bit ix.1, if pm.1 == 0 then ix.2 else pm.2 &&& ix.2) else pm) (0, 0)

/-- One guard of one pass of `normalize`. -/
@[inline] def normGuard (c : Ctx) (st : Nat × Array GE × Bool) (g : Nat) : Option (Nat × Array GE × Bool) :=
  let (defs, ge, changed) := st
  let e := ge[g]!
  let (pv, defs, changed) := normReg c g e.pv defs changed
  if pv == 0 then none else
  -- The meet of `ex` over `pv` is not zero only when each entry of `pv` is in `ex`.
  let (present, m) := meetEx pv e.ex
  let (defs, changed) := if present == pv && !subset m defs then (defs ||| m, true) else (defs, changed)
  some (defs, if pv != e.pv then ge.set! g { e with pv } else ge, changed)

/-- One pass of `normalize` over the `k` guards from `g`. -/
def normPass (c : Ctx) : Nat → Nat → Nat → Array GE → Bool → Option (Nat × Array GE × Bool)
  | 0, _, defs, ge, changed => some (defs, ge, changed)
  | k + 1, g, defs, ge, changed =>
    match normGuard c (defs, ge, changed) g with
    | none => none
    | some (defs, ge, changed) => normPass c k (g + 1) defs ge changed

def normLoop (c : Ctx) : Nat → Nat → Array GE → Option (Nat × Array GE)
  | 0, defs, ge => some (defs, ge)
  | f + 1, defs, ge =>
    match normPass c ge.size 0 defs ge false with
    | none => none
    | some (defs, ge, changed) => if changed then normLoop c f defs ge else some (defs, ge)

/-- Moves the facts that each guard implies into `defs`, and removes `undef`
from a guard register that is defined. `none` means no store matches. Each
pass that changes `defs` adds a register, so `nregs + 2` passes are enough. -/
def normalize (c : Ctx) (a : Abs) : Option Abs := do
  let (defs, ge) ← normLoop c (c.nregs + 2) a.defs a.ge
  let keep (pv : Nat) (ix : Nat × Nat) : Option (Nat × Nat) :=
    let y := andNot ix.2 defs
    if tb pv ix.1 && y != 0 then some (ix.1, y) else none
  let clean (e : GE) : GE :=
    if e.ex.all (fun (i, x) => tb e.pv i && x &&& defs == 0) then e
    else { e with ex := e.ex.filterMap (keep e.pv) }
  let same := ge.all fun e => e.ex.all fun (i, x) => tb e.pv i && x &&& defs == 0
  return { defs, ge := if same then ge else ge.map clean }

def setGuard (a : Abs) (g pv : Nat) : Abs :=
  { a with ge := a.ge.set! g { pv, ex := #[] } }

def defReg (c : Ctx) (a : Abs) (r : Nat) : Abs :=
  let a := { a with defs := a.defs ||| bit r }
  match c.gOf (.reg r) with
  | some g => setGuard a g (c.withVal g a.ge[g]!.pv .any)
  | none => a

/-- Register `d` gets a value that is defined when all `srcs` are defined. -/
def deriveReg (c : Ctx) (a : Abs) (d : Nat) (srcs : List Nat) : Abs :=
  if srcs.all (tb a.defs) then defReg c a d
  else
    -- An entry without `ex` does not define all `srcs`, so it stays without `ex`.
    let upd (ix : Nat × Nat) : Option (Nat × Nat) :=
      let (i, x) := ix
      if srcs.all (tb (a.defs ||| x)) then some (i, x ||| bit d)
      else let y := andNot x (bit d); if y == 0 then none else some (i, y)
    let ge := a.ge.mapIdx fun h e =>
      if c.guards[h]! == .reg d then e else { e with ex := e.ex.filterMap upd }
    let a := { defs := andNot a.defs (bit d), ge }
    match c.gOf (.reg d) with
    | some g =>
      let pv := a.ge[g]!.pv
      setGuard a g (c.withVal g pv .undef ||| c.withVal g pv .any)
    | none => a

/-- The entry in guard `g` for a value that matches `v` in another guard. -/
def Ctx.conv (c : Ctx) (g : Nat) : AV → AV
  | .val x => c.av g (some x)
  | v => v

/-- Register `d` gets the value of register `s`. When `s` is a defined guard
register and `d` is a guard register, `d` gets the values of `s`. -/
def copyReg (c : Ctx) (a : Abs) (d s : Nat) : Abs :=
  match c.gOf (.reg s), c.gOf (.reg d) with
  | some gs, some gd =>
    if tb a.defs s then
      let old := a.ge[gd]!.pv
      let pv := (entries c.dom[gs]! a.ge[gs]!.pv).foldl
        (fun pv i => pv ||| c.withVal gd old (c.conv gd c.dom[gs]![i]!.1)) 0
      setGuard { a with defs := a.defs ||| bit d } gd pv
    else deriveReg c a d [s]
  | _, _ => deriveReg c a d [s]

def setLoc (c : Ctx) (a : Abs) (l : Loc) (v : Option Val) : Abs :=
  let a := match l, v with
    | .reg r, some _ => { a with defs := a.defs ||| bit r }
    | .reg r, none =>
      { defs := andNot a.defs (bit r),
        ge := a.ge.map fun e => { e with ex := e.ex.filterMap fun (i, x) =>
          let y := andNot x (bit r); if y == 0 then none else some (i, y) } }
    | _, _ => a
  match l, c.gOf l with
  | .ended _, some g =>
    -- Keep the value part of each entry and set the flag part. The new entry
    -- `j` implies the meet of `ex` over the old entries that map to `j`.
    let d := c.dom[g]!
    let e := a.ge[g]!
    let fl := v.isSome
    let pv := (entries d e.pv).foldl (fun pv i => pv ||| bit (c.idx g d[i]!.1 fl)) 0
    let ex := (e.ex.filter (·.1 < d.size)).map fun (i, x) =>
      let (val, f) := d[i]!
      let o := c.idx g val (!f)
      (c.idx g val fl, if tb e.pv o then x &&& exGet e.ex o else x)
    { a with ge := a.ge.set! g { pv, ex := exOf ex } }
  | .reg _, some g => setGuard a g (c.withVal g a.ge[g]!.pv (c.av g v))
  | _, some g => setGuard a g (bit (c.idx g (c.av g v) false))
  | _, none => a

def mayHoldV (cd : Cond) : AV → Bool
  | .undef => cd.on none
  | .any => match cd with
    | .flagUnset _ => false
    | _ => true
  | .val v => cd.on (some v)

/-- The entries of guard `g` where `cd` can hold. A condition on `ended r`
reads the flag part of the entry. -/
def condMask (c : Ctx) (g : Nat) (cd : Cond) : Nat :=
  match cd with
  | .flagSet (.ended _) => c.flagM[g]!
  | .flagUnset (.ended _) => andNot c.fullM[g]! c.flagM[g]!
  | _ => maskOf c.dom[g]! (mayHoldV cd ·.1)

/-- The condition that holds exactly when `cd` does not hold. -/
def _root_.Vdbe.Cond.neg? : Cond → Option Cond
  | .flagSet l => some (.flagUnset l)
  | .flagUnset l => some (.flagSet l)
  | _ => none

/-- `some true` when `cd` holds in each store of `a`, `some false` when it
holds in none of them. -/
def condSure (c : Ctx) (a : Abs) (cd : Cond) : Option Bool :=
  match cd.loc with
  | none => some true
  | some l => match c.gOf l with
    | none => none
    | some g =>
      let pv := a.ge[g]!.pv
      if pv &&& condMask c g cd == 0 then some false
      else match cd.neg? with
        | some n => if pv &&& condMask c g n == 0 then some true else none
        | none => none

/-- Adds the entry of `v` to the guard of `l`, for an operation that can keep
`l` or store `v` in it. -/
def widen (c : Ctx) (a : Abs) (l : Loc) (v : Option Val) : Abs :=
  match c.gOf l with
  | none => a
  | some g => setGuard a g (a.ge[g]!.pv ||| bit (c.idx g (c.av g v) false))

/-- Applies one operation. Returns `(pc, r)` for a sink that may read an
undefined register `r`, and then assumes that `r` is defined. -/
def applyOp (c : Ctx) (pc : Nat) (a : Abs) : Op → Option Abs × List (Nat × Nat)
  | .sink r =>
    if tb a.defs r then (some a, [])
    else match normalize c a with
      | none => (none, [])
      | some a =>
        if tb a.defs r then (some a, [])
        else (some { a with defs := a.defs ||| bit r }, [(pc, r)])
  | .write r | .dec r _ => (some (defReg c a r), [])
  | .derive d srcs => (some (deriveReg c a d srcs), [])
  | .copy d s => (some (copyReg c a d s), [])
  | .set l v => (some (setLoc c a l v), [])
  | .when cs l v =>
    let r := cs.map (condSure c a)
    if r.any (· == some false) then (some a, [])
    else if r.all (· == some true) then (some (setLoc c a l v), [])
    else match l with
      | .once _ | .cur _ _ => (some (widen c a l v), [])
      -- The decoder makes no such operation on a register, so the error
      -- rejects the program.
      | .reg _ | .ended _ => (some a, [(pc, c.nregs)])
  | .clearOnce lo hi =>
    (some { a with ge := a.ge.mapIdx fun g e => match c.guards[g]! with
      | .once p => if lo < p && p < hi then { pv := bit 0, ex := #[] } else e
      | _ => e }, [])

def applyOps (c : Ctx) (pc : Nat) (a : Abs) : List Op → Option Abs × List (Nat × Nat)
  | [] => (some a, [])
  | o :: os => match applyOp c pc a o with
    | (some a, e1) => let r := applyOps c pc a os; (r.1, e1 ++ r.2)
    | (none, e1) => (none, e1)

def refine (c : Ctx) (a : Abs) (cd : Cond) : Option Abs :=
  match cd.loc with
  | none => some a
  | some l => match c.gOf l with
    | none => some a
    | some g =>
      let e := a.ge[g]!
      normalize c { a with ge := a.ge.set! g { e with pv := e.pv &&& condMask c g cd } }

abbrev Succs := List (Nat × Abs) × List (Nat × Nat)

/-- The entries of guard `g` that a dynamic jump does not need to split again:
`a` and `prev` are equal except that `a` has more entries for `g`. -/
def oldEntries (a : Abs) (g : Nat) : Option Abs → Nat
  | none => 0
  | some p =>
    let ea := a.ge[g]!
    let ep := p.ge[g]!
    let same := p.defs == a.defs && subset ep.pv ea.pv &&
      ep.ex.all (fun (i, x) => exGet ea.ex i == x) &&
      ea.ex.all (fun (i, x) => !tb ep.pv i || exGet ep.ex i == x) &&
      (List.range a.ge.size).all fun h => h == g || a.ge[h]! == p.ge[h]!
    if same then ep.pv else 0

/-- One entry `i` of the guard `g` of a dynamic jump. -/
def dynEntry (c : Ctx) (pc : Nat) (a1 : Abs) (g r : Nat) (off : Int) (ops : List Op)
    (i : Nat) : Except String Succs :=
  let x := exGet a1.ge[g]!.ex i
  let one : GE := { pv := bit i, ex := if x == 0 then #[] else #[(i, x)] }
  match normalize c { a1 with ge := a1.ge.set! g one } with
  | none => .ok ([], [])
  | some a2 =>
    let (o, es) := applyOps c pc a2 ops
    match c.dom[g]![i]!.1 with
    | .val (.int k) =>
      if k + off < 0 then .error s!"dyn: negative target at pc {pc}"
      else .ok ((match o.bind (normalize c) with | some a4 => [((k + off).toNat, a4)] | none => []), es)
    | .any => .error s!"dyn: unknown value of r{r} at pc {pc}"
    | _ => .ok ([], es)

def concatS (rs : List Succs) : Succs := (rs.flatMap (·.1), rs.flatMap (·.2))

/-- The successors of one branch and the sink errors. With `prev`, the state
of an earlier visit, a dynamic jump splits only the new entries. -/
def stepBranch (c : Ctx) (pc : Nat) (a : Abs) (prev : Option Abs) (b : Branch) :
    Except String Succs :=
  match refine c a b.cond with
  | none => .ok ([], [])
  | some a1 =>
    match b.tgt with
    | .halt => .ok ([], (applyOps c pc a1 b.ops).2)
    | .pc n =>
      let (o, es) := applyOps c pc a1 b.ops
      .ok ((match o.bind (normalize c) with | some a4 => [(n, a4)] | none => []), es)
    | .dyn r off =>
      match c.gOf (.reg r) with
      | none => .error s!"dyn: no guard at pc {pc}"
      | some g =>
        concatS <$> (entries c.dom[g]! (andNot a1.ge[g]!.pv (oldEntries a g prev))).mapM
          (dynEntry c pc a1 g r off b.ops)

/-- The successors of all branches at `pc` and the sink errors. An error string
means that the decider cannot follow a dynamic jump. `search` passes `prev`;
`checkInv` does not. -/
def step (c : Ctx) (pc : Nat) (a : Abs) (bs : Array Branch) (prev : Option Abs := none) :
    Except String Succs :=
  concatS <$> bs.toList.mapM (stepBranch c pc a prev)

/-- `leq a b`: each store in `a` is in `b`. An entry of `a` without `ex` in `b`
needs only `b.defs ⊆ a.defs`. -/
def leq (a b : Abs) : Bool :=
  subset b.defs a.defs && a.ge.isEqv b.ge fun ea eb =>
    subset ea.pv eb.pv && eb.ex.all fun (i, x) =>
      subset x a.defs || !tb ea.pv i || subset x (a.defs ||| exGet ea.ex i)

def joinGE (ad bd defs : Nat) (ea eb : GE) : GE :=
  let pv := ea.pv ||| eb.pv
  let onlyA := andNot ea.pv eb.pv
  let onlyB := andNot eb.pv ea.pv
  -- An entry not listed here has `ex = 0` after the join.
  let cand := ea.ex.map (·.1) ++ eb.ex.map (·.1) ++
    (if subset ad bd then #[] else bits onlyA) ++ (if subset bd ad then #[] else bits onlyB)
  let imp (d : Nat) (e : GE) (i : Nat) : Nat := d ||| exGet e.ex i
  let ex := cand.map fun i =>
    let x := if tb onlyA i then imp ad ea i
      else if tb onlyB i then imp bd eb i
      else imp ad ea i &&& imp bd eb i
    (i, andNot x defs)
  { pv, ex := exOf ex }

def join (a b : Abs) : Abs :=
  let defs := a.defs &&& b.defs
  { defs, ge := a.ge.zipWith (joinGE a.defs b.defs defs) b.ge }

/-- The invariant: for each pc, a list of abstract states. A store at `pc` is
in the invariant when it is in one of the states. -/
abbrev Inv := Array (Array Abs)

/-- For each pc, the return guards of the subroutines that contain it, the
smallest subroutine first.
The subroutine of register `r` is the set of pcs that a call (a jump that
stores a constant in the guard register `r`) reaches before a dynamic jump on
`r`. A nested call and a dynamic jump on another register go on at the next pc,
and a branch on an ended coroutine is not followed. This is a heuristic for
`addState`: it is not trusted. -/
def retKeys (c : Ctx) (p : Program) : Array (Array Nat) := Id.run do
  let n := p.code.size
  let isCall (b : Branch) (r : Nat) : Bool := b.ops.any fun
    | .set (.reg r') (some (.int _)) => r' == r
    | _ => false
  let dynOn (b : Branch) (r : Nat) : Bool := match b.tgt with
    | .dyn r' _ => r' == r
    | _ => false
  let mut resume : Std.HashMap Nat (List Nat) := {}
  for m in [1:n] do
    for b in p.code[m - 1]! do
      if let .dyn r' _ := b.tgt then resume := resume.insert r' (m :: resume.getD r' [])
  let mut regions : Array (Nat × Nat × Array Bool) := #[]
  for g in [0:c.guards.size] do
    let .reg r := c.guards[g]! | continue
    if !p.code.any (·.any (dynOn · r)) then continue
    let mut seen := Array.replicate n false
    let mut stack : List Nat := []
    for bs in p.code do
      for b in bs do
        if let .pc m := b.tgt then
          if isCall b r then stack := m :: stack
    let mut size := 0
    while true do
      let u :: rest := stack | break
      stack := rest
      if u ≥ n || seen[u]! then continue
      seen := seen.set! u true
      size := size + 1
      let bs := p.code[u]!
      if bs.any (dynOn · r) then continue
      for b in bs do
        if b.cond matches .flagSet (.ended _) then continue
        match b.tgt with
        | .pc m => stack := (if b.ops.any (fun o => match o with
            | .set (.reg r') (some (.int _)) => r' != r && (c.gOf (.reg r')).isSome
            | _ => false) then u + 1 else m) :: stack
        | .dyn r' _ =>
          -- Another subroutine or a coroutine goes on at the next pc, and a
          -- `Yield` can also go to the pc after another `Yield` on `r'`.
          stack := (u + 1) :: resume.getD r' [] ++ stack
        | .halt => pure ()
    regions := regions.push (g, size, seen)
  return (Array.range n).map fun t =>
    ((regions.filter (·.2.2[t]!)).qsort (·.2.1 < ·.2.1)).map (·.1)

/-- Adds `b` to the states `ds`. Returns `none` when `ds` already covers `b`.
The search keeps one state for each set of values of the guards, because a
join loses the relations between guards. It joins `b` into the state with the
same values. When there are `cap` states, it joins `b` only into the states
that are in the same call as `b`: the innermost subroutine of `key` (the
return guards of `retKeys`) whose guard holds only return addresses is the
same, with the same addresses. A join of states of different calls loses the
facts that hold only for one caller, and the return then reads them on the
wrong path. When `nullM` is not empty, a guard that holds only NULL also
selects the call: the code runs inline, and a join with the states of a call
loses the facts of the inline code.
When no state has these values, it adds `b` while there are fewer than
`4 * cap` states, else it joins all states. With `near`, it joins `b` only
into the state whose guards differ from those of `b` in the fewest places.
This keeps the relations of the other states, but the search can need more
steps. It never joins `b` into a state whose values differ from those of `b` in
a guard of `split`; when no state has the same values in these guards, it adds
`b`. `split` is the bitset of the guards that `haltCert` keeps apart. -/
def addState (c : Ctx) (intM nullM : Array Nat) (cap : Nat) (near : Bool) (key : Array Nat)
    (split : Nat) (ds : Array Abs) (b : Abs) : Option (Array Abs) :=
  let nj (x y : Abs) : Abs := (normalize c (join x y)).getD (join x y)
  let same (x : Abs) : Bool := x.ge.isEqv b.ge fun e f => e.pv == f.pv
  let sameSplit (x : Abs) : Bool := split == 0 ||
    (bits split).all fun g => x.ge[g]!.pv == b.ge[g]!.pv
  -- The innermost subroutine whose guard holds only return addresses (it is
  -- surely called) or only the values of `nullM` (it surely runs inline).
  let active (x : Abs) : Option (Nat × Nat) := key.findSome? fun g =>
    let pv := x.ge[g]!.pv
    if subset pv intM[g]! || subset pv nullM[g]! then some (g, pv) else none
  match ds.findIdx? same with
  | some j => if leq b ds[j]! then none else some (ds.set! j (nj ds[j]! b))
  | none =>
    if ds.any (leq b ·) then none
    else if ds.size < cap then some (ds.push b)
    else
      let ab := active b
      let ks := ds.map fun x => active x == ab
      let anyK := ks.any id
      if !anyK && ds.size < 4 * cap then some (ds.push b)
      else
        let inPart (i : Nat) : Bool := (!anyK || ks[i]!) && sameSplit ds[i]!
        if !(List.range ds.size).any inPart then some (ds.push b)
        else if !near then Id.run do
          let mut rest := #[]
          let mut acc := b
          for h : i in [0:ds.size] do
            if inPart i then acc := nj acc ds[i] else rest := rest.push ds[i]
          return some (rest.push acc)
        else
          let dist (x : Abs) : Nat := Id.run do
            let mut k := 0
            for h : i in [0:x.ge.size] do
              if x.ge[i].pv != b.ge[i]!.pv then k := k + 1
            return k
          let is := (List.range ds.size).filter inPart
          let j := is.foldl (fun j i => if dist ds[i]! < dist ds[j]! then i else j) (is.headD 0)
          some (ds.set! j (nj ds[j]! b))

/-- The fixpoint search. It is not trusted. It visits the lowest dirty pc
first. `fuel` limits the work: each step costs `1 + c.guards.size / 4`, and each
new state costs the number of states that `addState` compares it with. The
search returns the invariant, or an error, with the fuel that is left. `mul` scales the
number of states for each pc. `near` selects the join of `addState`. With
`nullKey`, `addState` also uses a return guard that holds only NULL as the call
of a state. -/
def search (fuel : Nat) (mul : Nat) (c : Ctx) (p : Program) (near : Bool := false)
    (nullKey : Bool := false) (split : Nat := 0) :
    Except (String × Nat) (Inv × Nat) := do
  let n := p.code.size
  let mut inv : Inv := Array.replicate n #[]
  if n == 0 then return (inv, fuel)
  if let some a0 := normalize c (init c) then inv := inv.set! 0 #[a0]
  -- A dynamic jump can need one state for each return address.
  let dynCap := c.dom.foldl (fun m d => max m d.size) 0 + 8
  let caps := p.code.map fun bs => if bs.any (·.tgt matches .dyn _ _) then dynCap * mul else 8 * mul
  let keys := retKeys c p
  let intM := c.dom.map fun d => maskOf d (·.1 matches .val (.int _))
  let nullM := c.dom.map fun d => if nullKey then maskOf d (·.1 == .val .null) else 0
  -- The states of each pc that `step` already used.
  let mut last : Inv := Array.replicate n #[]
  let mut wl : Std.TreeSet Nat compare := Std.TreeSet.empty.insert 0
  -- A limit on the number of steps of one search. A FULL JOIN of eight tables
  -- with `unpos` flags on each cursor needs more than 200 steps for each pc.
  let mut budget := 400 * n + 1000
  let mut fuel := fuel
  -- A step with few guards also has fixed costs, so a guard counts as 1/4.
  let cost := 1 + c.guards.size / 4
  while true do
    let some pc := wl.min? | break
    wl := wl.erase pc
    let ds := inv[pc]!
    let olds := last[pc]!
    last := last.set! pc ds
    for j in [0:ds.size] do
      let a := ds[j]!
      let prev := olds[j]?
      if prev == some a then continue
      if budget == 0 then throw ("budget", fuel)
      budget := budget - 1
      if fuel < cost then throw ("fuel", 0)
      fuel := fuel - cost
      let (ss, _) ← match step c pc a p.code[pc]! prev with
        | .ok r => pure r
        | .error e => throw (e, fuel)
      for (t, b) in ss do
        if t ≥ n then continue
        fuel := fuel - min fuel inv[t]!.size
        if let some ds' := addState c intM nullM caps[t]! near keys[t]! split inv[t]! b then
          inv := inv.set! t ds'
          wl := wl.insert t
  return (inv, fuel)

/-- The well-formedness of guard `g`: the facts about the context that the
proof uses. -/
def wfGuard (c : Ctx) (p : Program) (g : Nat) : Bool :=
  let d := c.dom[g]!
  c.gOf c.guards[g]! == some g &&
  d[0]? == some (.undef, false) && (findA d (.any, false)).isSome &&
  (List.range d.size).all (fun i => findA d d[i]! == some i) &&
  c.undefM[g]! == maskOf d (·.1 == .undef) && c.flagM[g]! == maskOf d (·.2) &&
  c.fullM[g]! == bit d.size - 1 &&
  match c.guards[g]! with
  | .reg r => decide (r < p.nregs) &&
    (List.range d.size).all fun i => (findA d (d[i]!.1, !d[i]!.2)).isSome
  | .ended _ => false
  | .once _ => true
  | .cur _ _ => true

def Ctx.wf (c : Ctx) (p : Program) : Bool :=
  c.all == bit p.nregs - 1 && c.dom.size == c.guards.size &&
  (List.range c.guards.size).all (wfGuard c p)

def covered (inv : Inv) (n : Nat) (tb : Nat × Abs) : Bool :=
  decide (tb.1 ≥ n) || inv[tb.1]!.any (leq tb.2 ·)

def checkPc (c : Ctx) (p : Program) (inv : Inv) (pc : Nat) : Bool :=
  inv[pc]!.all fun a =>
    match step c pc a p.code[pc]! with
    | .ok (ss, es) => es.isEmpty && ss.all (covered inv p.code.size)
    | .error _ => false

/-- The trusted check of an invariant: no sink errors, and the invariant is
inductive. -/
def checkInv (c : Ctx) (p : Program) (inv : Inv) : Bool :=
  p.code.size == 0 ||
    (inv.size == p.code.size && inv[0]!.any (leq (init c) ·) &&
      (List.range p.code.size).all (checkPc c p inv))

/-- The trusted check. `Vdbe.Sound.checkCert_sound` proves that `true` implies
`Safe p`, for each context and each invariant. -/
def checkCert (p : Program) (c : Ctx) (inv : Inv) : Bool :=
  c.wf p && checkInv c p inv

/-- The rank of one state of the invariant. The measure of a concrete state
is `(lvl, the value of the counter, rank)` in lexicographic order. -/
structure Rank where
  lvl : Nat := 0
  /-- `r + 1` when the state counts down register `r`, else `0`. -/
  ctr : Nat := 0
  rank : Nat
  deriving Repr, Inhabited

/-- `o` subtracts at least 1 from register `r`. -/
def decOf (r : Nat) : Op → Bool
  | .dec r' d => r' == r && decide (d ≥ 1)
  | _ => false

/-- The operations subtract at least 1 from register `r`, and no other
operation changes `r`. -/
def lowers (r : Nat) : List Op → Bool
  | [] => false
  | o :: os => (decOf r o && !os.any (Op.writesReg r)) || (!o.writesReg r && lowers r os)

/-- The branch runs only when `r` holds an integer above 0, and it makes `r`
smaller: the jump of `IfPos` with `decrement_by` above 0. -/
def lowersBy (r : Nat) (b : Branch) : Bool :=
  (match b.cond with
    | .pos r' => r' == r
    | _ => false) && lowers r b.ops

/-- A step of branch `b` from a state with rank `q` to a state with rank `q'`
makes the measure smaller: the level is smaller; or the level and the counter
are the same, and `b` makes the counter smaller; or the level and the counter
are the same, `b` does not change the counter, and the rank is smaller. -/
def edgeOk (b : Branch) (q q' : Rank) : Bool :=
  decide (q'.lvl < q.lvl) ||
    (q'.lvl == q.lvl && q'.ctr == q.ctr &&
      ((decide (q'.rank < q.rank) && (q.ctr == 0 || !b.ops.any (Op.writesReg (q.ctr - 1)))) ||
        (q.ctr != 0 && lowersBy (q.ctr - 1) b)))

/-- Successor `tb` of a step of branch `b` from a state with rank `q` is out
of the program, or a state of the invariant at `tb.1` covers it and `edgeOk`
holds for its rank. -/
def rankOk (inv : Inv) (rk : Array (Array Rank)) (n : Nat) (b : Branch) (q : Rank)
    (tb : Nat × Abs) : Bool :=
  decide (tb.1 ≥ n) || (List.range inv[tb.1]!.size).any fun j =>
    leq tb.2 inv[tb.1]![j]! && edgeOk b q rk[tb.1]![j]!

/-- The trusted check of a rank certificate: `rk[pc][i]` is the rank of the
state `inv[pc][i]`. Each step of a branch `b` with `w b = false` makes the
measure smaller. So a run without steps that consume fuel (`StepW w`) is
finite. -/
def checkRank (w : Branch → Bool) (c : Ctx) (p : Program) (inv : Inv) (rk : Array (Array Rank)) :
    Bool :=
  (List.range p.code.size).all fun pc =>
    (List.range inv[pc]!.size).all fun i =>
      p.code[pc]!.toList.all fun b =>
        w b || match stepBranch c pc inv[pc]![i]! none b with
          | .ok (ss, es) => es.isEmpty && ss.all (rankOk inv rk p.code.size b rk[pc]![i]!)
          | .error _ => false

/-- The trusted check of termination. `Vdbe.Sound.checkHalt_sound` proves
that `true` with `w = Branch.fuel` implies `Halts p`, and
`Vdbe.Sound.checkHaltOut_sound` proves that `true` with `w = Branch.fuelOut`
implies `HaltsOut p`. -/
def checkHalt (w : Branch → Bool) (p : Program) (c : Ctx) (inv : Inv) (rk : Array (Array Rank)) :
    Bool :=
  checkCert p c inv && checkRank w c p inv rk

/-- Not trusted: the ranks of a graph with the strongly connected components
of `adj`. The level of a node is the index of its component. Tarjan's
algorithm gives the components in reverse topological order, so an edge to
another component goes to a smaller level. A component with a cycle needs a
counter register `r`: the edges that lower `r` (`lowersBy`) can close a cycle,
and each other edge of the component must not change `r` and must not close a
cycle. The rank is the length of the longest path without the edges that lower
`r`. `edge u k` is the branch of edge `k` of node `u`. Returns `none` when a
component has no such register. -/
def ctrRanks (adj : Array (Array Nat)) (edge : Nat → Nat → Branch) : Option (Array Rank) :=
  Id.run do
  let m := adj.size
  -- Tarjan's algorithm. `index` and `low` hold the index plus 1; 0 is not visited.
  let mut index : Array Nat := Array.replicate m 0
  let mut low : Array Nat := Array.replicate m 0
  let mut onStack : Array Bool := Array.replicate m false
  let mut sstack : Array Nat := #[]
  let mut comp : Array Nat := Array.replicate m 0
  let mut comps : Array (Array Nat) := #[]
  let mut counter := 1
  for root in [0:m] do
    if index[root]! != 0 then continue
    index := index.set! root counter
    low := low.set! root counter
    counter := counter + 1
    sstack := sstack.push root
    onStack := onStack.set! root true
    let mut call : Array (Nat × Nat) := #[(root, 0)]
    while !call.isEmpty do
      let (u, k) := call.back!
      if k < adj[u]!.size then
        call := call.set! (call.size - 1) (u, k + 1)
        let v := adj[u]![k]!
        if index[v]! == 0 then
          index := index.set! v counter
          low := low.set! v counter
          counter := counter + 1
          sstack := sstack.push v
          onStack := onStack.set! v true
          call := call.push (v, 0)
        else if onStack[v]! then
          low := low.set! u (min low[u]! index[v]!)
      else
        call := call.pop
        if let some (w, _) := call.back? then
          low := low.set! w (min low[w]! low[u]!)
        if low[u]! == index[u]! then
          let mut cs : Array Nat := #[]
          let mut go := true
          while go do
            let some x := sstack.back? | go := false
            sstack := sstack.pop
            onStack := onStack.set! x false
            comp := comp.set! x comps.size
            cs := cs.push x
            if x == u then go := false
          comps := comps.push cs
  let mut out : Array Rank := Array.replicate m { rank := 0 }
  for h : ci in [0:comps.size] do
    let cs := comps[ci]
    for u in cs do out := out.set! u { lvl := ci, rank := 0 }
    -- The edges inside the component: (from, edge index, to).
    let mut inner : Array (Nat × Nat × Nat) := #[]
    for u in cs do
      for k in [0:adj[u]!.size] do
        let v := adj[u]![k]!
        if comp[v]! == ci then inner := inner.push (u, k, v)
    if inner.isEmpty then continue
    let mut cands : Array Nat := #[]
    for (u, k, _) in inner do
      if let .pos r := (edge u k).cond then
        if lowersBy r (edge u k) && !cands.contains r then cands := cands.push r
    let mut found := false
    for r in cands do
      if found then break
      if !inner.all fun (u, k, _) =>
          lowersBy r (edge u k) || !(edge u k).ops.any (Op.writesReg r) then continue
      -- The longest path over the edges that do not lower `r`. Depth-first
      -- search: 1 is on the stack, 2 is done.
      let mut sub : Std.HashMap Nat (Array Nat) := {}
      for (u, k, v) in inner do
        if !lowersBy r (edge u k) then sub := sub.insert u ((sub.getD u #[]).push v)
      let mut color : Std.HashMap Nat Nat := {}
      let mut rank : Std.HashMap Nat Nat := {}
      let mut cyc := false
      for root in cs do
        if cyc then break
        if color.getD root 0 != 0 then continue
        color := color.insert root 1
        let mut stack : Array (Nat × Nat) := #[(root, 0)]
        while !stack.isEmpty && !cyc do
          let (u, k) := stack.back!
          let es := sub.getD u #[]
          if k < es.size then
            stack := stack.set! (stack.size - 1) (u, k + 1)
            let v := es[k]!
            let cv := color.getD v 0
            if cv == 1 then cyc := true
            else if cv == 0 then
              color := color.insert v 1
              stack := stack.push (v, 0)
          else
            stack := stack.pop
            color := color.insert u 2
            rank := rank.insert u (es.foldl (fun q v => max q (rank.getD v 0 + 1)) 0)
      if cyc then continue
      for u in cs do out := out.set! u { lvl := ci, ctr := r + 1, rank := rank.getD u 0 }
      found := true
    if !found then return none
  return some out

/-- Not trusted: computes a rank certificate for `checkRank`. The graph has a
node for each state of `inv` and an edge for each step of a branch `b` with
`w b = false`, to the first state that covers the successor. The rank of a node is
the length of the longest path from it. When the graph has a cycle, `ctrRanks`
looks for counter registers. When it fails, the error has the pcs of the cycle. -/
def rankSearch (w : Branch → Bool) (c : Ctx) (p : Program) (inv : Inv) :
    Except (List Nat) (Array (Array Rank)) :=
  Id.run do
  let n := p.code.size
  let mut base : Array Nat := #[]
  let mut pcOf : Array Nat := #[]
  for pc in [0:n] do
    base := base.push pcOf.size
    for _ in inv[pc]! do pcOf := pcOf.push pc
  let m := pcOf.size
  let mut adj : Array (Array Nat) := Array.replicate m #[]
  -- The index of the branch of each edge.
  let mut bix : Array (Array Nat) := Array.replicate m #[]
  for pc in [0:n] do
    for i in [0:inv[pc]!.size] do
      let mut es : Array Nat := #[]
      let mut bs : Array Nat := #[]
      for bi in [0:p.code[pc]!.size] do
        let b := p.code[pc]![bi]!
        if w b then continue
        let .ok (ss, _) := stepBranch c pc inv[pc]![i]! none b | return .error [pc]
        for (t, a') in ss do
          if t ≥ n then continue
          match inv[t]!.findIdx? (leq a' ·) with
          | some j => es := es.push (base[t]! + j); bs := bs.push bi
          | none => return .error [pc, t]
      adj := adj.set! (base[pc]! + i) es
      bix := bix.set! (base[pc]! + i) bs
  let cert (rank : Array Rank) : Array (Array Rank) :=
    (Array.range n).map fun pc => (Array.range inv[pc]!.size).map fun i => rank[base[pc]! + i]!
  -- Depth-first search: 1 is on the stack, 2 is done.
  let mut color : Array Nat := Array.replicate m 0
  let mut rank : Array Nat := Array.replicate m 0
  for root in [0:m] do
    if color[root]! != 0 then continue
    color := color.set! root 1
    let mut stack : Array (Nat × Nat) := #[(root, 0)]
    while !stack.isEmpty do
      let (u, k) := stack.back!
      if k < adj[u]!.size then
        stack := stack.set! (stack.size - 1) (u, k + 1)
        let v := adj[u]![k]!
        if color[v]! == 1 then
          let edge (u k : Nat) : Branch := p.code[pcOf[u]!]![bix[u]![k]!]!
          if let some rs := ctrRanks adj edge then return .ok (cert rs)
          let path := stack.map (·.1)
          let from_ := (path.findIdx? (· == v)).getD 0
          return .error ((path.extract from_ path.size).toList.map (pcOf[·]!))
        if color[v]! == 0 then
          color := color.set! v 1
          stack := stack.push (v, 0)
      else
        stack := stack.pop
        color := color.set! u 2
        rank := rank.set! u (adj[u]!.foldl (fun r v => max r (rank[v]! + 1)) 0)
  return .ok (cert (rank.map ({ rank := · })))

/-- Not trusted: the sink errors of an invariant, or the reason why it is not
inductive. The runner uses it only to explain a result that is not "accept". -/
def report (c : Ctx) (p : Program) (inv : Inv) : Except String (Array (Nat × Nat)) := do
  let n := p.code.size
  if n == 0 then return #[]
  if inv.size != n then throw "invariant size"
  if !inv[0]!.any (leq (init c) ·) then throw "initial state is not in the invariant"
  let mut errs : Array (Nat × Nat) := #[]
  for pc in [0:n] do
    for a in inv[pc]! do
      let (ss, es) ← step c pc a p.code[pc]!
      errs := errs ++ es.toArray
      for (t, b) in ss do
        if t ≥ n then continue
        if !inv[t]!.any (leq b ·) then throw s!"not inductive at {pc} -> {t}"
  return errs

/-- The work budget of `searchAll` for one program. -/
def defaultFuel : Nat := 400000000

def checkWith (p : Program) (t : Nat × Bool × Bool) : Bool :=
  let c := buildCtx p
  match search defaultFuel t.1 c p t.2.1 t.2.2 with
  | .ok (inv, _) => checkCert p c inv
  | .error _ => false

/-- The number of states for each pc, the `near` flag and the `nullKey` flag of
each search, in order. More guards give more states, and a join of all states
loses precision. A small number makes a search fast, and a large number makes
it precise. The second search joins only near states, for programs where a join
of all states loses a relation that the proof needs. It comes before the third
search because the third search can use all of the fuel and still fail. The
last search keeps apart the states where a return guard holds only NULL, for a
program that runs a subroutine both inline and as a call. It is last because
the extra groups of states make other programs join more states and fail. -/
def tiers : List (Nat × Bool × Bool) :=
  [(1, false, false), (16, true, false), (32, false, false), (1, false, true)]

/-- The decider: `true` means that the program is safe. It searches again
with more states when a certificate fails. -/
def check (p : Program) : Bool := tiers.any (checkWith p)

/-- The bitset of the guards that the branches at `pcs` test. -/
def cycleGuards (c : Ctx) (p : Program) (pcs : List Nat) : Nat :=
  pcs.foldl (fun m pc => (p.code[pc]?.getD #[]).foldl (fun m b =>
    (guardLocs b).foldl (fun m l => match c.gOf l with
      | some g => m ||| bit g
      | none => m) m) m) 0

/-- The result of `haltCert`. -/
structure HaltRes where
  /-- The result of the first search. -/
  first : Option (Except String Inv)
  /-- The first invariant that `checkCert` accepts. -/
  safe : Option Inv
  /-- An invariant and a rank certificate that `checkRank` accepts. -/
  cert : Option (Inv × Array (Array Rank))
  /-- The first cycle that `rankSearch` found. -/
  cycle : List Nat
  /-- The fuel that is left. -/
  fuel : Nat

/-- The number of searches of `haltCert` for one tier. -/
def haltRounds : Nat := 4

/-- Not trusted: searches for a certificate of `checkHalt` with tier `t`. When
`rankSearch` finds a cycle, the join of the search can be the cause: a flag
that holds 0 on the first pass of a loop and 1 on the second pass looks like
it can hold 0 again. Thus it searches again and keeps apart the states that
differ in a guard that a branch on the cycle tests. It stops when the cycle
adds no guard. It also searches again when `checkCert` rejects the invariant,
because the same join can cause the rejection: a constant that a branch on the
cycle tests is lost. `w` is the fuel predicate of `checkRank`. -/
def haltCert (w : Branch → Bool) (c : Ctx) (p : Program) (fuel : Nat) (t : Nat × Bool × Bool) :
    HaltRes := Id.run do
  let mut r : HaltRes := { first := none, safe := none, cert := none, cycle := [], fuel }
  let mut split := 0
  for _ in [0:haltRounds] do
    match search r.fuel t.1 c p t.2.1 t.2.2 split with
    | .error (e, l) =>
      return { r with fuel := l, first := r.first <|> some (.error e) }
    | .ok (inv, l) =>
      r := { r with fuel := l, first := r.first <|> some (.ok inv) }
      let safe := checkCert p c inv
      if safe then r := { r with safe := r.safe <|> some inv }
      match rankSearch w c p inv with
      | .ok rk =>
        return if safe && checkRank w c p inv rk then { r with cert := some (inv, rk) } else r
      | .error cy =>
        if r.cycle.isEmpty then r := { r with cycle := cy }
        let s := split ||| cycleGuards c p cy
        if s == split then return r
        split := s
  return r

def checkHaltWith (w : Branch → Bool) (p : Program) (t : Nat × Bool × Bool) : Bool :=
  let c := buildCtx p
  match (haltCert w c p defaultFuel t).cert with
  | some (inv, rk) => checkHalt w p c inv rk
  | none => false

/-- The termination decider: `true` means `Halts p`. -/
def checkHaltAll (p : Program) : Bool := tiers.any (checkHaltWith Branch.fuel p)

/-- The relaxed termination decider: `true` means `HaltsOut p`. -/
def checkHaltOutAll (p : Program) : Bool := tiers.any (checkHaltWith Branch.fuelOut p)

/-- The tiers of `searchAll` with the context `c`. -/
def searchTiers (c : Ctx) (p : Program) (fuel : Nat) (ts : List (Nat × Bool × Bool)) :
    Except String (Ctx × Inv × Bool) := Id.run do
  let mut left := fuel
  let mut first : Option (Except String (Ctx × Inv × Bool)) := none
  for t in ts do
    match search left t.1 c p t.2.1 t.2.2 with
    | .ok (inv, l) =>
      if checkCert p c inv then return .ok (c, inv, true)
      left := l
      if first.isNone then first := some (.ok (c, inv, false))
    | .error (e, l) =>
      left := l
      if first.isNone then first := some (.error e)
  return first.getD (.error "no tiers")

/-- The search with a fuel budget that all tiers share. It returns the first
certificate that `checkCert` accepts, else the result of the first search. The
flag is the result of `checkCert`, so the runner does not check again. The
result does not depend on the speed of the machine. When no tier gives a
certificate, it searches again without cursor flags, with a quarter of the
fuel. Each guard makes each step more expensive, so a program with thousands of
cursors can use all the fuel when a proof without the cursor flags is cheap. -/
def searchAll (p : Program) (fuel : Nat := defaultFuel) (ts : List (Nat × Bool × Bool) := tiers) :
    Except String (Ctx × Inv × Bool) :=
  let c := buildCtx p
  match searchTiers c p fuel ts with
  | r@(.ok (_, _, true)) => r
  | r =>
    let c0 := buildCtx p false
    if c0.guards.size == c.guards.size then r else
    match searchTiers c0 p (fuel / 4) ts with
    | r0@(.ok (_, _, true)) => r0
    | _ => r

/-- `searchAll` that also looks for a rank certificate with `haltCert`. It
goes on with the next tiers while `checkRank` rejects. The flag is the result of
`checkRank` on a certificate that `checkCert` accepts. The list is the first
cycle that `rankSearch` found. `w` is the fuel predicate of `checkRank`. -/
def searchHalt (w : Branch → Bool) (p : Program) (fuel : Nat := defaultFuel) (ts : List (Nat × Bool × Bool) := tiers) :
    Except String (Ctx × Inv × Bool) × Bool × List Nat := Id.run do
  let c := buildCtx p
  let mut left := fuel
  let mut first : Option (Except String (Ctx × Inv × Bool)) := none
  let mut safe : Option (Except String (Ctx × Inv × Bool)) := none
  let mut cycle : List Nat := []
  for t in ts do
    let r := haltCert w c p left t
    left := r.fuel
    if safe.isNone then safe := r.safe.map fun inv => .ok (c, inv, true)
    if let some (inv, _) := r.cert then return (safe.getD (.ok (c, inv, true)), true, [])
    if cycle.isEmpty then cycle := r.cycle
    if first.isNone then
      first := r.first.map fun
        | .ok inv => .ok (c, inv, false)
        | .error e => .error e
  return ((safe <|> first).getD (.error "no tiers"), false, cycle)

end Vdbe.Decider

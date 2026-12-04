/-!
# The VDBE model

A program is an array of instructions. Each instruction is a list of branches.
A branch has a condition on the state before the instruction, a list of
register operations, and a target. The database is an oracle: register writes
that read the database (`Op.write`) can store any defined value, and the
footprint opcodes can jump to each of their targets.

The state is a program counter and a store. The store maps a location to
`none` (undefined) or to a value. A location is a register, the flag "this
coroutine has ended" (`state.ended_coroutine`), the flag "this `Once` ran"
(`state.once`), or a flag of a cursor (`CurFlag`). A flag is set when it holds `some _` and clear when it holds
`none`.

`Safe p` says that no reachable state reads an undefined register in a sink.
`Halts p` says that each run is finite when the database delivers a finite
number of rows and write conflicts. `HaltsOut p` is weaker: each run is finite
when also the client reads a finite number of result rows.
-/

namespace Vdbe

/-- A defined value. `other` is each value that is not an integer or NULL. -/
inductive Val where
  | int (k : Int)
  | null
  | other
  deriving DecidableEq, Hashable, Repr, Inhabited

/-- A fact about one cursor or register that the decoder tracks. -/
inductive CurFlag where
  /-- `Next` and `Prev` on the cursor do not jump: the null row flag is set
  (execute.rs op_null_row; btree.rs next_row and
  prev_row return Empty and clear it), or the cursor kind panics in `Next`
  (execute.rs op_next). -/
  | nullRow
  /-- The b-tree of the cursor has no rows, so `Rewind` and `Last` jump
  (execute.rs op_open_ephemeral, op_open_dup). -/
  | empty
  /-- The b-tree of the cursor has a row, so `Rewind` and `Last` do not jump
  (execute.rs op_rewind and op_last jump only when the b-tree is
  empty). -/
  | nonEmpty
  /-- Register `c` (not a cursor) holds NULL from `Null` (execute.rs op_null).
  Then `AggStep` for MIN or MAX with accumulator `c` stores 0 in
  `minmax_keeps_best_reg` (execute.rs). -/
  | nullAcc
  /-- Hash table `c` (not a cursor) has no entries or does not exist, so
  `HashDistinct` on it does not jump (execute.rs op_hash_distinct creates a
  missing table, and `insert_distinct` returns false only for a duplicate,
  hash_table.rs). `HashClear` empties the table (execute.rs,
  hash_table.rs). -/
  | hashEmpty
  /-- The b-tree cursor has no saved position, no record and no `skip_advance`.
  `OpenRead` makes a new cursor in this state (execute.rs;
  btree.rs), and the jump of `Rewind` or `Last` puts the cursor in it
  (Cursors.lean gives the reason). A write through a peer cursor saves nothing in
  this state (btree.rs), and `invalidate_btree_cache` keeps it
  (btree.rs). So `rowid` reads only the null row flag and changes
  nothing (btree.rs; mvcc/cursor.rs). -/
  | unpos
  /-- Column on the ephemeral cursor gives NULL: `Next` did not find a row,
  or `Rewind` found an empty b-tree (execute.rs op_next, op_rewind,
  op_column; btree.rs next_row, rewind). -/
  | noRow
  /-- The ephemeral cursor is on a row of its b-tree, and `Column` reads that
  row (execute.rs op_next, op_rewind; btree.rs next_row, rewind). -/
  | hasRow
  /-- The ephemeral cursor is on the first row of its b-tree (execute.rs
  op_rewind; btree.rs rewind). -/
  | first
  /-- The cursor is not after its peer cursor `b` on the same b-tree. The
  position of a cursor is its rowid, and the end of the b-tree is after all
  rowids. Cursor `b` is on a row of the b-tree or at its end (execute.rs op_next,
  op_rewind, op_delete; btree.rs next_row, delete, save_context). -/
  | le (b : Nat)
  /-- The cursor and its peer cursor `b` are not on the same row (execute.rs
  op_delete; btree.rs delete). The flag of the pair `(a, b)` with `a < b` is
  at cursor `a`. -/
  | ne (b : Nat)
  /-- The ephemeral cursor deleted its row and did not move after that, and no
  other cursor wrote to the b-tree. The position of the cursor is the rowid of
  the deleted row, and `Next` goes to the first row after it (execute.rs
  op_delete, op_next; btree.rs delete, next_row). -/
  | gap
  /-- The ephemeral cursor was on a row when a peer deleted a row, and it did not
  move after that. The write saved the rowid of its row (btree.rs
  save_peer_positions, try_save_position_for_external_balance), and a later
  write does not change the saved rowid, because the cursor is not on a valid
  row. So `Next` goes to a row after the saved rowid or to the end, and never
  to a row before it (btree.rs restore_context, next). -/
  | fwd
  /-- The ephemeral cursor was on its last row L, and `Next` found no row after
  it. After that, the only writes to its b-tree were inserts of keys above each
  key in the b-tree. So L is still in the b-tree, and `Next` goes to a row after
  L or finds no row: the cursor has no record and no saved position, so `Next`
  reads the leaf of L again (btree.rs next, try_save_position_for_external_balance).
  An append to a rightmost leaf that is not the root does not change that leaf
  (btree.rs balance_quick). A peer delete can merge and free the leaf, so a delete clears
  the flag. The test
  `next_from_end_after_peer_append_goes_after_last_row` (btree.rs) checks this
  also when the inserts split the leaf or the root. -/
  | endAt
  /-- Register `c` holds a key above each key of the b-tree of the ephemeral
  cursor `q`. `NewRowid` stores the largest rowid plus 1, or 1
  for an empty b-tree (execute.rs new_rowid_inner). An ephemeral cursor is a
  `BTreeCursor` also in MVCC mode, so `NewRowid` uses this path. The random
  rowid of that function comes only when the largest rowid is `i64::MAX`, so
  the flag is set only when `anyKey` is not set: then each key came from
  `NewRowid`, and the largest key is the number of inserts. -/
  | newKey (q : Nat)
  /-- An insert into the b-tree of the ephemeral cursor `c` can have used a key
  without `newKey`. A new ephemeral b-tree has no rows (execute.rs
  op_open_ephemeral), and `OpenDup` copies the flag of the original cursor. -/
  | anyKey
  /-- The ephemeral cursor has no record and no saved position: `Next` did not
  find a row, or `Rewind` found an empty b-tree. A write through another cursor
  does not change it (btree.rs try_save_position_for_external_balance). -/
  | eof
  /-- Slot `c` can hold a cursor that is not a `NullRow` placeholder. Open opcodes
  set the flag, and `Close` clears it (execute.rs op_close). -/
  | slot
  /-- The cursor in slot `c` reaches an ephemeral b-tree with its own pager
  (execute.rs op_open_ephemeral on an empty slot, op_open_dup). -/
  | eph
  /-- The cursor in slot `c` has no rowid: `has_rowid` is false, so
  execute.rs op_insert does not read `key_reg`. -/
  | noRowid
  /-- Cursors `c` and `b` can reach the same b-tree; with `eph` on both, they do.
  Only `OpenDup` gives a cursor the ephemeral b-tree of another (execute.rs
  op_open_dup), and it sets the flag. The flag of `(a, b)`, `a < b`, is at `a`. -/
  | shr (b : Nat)
  /-- The cursor can have a saved position (btree.rs save_context: a delete, or a
  write through a peer, save_peer_positions). It gives a fact only with `eph`:
  other b-trees can have peers that the program does not see. -/
  | saved
  deriving DecidableEq, Hashable, Repr, Inhabited

inductive Loc where
  | reg (r : Nat)
  /-- `r` is in `state.ended_coroutine` (execute.rs, op_end_coroutine). -/
  | ended (r : Nat)
  /-- `p` is in `state.once` (execute.rs, op_once). -/
  | once (p : Nat)
  /-- Flag `k` of cursor `c`, or of register `c` for `nullAcc`. -/
  | cur (k : CurFlag) (c : Nat)
  deriving DecidableEq, Hashable, Repr, Inhabited

inductive Cond where
  | always
  /-- The jump of `If` (`neg = false`) or `IfNot` (`neg = true`), value.rs exec_if. -/
  | ifJump (r : Nat) (neg jin : Bool)
  /-- The fall-through of `If` / `IfNot`. -/
  | ifFall (r : Nat) (neg jin : Bool)
  | flagSet (l : Loc)
  | flagUnset (l : Loc)
  | isInt (r : Nat)
  | notInt (r : Nat)
  /-- Register `r` holds NULL: the jump of `IsNull` (execute.rs) and the
  fall-through of `NotNull` (execute.rs). -/
  | null (r : Nat)
  /-- Register `r` holds a value that is not NULL. -/
  | notNull (r : Nat)
  /-- Register `r` holds an integer above 0: the jump of `IfPos` (execute.rs
  op_if_pos). -/
  | pos (r : Nat)
  /-- Register `r` holds an integer that is not above 0: the fall-through of
  `IfPos`. -/
  | nonPos (r : Nat)
  deriving Repr, BEq, Inhabited

inductive Op where
  /-- Reads register `r`. An undefined `r` is a bug. -/
  | sink (r : Nat)
  /-- Stores any defined value in `r`. -/
  | write (r : Nat)
  /-- Stores any defined value in `dst` when all `srcs` are defined, else any
  value or `none`. -/
  | derive (dst : Nat) (srcs : List Nat)
  /-- Stores the constant `c` in `l`. -/
  | set (l : Loc) (c : Option Val)
  /-- Stores the contents of register `src` in register `dst`. -/
  | copy (dst src : Nat)
  /-- Clears each once flag `p` with `lo < p < hi` (execute.rs, op_reset_once). -/
  | clearOnce (lo hi : Nat)
  /-- Subtracts `d` from the integer in register `r` (execute.rs op_if_pos).
  When `r` does not hold an integer, it stores any defined value. -/
  | dec (r d : Nat)
  /-- Stores `c` in `l` when all conditions `cs` hold, else changes nothing. -/
  | when (cs : List Cond) (l : Loc) (c : Option Val)
  deriving Repr, BEq, Inhabited

/-- `o` can change register `a`. -/
def Op.writesReg (a : Nat) : Op → Bool
  | .write r | .derive r _ | .copy r _ | .set (.reg r) _ | .dec r _ | .when _ (.reg r) _ => r == a
  | _ => false

inductive Target where
  | pc (n : Nat)
  /-- Goes to `k + off` when register `r` holds the integer `k`. -/
  | dyn (r : Nat) (off : Int)
  | halt
  deriving Repr, BEq, Inhabited

structure Branch where
  cond : Cond
  ops : List Op
  tgt : Target
  /-- The branch consumes one event that the database delivers: a row, for
  example the jump of `Next` to the next row, or a write conflict that makes
  the program try again. `Halts` counts these steps. -/
  fuel : Bool := false
  /-- The branch gives one result row to the client. `HaltsOut` counts these
  steps, and `Halts` does not. -/
  out : Bool := false
  deriving Repr, Inhabited

/-- The branch consumes one unit of fuel in `HaltsOut`: a database event or a
result row. -/
def Branch.fuelOut (b : Branch) : Bool := b.fuel || b.out

structure Program where
  /-- The number of registers. The decoder rejects a program that uses a
  register at or above it. The model does not read it. -/
  nregs : Nat
  code : Array (Array Branch)
  deriving Repr

abbrev Store := Loc → Option Val

structure State where
  pc : Nat
  st : Store

def Store.upd (s : Store) (l : Loc) (v : Option Val) : Store :=
  fun l' => if l' = l then v else s l'

/-- The location that a condition reads. -/
def Cond.loc : Cond → Option Loc
  | .always => none
  | .ifJump r _ _ | .ifFall r _ _ | .isInt r | .notInt r
  | .null r | .notNull r | .pos r | .nonPos r => some (.reg r)
  | .flagSet l | .flagUnset l => some l

/-- Whether condition `c` can hold when its location holds `v`. A value of
kind `other` can be true or false, so both `If` branches can hold. -/
def Cond.on (c : Cond) (v : Option Val) : Bool :=
  match c, v with
  | .always, _ => true
  | .ifJump _ neg _, some (.int k) => (k != 0) != neg
  | .ifJump _ _ jin, some .null => jin
  | .ifJump _ _ _, _ => true
  | .ifFall _ neg _, some (.int k) => (k != 0) == neg
  | .ifFall _ _ jin, some .null => !jin
  | .ifFall _ _ _, _ => true
  | .flagSet _, v => v.isSome
  | .flagUnset _, v => v.isNone
  | .isInt _, some (.int _) => true
  | .isInt _, _ => false
  | .notInt _, some (.int _) => false
  | .notInt _, _ => true
  | .null _, some .null => true
  | .null _, some _ => false
  | .notNull _, some .null => false
  | .notNull _, some _ => true
  | .null _, none | .notNull _, none => true
  | .pos _, some (.int k) => decide (k > 0)
  | .pos _, _ => false
  | .nonPos _, some (.int k) => decide (k ≤ 0)
  | .nonPos _, _ => false

def Cond.holds (c : Cond) (s : Store) : Bool :=
  match c.loc with
  | none => true
  | some l => c.on (s l)

inductive OpStep : Op → Store → Store → Prop
  | sink : OpStep (.sink r) s s
  | write (v : Val) : OpStep (.write r) s (s.upd (.reg r) (some v))
  | deriveDef (v : Val) : (∀ x ∈ srcs, s (.reg x) ≠ none) →
      OpStep (.derive d srcs) s (s.upd (.reg d) (some v))
  | deriveAny (v : Option Val) : (∃ x ∈ srcs, s (.reg x) = none) →
      OpStep (.derive d srcs) s (s.upd (.reg d) v)
  | set : OpStep (.set l c) s (s.upd l c)
  | copy : OpStep (.copy d x) s (s.upd (.reg d) (s (.reg x)))
  | clearOnce : OpStep (.clearOnce lo hi) s
      (fun l => match l with
        | .once p => if lo < p ∧ p < hi then none else s l
        | _ => s l)
  | dec : s (.reg r) = some (.int k) → OpStep (.dec r d) s (s.upd (.reg r) (some (.int (k - d))))
  | decAny (v : Val) : (∀ k, s (.reg r) ≠ some (.int k)) → OpStep (.dec r d) s (s.upd (.reg r) (some v))
  | whenAll : (∀ c ∈ cs, c.holds s = true) → OpStep (.when cs l v) s (s.upd l v)
  | whenNot : (∃ c ∈ cs, c.holds s = false) → OpStep (.when cs l v) s s

inductive OpsStep : List Op → Store → Store → Prop
  | nil : OpsStep [] s s
  | cons : OpStep o s t → OpsStep os t u → OpsStep (o :: os) s u

/-- Some run of the operations reaches a sink on an undefined register. -/
inductive OpsBad : List Op → Store → Prop
  | here : s (.reg r) = none → OpsBad (.sink r :: os) s
  | later : OpStep o s t → OpsBad os t → OpsBad (o :: os) s

inductive TargetOf : Target → Store → Nat → Prop
  | pc : TargetOf (.pc n) s n
  | dyn {n : Nat} : s (.reg r) = some (.int k) → k + off = (n : Int) → TargetOf (.dyn r off) s n

def Program.branches (p : Program) (pc : Nat) : List Branch :=
  (p.code[pc]?.getD #[]).toList

inductive Step (p : Program) : State → State → Prop
  | mk {s : State} {b : Branch} {t : Store} {n : Nat} :
      b ∈ p.branches s.pc → b.cond.holds s.st = true →
      OpsStep b.ops s.st t → TargetOf b.tgt s.st n → Step p s ⟨n, t⟩

def State.init : State := ⟨0, fun _ => none⟩

inductive Reachable (p : Program) : State → Prop
  | init : Reachable p .init
  | step : Reachable p s → Step p s t → Reachable p t

def Bad (p : Program) (s : State) : Prop :=
  ∃ b ∈ p.branches s.pc, b.cond.holds s.st = true ∧ OpsBad b.ops s.st

def Safe (p : Program) : Prop := ∀ s, Reachable p s → ¬ Bad p s

/-- A step with a fuel counter. A branch `b` with `w b = true` consumes one
unit, and it cannot step when no fuel is left. Another branch keeps the fuel. -/
inductive StepW (w : Branch → Bool) (p : Program) : State × Nat → State × Nat → Prop
  | mk {s : State} {b : Branch} {t : Store} {n k : Nat} :
      b ∈ p.branches s.pc → b.cond.holds s.st = true →
      OpsStep b.ops s.st t → TargetOf b.tgt s.st n → w b = false → StepW w p (s, k) (⟨n, t⟩, k)
  | fuel {s : State} {b : Branch} {t : Store} {n k : Nat} :
      b ∈ p.branches s.pc → b.cond.holds s.st = true →
      OpsStep b.ops s.st t → TargetOf b.tgt s.st n → w b = true → StepW w p (s, k + 1) (⟨n, t⟩, k)

/-- A step in which only the branches with `fuel` consume fuel. -/
abbrev StepF (p : Program) := StepW Branch.fuel p

/-- When the database delivers at most `N` rows and conflicts (the branches
with `fuel`),
each run of `p` from the initial state is finite: there is no infinite chain
of `StepF` steps. The model does not bound `N`. For a recursive CTE, the
rows of the queue come from the program itself, so a bound on them is an
assumption about the query, not a fact about the database. -/
def Halts (p : Program) : Prop := ∀ N, Acc (fun y x => StepF p x y) (State.init, N)

/-- A weaker `Halts`: a branch that gives a result row (`out`) also consumes
one unit of fuel. When the database delivers at most `N` rows and conflicts,
and the client reads at most `N` result rows, each run of `p` from the initial
state is finite. Thus a run that does not halt gives an infinite number of
result rows: `p` has no infinite loop that gives no rows. -/
def HaltsOut (p : Program) : Prop :=
  ∀ N, Acc (fun y x => StepW Branch.fuelOut p x y) (State.init, N)

end Vdbe

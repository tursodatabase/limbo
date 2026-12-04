import Vdbe.Spec.Model
import Vdbe.Spec.Fields

/-!
# Opcodes

The registry: one arm of `insn` for each opcode. It turns the `Debug` tree of
one `Insn` into branches. An unknown opcode name is an error.

The precise opcodes cite the executor function in `core/vdbe/execute.rs`. The
other opcodes use a footprint: reads are sinks, writes store any defined value,
jumps are free choices. The differential trace (`Vdbe/Tools/Trace.lean`) checks
the footprints against real runs.
-/

namespace Vdbe.Decode
open Debug


/-- A footprint: the register reads, writes and jumps of one opcode. -/
structure Foot where
  ops : Array Op := #[]
  jumps : Array Nat := #[]
  fall : Bool := true

namespace Foot
def r (f : Foot) (x : Nat) : Foot := { f with ops := f.ops.push (.sink x) }
def rn (f : Foot) (s n : Nat) : Foot := (List.range n).foldl (fun f i => f.r (s + i)) f
def w (f : Foot) (x : Nat) : Foot := { f with ops := f.ops.push (.write x) }
def wn (f : Foot) (s n : Nat) : Foot := (List.range n).foldl (fun f i => f.w (s + i)) f
def rw (f : Foot) (x : Nat) : Foot := (f.r x).w x
def derive (f : Foot) (d : Nat) (srcs : List Nat) : Foot :=
  { f with ops := f.ops.push (.derive d srcs) }
def keep (f : Foot) (x : Nat) : Foot := f.derive x [x]
def jump (f : Foot) (t : Nat) : Foot := { f with jumps := f.jumps.push t }
def goto (f : Foot) (t : Nat) : Foot := { f.jump t with fall := false }
def stop (f : Foot) : Foot := { f with fall := false }
def optR (f : Foot) : Option Nat → Foot
  | some x => f.r x
  | none => f
/-- Keeps each register of `s..s+n`: a register that the opcode may write
holds its old value or a defined value. -/
def kn (f : Foot) (s n : Nat) : Foot := (List.range n).foldl (fun f i => f.keep (s + i)) f

/-- Each jump and the fall-through is a branch with the same operations.
Without targets the instruction halts. -/
def branches (f : Foot) (pc : Nat) : Array Branch :=
  let ops := f.ops.toList
  let tg := f.jumps.map (fun t => ({ cond := .always, ops, tgt := .pc t } : Branch))
  let tg := if f.fall then tg.push { cond := .always, ops, tgt := .pc (pc + 1) } else tg
  if tg.isEmpty then #[{ cond := .always, ops, tgt := .halt }] else tg
end Foot

def br (c : Cond) (ops : List Op) (t : Target) : Branch := { cond := c, ops, tgt := t }
/-- A branch with no condition. -/
def always (ops : List Op) (t : Target) : Branch := br .always ops t
/-- A branch that consumes one row that the database delivers (`Halts`). -/
def row (b : Branch) : Branch := { b with fuel := true }
/-- Reads register `r`: an undefined `r` is a bug. -/
abbrev read (r : Nat) : Op := .sink r

/-- The state register fields of `IvmSumData` and `IvmSumFinalizeData` (insn.rs). -/
def ivmSumState : List String :=
  ["int_wrapped_reg", "int_wrap_count_reg", "float_sum_reg", "float_err_reg",
   "non_int_count_reg", "non_null_count_reg"]

/-- The payload width of an `AccumulatorFunc` (execute.rs agg_payload_width).
Any other function is an error in the executor, so it is an error here. -/
def aggWidth : Tree → Except String Nat
  | .tup "Agg" #[.atom "Count"] | .tup "Agg" #[.atom "Count0"] => pure 1
  | .tup "Agg" #[.atom "Avg"] => pure 5
  | .tup "Agg" #[.atom "Sum"] | .tup "Agg" #[.atom "Total"] => pure 7
  | _ => throw "no fixed-width state"

/-- Lower bounds on the widths of the entries of each hash table of a program.
A hash table lives in `ProgramState.hash_tables` (mod.rs), and a
subprogram runs in its own statement (execute.rs), so only the
instructions of this program add entries. -/
structure HashInfo where
  /-- `(id, n)`: each build entry of table `id` holds at least `n` payload
  values. `HashBuild` stores `num_payload` values when `payload_start_reg` is
  set (execute.rs) and none when it is not; `HashDistinct` stores
  none (hash_table.rs). A spilled entry keeps its values
  (hash_table.rs). -/
  pay : List (Nat × Nat) := []
  /-- `(id, n)`: each buffered probe row of table `id` holds at least `n` keys.
  Only `HashProbe` with `probe_rowid_reg` buffers rows, with the `num_keys`
  keys that it reads (execute.rs; hash_table.rs). -/
  keys : List (Nat × Nat) := []

/-- The bound for table `id` in `l`. A table that no instruction fills gets 0. -/
def HashInfo.get (l : List (Nat × Nat)) (id : Nat) : Nat :=
  match l.find? (·.1 == id) with
  | some (_, n) => n
  | none => 0

/-- Adds the width `n` of one entry of table `id` to `l`: keeps the minimum. -/
def HashInfo.add (l : List (Nat × Nat)) (id n : Nat) : List (Nat × Nat) :=
  match l.find? (·.1 == id) with
  | some (_, m) => (id, min m n) :: l.filter (·.1 != id)
  | none => (id, n) :: l

/-- Computes the `HashInfo` of the instructions `ts`. An instruction that does
not decode makes the program fail, so it adds nothing. -/
def hashInfo (ts : Array Tree) : HashInfo := Id.run do
  let mut hi : HashInfo := {}
  for t in ts do
    match t with
    | .struct "HashBuild" fs =>
      match (do
          let d ← sub fs "data"
          let id ← nat d "hash_table_id"
          let w ← match ← optNat d "payload_start_reg" with
            | some _ => nat d "num_payload"
            | none => pure 0
          pure (id, w) : Except String (Nat × Nat)) with
      | .ok (id, w) => hi := { hi with pay := HashInfo.add hi.pay id w }
      | .error _ => pure ()
    | .struct "HashDistinct" fs =>
      match (do nat (← sub fs "data") "hash_table_id" : Except String Nat) with
      | .ok id => hi := { hi with pay := HashInfo.add hi.pay id 0 }
      | .error _ => pure ()
    | .struct "HashProbe" fs =>
      match (do
          let id ← nat fs "hash_table_id"
          let k ← nat fs "num_keys"
          pure ((← optNat fs "probe_rowid_reg").map fun _ => (id, k)) :
          Except String (Option (Nat × Nat))) with
      | .ok (some (id, k)) => hi := { hi with keys := HashInfo.add hi.keys id k }
      | _ => pure ()
    | _ => pure ()
  return hi

/-- The triples `(pc, cursor_id, content_reg)` of each `OpenPseudo` of the
instructions `ts`, in pc order. Only `OpenPseudo` makes a pseudo cursor
(execute.rs op_open_pseudo), and the cursors of a program are in its own
`ProgramState`, so a pseudo cursor reads a content register from this list. -/
def pseudoRegs (ts : Array Tree) : List (Nat × Nat × Nat) :=
  (ts.toList.zip (List.range ts.size)).filterMap fun (t, pc) =>
    match t with
    | .struct "OpenPseudo" fs =>
      match (do pure (pc, ← nat fs "cursor_id", ← nat fs "content_reg") : Except String (Nat × Nat × Nat)) with
      | .ok p => some p
      | .error _ => none
    | _ => none

/-- The content registers that a column read on cursor `c` at `pc` can read.
A program can open the same cursor id as a pseudo cursor more than once, with
a different content register each time (for example, two subqueries that read
the same recursive CTE). The translator emits the `OpenPseudo` of a cursor
before the instructions that read it, so the last `OpenPseudo` before `pc`
gives the register. With no `OpenPseudo` before `pc`, each one is a
candidate. -/
def pseudoReads (pseudo : List (Nat × Nat × Nat)) (pc c : Nat) : List Nat :=
  let cands := pseudo.filter fun (_, p, _) => p == c
  match (cands.filter fun (q, _, _) => q < pc).getLast? with
  | some (_, _, r) => [r]
  | none => cands.map fun (_, _, r) => r

/-- The `err_code` values for which execute.rs halt calls
build_constraint_violation_error: PRIMARYKEY, UNIQUE, CHECK, NOTNULL,
FOREIGNKEY and TRIGGER (error.rs). -/
def constraintCodes : List Nat := [1555, 2067, 275, 1299, 787, 1811]

/-- The `violation_regs` of the `constraint_info` field. A `None` field gives no
registers. -/
def violationRegs (fs : Fields) : Except String (List Nat) := do
  match ← asOpt (← fld fs "constraint_info") with
  | none => pure []
  | some t => (← asList (← fld (← asRec t) "violation_regs")).toList.mapM asNat

/-- The registers that execute.rs halt reads for its error: with
`on_error = Some(Ignore)` it returns before the error. For an `err_code` in
`constraintCodes`, build_constraint_violation_error reads each register of
`violation_regs` when `program.hides_constraint_values` is false. The dump does
not give that flag, so the model reads the registers. -/
def haltReads (fs : Fields) (errCode : Nat) : Except String (List Op) := do
  let ign := match ← fld fs "on_error" with
    | .tup "Some" #[.atom "Ignore"] => true
    | _ => false
  if ign || !constraintCodes.contains errCode then pure []
  else pure ((← violationRegs fs).map read)

/-- Decodes one instruction at `pc`. The error text starts with the opcode name.
`pseudo` holds the content register of each pseudo cursor (see `pseudoRegs`). -/
def insn (hi : HashInfo) (pseudo : List (Nat × Nat × Nat)) (pc : Nat) (t : Tree) :
    Except String (Array Branch) := do
  let (name, fs) ← match t with
    | .struct n fs => pure (n, fs)
    | .atom n => pure (n, #[])
    | _ => throw "?: not an opcode"
  let f : Foot := {}
  let next : Target := .pc (pc + 1)
  let ff (x : Foot) : Except String (Array Branch) := pure (x.branches pc)
  -- The footprint with branch `i` as a `row` branch. The jumps come first.
  let ffRow (i : Nat) (x : Foot) : Except String (Array Branch) := pure ((x.branches pc).modify i row)
  let res : Except String (Array Branch) := match name with
  -- Precise opcodes.
  -- execute.rs op_init, execute.rs op_goto.
  | "Init" | "Goto" => do
    let t ← off fs "target_pc"
    pure #[always [] (.pc t)]
  -- execute.rs op_gosub: reg := pc + 1, then jump.
  | "Gosub" => do
    let t ← off fs "target_pc"
    let r ← nat fs "return_reg"
    pure #[always [.set (.reg r) (some (.int (pc + 1)))] (.pc t)]
  -- execute.rs op_return: an integer is the new pc; else fall through or fail.
  | "Return" => do
    let r ← nat fs "return_reg"
    let cf ← bool fs "can_fallthrough"
    pure #[br (.isInt r) [read r] (.dyn r 0),
           br (.notInt r) [read r] (if cf then .pc (pc + 1) else .halt)]
  -- execute.rs op_init_coroutine.
  | "InitCoroutine" => do
    let r ← nat fs "yield_reg"
    let jod ← off fs "jump_on_definition"
    let start ← off fs "start_offset"
    pure #[always [.set (.reg r) (some (.int start)), .set (.ended r) none]
      (.pc (if jod == 0 then pc + 1 else jod))]
  -- execute.rs op_yield: ended goes to end_offset, else swap pc and reg.
  | "Yield" => do
    let r ← nat fs "yield_reg"
    let e ← off fs "end_offset"
    pure #[br (.flagSet (.ended r)) [read r] (.pc e),
           br (.flagUnset (.ended r)) [read r, .set (.reg r) (some (.int (pc + 1)))] (.dyn r 0)]
  -- execute.rs op_end_coroutine: mark ended, go to reg - 1.
  | "EndCoroutine" => do
    let r ← nat fs "yield_reg"
    pure #[always [read r, .set (.ended r) (some (.int 1))] (.dyn r (-1))]
  -- execute.rs op_halt: reads description_reg, then halt reads the
  -- registers of `haltReads`.
  | "Halt" => do
    let d ← optNat fs "description_reg"
    let v ← haltReads fs (← nat fs "err_code")
    pure #[always ((match d with | some x => [read x] | none => []) ++ v) .halt]
  -- execute.rs op_halt_if_null: reads target_reg. On NULL it calls halt,
  -- which reads the registers of `haltReads`, else it falls through.
  | "HaltIfNull" => do
    let r ← nat fs "target_reg"
    let v ← haltReads fs (← nat fs "err_code")
    pure #[always ([read r] ++ v) .halt, always [read r] next]
  -- RowSecurityViolation: stop.
  | "RowSecurityViolation" => pure #[always [] .halt]
  -- execute.rs op_once.
  | "Once" => do
    let t ← off fs "target_pc_when_reentered"
    pure #[br (.flagSet (.once pc)) [] (.pc t),
           br (.flagUnset (.once pc)) [.set (.once pc) (some (.int 1))] next]
  -- execute.rs op_reset_once: clears once flags p with pc < p < region_end.
  | "ResetOnce" => do
    let e ← off fs "region_end"
    pure #[always [.clearOnce pc e] next]
  -- execute.rs op_integer.
  | "Integer" => do
    let v ← int fs "value"
    let d ← nat fs "dest"
    pure #[always [.set (.reg d) (some (.int v))] next]
  -- execute.rs op_null (Null and BeginSubrtn): dest..=dest_end := NULL.
  | "Null" | "BeginSubrtn" => do
    let d ← nat fs "dest"
    let e ← optNat fs "dest_end"
    let n := (e.getD d) - d + 1
    pure #[always ((List.range n).map fun i => .set (.reg (d + i)) (some .null)) next]
  -- execute.rs op_copy: copies extra_amount + 1 registers in order.
  | "Copy" => do
    let s ← nat fs "src_reg"
    let d ← nat fs "dst_reg"
    let n ← nat fs "extra_amount"
    pure #[always ((List.range (n + 1)).map fun i => .copy (d + i) (s + i)) next]
  -- execute.rs op_move: dst := src, then src := NULL, per register.
  | "Move" => do
    let s ← nat fs "source_reg"
    let d ← nat fs "dest_reg"
    let n ← nat fs "count"
    pure #[always ((List.range n).flatMap fun i =>
      [.copy (d + i) (s + i), .set (.reg (s + i)) (some .null)]) next]
  -- execute.rs op_if, execute.rs op_if_not (value.rs exec_if).
  | "If" | "IfNot" => do
    let r ← nat fs "reg"
    let t ← off fs "target_pc"
    let jin ← bool fs "jump_if_null"
    let neg := name == "IfNot"
    pure #[br (.ifJump r neg jin) [read r] (.pc t), br (.ifFall r neg jin) [read r] next]
  -- Footprints. Each comment gives the footprint of the opcode.
  -- Jump: jump lt, jump eq, goto gt.
  | "Jump" => do
    ff ((f.jump (← off fs "target_pc_lt")).jump (← off fs "target_pc_eq") |>.goto (← off fs "target_pc_gt"))
  -- Program: jump(ignore_jump_target), r(each param register).
  | "Program" => do
    let ps ← asList (← fld fs "param_registers")
    let mut g := f.jump (← off fs "ignore_jump_target")
    for p in ps do g := g.r (← asNat p)
    ff g
  -- Noop | Explain: none.
  | "Noop" | "Explain" => ff f
  -- Eq..Ge: r(lhs) r(rhs) jump.
  | "Eq" | "Ne" | "Lt" | "Le" | "Gt" | "Ge" => do
    ff ((f.r (← nat fs "lhs")).r (← nat fs "rhs") |>.jump (← off fs "target_pc"))
  -- execute.rs op_not_null: jumps when `reg` is not NULL.
  | "NotNull" => do
    let r ← nat fs "reg"
    let t ← off fs "target_pc"
    pure #[br (.notNull r) [read r] (.pc t), br (.null r) [read r] next]
  -- execute.rs op_is_null: jumps when `reg` is NULL.
  | "IsNull" => do
    let r ← nat fs "reg"
    let t ← off fs "target_pc"
    pure #[br (.null r) [read r] (.pc t), br (.notNull r) [read r] next]
  -- IfNeg: r(reg) jump.
  | "IfNeg" => do ff ((f.r (← nat fs "reg")).jump (← off fs "target_pc"))
  -- execute.rs op_if_pos: an integer above 0 jumps and subtracts
  -- decrement_by, another integer falls through, and a value that is not an
  -- integer is an error. op_if_pos casts decrement_by to i64, so a value above
  -- i64::MAX is a write of any value.
  | "IfPos" => do
    let r ← nat fs "reg"
    let t ← off fs "target_pc"
    let d ← nat fs "decrement_by"
    let dec := if d == 0 then [] else if d < 2 ^ 63 then [.dec r d] else [.write r]
    pure #[br (.pos r) ([read r] ++ dec) (.pc t), br (.nonPos r) [read r] next,
           br (.notInt r) [read r] .halt]
  -- DecrJumpZero: rw(reg) jump.
  | "DecrJumpZero" => do ff ((f.rw (← nat fs "reg")).jump (← off fs "target_pc"))
  -- MustBeInt: rw(reg), optional jump.
  | "MustBeInt" => do
    let g := f.rw (← nat fs "reg")
    match ← asOpt (← fld fs "target_pc") with
    | some t => ff (g.jump (← asOff t))
    | none => ff g
  -- IsType: r(reg) jump. execute.rs op_is_type reads reg when column is
  -- None, and also with a column when the record is missing or short.
  | "IsType" => do ff ((f.r (← nat fs "reg")).jump (← off fs "target_pc"))
  -- Compare: rn(a, count) rn(b, count).
  | "Compare" => do
    let n ← nat fs "count"
    ff ((f.rn (← nat fs "start_reg_a") n).rn (← nat fs "start_reg_b") n)
  -- FkIfZero: jump. FkCheck: none.
  | "FkIfZero" => do ff (f.jump (← off fs "target_pc"))
  | "FkCheck" => ff f
  -- execute.rs op_fk_counter: with deferred = false and increment_value > 0
  -- it can call build_constraint_violation_error, which reads violation_regs
  -- (see `haltReads`).
  | "FkCounter" => do
    if !(← bool fs "deferred") && (← int fs "increment_value") > 0 then
      ff { f with ops := ((← violationRegs fs).map read).toArray }
    else ff f
  -- Real..JournalMode: w(dest).
  | "Real" | "String8" | "Blob" | "Variable" | "ChangeCount" | "PageCount" | "ReadCookie"
  | "MaxPgcnt" | "JournalMode" => do ff (f.w (← nat fs "dest"))
  -- Int64: w(out_reg).
  | "Int64" => do ff (f.w (← nat fs "out_reg"))
  -- SoftNull: w(reg).
  | "SoftNull" => do ff (f.w (← nat fs "reg"))
  -- Add..ShiftLeft: derive(dest, [lhs, rhs]).
  | "Add" | "Subtract" | "Multiply" | "BitAnd" | "BitOr" | "ShiftRight" | "ShiftLeft" => do
    ff (f.derive (← nat fs "dest") [← nat fs "lhs", ← nat fs "rhs"])
  -- value.rs exec_and, exec_or: read lhs and rhs; dest := 0, 1 or NULL. The
  -- constants let a later IfNot on dest relate to an earlier one.
  | "And" | "Or" => do
    let d ← nat fs "dest"
    let rd := [read (← nat fs "lhs"), read (← nat fs "rhs")]
    pure #[always (rd ++ [.set (.reg d) (some .null)]) next,
           always (rd ++ [.set (.reg d) (some (.int 0))]) next,
           always (rd ++ [.set (.reg d) (some (.int 1))]) next]
  -- execute.rs op_zero_or_null: reads rg1, and rg2 when rg1 is not NULL;
  -- dest := NULL or 0.
  | "ZeroOrNull" => do
    let d ← nat fs "dest"
    let rd := [read (← nat fs "rg1"), read (← nat fs "rg2")]
    pure #[always (rd ++ [.set (.reg d) (some .null)]) next,
           always (rd ++ [.set (.reg d) (some (.int 0))]) next]
  -- Divide | Remainder | Concat | ArrayConcat: r(lhs) r(rhs) w(dest).
  | "Divide" | "Remainder" | "Concat" | "ArrayConcat" => do
    ff (((f.r (← nat fs "lhs")).r (← nat fs "rhs")).w (← nat fs "dest"))
  -- BitNot | Not | IsTrue: derive(dest, [reg]).
  | "BitNot" | "Not" | "IsTrue" => do ff (f.derive (← nat fs "dest") [← nat fs "reg"])
  -- GetSubtype: derive(dest_reg, [src_reg]).
  | "GetSubtype" => do ff (f.derive (← nat fs "dest_reg") [← nat fs "src_reg"])
  -- ArrayLength | ArrayLowerBound: r(reg) w(dest).
  | "ArrayLength" | "ArrayLowerBound" => do ff ((f.r (← nat fs "reg")).w (← nat fs "dest"))
  -- MemMax: derive(dest_reg, [dest_reg, src_reg]).
  | "MemMax" => do
    let d ← nat fs "dest_reg"
    ff (f.derive d [d, ← nat fs "src_reg"])
  -- AddImm | RealAffinity: keep(register).
  | "AddImm" | "RealAffinity" => do ff (f.keep (← nat fs "register"))
  -- Cast: keep(reg). ConvertToType: rw(reg).
  | "Cast" => do ff (f.keep (← nat fs "reg"))
  | "ConvertToType" => do ff (f.rw (← nat fs "reg"))
  -- Affinity: keep each register of start_reg..start_reg + count.
  | "Affinity" => do
    let s ← nat fs "start_reg"
    let n ← nat fs "count"
    ff ((List.range n).foldl (fun g i => g.keep (s + i)) f)
  -- TypeCheck: rn(start, count), or with check_generated = false
  -- r(start + logical_to_physical_column(idx)) for each column that is not generated.
  -- execute.rs op_type_check converts each register that it checks
  -- in place (convert_to_strict_type), so each such register is also kept.
  | "TypeCheck" => do
    let s ← nat fs "start_reg"
    if ← bool fs "check_generated" then
      let n ← nat fs "count"
      ff ((f.rn s n).kn s n)
    else
      let tbl ← sub fs "table_reference"
      let cols ← asList (← fld tbl "columns")
      let map ← asList (← fld tbl "logical_to_physical_map")
      let mut g := f
      for h : idx in [0:cols.size] do
        let c ← asRec cols[idx]
        match ← fld c "generated_type" with
        | .atom "NotGenerated" =>
          match map[idx]? with
          | some m => g := (g.r (s + (← asNat m))).keep (s + (← asNat m))
          | none => throw "logical_to_physical_map too short"
        | _ => pure ()
      ff g
  -- TypeConversion: rw(reg) rn(params_reg, param_count).
  | "TypeConversion" => do
    ff ((f.rw (← nat fs "reg")).rn (← nat fs "params_reg") (← nat fs "param_count"))
  -- OffsetLimit: r(limit_reg) r(offset_reg) w(combined_reg).
  | "OffsetLimit" => do
    ff (((f.r (← nat fs "limit_reg")).r (← nat fs "offset_reg")).w (← nat fs "combined_reg"))
  -- SetSubtype: r(subtype_reg) keep(dest_reg).
  | "SetSubtype" => do ff ((f.r (← nat fs "subtype_reg")).keep (← nat fs "dest_reg"))
  -- Function: rn(start_reg, arg_count) wn(dest, 5 for AlterTable else 1).
  | "Function" => do
    let fc ← sub fs "func"
    let width := match ← fld fc "func" with
      | .tup "AlterTable" _ | .atom "AlterTable" => 5
      | _ => 1
    ff ((f.rn (← nat fs "start_reg") (← nat fc "arg_count")).wn (← nat fs "dest") width)
  -- MakeRecord: rn(start_reg, count) w(dest_reg). With an affinity
  -- string, execute.rs op_make_record applies the affinity to each
  -- source register in place, so each source register is also kept.
  | "MakeRecord" => do
    let s ← nat fs "start_reg"
    let n ← nat fs "count"
    let g := match ← asOpt (← fld fs "affinity_str") with
      | some _ => (f.rn s n).kn s n
      | none => f.rn s n
    ff (g.w (← nat fs "dest_reg"))
  -- ResultRow: rn(start_reg, count). The step gives one row to the client
  -- (execute.rs op_result_row returns `InsnFunctionStepResult::Row`), so the
  -- branch has `out` (`HaltsOut`).
  | "ResultRow" => do
    let bs ← ff (f.rn (← nat fs "start_reg") (← nat fs "count"))
    pure (bs.map fun b => { b with out := true })
  -- ArrayEncode: rw(data.reg). ArrayDecode | ValueOutput: rw(reg).
  | "ArrayEncode" => do ff (f.rw (← nat (← sub fs "data") "reg"))
  | "ArrayDecode" | "ValueOutput" => do ff (f.rw (← nat fs "reg"))
  -- ArrayElement: r(array_reg) r(index_reg) w(dest).
  | "ArrayElement" => do
    ff (((f.r (← nat fs "array_reg")).r (← nat fs "index_reg")).w (← nat fs "dest"))
  -- ArraySetLowerBound: r(bound_reg) rw(reg).
  | "ArraySetLowerBound" => do ff ((f.r (← nat fs "bound_reg")).rw (← nat fs "reg"))
  -- MakeArray: rn(start_reg, count) w(dest).
  | "MakeArray" => do ff ((f.rn (← nat fs "start_reg") (← nat fs "count")).w (← nat fs "dest"))
  -- StructField | UnionTag | UnionExtract: r(src_reg) w(dest).
  | "StructField" | "UnionTag" | "UnionExtract" => do
    ff ((f.r (← nat fs "src_reg")).w (← nat fs "dest"))
  -- UnionPack: r(value_reg) w(dest).
  | "UnionPack" => do ff ((f.r (← nat fs "value_reg")).w (← nat fs "dest"))
  -- ArraySetElement: r(array_reg) r(index_reg) r(value_reg) w(dest).
  | "ArraySetElement" => do
    ff ((((f.r (← nat fs "array_reg")).r (← nat fs "index_reg")).r (← nat fs "value_reg")).w
      (← nat fs "dest"))
  -- ArraySlice: r(array_reg) r(start_reg) r(end_reg) w(dest).
  | "ArraySlice" => do
    ff ((((f.r (← nat fs "array_reg")).r (← nat fs "start_reg")).r (← nat fs "end_reg")).w
      (← nat fs "dest"))
  -- cursor opens and closes: no register effects.
  | "OpenRead" | "OpenEphemeral" | "OpenAutoindex" | "OpenPseudo" | "VOpen" | "NullRow"
  | "SorterOpen" | "OpenDup" | "Close" => ff f
  -- OpenWrite: r(reg) when root_page is Register(reg).
  | "OpenWrite" => do
    match ← fld fs "root_page" with
    | .tup "Register" #[x] => ff (f.r (← asNat x))
    | .tup "Literal" _ => ff f
    | _ => throw "bad root_page"
  -- RowId | RowData | IdxRowId | VColumn: w(dest).
  | "RowId" | "RowData" | "IdxRowId" | "VColumn" => do ff (f.w (← nat fs "dest"))
  -- Column: w(dest). ColumnRange: wn(dest, defaults.len()). On a pseudo cursor
  -- both read content_reg (execute.rs op_column_fetch_pseudo,
  -- op_column_range_fetch_other), so the content registers that
  -- `pseudoReads` gives are read first.
  | "Column" | "ColumnRange" => do
    let c ← nat fs "cursor_id"
    let g : Foot := { ops := ((pseudoReads pseudo pc c).map read).toArray }
    if name == "Column" then ff (g.w (← nat fs "dest"))
    else ff (g.wn (← nat fs "dest") (← asList (← fld fs "defaults")).size)
  -- execute.rs op_if_null_row: sets dest to NULL and jumps when the
  -- null flag is set, else goes to the next insn and does not write dest.
  | "IfNullRow" => do
    pure #[always [.write (← nat fs "dest")] (.pc (← off fs "target_pc")),
           always [] next]
  -- ColumnHasField: jump.
  | "ColumnHasField" => do ff (f.jump (← off fs "target_pc"))
  -- Count | Sequence: w(target_reg).
  | "Count" | "Sequence" => do ff (f.w (← nat fs "target_reg"))
  -- Rewind | Last | SorterSort: jump(pc_if_empty). The fall-through reads
  -- the first row (execute.rs op_rewind, op_last, op_sorter_sort).
  | "Rewind" | "Last" | "SorterSort" => do ffRow 1 (f.jump (← off fs "pc_if_empty"))
  -- Next | SorterNext | VNext: jump(pc_if_next). Prev: jump(pc_if_prev).
  -- The jump reads the next row (execute.rs op_next, op_sorter_next,
  -- op_vnext, op_prev).
  | "Next" | "SorterNext" | "VNext" => do ffRow 0 (f.jump (← off fs "pc_if_next"))
  | "Prev" => do ffRow 0 (f.jump (← off fs "pc_if_prev"))
  -- SeekRowid: r(src_reg) jump. NotExists: r(rowid_reg) jump.
  | "SeekRowid" => do ff ((f.r (← nat fs "src_reg")).jump (← off fs "target_pc"))
  | "NotExists" => do ff ((f.r (← nat fs "rowid_reg")).jump (← off fs "target_pc"))
  -- SeekGE..IdxLT: rn(start_reg, num_regs) jump.
  | "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT" | "IdxGE" | "IdxGT" | "IdxLE" | "IdxLT" => do
    ff ((f.rn (← nat fs "start_reg") (← nat fs "num_regs")).jump (← off fs "target_pc"))
  -- NoConflict | Found | NotFound: rn(record_reg, max(num_regs, 1)) jump.
  | "NoConflict" | "Found" | "NotFound" => do
    ff ((f.rn (← nat fs "record_reg") (max (← nat fs "num_regs") 1)).jump (← off fs "target_pc"))
  -- SeekEnd | FinishSeek | ResetSorter | VBegin | DeferredSeek: none.
  | "SeekEnd" | "FinishSeek" | "ResetSorter" | "VBegin" | "DeferredSeek" => ff f
  -- execute.rs op_insert reads record_reg. It reads
  -- key_reg only when the cursor has a rowid: in the seek, the capture, the
  -- no-op check, the insert and the last rowid steps. A cursor with the
  -- `noRowid` flag has no rowid.
  | "Insert" => do
    let c ← nat fs "cursor"
    let k ← nat fs "key_reg"
    let g := f.r (← nat fs "record_reg")
    let on (cd : Cond) (x : Foot) : Array Branch := (x.branches pc).map fun b => { b with cond := cd }
    pure (on (.flagSet (.cur .noRowid c)) g ++ on (.flagUnset (.cur .noRowid c)) (g.r k))
  -- IdxInsert: r(record_reg), rn(unpacked_start, unpacked_count) when both are set.
  | "IdxInsert" => do
    let g := f.r (← nat fs "record_reg")
    match ← optNat fs "unpacked_start", ← optNat fs "unpacked_count" with
    | some s, some n => ff (g.rn s n)
    | _, _ => ff g
  -- Delete: none. IdxDelete: rn(start_reg, num_regs).
  | "Delete" => ff f
  | "IdxDelete" => do ff (f.rn (← nat fs "start_reg") (← nat fs "num_regs"))
  -- NewRowid: w(rowid_reg), w(prev_largest_reg) when it is not 0.
  | "NewRowid" => do
    let g := f.w (← nat fs "rowid_reg")
    let p ← nat fs "prev_largest_reg"
    ff (if p > 0 then g.w p else g)
  -- VRename: r(new_name_reg). VUpdate: rn(start_reg, arg_count).
  | "VRename" => do ff (f.r (← nat fs "new_name_reg"))
  | "VUpdate" => do ff (f.rn (← nat fs "start_reg") (← nat fs "arg_count"))
  -- VFilter: rn(args_reg, arg_count) jump(pc_if_empty), r(idx_str) when set.
  -- The fall-through reads the first row (execute.rs op_vfilter).
  | "VFilter" => do
    ffRow 1 (((f.rn (← nat fs "args_reg") (← nat fs "arg_count")).jump (← off fs "pc_if_empty")).optR
      (← optNat fs "idx_str"))
  -- SorterInsert: r(record_reg).
  | "SorterInsert" => do ff (f.r (← nat fs "record_reg"))
  -- SorterCompare: r(sorted_record_reg) jump(pc_when_nonequal).
  | "SorterCompare" => do
    ff ((f.r (← nat fs "sorted_record_reg")).jump (← off fs "pc_when_nonequal"))
  -- SorterData: w(dest_reg).
  | "SorterData" => do ff (f.w (← nat fs "dest_reg"))
  -- AggStep: rw(acc_reg), w(minmax_keeps_best_reg) when set, and the argument
  -- reads of the function. execute.rs op_agg_step, op_agg_step_slow and
  -- op_window_step read acc_reg for each function.
  -- An `Agg` function other than Count0 reads col (op_agg_step,
  -- op_agg_step_min_max, update_agg_payload). GroupConcat, StringAgg,
  -- JsonGroupObject, JsonbGroupObject, PercentileCont and PercentileDisc also
  -- read delimiter (op_agg_step_slow arg2_reg). External reads
  -- col..col + argc (ext/function.rs step_aggregate).
  -- op_window_step: FirstValue, LastValue and Ntile read col. NthValue reads
  -- col + 1, converts it to an integer in place, and reads col.
  | "AggStep" => do
    let d ← sub fs "data"
    let acc ← nat d "acc_reg"
    let col ← nat d "col"
    let g := f.r acc
    let g ← match ← fld d "func" with
      | .tup "Agg" #[.atom "Count0"] => pure g
      | .tup "Agg" #[.atom a] =>
        if ["GroupConcat", "StringAgg", "JsonGroupObject", "JsonbGroupObject", "PercentileCont",
            "PercentileDisc"].contains a then pure ((g.r col).r (← nat d "delimiter"))
        else pure (g.r col)
      | .tup "Agg" #[.tup "External" #[.struct _ efs]] => pure (g.rn col (← int efs "argc").toNat)
      | .tup "Window" #[.atom "NthValue"] => pure (((g.r (col + 1)).keep (col + 1)).r col)
      | .tup "Window" #[.atom w] =>
        pure (if ["FirstValue", "LastValue", "Ntile"].contains w then g.r col else g)
      | _ => throw "unknown func"
    let g := g.w acc
    match ← optNat d "minmax_keeps_best_reg" with
    | some x => ff (g.w x)
    | none => ff g
  -- AggInverse: rw(acc_reg), and r(col) for an `Agg` function other than
  -- Count0: execute.rs op_agg_inverse copies col before it calls
  -- inverse_agg_payload. Count0 does not use the copy. op_window_inverse
  -- does not read col.
  | "AggInverse" => do
    let g := f.rw (← nat fs "acc_reg")
    match ← fld fs "func" with
    | .tup "Agg" #[.atom "Count0"] => ff g
    | .tup "Agg" _ => ff (g.r (← nat fs "col"))
    | _ => ff g
  -- AggFinal: rw(register). AggValue: r(acc_reg) w(dest_reg).
  | "AggFinal" => do ff (f.rw (← nat fs "register"))
  | "AggValue" => do ff ((f.r (← nat fs "acc_reg")).w (← nat fs "dest_reg"))
  -- RowSetAdd: w(rowset_reg) r(value_reg). execute.rs op_rowset_add
  -- keeps the row set in state.rowsets and does not write rowset_reg.
  | "RowSetAdd" => do ff (f.r (← nat fs "value_reg"))
  -- execute.rs op_rowset_read: writes dest_reg only when it goes
  -- to the next insn. It does not write rowset_reg (the row set is in
  -- state.rowsets).
  | "RowSetRead" => do
    pure #[always [] (.pc (← off fs "pc_if_empty")),
           row (always [.write (← nat fs "dest_reg")] next)]
  -- RowSetTest: w(rowset_reg) r(value_reg) jump(pc_if_found).
  -- execute.rs op_rowset_test does not write rowset_reg, as RowSetAdd.
  | "RowSetTest" => do
    ff ((f.r (← nat fs "value_reg")).jump (← off fs "pc_if_found"))
  -- Filter: rn(key_reg, num_keys) jump. FilterAdd: rn(key_reg, num_keys).
  | "Filter" => do ff ((f.rn (← nat fs "key_reg") (← nat fs "num_keys")).jump (← off fs "target_pc"))
  | "FilterAdd" => do ff (f.rn (← nat fs "key_reg") (← nat fs "num_keys"))
  -- HashDistinct: rn(key_start_reg, num_keys) jump(target_pc).
  | "HashDistinct" => do
    let d ← sub fs "data"
    ff ((f.rn (← nat d "key_start_reg") (← nat d "num_keys")).jump (← off d "target_pc"))
  -- execute.rs op_hash_build: reads key_start_reg..+num_keys and
  -- payload_start_reg..+num_payload when it is set. It writes no register.
  | "HashBuild" => do
    let d ← sub fs "data"
    let g := f.rn (← nat d "key_start_reg") (← nat d "num_keys")
    match ← optNat d "payload_start_reg" with
    | some p => ff (g.rn p (← nat d "num_payload"))
    | none => ff g
  -- HashBuildFinalize | HashClose | HashClear | HashMarkMatched | HashProbeInit: none.
  | "HashBuildFinalize" | "HashClose" | "HashClear" | "HashMarkMatched" | "HashProbeInit" => ff f
  -- execute.rs op_hash_probe: reads key_start_reg..+num_keys and
  -- probe_rowid_reg when it is set. A match writes an integer to dest_reg
  -- and may write payload_dest_reg..+num_payload
  -- (write_hash_payload_to_registers writes at most num_payload values). No match
  -- goes to target_pc and a buffered probe row goes to deferred_target_pc, with no
  -- writes. The entry holds at least
  -- `HashInfo.pay` payload values, so it writes all num_payload values when
  -- num_payload is not larger (`take(num_payload)`).
  | "HashProbe" => do
    let rd := (f.rn (← nat fs "key_start_reg") (← nat fs "num_keys")).optR (← optNat fs "probe_rowid_reg")
    let hit := (rd.w (← nat fs "dest_reg"))
    let np ← nat fs "num_payload"
    let exact : Bool := np ≤ HashInfo.get hi.pay (← nat fs "hash_table_id")
    let hit := match ← optNat fs "payload_dest_reg" with
      | some p => if exact then hit.wn p np else hit.kn p np
      | none => hit
    pure #[always rd.ops.toList (.pc (← off fs "target_pc")),
           always rd.ops.toList (.pc (← off fs "deferred_target_pc")),
           always hit.ops.toList next]
  -- execute.rs op_hash_next, op_hash_scan_unmatched,
  -- op_hash_next_unmatched (advance_unmatched_scan): no reads. A next entry
  -- writes an integer to dest_reg and may write payload_dest_reg..+num_payload.
  -- The end goes to target_pc with no writes.
  -- The payload writes are exact under the same condition as in HashProbe.
  -- The next entry is a `row` branch.
  | "HashNext" | "HashScanUnmatched" | "HashNextUnmatched" => do
    let hit := f.w (← nat fs "dest_reg")
    let np ← nat fs "num_payload"
    let exact : Bool := np ≤ HashInfo.get hi.pay (← nat fs "hash_table_id")
    let hit := match ← optNat fs "payload_dest_reg" with
      | some p => if exact then hit.wn p np else hit.kn p np
      | none => hit
    pure #[always [] (.pc (← off fs "target_pc")), row (always hit.ops.toList next)]
  -- execute.rs op_hash_grace_init, op_hash_grace_load_partition,
  -- op_hash_grace_advance_partition: no register reads or writes; pc + 1
  -- or target_pc. The fall-through of HashGraceAdvancePartition goes to the
  -- next partition, a `row` branch.
  | "HashGraceInit" | "HashGraceLoadPartition" => do
    ff (f.jump (← off fs "target_pc"))
  | "HashGraceAdvancePartition" => do ffRow 1 (f.jump (← off fs "target_pc"))
  -- execute.rs op_hash_grace_next_probe: no reads. A next probe row may write
  -- key_start_reg..+num_keys, then writes an integer to
  -- probe_rowid_dest. The end goes to target_pc with no writes.
  -- The probe row comes from the probe spill (hash_table.rs) and holds
  -- at least `HashInfo.keys` keys, so it writes all num_keys keys when num_keys
  -- is not larger.
  | "HashGraceNextProbe" => do
    let ks ← nat fs "key_start_reg"
    let nk ← nat fs "num_keys"
    let g := if nk ≤ HashInfo.get hi.keys (← nat fs "hash_table_id") then f.wn ks nk else f.kn ks nk
    let hit := g.w (← nat fs "probe_rowid_dest")
    pure #[always [] (.pc (← off fs "target_pc")), row (always hit.ops.toList next)]
  -- execute.rs op_index_method_query reads start_reg..+count_reg, writes no
  -- register, and goes to pc_if_empty or falls through.
  | "IndexMethodQuery" => do
    ff ((f.rn (← nat fs "start_reg") (← nat fs "count_reg")).jump (← off fs "pc_if_empty"))
  -- execute.rs op_index_method_create, op_index_method_destroy,
  -- op_index_method_optimize: no register access; fall through.
  | "IndexMethodCreate" | "IndexMethodDestroy" | "IndexMethodOptimize" => ff f
  -- VCreate: r(module_name) r(table_name), r(args_reg) when set.
  | "VCreate" => do
    ff (((f.r (← nat fs "module_name")).r (← nat fs "table_name")).optR (← optNat fs "args_reg"))
  -- VDestroy and schema/transaction control: none.
  | "VDestroy" | "Transaction" | "AutoCommit" | "Savepoint" | "ResetCount" | "ClearBtree"
  | "DropTable" | "DropView" | "DropIndex" | "DropTrigger" | "DropType" | "DropSequence"
  | "AddNamespace" | "DropNamespace" | "AddType" | "ParseSchema" | "SetCookie" | "RenameTable"
  | "DropColumn" | "AddColumn" | "AlterColumn" | "Vacuum" | "InitCdcVersion" => ff f
  -- CreateBtree: w(root).
  | "CreateBtree" => do ff (f.w (← nat fs "root"))
  -- execute.rs op_destroy writes former_root_reg on both paths: 0 with MVCC,
  -- else the moved root page or 0.
  | "Destroy" => do ff (f.w (← nat fs "former_root_reg"))
  -- IntegrityCk: w(data.message_register). Checkpoint: wn(dest, 3).
  | "IntegrityCk" => do ff (f.w (← nat (← sub fs "data") "message_register"))
  | "Checkpoint" => do ff (f.wn (← nat fs "dest") 3)
  -- CatalogApply: r(each value register).
  | "CatalogApply" => do
    let mut g := f
    for v in ← asList (← fld fs "value_regs") do g := g.r (← asNat v)
    ff g
  -- execute.rs op_agg_context_load reads payload_start_reg..+width
  -- and writes acc_reg.
  | "AggContextLoad" => do
    let n ← aggWidth (← fld fs "func")
    ff ((f.rn (← nat fs "payload_start_reg") n).w (← nat fs "acc_reg"))
  -- execute.rs op_agg_context_store reads acc_reg and writes
  -- payload_start_reg..+width.
  | "AggContextStore" => do
    let n ← aggWidth (← fld fs "func")
    ff ((f.r (← nat fs "acc_reg")).wn (← nat fs "payload_start_reg") n)
  -- execute.rs op_blob_read reads offset and amount (blob_reg_usize)
  -- and writes dest (or NULL on expiry).
  | "BlobRead" => do
    ff (((f.r (← nat fs "offset")).r (← nat fs "amount")).w (← nat fs "dest"))
  -- execute.rs op_blob_len: no reads; writes dest.
  | "BlobLen" => do ff (f.w (← nat fs "dest"))
  -- execute.rs op_blob_write reads offset and src and writes dest
  -- (or NULL on expiry).
  | "BlobWrite" => do
    ff (((f.r (← nat fs "offset")).r (← nat fs "src")).w (← nat fs "dest"))
  -- execute.rs op_add_sequence, op_populate_materialized_views: no
  -- register access; fall through.
  | "AddSequence" | "PopulateMaterializedViews" => ff f
  -- execute.rs op_vacuum_into reads dest_reg and writes no register.
  | "VacuumInto" => do ff (f.r (← nat fs "dest_reg"))
  -- execute.rs op_ivm_sum_step reads weight_reg and arg_reg. An integer
  -- arg reads and writes int_wrapped, int_wrap_count and non_null_count. A REAL
  -- arg reads and writes float_sum, float_err, non_null_count and non_int_count.
  -- The model does not know the kind of the arg, so it reads and writes all six.
  | "IvmSumStep" => do
    let d ← sub fs "data"
    let mut g := (f.r (← nat d "weight_reg")).r (← nat d "arg_reg")
    for k in ivmSumState do g := g.rw (← nat d k)
    ff g
  -- execute.rs op_ivm_sum_finalize reads the six state registers and
  -- writes dest_reg.
  | "IvmSumFinalize" => do
    let d ← sub fs "data"
    let mut g := f
    for k in ivmSumState do g := g.r (← nat d k)
    ff (g.w (← nat d "dest_reg"))
  -- execute.rs op_sequence_begin_inner_tx: no reads; each exit that does
  -- not fail writes path_kind_reg (an integer) and saved_outer_reg (a blob).
  | "SequenceBeginInnerTx" => do
    ff ((f.w (← nat fs "path_kind_reg")).w (← nat fs "saved_outer_reg"))
  -- execute.rs op_sequence_commit_inner_tx: reads path_kind_reg and,
  -- when it is not 0, saved_outer_reg. The value 0 (SEQ_PATH_SKIPPED) sets
  -- status_reg to 0 (SEQ_COMMIT_STATUS_OK). Another value commits the inner
  -- transaction: a commit sets status_reg to 0, and a conflict sets it to 1
  -- (SEQ_COMMIT_STATUS_CONFLICT_RETRY), and the program then starts the inner
  -- transaction again. The conflict branch is a fuel step: the database
  -- delivers each conflict, as it delivers each row. execute.rs also stops
  -- after SEQUENCE_INNER_TX_RETRY_BUDGET conflicts, but the model does not
  -- need that bound.
  | "SequenceCommitInnerTx" => do
    let k ← nat fs "path_kind_reg"
    let o ← nat fs "saved_outer_reg"
    let st ← nat fs "status_reg"
    pure #[br (.ifJump k false false) [read k, read o, .set (.reg st) (some (.int 0))] next,
           row (br (.ifJump k false false) [read k, read o, .set (.reg st) (some (.int 1))] next),
           br (.ifFall k false false) [read k, .set (.reg st) (some (.int 0))] next]
  -- execute.rs op_sequence_compute_next: reads was_empty_reg and,
  -- when it is 0, in_value_reg and in_is_called_reg; writes an
  -- integer to out_value_reg. The fields are in the boxed `data`.
  -- The branches split on was_empty_reg as `If` does. A value that is not an
  -- integer counts as 0, and `ifFall` holds for 0, NULL and `other`.
  | "SequenceComputeNext" => do
    let d ← sub fs "data"
    let e ← nat d "was_empty_reg"
    let v ← nat d "in_value_reg"
    let c ← nat d "in_is_called_reg"
    let out ← nat d "out_value_reg"
    pure #[br (.ifFall e false false) [read e, read v, read c, .write out] next,
           br (.ifJump e false false) [read e, .write out] next]
  -- execute.rs op_set_sequence_currval, op_sequence_track_allocation:
  -- read value_reg, no writes.
  | "SetSequenceCurrval" | "SequenceTrackAllocation" => do ff (f.r (← nat fs "value_reg"))
  -- execute.rs op_sequence_register_allocation: reads saved_outer_reg
  -- and, when it is a blob that is not empty, value_reg; no writes.
  | "SequenceRegisterAllocation" => do
    ff ((f.r (← nat fs "saved_outer_reg")).r (← nat fs "value_reg"))
  -- execute.rs op_sequence_test: no register access (value_reg unused);
  -- goes to target_pc or falls through.
  | "SequenceTest" => do ff (f.jump (← off fs "target_pc"))
  | _ => throw "unknown opcode"
  match res with
  | .ok b => pure b
  | .error e => throw s!"{name}: {e}"

end Vdbe.Decode

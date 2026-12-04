import Vdbe.Spec.Opcodes

namespace Vdbe.Decode
open Debug

/-!
# Cursor flags

The decoder tracks facts about a cursor (`CurFlag`). A set flag removes
branches of `Next`, `Prev`, `Rewind` and `Last`. Each opcode that can change a
fact clears its flag. A clear flag removes no branch, so a clear is sound. -/

/-- The numbers in each field whose name contains "cursor", at any depth. -/
partial def cursorIds : Tree → Array Nat
  | .struct _ fs => fs.foldl (fun acc (k, v) =>
      acc ++ (if (k.splitOn "cursor").length > 1 then nums v else cursorIds v)) #[]
  | .tup _ xs | .list xs => xs.foldl (· ++ cursorIds ·) #[]
  | .map xs => xs.foldl (fun acc (a, b) => acc ++ cursorIds a ++ cursorIds b) #[]
  | _ => #[]
where
  nums : Tree → Array Nat
  | .atom s => match s.toNat? with
    | some n => #[n]
    | none => #[]
  | .tup _ xs | .list xs => xs.foldl (· ++ nums ·) #[]
  | .struct _ fs => fs.foldl (fun acc (_, v) => acc ++ nums v) #[]
  | .map xs => xs.foldl (fun acc (a, b) => acc ++ nums a ++ nums b) #[]
  | _ => #[]

def opName : Tree → String
  | .struct n _ | .atom n => n
  | _ => ""

def opFields : Tree → Fields
  | .struct _ fs => fs
  | _ => #[]

/-- Opcodes that use only registers and control flow. They keep each flag.
`Function` (execute.rs op_function) does not use `state.cursors`.
`TypeConversion` (execute.rs op_type_conversion) calls a `ConversionFn`
(types/custom_type.rs), which gets only a value and the parameters.
The hash opcodes other than `HashBuild` use only `state.hash_tables` and
registers (execute.rs). -/
def regOnlyOps : List String :=
  ["Add", "AddImm", "Affinity", "AggFinal", "AggInverse", "AggStep", "AggValue", "And",
   "ArrayConcat", "ArrayDecode", "ArrayElement", "ArrayEncode", "ArrayLength",
   "ArrayLowerBound", "ArraySetElement", "ArraySetLowerBound", "BeginSubrtn", "BitAnd",
   "BitNot", "BitOr", "Blob", "Cast", "Compare", "Concat", "ConvertToType", "Copy",
   "DecrJumpZero", "Divide", "EndCoroutine", "Eq", "Explain", "FkCounter", "FkIfZero", "Function",
   "Ge", "GetSubtype", "Gosub", "Goto", "Gt", "Halt", "HaltIfNull", "If", "IfNeg",
   "IfNot", "IfPos", "Init", "InitCoroutine", "Int64", "Integer", "IsNull", "IsTrue",
   "IsType", "Jump", "Le", "Lt", "MakeArray", "MakeRecord", "MemMax", "Move", "Multiply",
   "MustBeInt", "Ne", "Noop", "Not", "NotNull", "Null", "Once", "OffsetLimit", "Or",
   "Real", "RealAffinity", "Remainder", "ResetOnce", "ResultRow", "Return", "RowSetAdd",
   "RowSetRead", "RowSetTest", "SetSubtype", "ShiftLeft", "ShiftRight", "SoftNull",
   "String8", "StructField", "Subtract", "TypeCheck", "TypeConversion", "UnionExtract",
   "UnionPack", "UnionTag", "Variable", "Yield", "ZeroOrNull", "HashDistinct",
   "HashBuildFinalize", "HashProbe", "HashNext", "HashClose", "HashClear", "HashProbeInit", "HashMarkMatched",
   "HashScanUnmatched", "HashNextUnmatched", "HashGraceInit", "HashGraceLoadPartition",
   "HashGraceNextProbe", "HashGraceAdvancePartition"]

/-- Opcodes that move or read the cursors that they name. They do not add rows
to a b-tree, so they keep each `empty` flag. `NewRowid` seeks to the last row
(execute.rs). `Delete`, `IdxDelete` and `ResetSorter`
(`clear_btree`) only remove rows of the b-tree of the named cursor.
`VFilter`, `VColumn` and `VNext` use only the virtual cursor that they name
(execute.rs). -/
def moveOps : List String :=
  ["VFilter", "VColumn", "VNext", "SeekGE", "SeekGT", "SeekLE", "SeekLT", "SeekRowid", "SeekEnd", "NotExists", "Found",
   "NotFound", "NoConflict", "IdxGE", "IdxGT", "IdxLE", "IdxLT", "IdxRowId",
   "DeferredSeek", "FinishSeek", "Count", "Filter", "FilterAdd", "SorterSort",
   "SorterNext", "SorterCompare", "RowData", "Sequence", "ColumnHasField",
   "NewRowid", "Delete", "IdxDelete", "ResetSorter"]

/-- Opcodes that open, close or fill the cursors that they name, and change no
other cursor. `VOpen` sets only the slot of its cursor (execute.rs). -/
def openOps : List String :=
  ["VOpen", "OpenRead", "OpenWrite", "OpenPseudo", "SorterOpen", "Close", "SorterInsert",
   "SorterData"]

/-- The cursors whose flags the decoder tracks. -/
structure Tracked where
  /-- The kind of each cursor, as the dump writes it (diff_trace.rs cursor_kind). -/
  kinds : Array String := #[]
  nullRow : List Nat := []
  empty : List Nat := []
  /-- Accumulators of `AggStep` for MIN or MAX with `minmax_keeps_best_reg`. -/
  accs : List Nat := []
  /-- The pairs `(new, original)` of each `OpenDup`. -/
  dups : List (Nat × Nat) := []
  /-- `nullRow` cursors that `RowId`, `IdxRowId` or `HashBuild` names: they track `saved`. -/
  saved : List Nat := []
  /-- Cursors with a tracked `nonEmpty` flag. See `tracked`. -/
  nonEmpty : List Nat := []
  /-- Hash tables with a tracked `hashEmpty` flag: `HashClear` and `HashDistinct` name them. -/
  hashes : List Nat := []
  /-- Cursors with a tracked `unpos` flag. See `unposCursors`. -/
  unpos : List Nat := []
  /-- Cursors with tracked order flags (`noRow`, `hasRow`, `first`, `le`, ...). -/
  ord : List Nat := []
  /-- The pairs `(q, r)` of each `NewRowid` on a cursor `q` in `ord` with
  `rowid_reg` `r`. Each pair has a tracked `newKey` flag. -/
  keys : List (Nat × Nat) := []

/-- The accumulator and the `minmax_keeps_best_reg` of an `AggStep` for MIN or MAX. -/
def minMaxStep (t : Tree) : Option (Nat × Nat) := do
  guard (opName t == "AggStep")
  let d ← (sub (opFields t) "data").toOption
  let f ← (fld d "func").toOption
  let isMinMax : Bool := match f with
    | .tup "Agg" #[.atom "Min"] | .tup "Agg" #[.atom "Max"] => true
    | _ => false
  guard isMinMax
  let a ← (nat d "acc_reg").toOption
  let x ← (optNat d "minmax_keeps_best_reg").toOption.join
  guard (a != x)
  pure (a, x)

/-- `c` and the cursors that a chain of `OpenDup` links to `c`. Only `OpenDup` sets
`shr`, and only in this list, so the rules track `shr` and the pair flags only in it. -/
def dupClass (tr : Tracked) (c : Nat) : List Nat := Id.run do
  let mut cls := [c]
  for _ in [0:tr.dups.length] do
    for (a, b) in tr.dups do
      if cls.contains a && !cls.contains b then cls := b :: cls
      if cls.contains b && !cls.contains a then cls := a :: cls
  return cls

/-- The location of the `shr` flag of the pair `(a, b)`. -/
def shrL (a b : Nat) : Loc := if a < b then .cur (.shr b) a else .cur (.shr a) b

/-- The id of the hash table that the opcode `t` names. -/
def hashId (t : Tree) : Option Nat :=
  (nat (opFields t) "hash_table_id").toOption <|>
    (do nat (← sub (opFields t) "data") "hash_table_id").toOption

/-- `nullRow` is tracked for a cursor that `NullRow` and `Next` or `Prev`
name. `empty` is tracked for a cursor that `Rewind` or `Last` names, and for the
original cursor of an `OpenDup` whose new cursor has the flag. -/
def tracked (kinds : Array String) (ts : Array Tree) : Tracked := Id.run do
  let mut nulls : List Nat := []
  let mut steps : List Nat := []
  let mut em : List Nat := []
  let mut dups : List (Nat × Nat) := []
  for t in ts do
    let n := opName t
    let cs := (cursorIds t).toList
    match n with
    | "NullRow" => nulls := cs ++ nulls
    | "Next" | "Prev" => steps := cs ++ steps
    | "Rewind" | "Last" => em := cs ++ em
    | "OpenDup" =>
      match (nat (opFields t) "new_cursor_id").toOption,
            (nat (opFields t) "original_cursor_id").toOption with
      | some a, some b => dups := (a, b) :: dups
      | _, _ => pure ()
    | _ => pure ()
  for _ in [0:dups.length] do
    for (a, b) in dups do
      if em.contains a && !em.contains b then em := b :: em
  let nullRow := (nulls.filter steps.contains).eraseDups
  let accs := (ts.toList.filterMap fun t => (minMaxStep t).map (·.1)).eraseDups
  let names (p : String → Bool) := ts.toList.flatMap fun t =>
    if p (opName t) then (cursorIds t).toList else []
  let rowids := names fun n => n == "RowId" || n == "IdxRowId" || n == "HashBuild"
  let tr : Tracked := { kinds, nullRow, empty := em.eraseDups, accs, dups,
                        saved := nullRow.filter rowids.contains }
  let dels := names fun n => ["Delete", "IdxDelete", "ResetSorter"].contains n
  let ids (n : String) := ts.toList.filterMap fun t => if opName t == n then hashId t else none
  -- The cursors of a window buffer: an `OpenDup` class with a `Delete`.
  let ord := (dups.flatMap fun (a, b) => [a, b]).eraseDups.filter fun c =>
    (dupClass tr c).any dels.contains
  let keys := ts.toList.filterMap fun t => do
    guard (opName t == "NewRowid")
    let q ← (nat (opFields t) "cursor").toOption
    let r ← (nat (opFields t) "rowid_reg").toOption
    guard (ord.contains q)
    pure (q, r)
  -- Only a window buffer (`ord`) b-tree that loses rows gets `nonEmpty`: the flag adds states.
  return { tr with
    keys := keys.eraseDups,
    nonEmpty := em.eraseDups.filter fun c =>
      (dupClass tr c).all fun d => !dels.contains d || ord.contains d,
    hashes := (ids "HashClear").eraseDups.filter (ids "HashDistinct").contains
    ord }

/-- The cursor kinds of a b-tree: each open opcode puts a `BTreeCursor` or an
`MvCursor` in the slot (execute.rs op_open_read, op_open_write, op_open_dup). -/
def btreeKinds : List String := ["btree_index", "btree_table", "btree_table_without_rowid"]

/-- The cursor kinds that diff_trace.rs cursor_kind writes. -/
def knownKinds : List String :=
  btreeKinds ++ ["index_method", "pseudo", "sorter", "virtual_table", "materialized_view", "view_delta"]

/-- The cursors with a tracked `unpos` flag: b-tree cursors with a tracked
`nullRow` flag that `IdxRowId` or `RowId` names. -/
def unposCursors (tr : Tracked) (ts : Array Tree) : List Nat :=
  let names (p : String → Bool) := ts.toList.flatMap fun t =>
    if p (opName t) then (cursorIds t).toList else []
  (names fun n => n == "IdxRowId" || n == "RowId").eraseDups.filter fun c =>
    tr.nullRow.contains c && btreeKinds.contains (tr.kinds[c]?.getD "")

/-- Adds the cursor flags to the branches `bs` of the instruction `t`. -/
def curFlags0 (tr : Tracked) (pc : Nat) (t : Tree) (bs : Array Branch) :
    Except String (Array Branch) := do
  let name := opName t
  let fs := opFields t
  let cs := (cursorIds t).toList
  let isN (c : Nat) := tr.nullRow.contains c
  let isE (c : Nat) := tr.empty.contains c
  let clrN (c : Nat) : List Op := if isN c then [.set (.cur .nullRow c) none] else []
  let clrE (c : Nat) : List Op := if isE c then [.set (.cur .empty c) none] else []
  let isNE (c : Nat) := tr.nonEmpty.contains c
  let clrNE (c : Nat) : List Op := if isNE c then [.set (.cur .nonEmpty c) none] else []
  let isU (c : Nat) := tr.unpos.contains c
  let clrU (c : Nat) : List Op := if isU c then [.set (.cur .unpos c) none] else []
  -- The `nonEmpty` flags of the cursors that share the b-tree of cursor `c`.
  let clsNE (c : Nat) := (dupClass tr c).filter isNE
  let one : Option Val := some (.int 1)
  let add (ops : List Op) := bs.map fun b => { b with ops := b.ops ++ ops }
  match name with
  -- execute.rs op_null_row sets the flag. op_next on an `index_method` cursor calls
  -- `query_next`, which does not read it. An unknown kind gives no fact.
  | "NullRow" => do
    let c ← nat fs "cursor_id"
    let k := tr.kinds[c]?.getD ""
    pure (add (if isN c && knownKinds.contains k && k != "index_method"
      then [.set (.cur .nullRow c) (some (.int 1))] else []))
  -- execute.rs op_open_read makes a new b-tree cursor.
  | "OpenRead" => do
    let c ← nat fs "cursor_id"
    pure (add (clrN c ++ clrE c ++ clrNE c ++
      (if isU c then [.set (.cur .unpos c) (some (.int 1))] else [])))
  -- execute.rs op_next, op_prev: next_row and prev_row (btree.rs) clear the flag and
  -- return Empty when it is set. The jump is a `row` branch, as in `insn`.
  | "Next" | "Prev" => do
    let c ← nat fs "cursor_id"
    let j ← off fs (if name == "Next" then "pc_if_next" else "pc_if_prev")
    if isN c && j != pc + 1 then
      if isU c then
        pure #[row (br (.flagUnset (.cur .nullRow c)) (clrN c ++ clrU c) (.pc j)),
               br (.flagSet (.cur .nullRow c)) (clrN c) (.pc (pc + 1)),
               br (.flagUnset (.cur .nullRow c)) (clrN c ++ clrU c) (.pc (pc + 1))]
      else
        pure #[row (br (.flagUnset (.cur .nullRow c)) (clrN c) (.pc j)),
               br .always (clrN c) (.pc (pc + 1))]
    else pure (add (clrN c ++ clrU c))
  -- execute.rs op_rewind, op_last: jump when `is_empty` (`!has_record`, btree.rs).
  -- `rewind` and `last` clear the saved position and `skip_advance`, or return
  -- early on an `Invalid` cursor, which has neither (only `save_context` makes
  -- them). So the jump gives `unpos`. The fall-through is a `row` branch.
  | "Rewind" | "Last" => do
    let c ← nat fs "cursor_id"
    let j ← off fs "pc_if_empty"
    let onEmpty := clrN c ++ (if isU c then [.set (.cur .unpos c) (some (.int 1))] else [])
    if (isE c || isNE c) && j != pc + 1 then
      pure #[br (if isNE c then .flagUnset (.cur .nonEmpty c) else .always) onEmpty (.pc j),
             row (br (if isE c then .flagUnset (.cur .empty c) else .always) (clrN c ++ clrU c)
               (.pc (pc + 1)))]
    -- When the jump goes to the next opcode, only the fall-through consumes a row.
    else if isE c || isNE c then
      pure (bs.map fun b => if b.fuel
        then { b with cond := if isE c then .flagUnset (.cur .empty c) else .always,
                      ops := b.ops ++ clrN c ++ clrU c }
        else { b with cond := if isNE c then .flagUnset (.cur .nonEmpty c) else .always,
                      ops := b.ops ++ onEmpty })
    else if isU c && j != pc + 1 then
      pure (bs.map fun b => { b with ops := b.ops ++ if b.tgt == .pc j then onEmpty else clrN c ++ clrU c })
    else pure (add (clrN c ++ clrU c))
  -- execute.rs op_open_ephemeral: a new b-tree or a cleared one, which the class shares.
  | "OpenEphemeral" | "OpenAutoindex" => do
    let c ← nat fs "cursor_id"
    pure (add (clrN c ++ clrU c ++ (if isE c then [.set (.cur .empty c) (some (.int 1))] else []) ++
      (clsNE c).map fun d => .set (.cur .nonEmpty d) none))
  -- execute.rs op_open_dup: the new cursor uses the b-tree of the original cursor.
  | "OpenDup" => do
    let n ← nat fs "new_cursor_id"
    let o ← nat fs "original_cursor_id"
    pure (add (clrN n ++ clrU n ++ clrE n ++ clrNE n ++
      if isE n then [.when [.flagSet (.cur .empty o)] (.cur .empty n) (some (.int 1))] else []))
  -- execute.rs op_insert, op_idx_insert: the b-tree then has a row (the new row, or
  -- the equal key of an ignored conflict). The write saves the positions of the
  -- peers (btree.rs save_peer_positions) but keeps their null row flag.
  | "Insert" | "IdxInsert" => do
    let c ← nat fs (if name == "Insert" then "cursor" else "cursor_id")
    let cls := dupClass tr c
    pure (add (clrN c ++ clrU c ++ (tr.empty.filter cls.contains).map (fun c => .set (.cur .empty c) none) ++
      (clsNE c).map (fun d => .set (.cur .nonEmpty d) (some (.int 1))) ++
      (tr.saved.filter fun d => d != c && cls.contains d).map fun d => .set (.cur .saved d) one))
  -- execute.rs op_idx_row_id, op_row_id, op_hash_build call `rowid` (btree.rs). It
  -- restores a saved position, whose seek clears the null row flag; with `unpos`
  -- it changes nothing. A deferred seek or a `NullRow` placeholder changes nothing.
  | "IdxRowId" | "RowId" | "HashBuild" => do
    let c ← if name == "HashBuild" then nat (← sub fs "data") "cursor_id" else nat fs "cursor_id"
    let moved (k : CurFlag) : List Op := if isN c then
      [.when [.flagSet (.cur .saved c)] (.cur k c) none, .when [.flagUnset (.cur .eph c)] (.cur k c) none]
      else []
    if isU c then
      pure (bs.flatMap fun b =>
        if b.cond == .always then
          #[{ b with cond := .flagSet (.cur .unpos c) },
            { b with cond := .flagUnset (.cur .unpos c), ops := b.ops ++ moved .nullRow }]
        else #[{ b with ops := b.ops ++ moved .nullRow ++ moved .unpos }])
    else pure (add (moved .nullRow))
  -- These read the null row flag first and do not move the cursor (execute.rs;
  -- btree.rs). With the flag set they also keep the `unpos` flag.
  | "Column" | "ColumnRange" | "IfNullRow" => do
    match cs with
    | [c] =>
      if isU c && isN c then
        pure (bs.flatMap fun b =>
          if b.cond == .always then
            #[{ b with cond := .flagSet (.cur .nullRow c) },
              { b with cond := .flagUnset (.cur .nullRow c), ops := b.ops ++ clrU c }]
          else #[{ b with ops := b.ops ++ clrU c }])
      else pure (add (clrU c))
    | _ => pure (add (cs.flatMap clrU))
  | _ =>
    if regOnlyOps.contains name && cs.isEmpty then pure bs
    -- `Delete`, `IdxDelete` and `ResetSorter` remove rows of the shared b-tree,
    -- and can save the positions of its cursors.
    else if moveOps.contains name then
      pure (add (cs.flatMap clrN ++ cs.flatMap clrU ++
        (if ["Delete", "IdxDelete", "ResetSorter"].contains name then
          (cs.flatMap clsNE).map (fun d => .set (.cur .nonEmpty d) none) ++
          (tr.saved.filter fun d => cs.any fun c => (dupClass tr c).contains d).map
            fun d => .set (.cur .saved d) one else [])))
    else if openOps.contains name then
      pure (add (cs.flatMap fun c => clrN c ++ clrE c ++ clrNE c ++ clrU c))
    -- An unknown opcode can change each cursor, but it does not put a cursor in
    -- a slot (see `slotFlags`).
    else pure (add (tr.nullRow.map (fun c => .set (.cur .nullRow c) none) ++
                    tr.unpos.map (fun c => .set (.cur .unpos c) none) ++
                    tr.empty.map (fun c => .set (.cur .empty c) none) ++
                    tr.nonEmpty.map (fun c => .set (.cur .nonEmpty c) none) ++
                    tr.saved.map (fun c => .set (.cur .saved c) one)))

/-- Adds the `slot`, `eph`, `noRowid`, `shr` and `saved` flags of the open and close
opcodes to the branches `bs` of `t`. Only these opcodes put a cursor in a slot or
take it out (`NullRow` puts only a placeholder), so the others keep the first four
flags. An other opcode whose name starts with `Open` is an error. -/
def slotFlags (tr : Tracked) (t : Tree) (bs : Array Branch) : Except String (Array Branch) := do
  let name := opName t
  let fs := opFields t
  let cs := (cursorIds t).toList
  let one : Option Val := some (.int 1)
  let wr (c : Nat) := tr.kinds[c]? == some "btree_table_without_rowid"
  let st (f : CurFlag) (c : Nat) (v : Option Val) : Op := .set (.cur f c) v
  -- A new cursor that is not on an ephemeral b-tree and has a rowid.
  let plain (c : Nat) := [st .slot c one, st .eph c none, st .noRowid c none]
  let noSave (c : Nat) := if tr.saved.contains c then [st .saved c none] else []
  let ops : List Op ← match name with
    -- execute.rs op_open_read: a new cursor, without rowid for that kind.
    | "OpenRead" => do
      let c ← nat fs "cursor_id"
      pure [st .slot c one, st .eph c none, st .noRowid c (if wr c then one else none)]
    -- execute.rs op_open_write: keeps the cursor in the slot when it is a b-tree
    -- cursor on the same root page. Else it makes a new cursor, as OpenRead does.
    | "OpenWrite" => do
      let c ← nat fs "cursor_id"
      pure ((if wr c then [.when [.flagUnset (.cur .slot c)] (.cur .noRowid c) one]
        else [st .noRowid c none]) ++ [st .slot c one, st .eph c none])
    -- execute.rs op_open_ephemeral: clears the b-tree in the slot, or makes a new one.
    | "OpenEphemeral" | "OpenAutoindex" => do
      let c ← nat fs "cursor_id"
      pure (((dupClass tr c).erase c).map (fun d => .when [.flagUnset (.cur .slot c)] (shrL c d) none) ++
        [.when [.flagUnset (.cur .slot c)] (.cur .eph c) one, st .noRowid c none, st .slot c one] ++
        noSave c)
    -- execute.rs op_open_dup: a new cursor on the b-tree and kind of the original.
    | "OpenDup" => do
      let n ← nat fs "new_cursor_id"
      let o ← nat fs "original_cursor_id"
      pure ([st .slot n one, st .noRowid n (if wr o then one else none)] ++ noSave n ++
        if n == o then [] else [st .eph n none, .when [.flagSet (.cur .eph o)] (.cur .eph n) one,
          .set (shrL n o) one] ++ (((dupClass tr n).erase n).erase o).flatMap fun d =>
            [.set (shrL n d) none, .when [.flagSet (shrL o d)] (shrL n d) one])
    -- execute.rs op_open_pseudo, op_sorter_open, op_vopen and the index method
    -- opcodes put a cursor that is not a b-tree cursor in the slot.
    | "OpenPseudo" | "SorterOpen" | "VOpen" => pure (cs.flatMap plain)
    -- execute.rs op_close: the slot becomes empty.
    | "Close" => pure (cs.flatMap fun c => [st .slot c none, st .eph c none, st .noRowid c none])
    | _ =>
      if name.startsWith "IndexMethod" then pure (cs.flatMap plain)
      else if name.startsWith "Open" then throw s!"?: unknown open opcode {name}"
      else pure []
  pure (bs.map fun b => { b with ops := b.ops ++ ops })

/-- Adds the `hashEmpty` flags to the branches `bs` of `t`. Only the hash opcodes,
`ProgramState::new` and `reset` (mod.rs) use `state.hash_tables` (execute.rs).
`HashClear` sets the flag. `HashDistinct` jumps only when it is not set, and adds
the key. Any other hash opcode clears all of the flags. -/
def hashFlags (tr : Tracked) (pc : Nat) (t : Tree) (bs : Array Branch) : Array Branch :=
  let name := opName t
  let add (ops : List Op) := bs.map fun b => { b with ops := b.ops ++ ops }
  if !name.startsWith "Hash" then bs else
  match name, hashId t with
  | "HashClear", some h =>
    if tr.hashes.contains h then add [.set (.cur .hashEmpty h) (some (.int 1))] else bs
  | "HashDistinct", some h =>
    if tr.hashes.contains h then bs.map fun b =>
      { b with
        cond := if b.tgt != .pc (pc + 1) && b.cond == .always then .flagUnset (.cur .hashEmpty h)
                else b.cond,
        ops := b.ops ++ [.set (.cur .hashEmpty h) none] }
    else bs
  | _, _ => add (tr.hashes.map fun h => .set (.cur .hashEmpty h) none)

/-- The flags field of a comparison opcode: `CmpInsFlags(n)` (insn.rs). -/
def cmpFlags (fs : Fields) : Except String Nat := do
  match ← fld fs "flags" with
  | .tup "CmpInsFlags" #[x] => asNat x
  | _ => throw "bad flags"

/-- Adds the order flags of the cursors in `tr.ord` to the branches `bs` of the
instruction `t`. Only programs with such cursors get them, and in these
programs also the NULL rules of `Column`, `Add` and `Ge`. -/
def ordFlags (tr : Tracked) (pc : Nat) (t : Tree) (bs : Array Branch) :
    Except String (Array Branch) := do
  if tr.ord.isEmpty then return bs
  let name := opName t
  let fs := opFields t
  let cs := (cursorIds t).toList
  let isO (c : Nat) := tr.ord.contains c
  let peers (c : Nat) := (dupClass tr c).filter fun b => b != c && isO b
  let one : Option Val := some (.int 1)
  let F (k : CurFlag) (c : Nat) : Loc := .cur k c
  -- `le a b` is at cursor `a`; the `ne` pair is at the smaller cursor.
  let le (a b : Nat) : Loc := .cur (.le b) a
  let neL (a b : Nat) : Loc := if a < b then .cur (.ne b) a else .cur (.ne a) b
  let st (l : Loc) (v : Option Val) : Op := .set l v
  let rels (c : Nat) : List Loc := (peers c).flatMap fun b => [le c b, le b c, neL c b]
  let clrAll (c : Nat) : List Op :=
    ([F .noRow c, F .hasRow c, F .first c, F .gap c, F .fwd c, F .endAt c, F .eof c] ++ rels c).map
      (st · none)
  let cls (c : Nat) := (dupClass tr c).filter isO
  let keysOf (c : Nat) := (tr.keys.filter (·.1 == c)).map fun (_, r) => st (.cur (.newKey c) r) none
  let add (ops : List Op) := bs.map fun b => { b with ops := b.ops ++ ops }
  let byTgt (j : Nat) (jo fo : List Op) := bs.map fun b =>
    { b with ops := b.ops ++ if b.tgt == .pc j then jo else fo }
  -- Splits each branch with no condition on `cd`: when `cd` holds, `dest` is NULL.
  let nullSplit (dest : Nat) (cd ncd : Cond) := bs.flatMap fun b =>
    if b.cond == .always then
      #[{ b with cond := cd, ops := b.ops ++ [st (.reg dest) (some .null)] }, { b with cond := ncd }]
    else #[b]
  match name with
  -- execute.rs op_column_fetch: a b-tree cursor with no record gives NULL.
  | "Column" => do
    let c ← nat fs "cursor_id"
    if isO c then pure (nullSplit (← nat fs "dest") (.flagSet (F .noRow c)) (.flagUnset (F .noRow c)))
    else pure bs
  -- execute.rs op_add: a NULL operand is not `Numeric`, so op_arithmetic_slow
  -- calls exec_add, and `Numeric::from_value(Null)` gives NULL (numeric/mod.rs).
  | "Add" => do
    let l ← nat fs "lhs"
    pure (nullSplit (← nat fs "dest") (.null l) (.notNull l))
  -- execute.rs op_comparison_slow: with a NULL operand, `Ge` jumps only with
  -- JUMP_IF_NULL (0x10), or with NULL_EQ (0x80) by the order NULL < any value
  -- (types.rs). So without both flags the jump needs a value in `lhs`, and with
  -- NULL_EQ a NULL `rhs` gives a jump.
  | "Ge" => do
    let fl ← cmpFlags fs
    let j ← off fs "target_pc"
    if j == pc + 1 then pure bs
    else if fl &&& 0x90 == 0 then
      let l ← nat fs "lhs"
      pure (bs.map fun b => if b.tgt == .pc j && b.cond == .always then { b with cond := .notNull l } else b)
    else if fl &&& 0x80 != 0 then
      let r ← nat fs "rhs"
      pure (bs.map fun b =>
        if b.tgt == .pc (pc + 1) && b.cond == .always then { b with cond := .notNull r } else b)
    else pure bs
  -- execute.rs op_rewind; btree.rs rewind: the jump means an empty b-tree and no
  -- record. Else the cursor is on the first row, which is not after a row of a
  -- peer or its end. When the jump goes to the next opcode, both branches have
  -- the same target, and only the fall-through consumes a row (`row` in `insn`).
  | "Rewind" => do
    let c ← nat fs "cursor_id"
    if !isO c then return bs
    let j ← off fs "pc_if_empty"
    let jo := clrAll c ++ [st (F .noRow c) one, st (F .eof c) one]
    let fo := clrAll c ++ [st (F .hasRow c) one, st (F .first c) one] ++ (peers c).flatMap fun b =>
      [.when [.flagSet (F .hasRow b)] (le c b) one, .when [.flagSet (F .noRow b)] (le c b) one,
       .when [.flagSet (F .first b)] (le b c) one]
    if j == pc + 1 then
      return bs.map fun b => { b with ops := b.ops ++ if b.fuel then fo else jo }
    pure (byTgt j jo fo)
  -- execute.rs op_next; btree.rs next_row. From a row or a gap, the jump keeps the
  -- order to the peers on other rows; from another state the cursor can miss rows
  -- of a peer. With `fwd` or `endAt` a peer not after the cursor stays so. A cursor
  -- that moves loses its order to a peer with `endAt`. The fall-through from a row
  -- gives `endAt`, and a peer `b` that `c` was before is at the end (`noRow`).
  | "Next" => do
    let c ← nat fs "cursor_id"
    if !isO c then return bs
    let j ← off fs "pc_if_next"
    if j == pc + 1 || tr.nullRow.contains c then return add (clrAll c)
    let noMove : List Cond := [.flagUnset (F .hasRow c), .flagUnset (F .gap c)]
    let ps := peers c
    let jo := ps.flatMap (fun b => [le c b, neL c b].map (.when noMove · none)) ++
      ps.map (fun b => .when (noMove ++ [.flagUnset (F .fwd c), .flagUnset (F .endAt c)]) (le b c) none) ++
      ps.map (fun b => .when [.flagUnset (neL c b)] (le c b) none) ++
      ps.map (fun b => .when [.flagSet (F .endAt b)] (le c b) none) ++
      ps.map (fun b => st (neL c b) none) ++
      ps.map (fun b => .when [.flagSet (F .noRow b)] (neL c b) one) ++
      [st (F .first c) none, st (F .gap c) none, st (F .fwd c) none, st (F .endAt c) none,
       st (F .noRow c) none, st (F .eof c) none, st (F .hasRow c) one]
    let fo := ps.flatMap (fun b => [le c b, neL c b].map (.when noMove · none)) ++
      ps.map (fun b => .when [.flagSet (le c b), .flagSet (neL c b)] (F .noRow b) one) ++
      ps.map (fun b => .when [.flagUnset (F .noRow b)] (le c b) none) ++
      ps.map (fun b => .when [.flagSet (F .endAt b)] (le c b) none) ++
      ps.map (fun b => st (neL c b) none) ++
      [st (F .endAt c) none, .when [.flagSet (F .hasRow c)] (F .endAt c) one,
       st (F .first c) none, st (F .gap c) none, st (F .fwd c) none, st (F .hasRow c) none,
       st (F .noRow c) one, st (F .eof c) one]
    pure (byTgt j jo fo)
  -- execute.rs op_delete; btree.rs delete. A peer on the deleted row moves at its
  -- next read, so it loses `hasRow`, `noRow` and its relations. The cursor stays in
  -- the gap. A peer with a row gets `fwd` (btree.rs save_peer_positions) and loses
  -- `endAt` (a merge can free its leaf). Without a row, delete does nothing.
  | "Delete" => do
    let d ← nat fs "cursor_id"
    if !isO d then return bs
    let ps := peers d
    let onRow (y : Nat) : List Cond := [.flagUnset (neL d y), .flagUnset (F .eof y)]
    let gapRel (y : Nat) := (rels y).map (.when [.flagSet (F .gap y)] · none)
    let ops := ps.flatMap (fun y =>
        [st (F .endAt y) none, .when [.flagSet (F .hasRow y)] (F .fwd y) one,
         .when (onRow y) (F .hasRow y) none, .when (onRow y) (F .noRow y) none] ++ gapRel y ++
        [st (F .gap y) none]) ++
      ps.flatMap (fun x => ps.filterMap fun y => if x < y then some (st (neL x y) none) else none) ++
      ps.map (fun y => st (le y d) none) ++
      (cls d).map (fun y => st (F .first y) none) ++
      ps.flatMap (fun y => [.when [.flagUnset (F .hasRow d)] (neL d y) none,
        .when [.flagUnset (F .hasRow d)] (le d y) none, .when [.flagSet (F .hasRow d)] (neL d y) one]) ++
      [st (F .gap d) none, st (F .fwd d) none, st (F .endAt d) none, .when [.flagSet (F .hasRow d)] (F .gap d) one,
       st (F .hasRow d) none, st (F .noRow d) none]
    pure (add ops)
  -- execute.rs op_insert, op_idx_insert. A peer on a row or with `fwd` keeps its
  -- rowid (btree.rs try_save_position_for_external_balance). A peer with `eof` can
  -- miss the new row, so only `le y x` stays. An insert with a `newKey` key keeps
  -- `endAt`; others clear it and set `anyKey`. No `newKey` of the class stays.
  | "Insert" | "IdxInsert" => do
    let p ← nat fs (if name == "Insert" then "cursor" else "cursor_id")
    if !isO p then return bs
    let app : List Cond ← if name == "Insert" then do
        pure [.flagUnset (.cur (.newKey p) (← nat fs "key_reg"))]
      else pure []
    let keyOps := (cls p).map (fun x => .when app (F .anyKey x) one) ++
      (peers p).map (fun x => .when app (F .endAt x) none) ++ (cls p).flatMap keysOf
    let ops := keyOps ++ (peers p).flatMap (fun x =>
        ((peers x).flatMap fun b => [le x b, neL x b]).map (.when [.flagUnset (F .hasRow x)] · none) ++
        (peers x).map (fun b => .when [.flagUnset (F .hasRow x), .flagUnset (F .eof x),
          .flagUnset (F .fwd x)] (le b x) none) ++
        [.when [.flagUnset (F .eof x)] (F .noRow x) none, st (F .gap x) none]) ++
      (cls p).map (fun y => st (F .first y) none) ++ clrAll p
    pure (add ops)
  | _ =>
    if cs.all (!isO ·) && (moveOps.contains name || openOps.contains name) then pure bs
    else if regOnlyOps.contains name && cs.isEmpty then pure bs
    -- These read the cursor and do not move it.
    else if ["ColumnRange", "RowId", "RowData", "IdxRowId", "IfNullRow"].contains name then pure bs
    -- A new ephemeral b-tree has no keys. A new cursor has no `newKey`.
    else if ["OpenEphemeral", "OpenAutoindex", "OpenDup", "ResetSorter"].contains name then do
      let anyOps : List Op ← if name == "OpenDup" then do
          let n ← nat fs "new_cursor_id"
          let o ← nat fs "original_cursor_id"
          pure (if n == o then [] else
            [st (F .anyKey n) none, .when [.flagSet (F .anyKey o)] (F .anyKey n) one])
        else pure (if name == "ResetSorter" then [] else cs.map fun c => st (F .anyKey c) none)
      pure (add (cs.flatMap (fun c => (cls c).flatMap clrAll ++ keysOf c) ++ anyOps))
    else if moveOps.contains name || openOps.contains name then
      pure (add (cs.flatMap clrAll ++ if name.startsWith "Open" || name == "Close" then cs.flatMap keysOf else []))
    else pure (add (tr.ord.flatMap clrAll ++
      tr.keys.flatMap fun (q, r) => [st (.cur (.newKey q) r) none, st (F .anyKey q) one]))

/-- The cursors of a fact about the rows of a b-tree, or `none` for another flag. -/
def onTree : Loc → Option (List Nat)
  | .cur (.le b) a | .cur (.ne b) a => some [a, b]
  | .cur (.newKey q) _ => some [q]
  | .cur k c => if [CurFlag.empty, .nonEmpty, .noRow, .hasRow, .first, .gap, .fwd, .endAt, .eof].contains k
    then some [c] else none
  | _ => none

/-- Sets a fact about the rows of a b-tree only when the cursors of the fact and `cs`
have `eph` and pairwise `shr`: they use one ephemeral b-tree, which only the
cursors of the program reach, so the rules see each write to it. -/
def onEph (cs : List Nat) (o : Op) : List Op :=
  match o with
  | .set l (some v) => (go [] l v).getD [o]
  | .when ds l (some v) => (go ds l v).getD [o]
  | _ => [o]
where
  go (ds : List Cond) (l : Loc) (v : Val) : Option (List Op) := do
    let ys := ((← onTree l) ++ cs).eraseDups
    let eph : List Cond := ys.map fun a => .flagSet (.cur .eph a)
    let shr : List Cond := ys.flatMap fun a => (ys.filter (a < ·)).map fun b => .flagSet (shrL a b)
    pure [.when ds l none, .when (ds ++ eph ++ shr) l (some v)]

/-- Adds the cursor flags and the `nullAcc` flags to the branches `bs` of
the instruction `t`. -/
def curFlags (tr : Tracked) (pc : Nat) (t : Tree) (bs : Array Branch) :
    Except String (Array Branch) := do
  let bs ← ordFlags tr pc t (hashFlags tr pc t (← curFlags0 tr pc t (← slotFlags tr t bs)))
  let fs := opFields t
  let nullRegs : List Nat ←
    if opName t == "Null" || opName t == "BeginSubrtn" then do
      let d ← nat fs "dest"
      let e ← optNat fs "dest_end"
      pure (List.range ((e.getD d) - d + 1) |>.map (d + ·))
    else pure []
  let flagOps (b : Branch) : List Op := tr.accs.filterMap fun a =>
    if nullRegs.contains a then some (.set (.cur .nullAcc a) (some (.int 1)))
    else if b.ops.any (Op.writesReg a) then some (.set (.cur .nullAcc a) none)
    else none
  -- `newKey`: see the flag. `NewRowid` writes `rowid_reg` (execute.rs
  -- new_rowid_inner), and any other write to the register clears the flag.
  let newRowid : Option (Nat × Nat) := do
    guard (opName t == "NewRowid")
    let c ← (nat fs "cursor").toOption
    guard (tr.ord.contains c)
    pure (c, ← (nat fs "rowid_reg").toOption)
  let keyOps (b : Branch) : List Op := tr.keys.flatMap fun (q, r) =>
    let l := .cur (.newKey q) r
    if newRowid == some (q, r) then [.set l none, .when [.flagUnset (.cur .anyKey q)] l (some (.int 1))]
    else if b.ops.any (Op.writesReg r) then [.set l none]
    else []
  let cs := (cursorIds t).toList
  let bs := bs.map fun b => { b with ops := (b.ops ++ flagOps b ++ keyOps b).flatMap (onEph cs) }
  match minMaxStep t, bs.toList with
  -- execute.rs op_agg_step_min_max: when the accumulator is not a
  -- `Register::Aggregate` (read_and_aggregate, registers.rs), it stores 0.
  | some (a, x), [b] =>
    if b.cond == .always then
      let zero := b.ops.map fun o => if o == .write x then .set (.reg x) (some (.int 0)) else o
      pure #[{ b with cond := .flagSet (.cur .nullAcc a), ops := zero },
             { b with cond := .flagUnset (.cur .nullAcc a) }]
    else pure bs
  | _, _ => pure bs

end Vdbe.Decode

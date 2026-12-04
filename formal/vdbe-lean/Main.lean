import Vdbe

/-!
`vdbe-check DUMP` reads a dump with one JSON program per line. It uses only the
fields `nregs`, `cursors` (a list of strings, optional) and `insns[i].d`. For each program it prints one JSON line with
the verdict, the rejected `(pc, reg)` pairs and the time in microseconds. At the
end it prints a summary line. A program with more than `VDBE_MAX_INSNS`
instructions (default `defaultMaxInsns`) gets the verdict `skip`. The exit code is 1
when a verdict is not `accept` or `skip`. `vdbe-check --trace FILE` replays a differential
trace on the model (`Vdbe/Tools/Trace.lean`). Its exit code is 1 when a run fails.
`vdbe-check --halt DUMP` also looks for a rank certificate (`checkHalt`). Each
line then has `halt` (`Halts`), `haltOut` (`HaltsOut`: a result row also costs
fuel) and the pcs of a `cycle` without fuel steps. The runner tries the
relaxed check only when the strong check fails. The summary has the number of
programs that halt, the number that only the relaxed check proves, and the
first programs that neither check proves.
-/

open Vdbe Vdbe.Debug

namespace Json

partial def skipNest (b : ByteArray) (depth i : Nat) : Except String Nat := do
  if i ≥ b.size then throw "unterminated JSON value"
  let c := peek b i
  if c == 34 then skipNest b depth (← skipStr b 34 (i + 1))
  else if c == 91 || c == 123 then skipNest b (depth + 1) (i + 1)
  else if c == 93 || c == 125 then
    if depth == 1 then pure (i + 1) else skipNest b (depth - 1) (i + 1)
  else skipNest b depth (i + 1)

partial def scalarEnd (b : ByteArray) (i : Nat) : Nat :=
  let c := peek b i
  if i ≥ b.size || c == 44 || c == 93 || c == 125 || c == 32 then i else scalarEnd b (i + 1)

def skipVal (b : ByteArray) (i0 : Nat) : Except String Nat := do
  let i := skipWs b i0
  let c := peek b i
  if c == 34 then skipStr b 34 (i + 1)
  else if c == 91 || c == 123 then skipNest b 0 i
  else pure (scalarEnd b i)

def hexVal (c : UInt8) : Nat :=
  if c ≥ 48 && c ≤ 57 then (c - 48).toNat
  else if c ≥ 97 && c ≤ 102 then (c - 87).toNat
  else if c ≥ 65 && c ≤ 70 then (c - 55).toNat
  else 0

def pushUtf8 (acc : ByteArray) (cp : Nat) : ByteArray :=
  (String.singleton (Char.ofNat cp)).toUTF8.foldl (·.push ·) acc

/-- `i` is after the opening quote. Decodes the JSON escapes. -/
partial def str (b : ByteArray) (i : Nat) (acc : ByteArray) : Except String (ByteArray × Nat) := do
  if i ≥ b.size then throw "unterminated JSON string"
  let c := peek b i
  if c == 34 then return (acc, i + 1)
  if c != 92 then return ← str b (i + 1) (acc.push c)
  let e := peek b (i + 1)
  match e with
  | 110 => str b (i + 2) (acc.push 10)
  | 116 => str b (i + 2) (acc.push 9)
  | 114 => str b (i + 2) (acc.push 13)
  | 98 => str b (i + 2) (acc.push 8)
  | 102 => str b (i + 2) (acc.push 12)
  | 117 =>
    let cp := (List.range 4).foldl (fun n k => n * 16 + hexVal (peek b (i + 2 + k))) 0
    str b (i + 6) (pushUtf8 acc cp)
  | _ => str b (i + 2) (acc.push e)

/-- `i` is at a key. Returns the key and the index after `:`. -/
def key (b : ByteArray) (i0 : Nat) : Except String (String × Nat) := do
  let i := skipWs b i0
  if peek b i != 34 then throw s!"expected key at {i}"
  let (k, j) ← str b (i + 1) .empty
  let j := skipWs b j
  if peek b j != 58 then throw s!"expected : at {j}"
  return (String.fromUTF8! k, j + 1)

/-- After a member: returns `some i` at the next member, or `none` at the end. -/
def next (b : ByteArray) (i0 : Nat) (close : UInt8) : Except String (Option Nat) := do
  let i := skipWs b i0
  let c := peek b i
  if c == 44 then return some (i + 1)
  if c == close then return none
  throw s!"expected , at {i}"

/-- `i` is after `{` of an instruction object. Returns the `d` field. -/
partial def insnD (b : ByteArray) (i : Nat) (d : Option ByteArray) :
    Except String (ByteArray × Nat) := do
  let (k, j) ← key b i
  let (d, j) ← if k == "d" then do
      let j := skipWs b j
      if peek b j != 34 then throw "d is not a string"
      let (s, j) ← str b (j + 1) .empty
      pure (some s, j)
    else do pure (d, ← skipVal b j)
  match ← next b j 125 with
  | some j => insnD b j d
  | none =>
    match d with
    | some s => return (s, skipWs b j + 1)
    | none => throw "instruction without d"

partial def insns (b : ByteArray) (i0 : Nat) (acc : Array ByteArray) :
    Except String (Array ByteArray × Nat) := do
  let i := skipWs b i0
  if peek b i == 93 then return (acc, i + 1)
  if peek b i != 123 then throw s!"expected instruction object at {i}"
  let (d, j) ← insnD b (i + 1) none
  match ← next b j 93 with
  | some j => insns b j (acc.push d)
  | none => return (acc.push d, skipWs b j + 1)

/-- `i` is after `[`. Reads a list of strings. -/
partial def strs (b : ByteArray) (i0 : Nat) (acc : Array String) :
    Except String (Array String × Nat) := do
  let i := skipWs b i0
  if peek b i == 93 && acc.isEmpty then return (acc, i + 1)
  if peek b i != 34 then throw s!"expected string at {i}"
  let (s, j) ← str b (i + 1) .empty
  let acc := acc.push (String.fromUTF8! s)
  match ← next b j 93 with
  | some j => strs b j acc
  | none => return (acc, skipWs b j + 1)

partial def top (b : ByteArray) (i : Nat) (nregs : Option Nat) (kinds : Array String)
    (code : Option (Array ByteArray)) : Except String (Nat × Array String × Array ByteArray) := do
  let (k, j) ← key b i
  let (nregs, kinds, code, j) ← if k == "nregs" then do
      let j := skipWs b j
      let e := scalarEnd b j
      match (String.fromUTF8! (b.extract j e)).toNat? with
      | some n => pure (some n, kinds, code, e)
      | none => throw "nregs is not a number"
    else if k == "insns" then do
      let j := skipWs b j
      if peek b j != 91 then throw "insns is not a list"
      let (xs, j) ← insns b (j + 1) #[]
      pure (nregs, kinds, some xs, j)
    else if k == "cursors" then do
      let j := skipWs b j
      if peek b j != 91 then throw "cursors is not a list"
      let (ks, j) ← strs b (j + 1) #[]
      pure (nregs, ks, code, j)
    else do pure (nregs, kinds, code, ← skipVal b j)
  match ← next b j 125 with
  | some j => top b j nregs kinds code
  | none =>
    match nregs, code with
    | some n, some c => return (n, kinds, c)
    | _, _ => throw "missing nregs or insns"

def program (b : ByteArray) : Except String (Nat × Array String × Array ByteArray) := do
  let i := skipWs b 0
  if peek b i != 123 then throw "expected {"
  top b (i + 1) none #[] none

/-- A JSON value of a trace line. Objects and other values are `other`. -/
inductive J where
  | num (k : Int)
  | str (s : String)
  | arr (xs : Array J)
  | other
  deriving Inhabited

partial def val (b : ByteArray) (i0 : Nat) : Except String (J × Nat) := do
  let i := skipWs b i0
  let c := peek b i
  if c == 34 then
    let (s, j) ← str b (i + 1) .empty
    return (.str (String.fromUTF8! s), j)
  if c == 45 || (c ≥ 48 && c ≤ 57) then
    let e := scalarEnd b i
    return ((String.fromUTF8! (b.extract i e)).toInt?.elim .other .num, e)
  if c != 91 then return (.other, ← skipVal b i)
  let mut j := skipWs b (i + 1)
  let mut xs := #[]
  if peek b j == 93 then return (.arr xs, j + 1)
  repeat
    let (x, k) ← val b j
    xs := xs.push x
    match ← next b k 93 with
    | some k => j := k
    | none => return (.arr xs, skipWs b k + 1)
  throw "unreachable"

/-- The members of the top object of a line. -/
def fields (b : ByteArray) : Except String (Array (String × J)) := do
  let mut i := skipWs b 0
  if peek b i != 123 then throw "expected {"
  i := i + 1
  let mut acc := #[]
  if peek b (skipWs b i) == 125 then return acc
  repeat
    let (k, j) ← key b i
    let (v, j) ← val b j
    acc := acc.push (k, v)
    match ← next b j 125 with
    | some j => i := j
    | none => return acc
  throw "unreachable"

end Json

/-- Escapes `s` for a JSON string: quotes, backslashes and control characters. -/
def esc (s : String) : String :=
  s.foldl (fun acc ch =>
    if ch == '"' || ch == '\\' then acc.push '\\' |>.push ch
    else if ch == '\n' then acc ++ "\\n"
    else if ch == '\t' then acc ++ "\\t"
    else if ch == '\r' then acc ++ "\\r"
    else if ch.toNat < 32 then
      let h := Nat.toDigits 16 ch.toNat
      acc ++ "\\u" ++ String.ofList (List.replicate (4 - h.length) '0' ++ h)
    else acc.push ch) ""

/-- The largest program that `vdbe-check DUMP` checks. The largest sqltest program has
62947 instructions and takes 43 s. The search on a core test program with 158k
instructions does not stop. -/
def defaultMaxInsns : Nat := 100000

/-- The verdict, the reason and the sink errors of one dump line. With `halt`,
also the results of `checkHalt` with `Branch.fuel` and with `Branch.fuelOut`,
and a cycle of the last check that fails. -/
def run (line : ByteArray) (fuel maxInsns : Nat) (halt : Bool) :
    IO (String × String × Array (Nat × Nat) × Option (Bool × Bool × List Nat)) := do
  match Json.program line with
  | .error e => return ("bad-json", e, #[], none)
  | .ok (nregs, kinds, ds) =>
    if ds.size > maxInsns then return ("skip", s!"{ds.size} instructions", #[], none)
    match Decode.program nregs kinds ds with
    | .error e =>
      if e.endsWith "unknown opcode" then return ("unknown-opcode", e, #[], none)
      else if e.startsWith "!reg" then return ("bad-reg", e, #[], none)
      else return ("bad-shape", e, #[], none)
    | .ok p =>
      let ts := match (← IO.getEnv "VDBE_TIERS") with
        | some e => (e.splitOn ",").filterMap fun x =>
            if x.endsWith "n" then (x.replace "n" "").toNat?.map (·, true, false)
            else if x.endsWith "z" then (x.replace "z" "").toNat?.map (·, false, true)
            else x.toNat?.map (·, false, false)
        | none => Decider.tiers
      -- `hl` is `checkRank` on a certificate that `checkCert` accepts, which
      -- `checkHalt_sound` proves. When it is `true`, `haltOut` is `true` by
      -- `halts_out_of_halts`, else `checkHaltOut_sound` proves it.
      let (res, hl) := if halt then
          let (r, h, cy) := Decider.searchHalt Branch.fuel p fuel ts
          if h then (r, some (true, true, cy)) else
          let (_, ho, cy') := Decider.searchHalt Branch.fuelOut p fuel ts
          (r, some (false, ho, if ho then cy else cy'))
        else (Decider.searchAll p fuel ts, none)
      match res with
      | .error e => return ("undecided", e, #[], hl)
      | .ok (c, inv, ok) =>
        -- `ok` is `checkCert p c inv`, which `checkCert_sound` proves safe.
        if ok then return ("accept", "", #[], hl)
        match Decider.report c p inv with
        | .error e => return ("undecided", e, #[], hl)
        | .ok errs =>
          let errs := errs.qsort (fun a b => a.1 < b.1 || (a.1 == b.1 && a.2 < b.2))
          let errs := errs.foldl (fun acc x => if acc.back? == some x then acc else acc.push x) #[]
          return if errs.isEmpty then ("undecided", "checkCert rejects", errs, hl)
            else ("reject", "", errs, hl)

/-- The numbers of the summary: the count of each verdict, the total time,
the number of programs that halt, the number that only `HaltsOut` proves, and
the first programs that neither proves with their cycles. -/
structure Tally where
  counts : Std.HashMap String Nat := {}
  total : Nat := 0
  halts : Nat := 0
  haltsOut : Nat := 0
  noHalt : Array (Nat × List Nat) := #[]

partial def loop (h : IO.FS.Handle) (out : IO.FS.Stream) (fuel maxInsns : Nat) (halt : Bool)
    (idx : Nat) (ty : Tally) : IO (Tally × Nat) := do
  let line ← h.getLine
  if line.isEmpty then return (ty, idx)
  let bytes := line.toUTF8
  let t0 ← IO.monoNanosNow
  let (v, why, errs, hl) ← run bytes fuel maxInsns halt
  -- Force the result before the clock stops.
  let n := v.length + why.length + errs.size + (hl.map (·.2.2.length)).getD 0
  let t1 ← IO.monoNanosNow
  let us := (t1 - t0) / 1000
  let es := ",".intercalate (errs.toList.map fun (p, r) => s!"[{p},{r}]")
  let hs := match hl with
    | some (b, bo, cy) =>
      s!",\"halt\":{b},\"haltOut\":{bo},\"cycle\":[{",".intercalate (cy.map toString)}]"
    | none => ""
  out.putStrLn s!"\{\"i\":{idx},\"v\":\"{v}\",\"e\":[{es}],\"why\":\"{esc why}\",\"us\":{us},\"n\":{n}{hs}}"
  out.flush
  let ty := { ty with counts := ty.counts.insert v (ty.counts.getD v 0 + 1), total := ty.total + us }
  let ty := match hl with
    | some (true, _, _) => { ty with halts := ty.halts + 1 }
    | some (false, true, _) => { ty with haltsOut := ty.haltsOut + 1 }
    | some (false, false, cy) =>
      if ty.noHalt.size < 20 then { ty with noHalt := ty.noHalt.push (idx, cy) } else ty
    | none => ty
  loop h out fuel maxInsns halt (idx + 1) ty

def showBits (n : Nat) : List Nat := (List.range n.log2.succ).filter n.testBit

/-- `vdbe-check --inv DUMP IDX` prints the invariant of one program. -/
def dumpInv (path : String) (idx : Nat) : IO Unit := do
  let ls ← IO.FS.lines path
  let some (nregs, kinds, ds) := (Json.program ls[idx]!.toUTF8).toOption | IO.println "bad json"
  let p ← IO.ofExcept (Decode.program nregs kinds ds)
  let c := Decider.buildCtx p
  IO.println s!"guards {repr c.guards}"
  for h : g in [0:c.dom.size] do
    IO.println s!"dom g{g}: {repr c.dom[g]}"
  -- `VDBE_TIER=k` selects tier `k`, and `VDBE_ROUNDS=n` runs `n` rounds of the
  -- `haltCert` loop and prints the split and the cycle of each round.
  let tk := ((← IO.getEnv "VDBE_TIER").bind String.toNat?).getD (Decider.tiers.length - 1)
  let rounds := ((← IO.getEnv "VDBE_ROUNDS").bind String.toNat?).getD 1
  let t := Decider.tiers.getD tk (1, false, false)
  let mut split := 0
  let mut res : Except String Decider.Inv := .error "no rounds"
  for _ in [0:rounds] do
    res := (Decider.search Decider.defaultFuel t.1 c p t.2.1 t.2.2 split).map (·.1) |>.mapError (·.1)
    let .ok inv := res | break
    match Decider.rankSearch Branch.fuelOut c p inv with
    | .ok _ => IO.println s!"round split {showBits split}: rank ok, cert {Decider.checkCert p c inv}"; break
    | .error cy =>
      IO.println s!"round split {showBits split}: cycle {cy}"
      let s := split ||| Decider.cycleGuards c p cy
      if s == split then break
      split := s
  match res with
  | .error e => IO.println s!"search: {e}"
  | .ok inv =>
    for h : pc in [0:inv.size] do
      if inv[pc].isEmpty then IO.println s!"{pc}: unreachable"
      for a in inv[pc] do
        let gs := (List.range a.ge.size).map fun g =>
          let e := a.ge[g]!
          s!"g{g}:{showBits e.pv}" ++ String.join (e.ex.toList.map fun (i, x) =>
            s!"[{i}=>{showBits x}]")
        IO.println s!"{pc}: defs {showBits a.defs} {gs}"

/-- Prints program `idx` with its context and invariant as Lean definitions,
so that `Vdbe.Sound.checkCert_sound` can prove it safe in the kernel. -/
def dumpLean (path : String) (idx : Nat) (name : String) : IO Unit := do
  let ls ← IO.FS.lines path
  let some (nregs, kinds, ds) := (Json.program ls[idx]!.toUTF8).toOption | IO.println "bad json"
  let p ← IO.ofExcept (Decode.program nregs kinds ds)
  let c := Decider.buildCtx p
  let inv ← IO.ofExcept ((let t := Decider.tiers.getLastD (1, false, false); Decider.search Decider.defaultFuel t.1 c p t.2.1 t.2.2).map (·.1) |>.mapError (·.1))
  let fmt {α : Type} [Repr α] (x : α) := (repr x).pretty 1000000
  IO.println s!"def {name} : Vdbe.Program :=\n  {fmt p}\n"
  IO.println s!"def {name}_ctx : Vdbe.Decider.Ctx :=\n  {fmt c}\n"
  IO.println s!"def {name}_inv : Vdbe.Decider.Inv :=\n  {fmt inv}\n"

/-- The abstract value of a register in a trace: `"u"` is undefined. -/
def traceVal : Json.J → Except String (Option Val)
  | .str "u" => pure none
  | .str "n" => pure (some .null)
  | .str "o" => pure (some .other)
  | .num k => pure (some (.int k))
  | _ => throw "bad register value"

def tracePairs : Json.J → Except String (Array (Nat × Option Val))
  | .arr xs => xs.mapM fun
    | .arr #[.num r, v] => do pure (r.toNat, ← traceVal v)
    | _ => throw "bad register pair"
  | _ => throw "expected a list of pairs"

def traceRun (fs : Array (String × Json.J)) : Except String Trace.Run := do
  let get k := (fs.find? (·.1 == k)).map (·.2)
  let init ← tracePairs ((get "init").getD (.arr #[]))
  let some (.arr ss) := get "steps" | throw "no steps"
  let steps ← ss.mapM fun
    | .arr #[.num pc, d] => do pure (pc.toNat, ← tracePairs d)
    | _ => throw "bad step"
  let some (.str fin) := get "end" | throw "no end"
  return { init, steps, fin }

def showTraceVal : Option Val → String
  | none => "\"u\""
  | some .null => "\"n\""
  | some .other => "\"o\""
  | some (.int k) => toString k

/-- `vdbe-check --trace FILE` replays each run of a differential trace on the
model. It prints one JSON line for each run that fails, then a summary line. -/
def traceMain (path : String) : IO UInt32 := do
  let h ← IO.FS.Handle.mk path .read
  let out ← IO.getStdout
  let mut progs : Std.HashMap String (String × Except String (Program × Array ByteArray)) := {}
  let mut runs := 0
  let mut steps := 0
  let mut ok := 0
  let mut fails : Std.HashMap String Nat := {}
  repeat
    let line ← h.getLine
    if line.isEmpty then break
    let b := line.toUTF8
    let fs := match Json.fields b with
      | .ok fs => fs
      | .error _ => #[]
    let get k := (fs.find? (·.1 == k)).map (·.2)
    if let some (.str id) := get "prog" then
      if !progs.contains id then
        let sql := match get "sql" with | some (.str s) => s | _ => ""
        let dec := match Json.program b with
          | .error e => .error e
          | .ok (n, ks, ds) => (Decode.program n ks ds).map (·, ds)
        progs := progs.insert id (sql, dec)
      continue
    runs := runs + 1
    let id := match get "run" with | some (.str id) => id | _ => ""
    let (sql, res) : String × Except String Trace.Fail := match (progs[id]? : Option (String × Except String (Program × Array ByteArray))), traceRun fs with
      | none, _ => ("", .error "no-prog")
      | some (sql, _), .error e => (sql, .error s!"bad-run: {e}")
      | some (sql, .error e), _ => (sql, .error s!"decode: {e}")
      | some (sql, .ok (p, _)), .ok r =>
        match Trace.replay p r with
        | .ok _ => (sql, .error "")
        | .error f => (sql, .ok f)
    if let .ok r := traceRun fs then steps := steps + r.steps.size
    match res with
    | .error "" => ok := ok + 1
    | .error e =>
      let why := (e.splitOn ":").head!
      fails := fails.insert why (fails.getD why 0 + 1)
      out.putStrLn s!"\{\"prog\":\"{esc id}\",\"sql\":\"{esc sql}\",\"reason\":\"{esc e}\"}"
    | .ok f =>
      fails := fails.insert f.reason (fails.getD f.reason 0 + 1)
      let d := match progs[id]? with
        | some (_, .ok (_, ds)) => (ds[f.pc]?.map String.fromUTF8!).getD ""
        | _ => ""
      let rs := ",".intercalate (f.regs.toList.map fun (r, a, c) =>
        s!"[{r},{showTraceVal a},{showTraceVal c}]")
      out.putStrLn (s!"\{\"prog\":\"{esc id}\",\"sql\":\"{esc sql}\",\"step\":{f.step}," ++
        s!"\"pc\":{f.pc},\"d\":\"{esc d}\",\"regs\":[{rs}],\"reason\":\"{f.reason}\"}")
  let cs := ",".intercalate (fails.toList.map fun (k, v) => s!"\"{esc k}\":{v}")
  out.putStrLn (s!"\{\"summary\":\{\"programs\":{progs.size},\"runs\":{runs},\"steps\":{steps}," ++
    s!"\"ok\":{ok},\"failing\":{runs - ok},\"reasons\":\{{cs}}}}")
  return if runs == ok then 0 else 1

def main (args : List String) : IO UInt32 := do
  if let ["--trace", path] := args then
    return ← traceMain path
  if let ["--lean", path, idx, name] := args then
    dumpLean path idx.toNat! name
    return 0
  if let ["--inv", path, idx] := args then
    dumpInv path idx.toNat!
    return 0
  let (halt, args) := match args with
    | "--halt" :: rest => (true, rest)
    | _ => (false, args)
  let some path := args.head? | do IO.eprintln "usage: vdbe-check [--halt] DUMP [FUEL]"; return 2
  let fuel := (args[1]?.bind String.toNat?).getD Decider.defaultFuel
  let maxInsns := ((← IO.getEnv "VDBE_MAX_INSNS").bind String.toNat?).getD defaultMaxInsns
  let h ← IO.FS.Handle.mk path .read
  let out ← IO.getStdout
  let (ty, n) ← loop h out fuel maxInsns halt 0 {}
  let cs := ",".intercalate (ty.counts.toList.map fun (k, v) => s!"\"{k}\":{v}")
  let hs := if halt then
      let nh := ",".intercalate (ty.noHalt.toList.map fun (i, cy) =>
        s!"\{\"i\":{i},\"cycle\":[{",".intercalate (cy.map toString)}]}")
      s!",\"halts\":{ty.halts},\"halts_out\":{ty.haltsOut},\"no_halt\":[{nh}]"
    else ""
  out.putStrLn s!"\{\"summary\":\{\"programs\":{n},{cs},\"total_us\":{ty.total}{hs}}}"
  let bad := ty.counts.fold (fun acc k v => if k == "accept" || k == "skip" then acc else acc + v) 0
  return if bad == 0 then 0 else 1

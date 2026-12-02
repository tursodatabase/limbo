import Vdbe.Spec.Debug

/-!
# Fields of a `Debug` tree

Reads the named fields of one `Insn`. A missing field or a value of the wrong
shape is an error, so the decider fails closed.
-/

namespace Vdbe.Decode
open Debug

abbrev Fields := Array (String × Tree)

def fld (fs : Fields) (k : String) : Except String Tree :=
  match fs.find? (·.1 == k) with
  | some (_, t) => pure t
  | none => throw s!"missing field {k}"

def asNat : Tree → Except String Nat
  | .atom s => match s.toNat? with
    | some n => pure n
    | none => throw s!"not a number: {s}"
  | _ => throw "not a number"

def asInt : Tree → Except String Int
  | .atom s => match s.toInt? with
    | some n => pure n
    | none => throw s!"not an integer: {s}"
  | _ => throw "not an integer"

def asBool : Tree → Except String Bool
  | .atom "true" => pure true
  | .atom "false" => pure false
  | _ => throw "not a bool"

/-- A resolved `BranchOffset`: `Offset(n)`. `Label` and `Placeholder` fail. -/
def asOff : Tree → Except String Nat
  | .tup "Offset" #[x] => asNat x
  | _ => throw "not an Offset"

def asOpt : Tree → Except String (Option Tree)
  | .atom "None" => pure none
  | .tup "Some" #[x] => pure (some x)
  | _ => throw "not an Option"

def asList : Tree → Except String (Array Tree)
  | .list xs => pure xs
  | _ => throw "not a list"

def asRec : Tree → Except String Fields
  | .struct _ fs => pure fs
  | _ => throw "not a struct"

def nat (fs : Fields) (k : String) : Except String Nat := do asNat (← fld fs k)
def int (fs : Fields) (k : String) : Except String Int := do asInt (← fld fs k)
def bool (fs : Fields) (k : String) : Except String Bool := do asBool (← fld fs k)
def off (fs : Fields) (k : String) : Except String Nat := do asOff (← fld fs k)
def optNat (fs : Fields) (k : String) : Except String (Option Nat) := do
  match ← asOpt (← fld fs k) with
  | none => pure none
  | some t => some <$> asNat t
def sub (fs : Fields) (k : String) : Except String Fields := do asRec (← fld fs k)

end Vdbe.Decode

/-!
# A parser for the Rust `Debug` text of an `Insn`

The parser reads the text into a generic tree. It keeps names, field names and
atoms (numbers, identifiers). It drops the contents of string literals.
-/

namespace Vdbe.Debug

inductive Tree where
  | atom (s : String)
  | str
  | tup (name : String) (args : Array Tree)
  | struct (name : String) (fields : Array (String × Tree))
  | list (items : Array Tree)
  | map (items : Array (Tree × Tree))

instance : Inhabited Tree := ⟨.str⟩

def isAtomByte (c : UInt8) : Bool :=
  (c ≥ 48 && c ≤ 57) || (c ≥ 65 && c ≤ 90) || (c ≥ 97 && c ≤ 122) ||
    c == 95 || c == 46 || c == 45 || c == 43 || c == 35

@[inline] def peek (b : ByteArray) (i : Nat) : UInt8 :=
  if h : i < b.size then b[i] else 0

partial def skipWs (b : ByteArray) (i : Nat) : Nat :=
  let c := peek b i
  if c == 32 || c == 10 || c == 9 || c == 13 then skipWs b (i + 1) else i

partial def atomEnd (b : ByteArray) (i : Nat) : Nat :=
  if i < b.size && isAtomByte (peek b i) then atomEnd b (i + 1) else i

/-- `i` is after the opening quote. Returns the index after the closing quote. -/
partial def skipStr (b : ByteArray) (q : UInt8) (i : Nat) : Except String Nat :=
  if i ≥ b.size then throw "unterminated literal"
  else
    let c := peek b i
    if c == 92 then skipStr b q (i + 2)
    else if c == q then pure (i + 1)
    else skipStr b q (i + 1)

/-- `i` is after `<`. Skips text such as `<uninit>`. -/
partial def skipAngle (b : ByteArray) (depth i : Nat) : Except String Nat :=
  if i ≥ b.size then throw "unterminated <"
  else
    let c := peek b i
    if c == 45 && peek b (i + 1) == 62 then skipAngle b depth (i + 2)
    else if c == 60 then skipAngle b (depth + 1) (i + 1)
    else if c == 62 then (if depth == 1 then pure (i + 1) else skipAngle b (depth - 1) (i + 1))
    else skipAngle b depth (i + 1)

mutual
  partial def value (b : ByteArray) (i0 : Nat) : Except String (Tree × Nat) := do
    let i := skipWs b i0
    let c := peek b i
    if c == 34 then return (.str, ← skipStr b 34 (i + 1))
    else if c == 39 then return (.atom "char", ← skipStr b 39 (i + 1))
    else if c == 91 then
      let (xs, j) ← seq b 93 #[] (i + 1)
      return (.list xs, j)
    else if c == 40 then
      let (xs, j) ← seq b 41 #[] (i + 1)
      return (.tup "" xs, j)
    else if c == 123 then
      let (xs, j) ← mapBody b #[] (i + 1)
      return (.map xs, j)
    else if c == 60 then return (.atom "<>", ← skipAngle b 1 (i + 1))
    else if isAtomByte c then
      let j := atomEnd b i
      let name := String.fromUTF8! (b.extract i j)
      -- Generic arguments such as `PhantomData<fn() -> usize>`.
      let j ← if peek b j == 60 then skipAngle b 1 (j + 1) else pure j
      let k := skipWs b j
      let d := peek b k
      if d == 123 then
        let (fs, k') ← fields b #[] (k + 1)
        return (.struct name fs, k')
      else if d == 40 then
        let (xs, k') ← seq b 41 #[] (k + 1)
        return (.tup name xs, k')
      -- Bitflags such as `LEFT | OUTER`.
      else if d == 124 then
        let (_, k') ← value b (k + 1)
        return (.atom name, k')
      else return (.atom name, j)
    else throw s!"unexpected byte {c} at {i}"

  partial def seq (b : ByteArray) (close : UInt8) (acc : Array Tree) (i0 : Nat) :
      Except String (Array Tree × Nat) := do
    let i := skipWs b i0
    if peek b i == close then return (acc, i + 1)
    let (v, j) ← value b i
    let j := skipWs b j
    let c := peek b j
    if c == 44 then seq b close (acc.push v) (j + 1)
    else if c == close then return (acc.push v, j + 1)
    else throw s!"expected , at {j}"

  partial def fields (b : ByteArray) (acc : Array (String × Tree)) (i0 : Nat) :
      Except String (Array (String × Tree) × Nat) := do
    let i := skipWs b i0
    if peek b i == 125 then return (acc, i + 1)
    let j := atomEnd b i
    if j == i then throw s!"expected field name at {i}"
    let name := String.fromUTF8! (b.extract i j)
    let k := skipWs b j
    if name == ".." then
      if peek b k == 125 then return (acc, k + 1) else throw "expected } after .."
    if peek b k != 58 then throw s!"expected : at {k}"
    let (v, l) ← value b (k + 1)
    let l := skipWs b l
    let c := peek b l
    if c == 44 then fields b (acc.push (name, v)) (l + 1)
    else if c == 125 then return (acc.push (name, v), l + 1)
    else throw s!"expected , or }} at {l}"

  partial def mapBody (b : ByteArray) (acc : Array (Tree × Tree)) (i0 : Nat) :
      Except String (Array (Tree × Tree) × Nat) := do
    let i := skipWs b i0
    if peek b i == 125 then return (acc, i + 1)
    let (k, j) ← value b i
    let j := skipWs b j
    let (e, l) ← if peek b j == 58 then do
        let (v, l) ← value b (j + 1)
        pure ((k, v), l)
      else pure ((k, Tree.str), j)
    let l := skipWs b l
    let c := peek b l
    if c == 44 then mapBody b (acc.push e) (l + 1)
    else if c == 125 then return (acc.push e, l + 1)
    else throw s!"expected , or }} at {l}"
end

def parse (b : ByteArray) : Except String Tree := do
  let (t, i) ← value b 0
  if skipWs b i != b.size then throw s!"trailing text at {i}"
  return t

end Vdbe.Debug

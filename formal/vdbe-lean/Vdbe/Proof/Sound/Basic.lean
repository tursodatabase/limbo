import Vdbe.Proof.Decider

/-!
# Lemmas about the data structures of the decider

Bitsets, array lookups and the list helpers that `checkCert` uses.
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

/-! ## Bitsets -/

@[simp] theorem tb_bit (i j : Nat) : tb (bit i) j = decide (i = j) := by
  simp [tb, bit, Nat.one_shiftLeft, Nat.testBit_two_pow]

@[simp] theorem tb_or (a b i : Nat) : tb (a ||| b) i = (tb a i || tb b i) := Nat.testBit_or ..

@[simp] theorem tb_and (a b i : Nat) : tb (a &&& b) i = (tb a i && tb b i) := Nat.testBit_and ..

@[simp] theorem tb_andNot (a b i : Nat) : tb (andNot a b) i = (tb a i && !tb b i) := by
  simp only [tb, andNot, Nat.testBit_xor, Nat.testBit_and]
  cases a.testBit i <;> cases b.testBit i <;> rfl

@[simp] theorem tb_zero (i : Nat) : tb 0 i = false := Nat.zero_testBit i

@[simp] theorem tb_full (n i : Nat) : tb (bit n - 1) i = decide (i < n) := by
  simp [tb, bit, Nat.one_shiftLeft, Nat.testBit_two_pow_sub_one]

theorem eq_zero_iff (a : Nat) : a = 0 ↔ ∀ i, tb a i = false := by
  constructor
  · intro h i; subst h; simp
  · intro h; exact Nat.eq_of_testBit_eq fun i => by simpa [tb] using h i

theorem ne_zero_of_tb {a i : Nat} (h : tb a i = true) : a ≠ 0 := by
  intro h0; rw [eq_zero_iff] at h0; simp [h0 i] at h

theorem subset_iff (a b : Nat) : subset a b = true ↔ ∀ i, tb a i = true → tb b i = true := by
  simp only [subset, beq_iff_eq, eq_zero_iff, tb_andNot]
  constructor
  · intro h i hi; have := h i; simp [hi] at this; exact this
  · intro h i; cases hi : tb a i <;> simp [h i, hi]

/-! ## Options and arrays -/

theorem getElem!_of_getElem? {α : Type} [Inhabited α] {xs : Array α} {i : Nat} {v : α}
    (h : xs[i]? = some v) : xs[i]! = v := by
  rw [getElem!_def, h]

theorem getElem?_of_lt {α : Type} [Inhabited α] {xs : Array α} {i : Nat} (h : i < xs.size) :
    xs[i]? = some xs[i]! := by
  rw [getElem!_def]; simp [h]

theorem getElem!_mem_or {α : Type} [Inhabited α] (xs : Array α) (i : Nat) :
    xs[i]! ∈ xs ∨ xs[i]! = default := by
  rw [getElem!_def]
  split
  · next v h => exact .inl (Array.mem_iff_getElem?.2 ⟨i, h⟩)
  · exact .inr rfl

theorem getElem?_set! {α : Type} (xs : Array α) (i j : Nat) (v : α) :
    (xs.set! i v)[j]? = if i = j then (if i < xs.size then some v else none) else xs[j]? := by
  rw [Array.set!_eq_setIfInBounds, Array.getElem?_setIfInBounds]

@[simp] theorem size_set! {α : Type} (xs : Array α) (i : Nat) (v : α) :
    (xs.set! i v).size = xs.size := by
  rw [Array.set!_eq_setIfInBounds, Array.size_setIfInBounds]

theorem getElem?_lt {α : Type} {xs : Array α} {i : Nat} {v : α} (h : xs[i]? = some v) :
    i < xs.size := by
  rcases Nat.lt_or_ge i xs.size with h' | h'
  · exact h'
  · simp [Array.getElem?_eq_none h'] at h

theorem exists_getElem? {α : Type} {xs : Array α} {i : Nat} (h : i < xs.size) :
    ∃ v, xs[i]? = some v := ⟨xs[i], by simp [h]⟩

theorem all_mem {α : Type} {p : α → Bool} {xs : Array α} (h : xs.all p = true) {x : α}
    (hx : x ∈ xs) : p x = true := by
  rw [Array.all_eq_true] at h
  obtain ⟨i, hi, rfl⟩ := Array.getElem_of_mem hx
  exact h i hi

theorem any_mem {α : Type} {p : α → Bool} {xs : Array α} (h : xs.any p = true) :
    ∃ x ∈ xs, p x = true := by
  rw [Array.any_eq_true] at h
  obtain ⟨i, hi, h⟩ := h
  exact ⟨xs[i], Array.getElem_mem hi, h⟩

/-! ## `findA` -/

theorem findA_go_spec {α : Type} [DecidableEq α] (xs : Array α) (x : α) :
    ∀ k i j, findA.go xs x k i = some j → xs[j]? = some x := by
  intro k
  induction k with
  | zero => intro i j h; simp [findA.go] at h
  | succ k ih =>
    intro i j h
    simp only [findA.go] at h
    split at h
    · next hi =>
      split at h
      · next hx => cases h; rw [Array.getElem?_eq_getElem hi, hx]
      · exact ih _ _ h
    · cases h

theorem findA_spec {α : Type} [DecidableEq α] {xs : Array α} {x : α} {j : Nat}
    (h : findA xs x = some j) : xs[j]? = some x :=
  findA_go_spec xs x _ _ _ h

theorem findA_go_isSome {α : Type} [DecidableEq α] (xs : Array α) (x : α) (j : Nat)
    (hj : xs[j]? = some x) : ∀ k i, i ≤ j → j < i + k → (findA.go xs x k i).isSome := by
  intro k
  induction k with
  | zero => intro i h1 h2; omega
  | succ k ih =>
    intro i h1 h2
    have hjs := getElem?_lt hj
    simp only [findA.go]
    split
    · next hi =>
      split
      · rfl
      · next hx =>
        have : i ≠ j := by
          intro e; subst e; rw [Array.getElem?_eq_getElem hi] at hj; exact hx (Option.some.inj hj)
        exact ih (i + 1) (by omega) (by omega)
    · next hi => exact absurd (by omega) hi

theorem findA_isSome {α : Type} [DecidableEq α] {xs : Array α} {x : α} {j : Nat}
    (hj : xs[j]? = some x) : (findA xs x).isSome :=
  findA_go_isSome xs x j hj _ _ (Nat.zero_le _) (by have := getElem?_lt hj; omega)

theorem findA_some {α : Type} [DecidableEq α] {xs : Array α} {x : α}
    (h : (findA xs x).isSome) : ∃ j, findA xs x = some j ∧ xs[j]? = some x := by
  cases e : findA xs x with
  | none => simp [e] at h
  | some j => exact ⟨j, rfl, findA_spec e⟩

/-! ## `exGet` -/

theorem exGet_go_spec (ex : Array (Nat × Nat)) (i : Nat) :
    ∀ f lo hi, exGet.go ex i f lo hi = 0 ∨ (i, exGet.go ex i f lo hi) ∈ ex := by
  intro f
  induction f with
  | zero => intro lo hi; simp [exGet.go]
  | succ f ih =>
    intro lo hi
    simp only [exGet.go]
    split
    · split
      · next h =>
        rcases getElem!_mem_or ex ((lo + hi) / 2) with hm | hm
        · right
          have : ex[(lo + hi) / 2]! = (i, ex[(lo + hi) / 2]!.2) := by
            simp at h; rw [← h]
          rw [this] at hm; exact hm
        · left; rw [hm]; rfl
      · split
        · exact ih _ _
        · exact ih _ _
    · left; rfl

theorem exGet_spec (ex : Array (Nat × Nat)) (i : Nat) :
    exGet ex i = 0 ∨ (i, exGet ex i) ∈ ex :=
  exGet_go_spec ex i _ _ _

/-! ## `maskOf` and `entries` -/

theorem maskOf_go {α : Type} (q : α → Bool) :
    ∀ (l : List α) (k j : Nat), tb (maskOf.go q l k) j = true ↔
      k ≤ j ∧ ∃ e, l[j - k]? = some e ∧ q e = true := by
  intro l
  induction l with
  | nil => intro k j; simp [maskOf.go]
  | cons e es ih =>
    intro k j
    simp only [maskOf.go, tb_or, Bool.or_eq_true, ih]
    constructor
    · rintro (h | ⟨h1, e', h2, h3⟩)
      · split at h
        · simp at h; subst h; exact ⟨Nat.le_refl _, e, by simp, by assumption⟩
        · simp at h
      · refine ⟨by omega, e', ?_, h3⟩
        have : j - k = (j - (k + 1)) + 1 := by omega
        rw [this]; simpa using h2
    · rintro ⟨h1, e', h2, h3⟩
      by_cases hjk : j = k
      · subst hjk; left; simp at h2; subst h2; simp [h3]
      · right
        refine ⟨by omega, e', ?_, h3⟩
        have : j - k = (j - (k + 1)) + 1 := by omega
        rw [this] at h2; simpa using h2

theorem tb_maskOf {α : Type} (d : Array α) (q : α → Bool) (j : Nat) :
    tb (maskOf d q) j = true ↔ ∃ e, d[j]? = some e ∧ q e = true := by
  simp only [maskOf, maskOf_go, Nat.zero_le, true_and, Nat.sub_zero]
  simp

theorem mem_entries {α : Type} (d : Array α) (pv i : Nat) :
    i ∈ entries d pv ↔ i < d.size ∧ tb pv i = true := by
  simp [entries, List.mem_filter, List.mem_range]

/-! ## Folds, `mapM` and `exOf` -/

theorem foldl_inv {α β : Type} (f : β → α → β) (P : β → Prop) :
    ∀ (l : List α) (b : β), P b → (∀ b x, x ∈ l → P b → P (f b x)) → P (l.foldl f b) := by
  intro l
  induction l with
  | nil => intro b hb _; exact hb
  | cons x xs ih =>
    intro b hb hf
    exact ih _ (hf b x (by simp) hb) fun b y hy => hf b y (by simp [hy])

theorem foldlM_inv {α β : Type} (f : β → α → Option β) (P : β → Prop) :
    ∀ (l : List α) (b : β), P b → (∀ b x, x ∈ l → P b → ∃ b', f b x = some b' ∧ P b') →
      ∃ b', l.foldlM f b = some b' ∧ P b' := by
  intro l
  induction l with
  | nil => intro b hb _; exact ⟨b, rfl, hb⟩
  | cons x xs ih =>
    intro b hb hf
    obtain ⟨b1, h1, p1⟩ := hf b x (by simp) hb
    obtain ⟨b2, h2, p2⟩ := ih b1 p1 fun b y hy => hf b y (by simp [hy])
    exact ⟨b2, by simp [List.foldlM_cons, h1, h2], p2⟩

theorem mapM_ok {α β ε : Type} (f : α → Except ε β) :
    ∀ (l : List α) (ys : List β), l.mapM f = .ok ys → ∀ x ∈ l, ∃ y ∈ ys, f x = .ok y := by
  intro l
  induction l with
  | nil => intro ys _ x hx; simp at hx
  | cons a as ih =>
    intro ys h x hx
    rw [List.mapM_cons] at h
    cases ha : f a with
    | error e => rw [ha] at h; cases h
    | ok b =>
      rw [ha] at h
      cases hs : as.mapM f with
      | error e => rw [hs] at h; cases h
      | ok bs =>
        rw [hs] at h
        cases h
        simp at hx
        rcases hx with rfl | hx
        · exact ⟨b, by simp, ha⟩
        · obtain ⟨y, hy, e⟩ := ih bs hs x hx
          exact ⟨y, by simp [hy], e⟩

theorem map_ok {α β ε : Type} {f : α → β} {x : Except ε α} {y : β} (h : f <$> x = .ok y) :
    ∃ v, x = .ok v ∧ y = f v := by
  cases x with
  | error e => cases h
  | ok v => cases h; exact ⟨v, rfl, rfl⟩

theorem mem_exOf {xs : Array (Nat × Nat)} {y : Nat × Nat} (h : y ∈ exOf xs) : y ∈ xs := by
  simp only [exOf] at h
  let L := (xs.toList.filter (·.2 != 0)).mergeSort (fun a b => a.1 ≤ b.1)
  have hL : ∀ z ∈ L, z ∈ xs := by
    intro z hz
    have := (List.mergeSort_perm _ _).mem_iff.1 hz
    exact Array.mem_def.2 (List.mem_filter.1 this).1
  have := foldl_inv (fun (acc : Array (Nat × Nat)) x =>
      if acc.back?.map (·.1) == some x.1 then acc else acc.push x)
    (fun acc => ∀ z ∈ acc, z ∈ xs) L #[] (by simp) (by
      intro acc x hx hacc z hz
      split at hz
      · exact hacc z hz
      · simp [Array.mem_push] at hz
        rcases hz with hz | rfl
        · exact hacc z hz
        · exact hL _ hx)
  exact this y h

end Vdbe.Sound

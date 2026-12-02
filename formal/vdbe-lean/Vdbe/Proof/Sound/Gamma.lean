import Vdbe.Proof.Sound.Basic

/-!
# The meaning of an abstract state

`Gamma c a s` says that the concrete store `s` is in the abstract state `a`.
`Wf c p` is the set of facts about the context that `Ctx.wf` checks.
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

/-- Each register in the bitset `x` is defined in `s`. -/
def RegsIn (x : Nat) (s : Store) : Prop := ∀ r, tb x r = true → (s (.reg r)).isSome = true

def ValMatch : AV → Option Val → Prop
  | .undef, v => v = none
  | .any, v => v.isSome = true
  | .val x, v => v = some x

/-- The flag part of an entry of a register guard is the "ended" flag. -/
def FlagOk : Loc → Bool → Store → Prop
  | .reg r, fl, s => (s (.ended r)).isSome = fl
  | _, _, _ => True

/-- Some entry `i` of `e.pv` matches the value of guard `g` (location `l`) in
`s`, and the registers of each `ex` pair of `i` are defined. -/
def EntryIn (c : Ctx) (g : Nat) (l : Loc) (e : GE) (s : Store) : Prop :=
  ∃ i av fl, tb e.pv i = true ∧ c.dom[g]![i]? = some (av, fl) ∧ ValMatch av (s l) ∧
    FlagOk l fl s ∧ ∀ x, (i, x) ∈ e.ex → RegsIn x s

structure Gamma (c : Ctx) (a : Abs) (s : Store) : Prop where
  defs : RegsIn a.defs s
  size : a.ge.size = c.guards.size
  ge : ∀ g l e, c.guards[g]? = some l → a.ge[g]? = some e → EntryIn c g l e s

/-- The value `v` with the flag `fl` is an entry of guard `g`. -/
def InDom (c : Ctx) (g : Nat) (v : AV) (fl : Bool) : Prop := ∃ j : Nat, c.dom[g]![j]? = some (v, fl)

structure GWf (c : Ctx) (p : Program) (g : Nat) (l : Loc) : Prop where
  uniq : c.gOf l = some g
  d0 : c.dom[g]![0]? = some (.undef, false)
  anyIn : InDom c g .any false
  nodup : ∀ i e, c.dom[g]![i]? = some e → findA c.dom[g]! e = some i
  undefM : c.undefM[g]! = maskOf c.dom[g]! (·.1 == .undef)
  flagM : c.flagM[g]! = maskOf c.dom[g]! (·.2)
  fullM : c.fullM[g]! = bit c.dom[g]!.size - 1
  notEnded : ∀ r, l ≠ .ended r
  reg : ∀ r, l = .reg r → r < p.nregs ∧ ∀ v fl, InDom c g v fl → InDom c g v (!fl)

structure Wf (c : Ctx) (p : Program) : Prop where
  all : c.all = bit p.nregs - 1
  dsize : c.dom.size = c.guards.size
  g : ∀ g l, c.guards[g]? = some l → GWf c p g l

theorem wf_of {c : Ctx} {p : Program} (h : c.wf p = true) : Wf c p := by
  simp only [Ctx.wf, Bool.and_eq_true, beq_iff_eq, List.all_eq_true, List.mem_range] at h
  obtain ⟨⟨hall, hds⟩, hg⟩ := h
  refine ⟨hall, hds, fun g l hl => ?_⟩
  have hlt := getElem?_lt hl
  have hw := hg g hlt
  have hgl : c.guards[g]! = l := getElem!_of_getElem? hl
  simp only [wfGuard, hgl, Bool.and_eq_true, beq_iff_eq, List.all_eq_true, List.mem_range] at hw
  obtain ⟨⟨⟨⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩, h6⟩, h7⟩, h8⟩ := hw
  refine ⟨h1, h2, ?_, ?_, h5, h6, h7, ?_, ?_⟩
  · obtain ⟨j, _, hj⟩ := findA_some h3; exact ⟨j, hj⟩
  · intro i e he
    have := h4 i (getElem?_lt he)
    rwa [getElem!_of_getElem? he] at this
  · intro r hr; subst hr; simp at h8
  · intro r hr; subst hr
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true, List.mem_range] at h8
    refine ⟨h8.1, fun v fl ⟨j, hj⟩ => ?_⟩
    have := h8.2 j (getElem?_lt hj)
    rw [getElem!_of_getElem? hj] at this
    obtain ⟨k, _, hk⟩ := findA_some this
    exact ⟨k, hk⟩

/-! ## Bitsets of registers -/

theorem RegsIn.zero (s : Store) : RegsIn 0 s := by intro r h; simp at h

theorem RegsIn.mono {x y : Nat} {s : Store} (h : RegsIn x s) (hs : ∀ i, tb y i = true → tb x i = true) :
    RegsIn y s := fun r hr => h r (hs r hr)

theorem RegsIn.or {x y : Nat} {s : Store} (hx : RegsIn x s) (hy : RegsIn y s) : RegsIn (x ||| y) s := by
  intro r hr; simp at hr; rcases hr with hr | hr; exact hx r hr; exact hy r hr

theorem RegsIn.bit {r : Nat} {s : Store} (h : (s (.reg r)).isSome = true) : RegsIn (bit r) s := by
  intro r' hr; simp at hr; subst hr; exact h

theorem RegsIn.frame {x : Nat} {s t : Store} (h : RegsIn x s)
    (ht : ∀ r, tb x r = true → (s (.reg r)).isSome = true → (t (.reg r)).isSome = true) : RegsIn x t :=
  fun r hr => ht r hr (h r hr)

theorem RegsIn.exGet {ex : Array (Nat × Nat)} {i : Nat} {s : Store}
    (h : ∀ x, (i, x) ∈ ex → RegsIn x s) : RegsIn (exGet ex i) s := by
  rcases exGet_spec ex i with h0 | h0
  · rw [h0]; exact RegsIn.zero s
  · exact h _ h0

/-! ## Guards and entries -/

theorem guard_uniq {c : Ctx} {p : Program} (hw : Wf c p) {g h : Nat} {l : Loc}
    (hg : c.guards[g]? = some l) (hh : c.guards[h]? = some l) : g = h := by
  have h1 := (hw.g g l hg).uniq; have h2 := (hw.g h l hh).uniq; rw [h1] at h2; exact Option.some.inj h2

theorem regGOf_some {c : Ctx} {r g : Nat} (h : c.regGOf r = some g) :
    c.guards[g]? = some (.reg r) := by
  simp only [Ctx.regGOf] at h
  split at h
  · next hc =>
    obtain rfl := Option.some.inj h
    simp only [Bool.and_eq_true, beq_iff_eq] at hc
    exact hc.2
  · cases h

theorem gOf_some {c : Ctx} {l : Loc} {g : Nat} (h : c.gOf l = some g) :
    c.guards[g]? = some (gloc l) := by
  unfold Ctx.gOf at h
  split at h
  · next r hr => rw [hr]; exact regGOf_some h
  · exact findA_spec h

theorem gOf_gloc (c : Ctx) (l : Loc) : c.gOf (gloc l) = c.gOf l := by
  cases l <;> rfl

theorem gOf_none {c : Ctx} {p : Program} (hw : Wf c p) {l : Loc} (h : c.gOf l = none) (g : Nat) :
    c.guards[g]? ≠ some (gloc l) := by
  intro hg
  have := (hw.g g _ hg).uniq
  rw [gOf_gloc] at this; rw [this] at h; cases h

theorem idx_spec {c : Ctx} {g : Nat} {v : AV} {fl : Bool} (h : InDom c g v fl) :
    c.dom[g]![c.idx g v fl]? = some (v, fl) := by
  obtain ⟨j, hj⟩ := h
  obtain ⟨k, hk, hk'⟩ := findA_some (findA_isSome hj)
  simp [Ctx.idx, hk, hk']

theorem idx_eq {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) {i : Nat} {v : AV}
    {fl : Bool} (h : c.dom[g]![i]? = some (v, fl)) : c.idx g v fl = i := by
  simp [Ctx.idx, hw.nodup i _ h]

theorem entry_inj {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) {i j : Nat}
    {e : AV × Bool} (hi : c.dom[g]![i]? = some e) (hj : c.dom[g]![j]? = some e) : i = j := by
  have h1 := hw.nodup i e hi; have h2 := hw.nodup j e hj; rw [h1] at h2; exact Option.some.inj h2

theorem inDom_undef {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) :
    InDom c g .undef false := ⟨0, hw.d0⟩

theorem inDom_reg {c : Ctx} {p : Program} {g r : Nat} (hw : GWf c p g (.reg r)) {v : AV}
    (h : InDom c g v false) (fl : Bool) : InDom c g v fl := by
  cases fl
  · exact h
  · exact (hw.reg r rfl).2 v false h

theorem inDom_av {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) (v : Option Val) :
    InDom c g (c.av g v) false ∧ ValMatch (c.av g v) v := by
  cases v with
  | none => exact ⟨inDom_undef hw, rfl⟩
  | some x =>
    simp only [Ctx.av]
    split
    · next h => obtain ⟨j, _, hj⟩ := findA_some h; exact ⟨⟨j, hj⟩, rfl⟩
    · exact ⟨hw.anyIn, rfl⟩

theorem tb_flagM {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) {i : Nat} {v : AV}
    {fl : Bool} (h : c.dom[g]![i]? = some (v, fl)) : tb c.flagM[g]! i = fl := by
  rw [hw.flagM]
  cases fl
  · cases e : tb (maskOf c.dom[g]! (·.2)) i
    · rfl
    · obtain ⟨e', he, he'⟩ := (tb_maskOf _ _ _).1 e; rw [h] at he; cases he; simp at he'
  · exact (tb_maskOf _ _ _).2 ⟨_, h, rfl⟩

theorem tb_undefM {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) {i : Nat} {v : AV}
    {fl : Bool} (h : c.dom[g]![i]? = some (v, fl)) : tb c.undefM[g]! i = decide (v = .undef) := by
  rw [hw.undefM]
  cases e : tb (maskOf c.dom[g]! (·.1 == .undef)) i
  · cases v
    · have := (tb_maskOf c.dom[g]! (fun x : AV × Bool => x.1 == AV.undef) i).2 ⟨_, h, by simp⟩; rw [e] at this; cases this
    all_goals rfl
  · obtain ⟨e', he, he'⟩ := (tb_maskOf _ _ _).1 e; rw [h] at he; cases he; simpa using he'

/-- The new value `v` keeps the flag of the old entry. -/
theorem withVal_spec {c : Ctx} {p : Program} {g : Nat} {l : Loc} (hw : GWf c p g l) {pv i : Nat}
    {av : AV} {fl : Bool} (hi : tb pv i = true) (hd : c.dom[g]![i]? = some (av, fl)) (v : AV) :
    tb (c.withVal g pv v) (c.idx g v fl) = true := by
  have hf := tb_flagM hw hd
  simp only [Ctx.withVal]
  cases fl
  · have : andNot pv c.flagM[g]! ≠ 0 := ne_zero_of_tb (i := i) (by simp [hi, hf])
    simp [this]
  · have : pv &&& c.flagM[g]! ≠ 0 := ne_zero_of_tb (i := i) (by simp [hi, hf])
    simp only [this, bne_iff_ne, ne_eq, not_false_eq_true, ite_true]
    split <;> simp

/-! ## Arrays of guard entries -/

theorem ge_get {c : Ctx} {a : Abs} {s : Store} (h : Gamma c a s) {g : Nat} {l : Loc}
    (hl : c.guards[g]? = some l) : ∃ e, a.ge[g]? = some e ∧ a.ge[g]! = e ∧ EntryIn c g l e s := by
  have : g < a.ge.size := by rw [h.size]; exact getElem?_lt hl
  obtain ⟨e, he⟩ := exists_getElem? this
  exact ⟨e, he, getElem!_of_getElem? he, h.ge g l e hl he⟩

theorem getElem?_set!_of_lt {α : Type} {xs : Array α} {g h : Nat} {v : α} (hg : g < xs.size) :
    (xs.set! g v)[h]? = if g = h then some v else xs[h]? := by
  rw [getElem?_set!]; simp [hg]

end Vdbe.Sound

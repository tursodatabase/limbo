import Vdbe.Proof.Sound.Norm

/-!
# Each operation keeps each store

`applyOp` maps an abstract state that holds before an operation to one that
holds after it, when it reports no sink error. A sink on an undefined register
always gives an error.
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

/-! ## Frames -/

theorem EntryIn.frame {c : Ctx} {g : Nat} {l : Loc} {e e' : GE} {s t : Store} (h : EntryIn c g l e s)
    (hpv : e'.pv = e.pv) (hl : t l = s l) (hf : ∀ r, l = .reg r → t (.ended r) = s (.ended r))
    (hex : ∀ i y, (i, y) ∈ e'.ex → (∀ x, (i, x) ∈ e.ex → RegsIn x s) → RegsIn y t) :
    EntryIn c g l e' t := by
  obtain ⟨i, av, fl, hi, hd, hv, hfl, hx⟩ := h
  refine ⟨i, av, fl, hpv ▸ hi, hd, hl ▸ hv, ?_, fun y hy => hex i y hy hx⟩
  cases l with
  | reg r => simp only [FlagOk] at hfl ⊢; rw [hf r rfl]; exact hfl
  | ended r => trivial
  | once q => trivial
  | cur k q => trivial

theorem Gamma.set' {c : Ctx} {d : Nat} {ge : Array GE} {s : Store} {g : Nat} {l : Loc} {e' : GE}
    (hd : RegsIn d s) (hsz : ge.size = c.guards.size)
    (ho : ∀ g' l' e, g' ≠ g → c.guards[g']? = some l' → ge[g']? = some e → EntryIn c g' l' e s)
    (hl : c.guards[g]? = some l) (he : EntryIn c g l e' s) : Gamma c ⟨d, ge.set! g e'⟩ s := by
  have hg : g < ge.size := by rw [hsz]; exact getElem?_lt hl
  refine ⟨hd, by simp [hsz], fun g' l' e'' hl' he'' => ?_⟩
  rw [getElem?_set!_of_lt hg] at he''
  split at he''
  · next hgg => subst hgg; cases he''; rw [hl] at hl'; cases hl'; exact he
  · next hgg => exact ho g' l' e'' (Ne.symm hgg) hl' he''

theorem RegsIn.upd_some {x : Nat} {s : Store} (h : RegsIn x s) {l : Loc} {v : Option Val}
    (hv : v.isSome = true) : RegsIn x (s.upd l v) := by
  intro r hr; simp only [Store.upd]; split
  · exact hv
  · exact h r hr

theorem RegsIn.upd_andNot {x : Nat} {s : Store} (h : RegsIn x s) {r : Nat} {v : Option Val} :
    RegsIn (andNot x (Decider.bit r)) (s.upd (.reg r) v) := by
  intro r' hr; simp at hr; simp only [Store.upd]
  split
  · next he => cases he; exact absurd rfl hr.2
  · exact h r' hr.1

theorem RegsIn.upd_nonreg {x : Nat} {s : Store} (h : RegsIn x s) {l : Loc} (hl : ∀ r, l ≠ .reg r)
    {v : Option Val} : RegsIn x (s.upd l v) := by
  intro r hr; simp only [Store.upd]; split
  · next he => exact absurd he.symm (hl r)
  · exact h r hr

theorem entryIn_withVal {c : Ctx} {p : Program} {g r : Nat} {e : GE} {s t : Store}
    (gw : GWf c p g (.reg r)) (h : EntryIn c g (.reg r) e s) (hfl : t (.ended r) = s (.ended r))
    {v : AV} (hv0 : InDom c g v false) (hv : ValMatch v (t (.reg r))) (pv : Nat)
    (hpv : ∀ j, tb (c.withVal g e.pv v) j = true → tb pv j = true) :
    EntryIn c g (.reg r) { pv, ex := #[] } t := by
  obtain ⟨i, av, fl, hi, hd, _, hf, _⟩ := h
  refine ⟨c.idx g v fl, v, fl, hpv _ (withVal_spec gw hi hd v), idx_spec (inDom_reg gw hv0 fl), hv,
    ?_, by simp⟩
  simp only [FlagOk] at hf ⊢; rw [hfl]; exact hf

/-- The facts that a new array of guard entries keeps after a store into
register `r`. -/
def KeepsR (c : Ctx) (a : Abs) (ge' : Array GE) (r : Nat) (s t : Store) : Prop :=
  ∀ (g' : Nat) (e' : GE), ge'[g']? = some e' → ∃ e, a.ge[g']? = some e ∧ e'.pv = e.pv ∧
    (c.guards[g']? ≠ some (Loc.reg r) →
      ∀ (i y : Nat), (i, y) ∈ e'.ex → (∀ x, (i, x) ∈ e.ex → RegsIn x s) → RegsIn y t)

theorem keepsR_mapIdx {c : Ctx} {a : Abs} {s t : Store} {r : Nat} {f : Nat → GE → GE}
    (hsz : a.ge.size = c.guards.size) (hf : ∀ h e, (f h e).pv = e.pv)
    (hex : ∀ h e, c.guards[h]! ≠ .reg r → ∀ i y, (i, y) ∈ (f h e).ex →
      (∀ x, (i, x) ∈ e.ex → RegsIn x s) → RegsIn y t) :
    KeepsR c a (a.ge.mapIdx f) r s t := by
  intro g' e' he'
  simp only [Array.getElem?_mapIdx, Option.map_eq_some_iff] at he'
  obtain ⟨e, he, rfl⟩ := he'
  refine ⟨e, he, hf g' e, fun hne => hex g' e ?_⟩
  have hlt : g' < c.guards.size := hsz ▸ getElem?_lt he
  obtain ⟨l, hl⟩ := exists_getElem? hlt
  rw [getElem!_of_getElem? hl]; intro hh; subst hh; exact hne hl

theorem keepsR_same {c : Ctx} {a : Abs} {s : Store} {r : Nat} {v : Option Val} (hv : v.isSome = true) :
    KeepsR c a a.ge r s (s.upd (.reg r) v) :=
  fun _ e' he' => ⟨e', he', rfl, fun _ _ _ hy hx => (hx _ hy).upd_some hv⟩

/-- A store into register `r`: the guards that do not read `r` keep their
entries, and the guard of `r` gets the new value. -/
theorem regStore {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {r : Nat} {v : Option Val} {D : Nat} {ge' : Array GE} (hD : RegsIn D (s.upd (.reg r) v))
    (hsz : ge'.size = a.ge.size) (ho : KeepsR c a ge' r s (s.upd (.reg r) v)) :
    (c.gOf (.reg r) = none → Gamma c ⟨D, ge'⟩ (s.upd (.reg r) v)) ∧
    (∀ g, c.gOf (.reg r) = some g → ∀ av, InDom c g av false → ValMatch av v → ∀ pv,
      (∀ j, tb (c.withVal g ge'[g]!.pv av) j = true → tb pv j = true) →
      Gamma c ⟨D, ge'.set! g { pv, ex := #[] }⟩ (s.upd (.reg r) v)) := by
  have hO : ∀ g' l' e', l' ≠ .reg r → c.guards[g']? = some l' → ge'[g']? = some e' →
      EntryIn c g' l' e' (s.upd (.reg r) v) := by
    intro g' l' e' hne hl' he'
    obtain ⟨e, he, hpv, hex⟩ := ho g' e' he'
    have hex := hex (by rw [hl']; intro hh; exact hne (Option.some.inj hh))
    exact (h.ge g' l' e hl' he).frame hpv (by simp [Store.upd, hne]) (by intro _ _; simp [Store.upd]) hex
  refine ⟨fun hg => ⟨hD, hsz.trans h.size, fun g' l' e' hl' he' => hO g' l' e' ?_ hl' he'⟩, ?_⟩
  · intro hh; subst hh; exact gOf_none hw hg g' hl'
  · intro g hg av hav hv pv hpv
    have hgl := gOf_some hg
    obtain ⟨e, he, _, hE⟩ := ge_get h hgl
    have hlt : g < ge'.size := by rw [hsz, h.size]; exact getElem?_lt hgl
    obtain ⟨e'', he''⟩ := exists_getElem? hlt
    obtain ⟨e0, he0, hpv0, _⟩ := ho g e'' he''
    rw [he] at he0; cases he0
    rw [getElem!_of_getElem? he'', hpv0] at hpv
    refine Gamma.set' hD (hsz.trans h.size) (fun g' l' e' hne hl' he' => hO g' l' e' ?_ hl' he') hgl ?_
    · intro hh; subst hh; exact hne (guard_uniq hw hl' hgl)
    · exact entryIn_withVal (hw.g g _ hgl) hE (by simp [Store.upd]) hav (by simpa [Store.upd] using hv)
        pv hpv

/-! ## Register operations -/

theorem defReg_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {r : Nat} {v : Option Val} (hv : v.isSome = true) :
    Gamma c (defReg c a r) (s.upd (.reg r) v) := by
  have hD : RegsIn (a.defs ||| bit r) (s.upd (.reg r) v) :=
    (h.defs.upd_some hv).or (RegsIn.bit (by simp [Store.upd, hv]))
  have hR := regStore hw h hD rfl (keepsR_same hv)
  unfold defReg; dsimp only
  cases hg : c.gOf (.reg r) with
  | none => exact hR.1 hg
  | some g =>
    exact hR.2 g hg .any (hw.g g _ (gOf_some hg)).anyIn (by simp [ValMatch, hv]) _ (fun j hj => hj)

theorem regsIn_srcs {srcs : List Nat} {x : Nat} {s : Store} (hx : RegsIn x s)
    (h : srcs.all (tb x) = true) : ∀ y ∈ srcs, (s (.reg y)).isSome = true :=
  fun y hy => hx y (List.all_eq_true.1 h y hy)

theorem deriveReg_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store}
    (h : Gamma c a s) {d : Nat} {srcs : List Nat} {v : Option Val}
    (hv : (∀ x ∈ srcs, (s (.reg x)).isSome = true) → v.isSome = true) :
    Gamma c (deriveReg c a d srcs) (s.upd (.reg d) v) := by
  unfold deriveReg
  split
  · next hall => exact defReg_sound hw h (hv (regsIn_srcs h.defs hall))
  · dsimp only
    have hK : KeepsR c a (a.ge.mapIdx fun h e => if (c.guards[h]! == .reg d) = true then e else
        { e with ex := e.ex.filterMap fun ix => match ix with
          | (i, x) => if srcs.all (tb (a.defs ||| x)) = true then some (i, x ||| bit d)
            else if andNot x (bit d) == 0 then none else some (i, andNot x (bit d)) })
        d s (s.upd (.reg d) v) := by
      refine keepsR_mapIdx h.size (fun _ _ => by split <;> rfl) ?_
      intro hh e hne i y hy hx
      rw [if_neg (by simpa using hne)] at hy
      obtain ⟨⟨i0, x⟩, hmem, hfx⟩ := Array.mem_filterMap.1 hy
      dsimp only at hfx
      split at hfx
      · next hs =>
        cases hfx
        have hX := hx x hmem
        have hvs := hv (regsIn_srcs (h.defs.or hX) hs)
        exact (hX.upd_some hvs).or (RegsIn.bit (by simp [Store.upd, hvs]))
      · split at hfx
        · cases hfx
        · cases hfx; exact (hx x hmem).upd_andNot
    have hR := regStore hw h h.defs.upd_andNot (by simp) hK
    cases hg : c.gOf (.reg d) with
    | none => exact hR.1 hg
    | some g =>
      have gw := hw.g g _ (gOf_some hg)
      cases v with
      | none => exact hR.2 g hg .undef (inDom_undef gw) rfl _ (fun j hj => by simp only [tb_or, Bool.or_eq_true]; exact Or.inl hj)
      | some x => exact hR.2 g hg .any gw.anyIn (by simp [ValMatch]) _ (fun j hj => by simp only [tb_or, Bool.or_eq_true]; exact Or.inr hj)

theorem keepsR_map {c : Ctx} {a : Abs} {s t : Store} {r : Nat} {f : GE → GE}
    (hf : ∀ e, (f e).pv = e.pv)
    (hex : ∀ e i y, (i, y) ∈ (f e).ex → (∀ x, (i, x) ∈ e.ex → RegsIn x s) → RegsIn y t) :
    KeepsR c a (a.ge.map f) r s t := by
  intro g' e' he'
  simp only [Array.getElem?_map, Option.map_eq_some_iff] at he'
  obtain ⟨e, he, rfl⟩ := he'
  exact ⟨e, he, hf e, fun _ => hex e⟩

/-! ## Stores into flags and once markers -/

theorem not_reg_ended {r : Nat} : ∀ r', Loc.ended r ≠ .reg r' := by intro _ h; cases h
theorem not_reg_once {q : Nat} : ∀ r', Loc.once q ≠ .reg r' := by intro _ h; cases h
theorem not_reg_cur {k : CurFlag} {q : Nat} : ∀ r', Loc.cur k q ≠ .reg r' := by intro _ h; cases h

/-- A store into `l` does not change a guard at another location `l'`, when
`l` is not the flag of `l'`. -/
theorem entryIn_other {c : Ctx} {g : Nat} {l l' : Loc} {e : GE} {s : Store} {v : Option Val}
    (h : EntryIn c g l' e s) (hnr : ∀ r, l ≠ .reg r) (hne : l' ≠ l)
    (hfl : ∀ r, l' = .reg r → l ≠ .ended r) : EntryIn c g l' e (s.upd l v) := by
  refine h.frame rfl (by simp [Store.upd, hne]) (fun r hr => ?_) (fun i y hy hx => (hx y hy).upd_nonreg hnr)
  have := hfl r hr; simp only [Store.upd]; split
  · next hh => exact absurd hh.symm this
  · rfl

/-- Some entry `(av, b)` is in the domain of a register guard for each flag `b`. -/
theorem inDom_flip {c : Ctx} {p : Program} {g r : Nat} (gw : GWf c p g (.reg r)) {i : Nat} {av : AV}
    {f : Bool} (hd : c.dom[g]![i]? = some (av, f)) (b : Bool) : InDom c g av b := by
  cases b <;> cases f
  all_goals first | exact ⟨i, hd⟩ | exact (gw.reg r rfl).2 av _ ⟨i, hd⟩

theorem setEnded_core {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {r g : Nat} (hg : c.gOf (.ended r) = some g) {v : Option Val} {PV : Nat}
    {EX : Array (Nat × Nat)}
    (hPV : ∀ i, i < c.dom[g]!.size → tb a.ge[g]!.pv i = true →
      tb PV (c.idx g c.dom[g]![i]!.1 v.isSome) = true)
    (hEX : ∀ j y, (j, y) ∈ EX → ∃ i x, (i, x) ∈ a.ge[g]!.ex ∧ i < c.dom[g]!.size ∧
      j = c.idx g c.dom[g]![i]!.1 v.isSome ∧ ∀ k, tb y k = true → tb x k = true ∧
        (tb a.ge[g]!.pv (c.idx g c.dom[g]![i]!.1 (!c.dom[g]![i]!.2)) = true →
          tb (exGet a.ge[g]!.ex (c.idx g c.dom[g]![i]!.1 (!c.dom[g]![i]!.2))) k = true)) :
    Gamma c { a with ge := a.ge.set! g { pv := PV, ex := exOf EX } } (s.upd (.ended r) v) := by
  have hgl : c.guards[g]? = some (.reg r) := gOf_some hg
  have gw := hw.g g _ hgl
  obtain ⟨e, _, he!, hE⟩ := ge_get h hgl
  rw [he!] at hPV hEX
  obtain ⟨i, av, f, hi, hd, hv, _, hx⟩ := hE
  have hdi : c.dom[g]![i]! = (av, f) := getElem!_of_getElem? hd
  refine Gamma.set' (h.defs.upd_nonreg not_reg_ended) h.size ?_ hgl ?_
  · intro g' l' e' hne hl' he'
    refine entryIn_other (h.ge g' l' e' hl' he') not_reg_ended ?_ ?_
    · exact (hw.g g' l' hl').notEnded r
    · intro r' hr' hh; cases hh; subst hr'; exact hne (guard_uniq hw hl' hgl)
  refine ⟨c.idx g av v.isSome, av, v.isSome, ?_, idx_spec (inDom_flip gw hd _), ?_, ?_, ?_⟩
  · have := hPV i (getElem?_lt hd) hi; rwa [hdi] at this
  · simpa [Store.upd] using hv
  · simp [FlagOk, Store.upd]
  · intro y hy
    obtain ⟨i', x, hmem, hlt', hj, hk⟩ := hEX _ y (mem_exOf hy)
    obtain ⟨⟨av', f'⟩, hd'⟩ := exists_getElem? hlt'
    rw [getElem!_of_getElem? hd'] at hj hk
    dsimp only at hj hk
    have hav : av' = av := by
      have h1 := idx_spec (inDom_flip gw hd v.isSome)
      have h2 := idx_spec (inDom_flip gw hd' v.isSome)
      rw [← hj, h1] at h2; cases h2; rfl
    subst hav
    refine RegsIn.upd_nonreg ?_ not_reg_ended
    by_cases hff : f' = f
    · subst hff
      have := entry_inj gw hd hd'; subst this
      exact (hx x hmem).mono (fun k hk' => (hk k hk').1)
    · have hf' : (!f') = f := by cases f <;> cases f' <;> simp_all
      rw [hf', idx_eq gw hd] at hk
      exact (RegsIn.exGet hx).mono (fun k hk' => (hk k hk').2 hi)

theorem tb_foldl_or (F : Nat → Nat) : ∀ (l : List Nat) (b k : Nat), (tb b k = true ∨ ∃ x ∈ l, F x = k) →
    tb (l.foldl (fun pv i => pv ||| bit (F i)) b) k = true
  | [], _, _, h => by rcases h with h | ⟨_, hx, _⟩; exact h; cases hx
  | y :: l, b, k, h => by
    simp only [List.foldl_cons]
    apply tb_foldl_or F l
    rcases h with h | ⟨x, hx, hk⟩
    · left; simp [h]
    · rcases List.mem_cons.1 hx with rfl | hx
      · left; simp [hk]
      · right; exact ⟨x, hx, hk⟩

theorem tb_foldl_or_set (F : Nat → Nat) : ∀ (l : List Nat) (b k : Nat),
    (tb b k = true ∨ ∃ x ∈ l, tb (F x) k = true) →
    tb (l.foldl (fun pv i => pv ||| F i) b) k = true
  | [], _, _, h => by rcases h with h | ⟨_, hx, _⟩; exact h; cases hx
  | y :: l, b, k, h => by
    simp only [List.foldl_cons]
    apply tb_foldl_or_set F l
    rcases h with h | ⟨x, hx, hk⟩
    · left; simp [h]
    · rcases List.mem_cons.1 hx with rfl | hx
      · left; simp [hk]
      · right; exact ⟨x, hx, hk⟩

theorem copyReg_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store}
    (h : Gamma c a s) {d x : Nat} :
    Gamma c (copyReg c a d x) (s.upd (.reg d) (s (.reg x))) := by
  have hder : Gamma c (deriveReg c a d [x]) (s.upd (.reg d) (s (.reg x))) :=
    deriveReg_sound hw h (fun hall => hall _ (List.mem_singleton_self _))
  unfold copyReg
  split
  · next gs gd hgs hgd =>
    split
    · next hx =>
      have hv : (s (.reg x)).isSome = true := h.defs x hx
      have hD : RegsIn (a.defs ||| bit d) (s.upd (.reg d) (s (.reg x))) :=
        (h.defs.upd_some hv).or (RegsIn.bit (by simp [Store.upd, hv]))
      have hR := regStore hw h hD rfl (keepsR_same hv)
      have gwd := hw.g gd _ (gOf_some hgd)
      obtain ⟨e, _, he!, i, av, fl, hi, hdi, hvm, _, _⟩ := ge_get h (gOf_some hgs)
      have hav : InDom c gd (c.conv gd av) false ∧ ValMatch (c.conv gd av) (s (.reg x)) := by
        cases av with
        | undef => exact ⟨inDom_undef gwd, hvm⟩
        | any => exact ⟨gwd.anyIn, hvm⟩
        | val y =>
          have hy : s (.reg x) = some y := hvm
          rw [hy]; exact inDom_av gwd (some y)
      refine hR.2 gd hgd _ hav.1 (by simpa [Store.upd] using hav.2) _ (fun j hj => ?_)
      apply tb_foldl_or_set _ _ _ _ (Or.inr ⟨i, ?_, ?_⟩)
      · rw [mem_entries, he!]; exact ⟨getElem?_lt hdi, hi⟩
      · rw [getElem!_of_getElem? hdi]; exact hj
    · exact hder
  · exact hder

theorem setLoc_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    (l : Loc) (v : Option Val) : Gamma c (setLoc c a l v) (s.upd l v) := by
  unfold setLoc
  cases l with
  | reg r =>
    cases v with
    | some x =>
      have hD : RegsIn (a.defs ||| bit r) (s.upd (.reg r) (some x)) :=
        (h.defs.upd_some rfl).or (RegsIn.bit (by simp [Store.upd]))
      have hR := regStore hw h hD rfl
        (keepsR_same (v := some x) rfl)
      dsimp only
      cases hg : c.gOf (.reg r) with
      | none => exact hR.1 hg
      | some g =>
        have gw := hw.g g _ (gOf_some hg)
        exact hR.2 g hg _ (inDom_av gw _).1 (inDom_av gw _).2 _ (fun j hj => hj)
    | none =>
      dsimp only
      have hK : KeepsR c a (a.ge.map fun e => { e with ex := e.ex.filterMap fun ix => match ix with
          | (i, x) => if andNot x (bit r) == 0 then none else some (i, andNot x (bit r)) })
          r s (s.upd (.reg r) none) := by
        refine keepsR_map (fun _ => rfl) ?_
        intro e i y hy hx
        obtain ⟨⟨i0, x⟩, hmem, hfx⟩ := Array.mem_filterMap.1 hy
        dsimp only at hfx
        split at hfx
        · cases hfx
        · cases hfx; exact (hx x hmem).upd_andNot
      have hR := regStore hw h h.defs.upd_andNot (by simp) hK
      cases hg : c.gOf (.reg r) with
      | none => exact hR.1 hg
      | some g =>
        have gw := hw.g g _ (gOf_some hg)
        exact hR.2 g hg _ (inDom_av gw _).1 (inDom_av gw _).2 _ (fun j hj => hj)
  | ended r =>
    dsimp only
    cases hg : c.gOf (.ended r) with
    | none =>
      refine ⟨h.defs.upd_nonreg not_reg_ended, h.size, fun g' l' e' hl' he' => ?_⟩
      refine entryIn_other (h.ge g' l' e' hl' he') not_reg_ended ((hw.g g' l' hl').notEnded r) ?_
      intro r' hr' hh; cases hh; subst hr'; exact gOf_none hw hg g' hl'
    | some g =>
      dsimp only
      refine setEnded_core hw h hg ?_ ?_
      · intro i hlt hi
        exact tb_foldl_or _ _ _ _ (Or.inr ⟨i, (mem_entries _ _ _).2 ⟨hlt, hi⟩, rfl⟩)
      · intro j y hy
        obtain ⟨z, hz, hF⟩ := Array.mem_map.1 hy
        obtain ⟨hz, hzlt⟩ := Array.mem_filter.1 hz
        obtain ⟨i, x⟩ := z
        dsimp only at hF hzlt
        generalize hq : c.dom[g]![i]! = q at hF
        obtain ⟨val, f⟩ := q
        dsimp only at hF
        cases hF
        refine ⟨i, x, hz, by simpa using hzlt, by rw [hq], fun k hk => ?_⟩
        rw [hq]; dsimp only
        split at hk
        · simp at hk; exact ⟨hk.1, fun _ => hk.2⟩
        · next hn => exact ⟨hk, fun hp => absurd hp hn⟩
  | once q =>
    dsimp only
    cases hg : c.gOf (.once q) with
    | none =>
      refine ⟨h.defs.upd_nonreg not_reg_once, h.size, fun g' l' e' hl' he' => ?_⟩
      refine entryIn_other (h.ge g' l' e' hl' he') not_reg_once ?_ (fun _ hr hh => by subst hr; cases hh)
      intro hh; subst hh; exact gOf_none hw hg g' hl'
    | some g =>
      dsimp only
      have hgl : c.guards[g]? = some (.once q) := gOf_some hg
      have gw := hw.g g _ hgl
      refine Gamma.set' (h.defs.upd_nonreg not_reg_once) h.size ?_ hgl ?_
      · intro g' l' e' hne hl' he'
        refine entryIn_other (h.ge g' l' e' hl' he') not_reg_once ?_ (fun _ hr hh => by subst hr; cases hh)
        intro hh; subst hh; exact hne (guard_uniq hw hl' hgl)
      · refine ⟨_, _, false, by simp, idx_spec (inDom_av gw v).1, ?_, trivial, by simp⟩
        simpa [Store.upd] using (inDom_av gw v).2
  | cur k q =>
    dsimp only
    cases hg : c.gOf (.cur k q) with
    | none =>
      refine ⟨h.defs.upd_nonreg not_reg_cur, h.size, fun g' l' e' hl' he' => ?_⟩
      refine entryIn_other (h.ge g' l' e' hl' he') not_reg_cur ?_ (fun _ hr hh => by subst hr; cases hh)
      intro hh; subst hh; exact gOf_none hw hg g' hl'
    | some g =>
      dsimp only
      have hgl : c.guards[g]? = some (.cur k q) := gOf_some hg
      have gw := hw.g g _ hgl
      refine Gamma.set' (h.defs.upd_nonreg not_reg_cur) h.size ?_ hgl ?_
      · intro g' l' e' hne hl' he'
        refine entryIn_other (h.ge g' l' e' hl' he') not_reg_cur ?_ (fun _ hr hh => by subst hr; cases hh)
        intro hh; subst hh; exact hne (guard_uniq hw hl' hgl)
      · refine ⟨_, _, false, by simp, idx_spec (inDom_av gw v).1, ?_, trivial, by simp⟩
        simpa [Store.upd] using (inDom_av gw v).2

/-! ## Once resets and unknown opcodes -/

theorem clearOnce_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    (lo hi : Nat) :
    Gamma c { a with ge := a.ge.mapIdx fun g e => match c.guards[g]! with
      | .once q => if (lo < q && q < hi) = true then { pv := bit 0, ex := #[] } else e
      | _ => e }
      (fun l => match l with
        | .once q => if lo < q ∧ q < hi then none else s l
        | _ => s l) := by
  refine ⟨h.defs, by simp [h.size], fun g' l' e' hl' he' => ?_⟩
  simp only [Array.getElem?_mapIdx, Option.map_eq_some_iff] at he'
  obtain ⟨e, he, rfl⟩ := he'
  have hE := h.ge g' l' e hl' he
  rw [getElem!_of_getElem? hl']
  cases l' with
  | reg r => exact hE.frame rfl rfl (fun _ _ => rfl) (fun i y hy hx => hx y hy)
  | ended r => exact hE.frame rfl rfl (fun _ hh => by cases hh) (fun i y hy hx => hx y hy)
  | once q =>
    dsimp only
    by_cases hq : lo < q ∧ q < hi
    · have : (lo < q && q < hi) = true := by simp [hq]
      rw [if_pos this]
      exact ⟨0, .undef, false, by simp, (hw.g g' _ hl').d0, by simp [ValMatch, hq], trivial, by simp⟩
    · have : ¬ (lo < q && q < hi) = true := by simpa using hq
      rw [if_neg this]
      exact hE.frame rfl (by simp [hq]) (fun _ hh => by cases hh) (fun i y hy hx => hx y hy)
  | cur k q => exact hE.frame rfl rfl (fun _ hh => by cases hh) (fun i y hy hx => hx y hy)

/-! ## Conditional stores -/

/-- A guard entry that `pv &&& condMask` leaves out is not the entry of `s`. -/
theorem mask_off {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {cd : Cond} {l : Loc} {g : Nat} (hl : cd.loc = some l) (hg : c.gOf l = some g)
    (hz : (a.ge[g]!.pv &&& condMask c g cd == 0) = true) : cd.on (s l) = false := by
  have hgl := gOf_some hg
  obtain ⟨e, _, he!, i, av, fl, hi, hd, hv, hf, _⟩ := ge_get h hgl
  cases hon : cd.on (s l)
  · rfl
  · have hm := condMask_spec (hw.g g _ hgl) hl hon hd hv hf
    have : tb (a.ge[g]!.pv &&& condMask c g cd) i = true := by rw [he!]; simp [hi, hm]
    rw [beq_iff_eq.1 hz] at this; simp at this

theorem neg?_spec {cd n : Cond} (h : cd.neg? = some n) : n.loc = cd.loc ∧ ∀ v, n.on v = !cd.on v := by
  cases cd <;> simp [Cond.neg?] at h <;> subst h <;> simp [Cond.loc, Cond.on]

theorem condSure_spec {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {cd : Cond} {b : Bool} (hc : condSure c a cd = some b) : cd.holds s = b := by
  unfold condSure at hc
  cases hl : cd.loc with
  | none => rw [hl] at hc; cases hc; simp [Cond.holds, hl]
  | some l =>
    rw [hl] at hc
    dsimp only at hc
    cases hg : c.gOf l with
    | none => rw [hg] at hc; cases hc
    | some g =>
      rw [hg] at hc
      dsimp only at hc
      simp only [Cond.holds, hl]
      by_cases hz : (a.ge[g]!.pv &&& condMask c g cd == 0) = true
      · rw [if_pos hz] at hc; cases hc; exact mask_off hw h hl hg hz
      · rw [if_neg hz] at hc
        cases hn : cd.neg? with
        | none => rw [hn] at hc; cases hc
        | some n =>
          rw [hn] at hc
          dsimp only at hc
          by_cases hz2 : (a.ge[g]!.pv &&& condMask c g n == 0) = true
          · rw [if_pos hz2] at hc
            cases hc
            obtain ⟨hnl, hnv⟩ := neg?_spec hn
            have := mask_off hw h (hnl.trans hl) hg hz2
            rw [hnv] at this; simpa using this
          · rw [if_neg hz2] at hc; cases hc

theorem widen_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store} (h : Gamma c a s)
    {l : Loc} (hl : (∃ q, l = .once q) ∨ ∃ k q, l = .cur k q) (v : Option Val) :
    Gamma c (widen c a l v) s ∧ Gamma c (widen c a l v) (s.upd l v) := by
  have hnr : ∀ r, l ≠ .reg r := by intro r hh; subst hh; rcases hl with ⟨_, hh⟩ | ⟨_, _, hh⟩ <;> cases hh
  have hne : ∀ r, l ≠ .ended r := by intro r hh; subst hh; rcases hl with ⟨_, hh⟩ | ⟨_, _, hh⟩ <;> cases hh
  have hgl0 : gloc l = l := by rcases hl with ⟨_, rfl⟩ | ⟨_, _, rfl⟩ <;> rfl
  have hfl : ∀ fl t, FlagOk l fl t := by intro fl t; rcases hl with ⟨_, rfl⟩ | ⟨_, _, rfl⟩ <;> trivial
  have hupd : ∀ g' l' e', c.guards[g']? = some l' → l' ≠ l → a.ge[g']? = some e' →
      EntryIn c g' l' e' (s.upd l v) := fun g' l' e' hl' hn he' =>
    entryIn_other (h.ge g' l' e' hl' he') hnr hn (fun r _ => hne r)
  unfold widen
  cases hg : c.gOf l with
  | none =>
    refine ⟨h, h.defs.upd_nonreg hnr, h.size, fun g' l' e' hl' he' => hupd g' l' e' hl' ?_ he'⟩
    intro hh; subst hh; exact gOf_none hw hg g' (by rw [hgl0]; exact hl')
  | some g =>
    have hgl : c.guards[g]? = some l := hgl0 ▸ gOf_some hg
    have gw := hw.g g _ hgl
    obtain ⟨e, _, he!, i, av, fl, hi, hd, hv, hf, _⟩ := ge_get h hgl
    have hpv : tb (a.ge[g]!.pv ||| bit (c.idx g (c.av g v) false)) (c.idx g (c.av g v) false) = true := by
      simp
    refine ⟨Gamma.set' h.defs h.size (fun g' l' e' _ hl' he' => h.ge g' l' e' hl' he') hgl
      ⟨i, av, fl, by rw [he!]; simp [hi], hd, hv, hf, by simp⟩, ?_⟩
    refine Gamma.set' (h.defs.upd_nonreg hnr) h.size (fun g' l' e' hn hl' he' => hupd g' l' e' hl' ?_ he')
      hgl ⟨_, _, false, hpv, idx_spec (inDom_av gw v).1, ?_, hfl _ _, by simp⟩
    · intro hh; subst hh; exact hn (guard_uniq hw hl' hgl)
    · simpa [Store.upd] using (inDom_av gw v).2

theorem applyOp_when {c : Ctx} {p : Program} (hw : Wf c p) {pc : Nat} {a : Abs} {s t : Store}
    (h : Gamma c a s) {cs : List Cond} {l : Loc} {v : Option Val} (hs : OpStep (.when cs l v) s t)
    (he : (applyOp c pc a (.when cs l v)).2 = []) :
    ∃ a', (applyOp c pc a (.when cs l v)).1 = some a' ∧ Gamma c a' t := by
  simp only [applyOp] at he ⊢
  by_cases h1 : (cs.map (condSure c a)).any (· == some false) = true
  · rw [if_pos h1]
    refine ⟨a, rfl, ?_⟩
    cases hs with
    | whenNot => exact h
    | whenAll hall =>
      exfalso
      obtain ⟨x, hx, hx2⟩ := List.any_eq_true.1 h1
      obtain ⟨cd, hcd, rfl⟩ := List.mem_map.1 hx
      have := condSure_spec hw h (beq_iff_eq.1 hx2)
      rw [hall cd hcd] at this; cases this
  · rw [if_neg h1] at he ⊢
    by_cases h2 : (cs.map (condSure c a)).all (· == some true) = true
    · rw [if_pos h2]
      cases hs with
      | whenAll => exact ⟨_, rfl, setLoc_sound hw h _ _⟩
      | whenNot hex =>
        exfalso
        obtain ⟨cd, hcd, hf⟩ := hex
        have := condSure_spec hw h (beq_iff_eq.1 (List.all_eq_true.1 h2 _ (List.mem_map_of_mem hcd)))
        rw [hf] at this; cases this
    · rw [if_neg h2] at he ⊢
      have key : ∀ (hl : (∃ q, l = .once q) ∨ ∃ k q, l = .cur k q),
          Gamma c (widen c a l v) t := fun hl => by
        cases hs with
        | whenAll => exact (widen_sound hw h hl v).2
        | whenNot => exact (widen_sound hw h hl v).1
      cases l with
      | reg r => cases he
      | ended r => cases he
      | once q => exact ⟨_, rfl, key (.inl ⟨q, rfl⟩)⟩
      | cur k q => exact ⟨_, rfl, key (.inr ⟨k, q, rfl⟩)⟩

/-! ## One operation and a list of operations -/

theorem applyOp_sound {c : Ctx} {p : Program} (hw : Wf c p) {pc : Nat} {a : Abs} {s t : Store}
    (h : Gamma c a s) {o : Op} (hs : OpStep o s t) (he : (applyOp c pc a o).2 = []) :
    ∃ a', (applyOp c pc a o).1 = some a' ∧ Gamma c a' t := by
  cases hs with
  | sink =>
    simp only [applyOp] at he ⊢
    split
    · exact ⟨a, rfl, h⟩
    · next hr =>
      rw [if_neg hr] at he
      obtain ⟨a', hn, hg'⟩ := normalize_sound hw h
      rw [hn] at he ⊢
      dsimp only at he ⊢
      split
      · exact ⟨a', rfl, hg'⟩
      · next hr' => rw [if_neg hr'] at he; cases he
  | write v => exact ⟨_, rfl, defReg_sound hw h rfl⟩
  | deriveDef v _ => exact ⟨_, rfl, deriveReg_sound hw h (fun _ => rfl)⟩
  | deriveAny v hx =>
    refine ⟨_, rfl, deriveReg_sound hw h (fun hall => ?_)⟩
    obtain ⟨x, hx, hn⟩ := hx
    have := hall x hx; rw [hn] at this; cases this
  | set => exact ⟨_, rfl, setLoc_sound hw h _ _⟩
  | copy => exact ⟨_, rfl, copyReg_sound hw h⟩
  | clearOnce => exact ⟨_, rfl, clearOnce_sound hw h _ _⟩
  | dec _ => exact ⟨_, rfl, defReg_sound hw h rfl⟩
  | decAny v _ => exact ⟨_, rfl, defReg_sound hw h rfl⟩
  | whenAll hall => exact applyOp_when hw h (.whenAll hall) he
  | whenNot hex => exact applyOp_when hw h (.whenNot hex) he

theorem applyOps_sound {c : Ctx} {p : Program} (hw : Wf c p) (pc : Nat) {os : List Op} {s u : Store}
    (hs : OpsStep os s u) : ∀ {a : Abs}, Gamma c a s → (applyOps c pc a os).2 = [] →
    ∃ a', (applyOps c pc a os).1 = some a' ∧ Gamma c a' u := by
  induction hs with
  | nil => intro a h _; exact ⟨a, rfl, h⟩
  | cons ho _ ih =>
    intro a h he
    simp only [applyOps] at he ⊢
    cases hA : applyOp c pc _ _ with
    | mk r e1 =>
      rw [hA] at he
      cases r with
      | none =>
        dsimp only at he
        obtain ⟨_, h1, _⟩ := applyOp_sound hw h ho (by rw [hA]; exact he)
        rw [hA] at h1; cases h1
      | some a1 =>
        dsimp only at he ⊢
        have he1 := (List.append_eq_nil_iff.1 he)
        obtain ⟨a2, h2, hg2⟩ := applyOp_sound hw h ho (by rw [hA]; exact he1.1)
        rw [hA] at h2; cases h2
        exact ih hg2 he1.2

theorem applyOps_err {c : Ctx} {pc : Nat} {a : Abs} {o : Op} {os : List Op}
    (he : (applyOp c pc a o).2 ≠ []) : (applyOps c pc a (o :: os)).2 ≠ [] := by
  simp only [applyOps]
  cases hA : applyOp c pc a o with
  | mk r e1 =>
    rw [hA] at he
    cases r <;> simp_all

theorem opsBad_errors {c : Ctx} {p : Program} (hw : Wf c p) (pc : Nat) {os : List Op} {s : Store}
    (hb : OpsBad os s) : ∀ {a : Abs}, Gamma c a s → (applyOps c pc a os).2 ≠ [] := by
  induction hb with
  | @here s r _ hr =>
    intro a h
    apply applyOps_err
    have hnd : ∀ a', Gamma c a' s → tb a'.defs r = false := by
      intro a' h'; cases ht : tb a'.defs r
      · rfl
      · have := h'.defs r ht; rw [hr] at this; cases this
    simp only [applyOp, hnd a h]
    obtain ⟨a', hn, hg'⟩ := normalize_sound hw h
    rw [hn]; simp [hnd a' hg']
  | @later o s t os ho _ ih =>
    intro a h
    cases hA : applyOp c pc a o with
    | mk r e1 =>
      by_cases he1 : e1 = []
      · subst he1
        obtain ⟨a1, h1, hg1⟩ := applyOp_sound hw h ho (by rw [hA])
        rw [hA] at h1; cases h1
        simp only [applyOps, hA]
        simpa using ih hg1
      · exact applyOps_err (by rw [hA]; exact he1)

end Vdbe.Sound

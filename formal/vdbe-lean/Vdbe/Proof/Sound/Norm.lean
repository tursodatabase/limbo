import Vdbe.Proof.Sound.Gamma

/-!
# `normalize`, `leq` and `refine` keep each store
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

theorem EntryIn.sub {c : Ctx} {g : Nat} {l : Loc} {e e' : GE} {s : Store} (h : EntryIn c g l e s)
    (hpv : ∀ i, tb e.pv i = true → tb e'.pv i = true)
    (hex : ∀ i y, (i, y) ∈ e'.ex → ∃ x, (i, x) ∈ e.ex ∧ ∀ j, tb y j = true → tb x j = true) :
    EntryIn c g l e' s := by
  obtain ⟨i, av, fl, hi, hd, hv, hf, hx⟩ := h
  refine ⟨i, av, fl, hpv i hi, hd, hv, hf, fun y hy => ?_⟩
  obtain ⟨x, hx', hs⟩ := hex i y hy
  exact (hx x hx').mono hs

theorem Gamma.setDefs {c : Ctx} {a : Abs} {s : Store} (h : Gamma c a s) {d : Nat}
    (hd : RegsIn d s) : Gamma c { a with defs := d } s := ⟨hd, h.size, h.ge⟩

theorem Gamma.set {c : Ctx} {d : Nat} {ge : Array GE} {s : Store} (h : Gamma c ⟨d, ge⟩ s)
    {g : Nat} {l : Loc} {e' : GE} (hl : c.guards[g]? = some l) (he : EntryIn c g l e' s) :
    Gamma c ⟨d, ge.set! g e'⟩ s := by
  have hg : g < ge.size := by rw [h.size]; exact getElem?_lt hl
  refine ⟨h.defs, by simp [h.size], fun g' l' e'' hl' he'' => ?_⟩
  rw [getElem?_set!_of_lt hg] at he''
  split at he''
  · next hgg => subst hgg; cases he''; rw [hl] at hl'; cases hl'; exact he
  · exact h.ge g' l' e'' hl' he''

/-! ## `normalize` -/

theorem normReg_spec {c : Ctx} {p : Program} {g : Nat} {l : Loc} (gw : GWf c p g l)
    (hgl : c.guards[g]! = l) {pv defs i : Nat} {ch : Bool} {av : AV} {fl : Bool} {s : Store}
    (hi : tb pv i = true) (hd : c.dom[g]![i]? = some (av, fl)) (hv : ValMatch av (s l))
    (hdefs : RegsIn defs s) :
    tb (normReg c g pv defs ch).1 i = true ∧
      (∀ j, tb (normReg c g pv defs ch).1 j = true → tb pv j = true) ∧
      RegsIn (normReg c g pv defs ch).2.1 s := by
  unfold normReg
  rw [hgl]
  cases l with
  | reg r =>
    have hu := tb_undefM gw hd
    dsimp only
    split
    · next hr =>
      have : av ≠ .undef := by
        intro h0; subst h0; have := hdefs r hr; simp [ValMatch] at hv; simp [hv] at this
      refine ⟨by simp [hi, hu, this], fun j hj => by simp at hj; exact hj.1, hdefs⟩
    · split
      · next hc =>
        simp only [Bool.and_eq_true, bne_iff_ne, ne_eq, beq_iff_eq, eq_zero_iff] at hc
        have hui := hc.2 i
        simp only [tb_and, hi, hu, Bool.true_and, decide_eq_false_iff_not] at hui
        refine ⟨hi, fun j hj => hj, hdefs.or (RegsIn.bit ?_)⟩
        cases av with
        | undef => exact absurd rfl hui
        | any => exact hv
        | val x => simp [ValMatch] at hv; simp [hv]
      · exact ⟨hi, fun j hj => hj, hdefs⟩
  | ended r => exact ⟨hi, fun j hj => hj, hdefs⟩
  | once q => exact ⟨hi, fun j hj => hj, hdefs⟩
  | cur k q => exact ⟨hi, fun j hj => hj, hdefs⟩

theorem meetEx_spec (pv : Nat) (ex : Array (Nat × Nat)) :
    ∀ i, tb (meetEx pv ex).1 i = true →
      ∃ x, (i, x) ∈ ex ∧ ∀ j, tb (meetEx pv ex).2 j = true → tb x j = true := by
  unfold meetEx
  rw [← Array.foldl_toList]
  refine foldl_inv _ (fun pm : Nat × Nat => ∀ i, tb pm.1 i = true →
      ∃ x, (i, x) ∈ ex ∧ ∀ j, tb pm.2 j = true → tb x j = true) ex.toList (0, 0) (by simp) ?_
  intro pm ix hix hpm i hi
  have hix' : ix ∈ ex := Array.mem_def.2 hix
  by_cases hp : tb pv ix.1 = true
  · rw [if_pos hp] at hi ⊢
    simp only [tb_or, tb_bit, Bool.or_eq_true, decide_eq_true_eq] at hi
    by_cases hi' : ix.1 = i
    · subst hi'
      refine ⟨ix.2, hix', fun j hj => ?_⟩
      by_cases h0 : pm.1 = 0
      · simp [h0] at hj; exact hj
      · simp [h0] at hj; exact hj.2
    · have h1 : tb pm.1 i = true := by rcases hi with hi | hi; exact hi; exact absurd hi hi'
      obtain ⟨x, hx, hs⟩ := hpm i h1
      have h0 : pm.1 ≠ 0 := ne_zero_of_tb h1
      refine ⟨x, hx, fun j hj => ?_⟩
      simp [h0] at hj; exact hs j hj.1
  · rw [if_neg hp] at hi ⊢; exact hpm i hi

theorem normGuard_sound {c : Ctx} {p : Program} (hw : Wf c p) {defs : Nat} {ge : Array GE}
    {ch : Bool} {g : Nat} {s : Store} (hg : g < ge.size) (h : Gamma c ⟨defs, ge⟩ s) :
    ∃ r, normGuard c (defs, ge, ch) g = some r ∧ Gamma c ⟨r.1, r.2.1⟩ s := by
  have hgs : g < c.guards.size := h.size ▸ hg
  obtain ⟨l, hl⟩ := exists_getElem? hgs
  have hgl : c.guards[g]! = l := getElem!_of_getElem? hl
  have gw := hw.g g l hl
  obtain ⟨e, _, he!, hE⟩ := ge_get h hl
  have hE' := hE
  obtain ⟨i, av, fl, hi, hd, hv, hf, hex⟩ := hE
  have hspec := normReg_spec gw hgl (ch := ch) hi hd hv h.defs
  simp only [normGuard, he!]
  generalize normReg c g e.pv defs ch = q at hspec ⊢
  obtain ⟨pv, defs1, ch1⟩ := q
  obtain ⟨hpi, hpsub, hd1⟩ := hspec
  dsimp only at hpi hpsub hd1 ⊢
  have hpv0 : (pv == 0) = false := by simp; exact ne_zero_of_tb hpi
  rw [hpv0]
  have hm := meetEx_spec pv e.ex
  generalize meetEx pv e.ex = m at hm ⊢
  obtain ⟨present, mm⟩ := m
  dsimp only at hm ⊢
  have hE2 : EntryIn c g l { e with pv } s := ⟨i, av, fl, hpi, hd, hv, hf, hex⟩
  refine ⟨_, rfl, ?_⟩
  dsimp only
  have hG : ∀ d, RegsIn d s →
      Gamma c ⟨d, if (pv != e.pv) = true then ge.set! g { e with pv } else ge⟩ s := by
    intro d hd'
    split
    · exact Gamma.set ⟨hd', h.size, h.ge⟩ hl hE2
    · exact ⟨hd', h.size, h.ge⟩
  split
  · next hc =>
    simp only [Bool.and_eq_true, beq_iff_eq] at hc
    obtain ⟨x, hx, hs⟩ := hm i (hc.1 ▸ hpi)
    exact hG _ (hd1.or ((hex x hx).mono hs))
  · exact hG _ hd1

theorem normPass_sound {c : Ctx} {p : Program} (hw : Wf c p) {s : Store} :
    ∀ (k g defs : Nat) (ge : Array GE) (ch : Bool), g + k ≤ ge.size → Gamma c ⟨defs, ge⟩ s →
      ∃ r, normPass c k g defs ge ch = some r ∧ Gamma c ⟨r.1, r.2.1⟩ s := by
  intro k
  induction k with
  | zero => intro g defs ge ch _ h; exact ⟨_, rfl, h⟩
  | succ k ih =>
    intro g defs ge ch hk h
    obtain ⟨⟨d1, ge1, ch1⟩, hr, hG⟩ := normGuard_sound hw (ch := ch) (g := g) (show g < ge.size by omega) h
    have hk1 : g + 1 + k ≤ ge1.size := by
      have h1 : ge1.size = ge.size := hG.size.trans h.size.symm
      omega
    obtain ⟨r, hr2, hG2⟩ := ih (g + 1) d1 ge1 ch1 hk1 hG
    exact ⟨r, by simp only [normPass, hr]; exact hr2, hG2⟩

theorem normLoop_sound {c : Ctx} {p : Program} (hw : Wf c p) {s : Store} :
    ∀ (f defs : Nat) (ge : Array GE), Gamma c ⟨defs, ge⟩ s →
      ∃ d' ge', normLoop c f defs ge = some (d', ge') ∧ Gamma c ⟨d', ge'⟩ s := by
  intro f
  induction f with
  | zero => intro defs ge h; exact ⟨defs, ge, rfl, h⟩
  | succ f ih =>
    intro defs ge h
    obtain ⟨b, hb, hG⟩ := normPass_sound hw ge.size 0 defs ge false (by omega) h
    obtain ⟨d1, ge1, ch1⟩ := b
    simp only [normLoop, hb]
    split
    · exact ih d1 ge1 hG
    · exact ⟨d1, ge1, rfl, hG⟩

theorem normalize_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {s : Store}
    (h : Gamma c a s) : ∃ a', normalize c a = some a' ∧ Gamma c a' s := by
  obtain ⟨d', ge', hl, hG⟩ := normLoop_sound hw (c.nregs + 2) a.defs a.ge h
  simp only [normalize, hl]
  refine ⟨_, rfl, ?_⟩
  split
  · exact hG
  refine ⟨hG.defs, by simp [hG.size], fun g l e hgl he => ?_⟩
  simp only [Array.getElem?_map, Option.map_eq_some_iff] at he
  obtain ⟨e0, he0, rfl⟩ := he
  have hE := hG.ge g l e0 hgl he0
  split
  · exact hE
  · refine hE.sub (fun i hi => hi) (fun i y hy => ?_)
    obtain ⟨ix, hix, hk⟩ := Array.mem_filterMap.1 hy
    split at hk
    · cases hk
      refine ⟨ix.2, hix, fun j hj => ?_⟩
      simp at hj; exact hj.1
    · cases hk

/-! ## `leq` -/

theorem leq_sound {c : Ctx} {a b : Abs} {s : Store} (hl : leq a b = true) (h : Gamma c a s) :
    Gamma c b s := by
  simp only [leq, Bool.and_eq_true] at hl
  obtain ⟨hd, hall⟩ := hl
  obtain ⟨hsz, hall⟩ := Array.isEqv_iff_rel.1 hall
  refine ⟨h.defs.mono ((subset_iff _ _).1 hd), hsz ▸ h.size, fun g l eb hgl heb => ?_⟩
  have hgb : g < b.ge.size := getElem?_lt heb
  have hg : g < a.ge.size := hsz ▸ hgb
  have hz := hall g hg
  have heb' : b.ge[g] = eb := by simp [hgb] at heb; exact heb
  rw [heb'] at hz
  simp only [Bool.and_eq_true, Array.all_eq_true] at hz
  obtain ⟨hpv, hex⟩ := hz
  obtain ⟨i, av, fl, hi, hd, hv, hf, hx⟩ := h.ge g l a.ge[g] hgl (by simp [hg])
  refine ⟨i, av, fl, (subset_iff _ _).1 hpv i hi, hd, hv, hf, fun y hy => ?_⟩
  obtain ⟨k, hk, hky⟩ := Array.getElem_of_mem hy
  have := hex k hk
  rw [hky] at this
  simp only [hi, Bool.not_true, Bool.or_false, Bool.or_eq_true] at this
  rcases this with this | this
  · exact h.defs.mono ((subset_iff _ _).1 this)
  · exact (h.defs.or (RegsIn.exGet hx)).mono ((subset_iff _ _).1 this)

/-! ## `refine` -/

theorem mayHold_spec (cd : Cond) {av : AV} {v : Option Val} (hv : ValMatch av v)
    (h : cd.on v = true) : mayHoldV cd av = true := by
  cases av with
  | undef => simp only [ValMatch] at hv; subst hv; exact h
  | val x => simp only [ValMatch] at hv; subst hv; exact h
  | any =>
    cases cd <;> simp only [mayHoldV]
    simp only [ValMatch] at hv
    simp [Cond.on, Option.isNone_iff_eq_none] at h
    simp [h] at hv

theorem condMask_spec {c : Ctx} {p : Program} {g : Nat} {cd : Cond} {l : Loc}
    (gw : GWf c p g (gloc l)) (hl : cd.loc = some l) (hon : cd.on (s l) = true) {i : Nat} {av : AV}
    {fl : Bool} (hd : c.dom[g]![i]? = some (av, fl)) (hv : ValMatch av (s (gloc l)))
    (hf : FlagOk (gloc l) fl s) : tb (condMask c g cd) i = true := by
  have gen : gloc l = l → tb (maskOf c.dom[g]! (fun e => mayHoldV cd e.1)) i = true := by
    intro he; rw [he] at hv
    exact (tb_maskOf _ _ _).2 ⟨_, hd, mayHold_spec cd hv hon⟩
  cases cd with
  | always => simp [Cond.loc] at hl
  | ifJump r _ _ => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | ifFall r _ _ => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | isInt r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | notInt r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | null r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | notNull r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | pos r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | nonPos r => simp [Cond.loc] at hl; subst hl; exact gen rfl
  | flagSet l' =>
    simp [Cond.loc] at hl; subst hl
    cases l' with
    | reg r => exact gen rfl
    | once q => exact gen rfl
    | cur k q => exact gen rfl
    | ended r =>
      simp only [condMask]
      rw [tb_flagM gw hd]
      simp only [gloc, FlagOk] at hf
      simp only [Cond.on] at hon
      rw [← hf, hon]
  | flagUnset l' =>
    simp [Cond.loc] at hl; subst hl
    cases l' with
    | reg r => exact gen rfl
    | once q => exact gen rfl
    | cur k q => exact gen rfl
    | ended r =>
      simp only [condMask]
      rw [tb_andNot, tb_flagM gw hd, gw.fullM, tb_full]
      simp only [gloc, FlagOk] at hf
      simp only [Cond.on] at hon
      have : fl = false := by rw [← hf]; simpa using hon
      simp [this, getElem?_lt hd]

theorem refine_sound {c : Ctx} {p : Program} (hw : Wf c p) {a : Abs} {cd : Cond} {s : Store}
    (h : Gamma c a s) (hc : cd.holds s = true) : ∃ a1, refine c a cd = some a1 ∧ Gamma c a1 s := by
  unfold refine
  cases hl : cd.loc with
  | none => exact ⟨a, rfl, h⟩
  | some l =>
    dsimp only
    cases hg : c.gOf l with
    | none => exact ⟨a, rfl, h⟩
    | some g =>
      dsimp only
      apply normalize_sound hw
      have hgl := gOf_some hg
      obtain ⟨e, _, he!, hE⟩ := ge_get h hgl
      rw [he!]
      refine Gamma.set (d := a.defs) (ge := a.ge) h hgl ?_
      obtain ⟨i, av, fl, hi, hd, hv, hf, hex⟩ := hE
      refine ⟨i, av, fl, ?_, hd, hv, hf, hex⟩
      have hon : cd.on (s l) = true := by simpa [Cond.holds, hl] using hc
      simp only [tb_and, hi, Bool.true_and]
      exact condMask_spec (hw.g g _ hgl) hl hon hd hv hf

end Vdbe.Sound

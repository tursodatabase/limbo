import Vdbe.Proof.Sound.Ops

/-!
# Soundness of the decider

`check_sound`: when `check p = true`, no reachable state of `p` reads an
undefined register at a sink.
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

theorem dynEntry_sound {c : Ctx} {p : Program} (hw : Wf c p) {pc : Nat} {a1 : Abs} {s : Store}
    {g r : Nat} {off : Int} {ops : List Op} {i : Nat} {y : Succs} (h : Gamma c a1 s)
    (hgl : c.guards[g]? = some (.reg r)) {av : AV} {fl : Bool} (hd : c.dom[g]![i]? = some (av, fl))
    (hv : ValMatch av (s (.reg r))) (hfl : FlagOk (.reg r) fl s)
    (hx : ∀ x, (i, x) ∈ a1.ge[g]!.ex → RegsIn x s) (hy : dynEntry c pc a1 g r off ops i = .ok y) :
    (y.2 = [] → ∀ t m, OpsStep ops s t → TargetOf (.dyn r off) s m →
      ∃ a', (m, a') ∈ y.1 ∧ Gamma c a' t) ∧ (OpsBad ops s → y.2 ≠ []) := by
  unfold dynEntry at hy
  dsimp only at hy
  have hG : Gamma c { a1 with ge := a1.ge.set! g (GE.mk (bit i)
      (if (exGet a1.ge[g]!.ex i == 0) = true then #[] else #[(i, exGet a1.ge[g]!.ex i)])) } s := by
    refine Gamma.set' h.defs h.size (fun g' l' e _ hl' he => h.ge g' l' e hl' he) hgl
      ⟨i, av, fl, by simp, hd, hv, hfl, fun x hx' => ?_⟩
    split at hx'
    · simp at hx'
    · simp at hx'; rw [hx']; exact RegsIn.exGet hx
  obtain ⟨a2, hn, hG2⟩ := normalize_sound hw hG
  rw [hn] at hy
  dsimp only at hy
  generalize hA : applyOps c pc a2 ops = q at hy
  obtain ⟨o, es⟩ := q
  dsimp only at hy
  have hbad : OpsBad ops s → es ≠ [] := fun hb => by
    have := opsBad_errors hw pc hb hG2; rwa [hA] at this
  rw [getElem!_of_getElem? hd] at hy
  dsimp only at hy
  have noTgt : (∀ k, s (.reg r) ≠ some (.int k)) → ∀ m, ¬ TargetOf (.dyn r off) s m := by
    intro hk m ht; cases ht with | dyn hk' _ => exact hk _ hk'
  cases av with
  | undef =>
    cases hy
    exact ⟨fun _ _ m _ ht => absurd ht (noTgt (by simp [ValMatch] at hv; simp [hv]) m), hbad⟩
  | any => cases hy
  | val v =>
    simp only [ValMatch] at hv
    cases v with
    | int k =>
      dsimp only at hy
      split at hy
      · cases hy
      · next hneg =>
        cases hy
        refine ⟨fun hes t m hs ht => ?_, hbad⟩
        cases ht with
        | dyn hk hm =>
          rw [hv] at hk; cases hk
          obtain ⟨a3, h3, hg3⟩ := applyOps_sound hw pc hs hG2 (by rw [hA]; exact hes)
          rw [hA] at h3; dsimp only at h3; subst h3
          obtain ⟨a4, hn4, hg4⟩ := normalize_sound hw hg3
          exact ⟨a4, by simp [hn4, hm], hg4⟩
    | null =>
      cases hy
      exact ⟨fun _ _ m _ ht => absurd ht (noTgt (by simp [hv]) m), hbad⟩
    | other =>
      cases hy
      exact ⟨fun _ _ m _ ht => absurd ht (noTgt (by simp [hv]) m), hbad⟩

theorem mem_flatMap_nil {α β : Type} {v : List α} {f : α → List β} (h : v.flatMap f = []) {y : α}
    (hy : y ∈ v) : f y = [] := by
  rcases hq : f y with _ | ⟨z, zs⟩
  · rfl
  · have : z ∈ v.flatMap f := List.mem_flatMap.2 ⟨y, hy, by rw [hq]; simp⟩
    rw [h] at this; cases this

theorem stepBranch_sound {c : Ctx} {p : Program} (hw : Wf c p) {pc : Nat} {a : Abs} {s : Store}
    {b : Branch} {ss : List (Nat × Abs)} {es : List (Nat × Nat)} (h : Gamma c a s)
    (hc : b.cond.holds s = true) (hs : stepBranch c pc a none b = .ok (ss, es)) :
    (es = [] → ∀ t m, OpsStep b.ops s t → TargetOf b.tgt s m →
      ∃ a', (m, a') ∈ ss ∧ Gamma c a' t) ∧ (OpsBad b.ops s → es ≠ []) := by
  obtain ⟨a1, hr, hg1⟩ := refine_sound hw h hc
  unfold stepBranch at hs
  rw [hr] at hs
  dsimp only at hs
  cases htg : b.tgt with
  | halt =>
    rw [htg] at hs
    simp only [Except.ok.injEq, Prod.mk.injEq] at hs
    obtain ⟨rfl, rfl⟩ := hs
    exact ⟨fun _ _ _ _ ht => (by cases ht), fun hb => opsBad_errors hw pc hb hg1⟩
  | pc n =>
    rw [htg] at hs
    dsimp only at hs
    generalize hA : applyOps c pc a1 b.ops = q at hs
    obtain ⟨o, es'⟩ := q
    simp only [Except.ok.injEq, Prod.mk.injEq] at hs
    obtain ⟨rfl, rfl⟩ := hs
    refine ⟨fun hes t m hs' ht => ?_, fun hb => by have := opsBad_errors hw pc hb hg1; rwa [hA] at this⟩
    cases ht
    obtain ⟨a3, h3, hg3⟩ := applyOps_sound hw pc hs' hg1 (by rw [hA]; exact hes)
    rw [hA] at h3; dsimp only at h3; subst h3
    obtain ⟨a4, hn4, hg4⟩ := normalize_sound hw hg3
    exact ⟨a4, by simp [hn4], hg4⟩
  | dyn r off =>
    rw [htg] at hs
    dsimp only at hs
    cases hg : c.gOf (.reg r) with
    | none => rw [hg] at hs; cases hs
    | some g =>
      rw [hg] at hs
      dsimp only at hs
      obtain ⟨v, hv, hve⟩ := map_ok hs
      simp only [concatS, Prod.mk.injEq] at hve
      obtain ⟨rfl, rfl⟩ := hve
      have hgl : c.guards[g]? = some (.reg r) := gOf_some hg
      obtain ⟨e, _, he!, hE⟩ := ge_get hg1 hgl
      obtain ⟨i, av, fl, hi, hd, hvm, hfl, hx⟩ := hE
      have hmem : i ∈ entries c.dom[g]! (andNot a1.ge[g]!.pv (oldEntries a g none)) := by
        rw [mem_entries]; exact ⟨getElem?_lt hd, by simp [oldEntries, he!, hi]⟩
      obtain ⟨y, hyv, hy⟩ := mapM_ok _ _ _ hv i hmem
      have hD := dynEntry_sound hw hg1 hgl hd hvm hfl (by rw [he!]; exact hx) hy
      refine ⟨fun hes t m hs' ht => ?_, fun hb hes => hD.2 hb (mem_flatMap_nil hes hyv)⟩
      obtain ⟨a', ha', hg'⟩ := hD.1 (mem_flatMap_nil hes hyv) t m hs' ht
      exact ⟨a', List.mem_flatMap.2 ⟨y, hyv, ha'⟩, hg'⟩

theorem init_gamma {c : Ctx} {p : Program} (hw : Wf c p) : Gamma c (init c) (fun _ => none) := by
  refine ⟨RegsIn.zero _, by simp [init, hw.dsize], fun g l e hl he => ?_⟩
  simp only [init, Array.getElem?_map, Option.map_eq_some_iff] at he
  obtain ⟨_, _, rfl⟩ := he
  refine ⟨0, .undef, false, by simp, (hw.g g l hl).d0, rfl, ?_, by simp⟩
  cases l <;> simp [FlagOk]

/-- The step of each abstract state at a `pc` in the program. -/
theorem checkPc_sound {c : Ctx} {p : Program} (hw : Wf c p) {inv : Inv} {pc : Nat}
    (hpc : pc < p.code.size) (hck : checkPc c p inv pc = true) {a : Abs} (ha : a ∈ inv[pc]!)
    {s : Store} (h : Gamma c a s) {b : Branch} (hb : b ∈ p.branches pc) (hc : b.cond.holds s = true) :
    (∀ t m, OpsStep b.ops s t → TargetOf b.tgt s m →
      m ≥ p.code.size ∨ ∃ a' ∈ inv[m]!, Gamma c a' t) ∧ ¬ OpsBad b.ops s := by
  have hcode : p.code[pc]? = some p.code[pc]! := by simp [hpc]
  simp only [Program.branches, hcode, Option.getD_some] at hb
  have := all_mem hck ha
  split at this
  · next ss es hst =>
    simp only [Bool.and_eq_true, List.isEmpty_iff, List.all_eq_true] at this
    obtain ⟨hes, hcov⟩ := this
    simp only [step] at hst
    obtain ⟨v, hv, hve⟩ := map_ok hst
    simp only [concatS, Prod.mk.injEq] at hve
    obtain ⟨rfl, rfl⟩ := hve
    obtain ⟨y, hyv, hy⟩ := mapM_ok _ _ _ hv b hb
    have hS := stepBranch_sound hw h hc (ss := y.1) (es := y.2) hy
    have hy2 := mem_flatMap_nil hes hyv
    refine ⟨fun t m hs ht => ?_, fun hbad => hS.2 hbad hy2⟩
    obtain ⟨a', ha', hg'⟩ := hS.1 hy2 t m hs ht
    have := hcov _ (List.mem_flatMap.2 ⟨y, hyv, ha'⟩)
    simp only [covered, Bool.or_eq_true, decide_eq_true_eq] at this
    rcases this with hge | hany
    · exact Or.inl hge
    · obtain ⟨b', hb', hl⟩ := any_mem hany
      exact Or.inr ⟨b', hb', leq_sound hl hg'⟩
  · cases this

theorem branches_empty {p : Program} {pc : Nat} (h : pc ≥ p.code.size) : p.branches pc = [] := by
  simp [Program.branches, h]

theorem checkCert_sound {p : Program} {c : Ctx} {inv : Inv} (h : checkCert p c inv = true) : Safe p := by
  simp only [checkCert, Bool.and_eq_true] at h
  obtain ⟨hwf, hinv⟩ := h
  have hw := wf_of hwf
  simp only [checkInv, Bool.or_eq_true, beq_iff_eq, Bool.and_eq_true, List.all_eq_true,
    List.mem_range] at hinv
  rcases hinv with h0 | ⟨⟨_, hinit⟩, hpcs⟩
  · intro st _ ⟨b, hb, _⟩
    rw [branches_empty (by omega)] at hb; cases hb
  have I : ∀ st, Reachable p st → st.pc ≥ p.code.size ∨ ∃ a ∈ inv[st.pc]!, Gamma c a st.st := by
    intro st hr
    induction hr with
    | init =>
      obtain ⟨a0, ha0, hl⟩ := any_mem hinit
      exact Or.inr ⟨a0, ha0, leq_sound hl (init_gamma hw)⟩
    | step _ hst ih =>
      cases hst with
      | mk hb hc hs ht =>
        rcases ih with hge | ⟨a, ha, hg⟩
        · rw [branches_empty hge] at hb; cases hb
        · rcases Nat.lt_or_ge _ p.code.size with hlt | hge
          · exact (checkPc_sound hw hlt (hpcs _ hlt) ha hg hb hc).1 _ _ hs ht
          · rw [branches_empty hge] at hb; cases hb
  intro st hr ⟨b, hb, hc, hbad⟩
  rcases I st hr with hge | ⟨a, ha, hg⟩
  · rw [branches_empty hge] at hb; cases hb
  · rcases Nat.lt_or_ge st.pc p.code.size with hlt | hge
    · exact (checkPc_sound hw hlt (hpcs _ hlt) ha hg hb hc).2 hbad
    · rw [branches_empty hge] at hb; cases hb

theorem checkWith_sound (p : Program) (t : Nat × Bool × Bool) : checkWith p t = true → Safe p := by
  intro h
  simp only [checkWith] at h
  split at h
  · exact checkCert_sound h
  · cases h

theorem check_sound (p : Program) : check p = true → Safe p := by
  intro h
  simp only [check, List.any_eq_true] at h
  obtain ⟨t, _, h⟩ := h
  exact checkWith_sound p t h

end Vdbe.Sound

import Vdbe.Proof.Sound.Main

/-!
# Soundness of the termination check

`checkHaltW_sound`: when `checkHalt w p c inv rk = true`, each run of `p` is
finite for each bound on the fuel, where a branch `b` with `w b = true`
consumes fuel (`StepW w`). The proof is by induction on the fuel and then on
the measure `(lvl, counter value, rank)` of the state of the invariant that
covers the concrete state, in lexicographic order. A fuel step makes the fuel
smaller. Another step makes the measure smaller (`edgeOk`).
`checkHalt_sound` (`Halts`) and `checkHaltOut_sound` (`HaltsOut`) are the two
cases of `w`.
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

/-- A state out of the program has no branches, so it has no steps. -/
theorem acc_high {w : Branch → Bool} {p : Program} {s : State} (h : s.pc ≥ p.code.size) (k : Nat) :
    Acc (fun y x => StepW w p x y) (s, k) := by
  refine Acc.intro _ fun y hy => ?_
  cases hy with
  | mk hb => rw [branches_empty h] at hb; cases hb
  | fuel hb => rw [branches_empty h] at hb; cases hb

/-- An operation that does not write register `r` keeps it. -/
theorem op_frame {o : Op} {s t : Store} {r : Nat} (hs : OpStep o s t) (hw : o.writesReg r = false) :
    t (.reg r) = s (.reg r) := by
  have ne : ∀ {r'}, (r' == r) = false → r = r' → False := fun h e => by subst e; simp at h
  cases hs with
  | sink => rfl
  | clearOnce => rfl
  | whenNot _ => rfl
  | whenAll _ =>
    simp only [Store.upd]; split
    · next he => subst he; simp [Op.writesReg] at hw
    · rfl
  | @set l => cases l <;> simp_all [Op.writesReg, Store.upd] <;> exact ne hw
  | _ => simp only [Op.writesReg] at hw; simp only [Store.upd]; rw [if_neg fun e => ne hw (Loc.reg.inj e)]

theorem ops_frame {os : List Op} {s t : Store} {r : Nat} (hs : OpsStep os s t)
    (hw : os.any (Op.writesReg r) = false) : t (.reg r) = s (.reg r) := by
  induction hs with
  | nil => rfl
  | cons ho _ ih =>
    simp only [List.any_cons, Bool.or_eq_false_iff] at hw
    rw [ih hw.2, op_frame ho hw.1]

/-- Operations that lower `r` make the integer in `r` smaller. -/
theorem lowers_sound {os : List Op} {s t : Store} {r : Nat} (hs : OpsStep os s t) :
    lowers r os = true → ∀ k, s (.reg r) = some (.int k) →
      ∃ k', t (.reg r) = some (.int k') ∧ k' < k := by
  induction hs with
  | nil => intro h; cases h
  | @cons o os s1 t1 u ho hos ih =>
    intro hl k hk
    simp only [lowers, Bool.or_eq_true, Bool.and_eq_true, Bool.not_eq_true'] at hl
    rcases hl with ⟨hd, hw⟩ | ⟨hw, hl⟩
    · cases o with
      | dec r' d =>
        simp only [decOf, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at hd
        obtain ⟨rfl, hd⟩ := hd
        cases ho with
        | dec hk' =>
          rw [hk] at hk'; cases hk'
          refine ⟨k - d, by rw [ops_frame hos hw]; simp [Store.upd], by omega⟩
        | decAny v hn => exact absurd hk (hn k)
      | _ => simp [decOf] at hd
    · exact ih hl k (by rw [op_frame ho hw]; exact hk)

/-- The value of the counter of a state with rank `q` in the store `st`. -/
def cval (q : Rank) (st : Store) : Nat :=
  if q.ctr = 0 then 0 else match st (.reg (q.ctr - 1)) with
    | some (.int k) => k.toNat
    | _ => 0

/-- A step of a branch that `edgeOk` accepts makes the measure smaller. -/
theorem edgeOk_lex {b : Branch} {q q' : Rank} {s t : Store} (he : edgeOk b q q' = true)
    (hc : b.cond.holds s = true) (hs : OpsStep b.ops s t) :
    q'.lvl < q.lvl ∨ (q'.lvl = q.lvl ∧
      (cval q' t < cval q s ∨ (cval q' t = cval q s ∧ q'.rank < q.rank))) := by
  simp only [edgeOk, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq,
    bne_iff_ne, ne_eq, Bool.not_eq_true'] at he
  rcases he with hl | ⟨⟨hl, hq⟩, ⟨hr, hw⟩ | ⟨h0, hlb⟩⟩
  · exact Or.inl hl
  · refine Or.inr ⟨hl, Or.inr ⟨?_, hr⟩⟩
    unfold cval; rw [hq]
    by_cases h0 : q.ctr = 0
    · simp [h0]
    · simp only [h0, false_or] at hw
      simp only [h0, ite_false, ops_frame hs hw]
  · refine Or.inr ⟨hl, Or.inl ?_⟩
    simp only [lowersBy, Bool.and_eq_true] at hlb
    obtain ⟨hpos, hlw⟩ := hlb
    cases hcb : b.cond with
    | pos r' =>
      rw [hcb] at hpos hc; simp only [beq_iff_eq] at hpos; subst hpos
      simp only [Cond.holds, Cond.loc, Cond.on] at hc
      cases hv : s (.reg (q.ctr - 1)) with
      | none => rw [hv] at hc; cases hc
      | some v =>
        cases v with
        | int k =>
          rw [hv] at hc; simp only [decide_eq_true_eq] at hc
          obtain ⟨k', ht, hk'⟩ := lowers_sound hs hlw k hv
          unfold cval; rw [hq]; simp only [h0, ite_false, ht, hv]; omega
        | null => rw [hv] at hc; cases hc
        | other => rw [hv] at hc; cases hc
    | _ => rw [hcb] at hpos; cases hpos

/-- The states with fuel `k` that the invariant covers, when the states that
it covers with less fuel have no infinite run. -/
theorem halt_step {w : Branch → Bool} {c : Ctx} {p : Program} {inv : Inv}
    {rk : Array (Array Rank)} (hw : Wf c p)
    (hpcs : ∀ pc, pc < p.code.size → checkPc c p inv pc = true) (hr : checkRank w c p inv rk = true)
    (k : Nat) (ihk : ∀ k', k = k' + 1 → ∀ (s : State) (i : Nat), i < inv[s.pc]!.size →
      Gamma c inv[s.pc]![i]! s.st → Acc (fun y x => StepW w p x y) (s, k'))
    (s : State) (i : Nat) (hi : i < inv[s.pc]!.size) (hg : Gamma c inv[s.pc]![i]! s.st) :
    Acc (fun y x => StepW w p x y) (s, k) := by
  simp only [checkRank, List.all_eq_true, List.mem_range] at hr
  suffices H : ∀ L C R (s : State) (i : Nat), rk[s.pc]![i]!.lvl = L →
      cval rk[s.pc]![i]! s.st = C → rk[s.pc]![i]!.rank = R → i < inv[s.pc]!.size →
      Gamma c inv[s.pc]![i]! s.st → Acc (fun y x => StepW w p x y) (s, k) from
    H _ _ _ s i rfl rfl rfl hi hg
  intro L
  induction L using Nat.strongRecOn with
  | ind L ihL =>
  intro C
  induction C using Nat.strongRecOn with
  | ind C ihC =>
  intro R
  induction R using Nat.strongRecOn with
  | ind R ihR =>
    intro s i hL hC hR hi hg
    refine Acc.intro _ fun y hy => ?_
    if hge : s.pc ≥ p.code.size then exact (acc_high hge k).inv hy else
    have hlt : s.pc < p.code.size := by omega
    have hcode : p.code[s.pc]? = some p.code[s.pc]! := by simp [hlt]
    cases hy with
    | mk hb hc hs ht hf =>
      have hb' := hb
      simp only [Program.branches, hcode, Option.getD_some] at hb'
      have := hr s.pc hlt i hi _ hb'
      rw [hf, Bool.false_or] at this
      split at this
      · next ss es hst =>
        simp only [Bool.and_eq_true, List.isEmpty_iff, List.all_eq_true] at this
        obtain ⟨hes, hall⟩ := this
        obtain ⟨a', ha', hg'⟩ := (stepBranch_sound hw hg hc hst).1 hes _ _ hs ht
        have := hall _ ha'
        simp only [rankOk, Bool.or_eq_true, decide_eq_true_eq, List.any_eq_true, List.mem_range,
          Bool.and_eq_true] at this
        rcases this with hge | ⟨j, hj, hl, hok⟩
        · exact acc_high hge k
        · have hg2 := leq_sound hl hg'
          rcases edgeOk_lex hok hc hs with h1 | ⟨h1, h2 | ⟨h2, h3⟩⟩
          · exact ihL _ (hL ▸ h1) _ _ ⟨_, _⟩ j rfl rfl rfl hj hg2
          · exact ihC _ (hC ▸ h2) _ ⟨_, _⟩ j (h1.trans hL) rfl rfl hj hg2
          · exact ihR _ (hR ▸ h3) ⟨_, _⟩ j (h1.trans hL) (h2.trans hC) rfl hj hg2
      · cases this
    | fuel hb hc hs ht hf =>
      have hmem : inv[s.pc]![i]! ∈ inv[s.pc]! := by
        rw [getElem!_pos inv[s.pc]! i hi]; exact Array.getElem_mem hi
      rcases (checkPc_sound hw hlt (hpcs _ hlt) hmem hg hb hc).1 _ _ hs ht with hge | ⟨a', ha', hg'⟩
      · exact acc_high hge _
      · obtain ⟨j, hj, rfl⟩ := Array.getElem_of_mem ha'
        exact ihk _ rfl ⟨_, _⟩ j hj (by rw [getElem!_pos inv[_]! j hj]; exact hg')

theorem halt_cover {w : Branch → Bool} {c : Ctx} {p : Program} {inv : Inv}
    {rk : Array (Array Rank)} (hw : Wf c p)
    (hpcs : ∀ pc, pc < p.code.size → checkPc c p inv pc = true) (hr : checkRank w c p inv rk = true) :
    ∀ (k : Nat) (s : State) (i : Nat), i < inv[s.pc]!.size → Gamma c inv[s.pc]![i]! s.st →
      Acc (fun y x => StepW w p x y) (s, k) := by
  intro k
  induction k with
  | zero => exact halt_step hw hpcs hr 0 (fun _ h => absurd h (by omega))
  | succ k ih => exact halt_step hw hpcs hr (k + 1) (fun k' h => by cases Nat.succ.inj h; exact ih)

theorem checkHaltW_sound {w : Branch → Bool} {p : Program} {c : Ctx} {inv : Inv}
    {rk : Array (Array Rank)} (h : checkHalt w p c inv rk = true) :
    ∀ N, Acc (fun y x => StepW w p x y) (State.init, N) := by
  simp only [checkHalt, checkCert, Bool.and_eq_true] at h
  obtain ⟨⟨hwf, hinv⟩, hr⟩ := h
  have hw := wf_of hwf
  simp only [checkInv, Bool.or_eq_true, beq_iff_eq, Bool.and_eq_true, List.all_eq_true,
    List.mem_range] at hinv
  intro N
  rcases hinv with h0 | ⟨⟨_, hinit⟩, hpcs⟩
  · exact acc_high (by simp [State.init, h0]) N
  · obtain ⟨a0, ha0, hl⟩ := any_mem hinit
    obtain ⟨i, hi, rfl⟩ := Array.getElem_of_mem ha0
    exact halt_cover hw hpcs hr N State.init i hi
      (by show Gamma c inv[0]![i]! (fun _ => none)
          rw [getElem!_pos inv[0]! i hi]; exact leq_sound hl (init_gamma hw))

theorem checkHalt_sound {p : Program} {c : Ctx} {inv : Inv} {rk : Array (Array Rank)}
    (h : checkHalt Branch.fuel p c inv rk = true) : Halts p :=
  checkHaltW_sound h

theorem checkHaltOut_sound {p : Program} {c : Ctx} {inv : Inv} {rk : Array (Array Rank)}
    (h : checkHalt Branch.fuelOut p c inv rk = true) : HaltsOut p :=
  checkHaltW_sound h

theorem checkHaltWith_sound (w : Branch → Bool) (p : Program) (t : Nat × Bool × Bool) :
    checkHaltWith w p t = true → ∀ N, Acc (fun y x => StepW w p x y) (State.init, N) := by
  intro h
  simp only [checkHaltWith] at h
  split at h
  · exact checkHaltW_sound h
  · cases h

theorem checkHaltAll_sound (p : Program) : checkHaltAll p = true → Halts p := by
  intro h
  simp only [checkHaltAll, List.any_eq_true] at h
  obtain ⟨t, _, h⟩ := h
  exact checkHaltWith_sound _ p t h

theorem checkHaltOutAll_sound (p : Program) : checkHaltOutAll p = true → HaltsOut p := by
  intro h
  simp only [checkHaltOutAll, List.any_eq_true] at h
  obtain ⟨t, _, h⟩ := h
  exact checkHaltWith_sound _ p t h

/-- A `StepF` run with fuel `m` simulates a `StepW Branch.fuelOut` run with fuel
`k ≤ m`: a step that consumes fuel in `StepF` also consumes it in the other. -/
theorem acc_out {p : Program} {x : State × Nat} (h : Acc (fun y x => StepF p x y) x) :
    ∀ s m k, x = (s, m) → k ≤ m → Acc (fun y x => StepW Branch.fuelOut p x y) (s, k) := by
  induction h with
  | intro x _ ih =>
    intro s m k hx hk
    subst hx
    refine Acc.intro _ fun y hy => ?_
    cases hy with
    | mk hb hc hs ht hf =>
      simp only [Branch.fuelOut, Bool.or_eq_false_iff] at hf
      exact ih _ (StepW.mk hb hc hs ht hf.1) _ _ _ rfl hk
    | @fuel _ b _ _ k' hb hc hs ht hf =>
      cases hfu : b.fuel
      · exact ih _ (StepW.mk hb hc hs ht hfu) _ _ _ rfl (by omega)
      · cases m with
        | zero => omega
        | succ m => exact ih _ (StepW.fuel hb hc hs ht hfu) _ _ _ rfl (by omega)

/-- `Halts` is stronger than `HaltsOut`. -/
theorem halts_out_of_halts {p : Program} (h : Halts p) : HaltsOut p :=
  fun N => acc_out (h N) _ _ _ rfl (Nat.le_refl N)

end Vdbe.Sound

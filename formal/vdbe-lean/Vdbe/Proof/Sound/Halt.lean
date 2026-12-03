import Vdbe.Proof.Sound.Main

/-!
# Soundness of the termination check

`checkHalt_sound`: when `checkHalt p c inv rk = true`, each run of `p` is
finite for each bound on the fuel (`Halts p`). The proof is by induction on the
fuel and then on the rank of the state of the invariant that covers the
concrete state. A fuel step makes the fuel smaller. Another step goes to a
state with a smaller rank (`checkRank`).
-/

namespace Vdbe.Sound
open Vdbe Vdbe.Decider

/-- A state out of the program has no branches, so it has no steps. -/
theorem acc_high {p : Program} {s : State} (h : s.pc ≥ p.code.size) (k : Nat) :
    Acc (fun y x => StepF p x y) (s, k) := by
  refine Acc.intro _ fun y hy => ?_
  cases hy with
  | mk hb => rw [branches_empty h] at hb; cases hb
  | fuel hb => rw [branches_empty h] at hb; cases hb

/-- The states with fuel `k` that the invariant covers, when the states that
it covers with less fuel have no infinite run. -/
theorem halt_step {c : Ctx} {p : Program} {inv : Inv} {rk : Array (Array Nat)} (hw : Wf c p)
    (hpcs : ∀ pc, pc < p.code.size → checkPc c p inv pc = true) (hr : checkRank c p inv rk = true)
    (k : Nat) (ihk : ∀ k', k = k' + 1 → ∀ (s : State) (i : Nat), i < inv[s.pc]!.size →
      Gamma c inv[s.pc]![i]! s.st → Acc (fun y x => StepF p x y) (s, k'))
    (s : State) (i : Nat) (hi : i < inv[s.pc]!.size) (hg : Gamma c inv[s.pc]![i]! s.st) :
    Acc (fun y x => StepF p x y) (s, k) := by
  simp only [checkRank, List.all_eq_true, List.mem_range] at hr
  suffices H : ∀ r (s : State) (i : Nat), rk[s.pc]![i]! = r → i < inv[s.pc]!.size →
      Gamma c inv[s.pc]![i]! s.st → Acc (fun y x => StepF p x y) (s, k) from H _ s i rfl hi hg
  intro r
  induction r using Nat.strongRecOn with
  | ind r ihr =>
    intro s i hrk hi hg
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
        rcases this with hge | ⟨j, hj, hl, hlt'⟩
        · exact acc_high hge k
        · exact ihr _ (hrk ▸ hlt') ⟨_, _⟩ j rfl hj (leq_sound hl hg')
      · cases this
    | fuel hb hc hs ht hf =>
      have hmem : inv[s.pc]![i]! ∈ inv[s.pc]! := by
        rw [getElem!_pos inv[s.pc]! i hi]; exact Array.getElem_mem hi
      rcases (checkPc_sound hw hlt (hpcs _ hlt) hmem hg hb hc).1 _ _ hs ht with hge | ⟨a', ha', hg'⟩
      · exact acc_high hge _
      · obtain ⟨j, hj, rfl⟩ := Array.getElem_of_mem ha'
        exact ihk _ rfl ⟨_, _⟩ j hj (by rw [getElem!_pos inv[_]! j hj]; exact hg')

theorem halt_cover {c : Ctx} {p : Program} {inv : Inv} {rk : Array (Array Nat)} (hw : Wf c p)
    (hpcs : ∀ pc, pc < p.code.size → checkPc c p inv pc = true) (hr : checkRank c p inv rk = true) :
    ∀ (k : Nat) (s : State) (i : Nat), i < inv[s.pc]!.size → Gamma c inv[s.pc]![i]! s.st →
      Acc (fun y x => StepF p x y) (s, k) := by
  intro k
  induction k with
  | zero => exact halt_step hw hpcs hr 0 (fun _ h => absurd h (by omega))
  | succ k ih => exact halt_step hw hpcs hr (k + 1) (fun k' h => by cases Nat.succ.inj h; exact ih)

theorem checkHalt_sound {p : Program} {c : Ctx} {inv : Inv} {rk : Array (Array Nat)}
    (h : checkHalt p c inv rk = true) : Halts p := by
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

theorem checkHaltWith_sound (p : Program) (t : Nat × Bool × Bool) :
    checkHaltWith p t = true → Halts p := by
  intro h
  simp only [checkHaltWith] at h
  split at h
  · split at h
    · exact checkHalt_sound h
    · cases h
  · cases h

theorem checkHaltAll_sound (p : Program) : checkHaltAll p = true → Halts p := by
  intro h
  simp only [checkHaltAll, List.any_eq_true] at h
  obtain ⟨t, _, h⟩ := h
  exact checkHaltWith_sound p t h

end Vdbe.Sound

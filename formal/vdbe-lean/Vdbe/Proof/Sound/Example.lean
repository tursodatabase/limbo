import Vdbe.Spec.Model

/-!
# The model is not vacuous

A program that reads an undefined register at a sink is not `Safe`. Each state
has a successor, except for two cases: a `halt` target, and a dynamic target
whose register does not hold an integer `k` with `k + off ≥ 0`. In the second
case Turso stops with an error, so no next instruction runs.
-/

namespace Vdbe.Sound
open Vdbe

/-- A program that reads register 0 before it stores a value. -/
def badProg : Program :=
  { nregs := 1, code := #[#[{ cond := .always, ops := [.sink 0], tgt := .halt }]] }

theorem badProg_not_safe : ¬ Safe badProg := by
  intro h
  refine h .init .init ⟨{ cond := .always, ops := [.sink 0], tgt := .halt }, ?_, rfl, .here rfl⟩
  simp [Program.branches, badProg, State.init]

/-- Each operation has a result in each store. -/
theorem op_total (o : Op) (s : Store) : ∃ t, OpStep o s t := by
  cases o with
  | sink r => exact ⟨_, .sink⟩
  | write r => exact ⟨_, .write .null⟩
  | derive d srcs =>
    by_cases h : ∀ x ∈ srcs, s (.reg x) ≠ none
    · exact ⟨_, .deriveDef .null h⟩
    · simp only [Classical.not_forall, Classical.not_not] at h
      obtain ⟨x, hx, hn⟩ := h
      exact ⟨_, .deriveAny none ⟨x, hx, hn⟩⟩
  | set l v => exact ⟨_, .set⟩
  | copy d x => exact ⟨_, .copy⟩
  | clearOnce lo hi => exact ⟨_, .clearOnce⟩
  | when cs l v =>
    by_cases h : ∀ c ∈ cs, c.holds s = true
    · exact ⟨_, .whenAll h⟩
    · simp only [Classical.not_forall, Bool.not_eq_true] at h
      obtain ⟨x, hx, hn⟩ := h
      exact ⟨_, .whenNot ⟨x, hx, hn⟩⟩
  | dec r d =>
    by_cases h : ∃ k, s (.reg r) = some (.int k)
    · obtain ⟨k, hk⟩ := h; exact ⟨_, .dec hk⟩
    · exact ⟨_, .decAny .null fun k hk => h ⟨k, hk⟩⟩

theorem ops_total : ∀ (os : List Op) (s : Store), ∃ t, OpsStep os s t
  | [], s => ⟨s, .nil⟩
  | o :: os, s => by
    obtain ⟨t, ht⟩ := op_total o s
    obtain ⟨u, hu⟩ := ops_total os t
    exact ⟨u, .cons ht hu⟩

/-- Progress: a branch whose condition holds has a next state, unless its
target is `halt` or a dynamic target that does not resolve. -/
theorem progress (p : Program) (s : State) (b : Branch) (hb : b ∈ p.branches s.pc)
    (hc : b.cond.holds s.st = true)
    (ht : ∀ r off, b.tgt = .dyn r off → ∃ k : Int, s.st (.reg r) = some (.int k) ∧ k + off ≥ 0)
    (hh : b.tgt ≠ .halt) : ∃ s', Step p s s' := by
  obtain ⟨t, hops⟩ := ops_total b.ops s.st
  cases htg : b.tgt with
  | halt => exact absurd htg hh
  | pc n => exact ⟨⟨n, t⟩, .mk hb hc hops (htg ▸ .pc)⟩
  | dyn r off =>
    obtain ⟨k, hk, hge⟩ := ht r off htg
    exact ⟨⟨(k + off).toNat, t⟩, .mk hb hc hops (htg ▸ .dyn hk (by omega))⟩

end Vdbe.Sound

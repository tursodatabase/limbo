import TursoProtocols.System.EndToEnd.CoreS

/-! # Each step of the gated system keeps `G`, and the end-to-end theorem -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem not_writer_of_job {sc z} {s : Sys} {P} {i : Nat} (hG : G sc z s P)
    (hj : ∀ tx sp c b, (s.conn i).job ≠ .core tx sp c b) : s.writer ≠ some i := by
  intro hw
  obtain ⟨-, tx, sp, c, b, h, -⟩ := hG.wtr i hw
  exact hj tx sp c b h

/-- Each step of the gated system keeps `G`. -/
theorem step_keeps {sc : List (List Tx)} {z : List Nat} (hgd : GoodScripts sc) : StepKeepsG sc z := by
  intro s P x hg hG hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with ⟨i, hi, hx⟩ | ⟨j, hj, hx⟩
  swap
  · generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rename_i hres
      rcases List.mem_append.1 hx with hx | hx
      · by_cases he : s.errs > 0
        · simp only [he, ite_true, List.mem_singleton] at hx
          subst hx
          exact ⟨P, G_kfail hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl⟩
        · simp [he] at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp only [hgf, hsf, Bool.not_true, Bool.false_eq_true, ite_false, ite_true, List.mem_singleton] at hx
            subst hx
            exact ⟨P, G_deliver false hG hj hop (by simp)⟩
          · by_cases hep : s.errPending = true
            · simp only [hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              exact ⟨P, G_kcheck_err hG hj hop rfl rfl rfl rfl rfl rfl rfl (by simpa using hsf) rfl rfl rfl⟩
            · simp only [hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              have hnl : ¬ Lost s := fun hl => by
                rcases hg hl with h | h | ⟨op', hop', h⟩
                · exact hsf h
                · exact hep h
                · have := List.all_eq_true.1 hgf op' hop'
                  simp [h] at this
              exact ⟨P, G_kcheck_ok hG hnl (by simpa using hsf) hj hop rfl rfl rfl rfl rfl rfl rfl (by simpa using hsf) rfl rfl rfl⟩
        · simp [hgf] at hx
    · rename_i b hres
      rw [List.mem_singleton] at hx
      subst hx
      exact ⟨P, G_deliver b hG hj hop (fun h => h ▸ hres)⟩
  rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨_ | b | b, ret⟩ <;>
    simp only [hjob] at hx
  · have hw : s.writer ≠ some i := not_writer_of_job hG (by simp [hjob])
    have hown := hG.ops.not_owner (i := i) (by simp [hjob]) (by simp [hjob])
    rcases List.mem_append.1 hx with hx | hx
    · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
      · simp at hx
      · cases hwn : s.writer with
        | some _ => simp [hwn] at hx
        | none =>
          simp only [hwn, Option.isNone_none, ite_true, List.mem_singleton] at hx
          subst hx
          refine ⟨P, ?_⟩
          show G sc z (beginTx s i tx) P
          unfold beginTx
          exact G_begin hG hi hjob hscr hwn rfl rfl rfl
    · by_cases hc : s.ckpts > 0
      · simp only [hc, ite_true, List.mem_singleton] at hx
        subst hx
        exact ⟨P, G_ckptStart (G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl) hi hw hown (.inl rfl)⟩
      · simp [hc] at hx
  · rw [List.mem_singleton] at hx
    subst hx
    by_cases hw : s.writer = some i
    · exact G_wcore hgd hG hw hjob
    · exact G_ncore hG hi hw hjob
  · simp at hx
  · simp at hx
  · rw [List.mem_singleton] at hx
    subst hx
    exact ⟨P, G_ckCopy hG hi (not_writer_of_job hG (by simp [hjob])) hjob⟩
  · have hb := G_ckDb hG hi (not_writer_of_job hG (by simp [hjob])) hjob
    rcases List.mem_append.1 hx with hx | hx
    · rw [List.mem_singleton] at hx
      subst hx
      exact ⟨P, hb.1⟩
    · by_cases he : s.errs > 0
      · simp only [he, ite_true, List.mem_singleton] at hx
        subst hx
        exact ⟨P, hb.2⟩
      · simp [he] at hx

/-- With the WAL fsync gate, after a crash at any reachable state, recovery gives the
database after a prefix of the written transactions, and that prefix holds every
acknowledged transaction. -/
theorem durable_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {s : Sys}
    (hgd : GoodScripts scripts)
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts) s) :
    ∃ S : List Tx, recover s = applyTxs (List.replicate pages 0) S ∧ ids S <+: s.written ∧
      (∀ t ∈ S, InS scripts t) ∧ ∀ a ∈ s.acked, a ∈ ids S :=
  durable_reach_of_step hgd (step_keeps hgd) h

end TursoProtocols.System.EndToEnd

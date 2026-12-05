import TursoProtocols.System.EndToEnd.CoreCk

/-! # Each step of the gated system keeps `G`, and the end-to-end theorem -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem not_writer_of_job {sc z} {s : Sys} {B g P} {i : Nat} (hG : G sc z s B g P)
    (hj : ∀ tx sp c b, (s.conn i).job ≠ .core tx sp c b) : s.writer ≠ some i := by
  intro hw
  obtain ⟨-, tx, sp, c, b, h, -⟩ := hG.wtr i hw
  exact hj tx sp c b h

/-- Each step of the gated system keeps `G`. -/
theorem step_keeps {sc : List (List Tx)} {z : List Nat} (hgd : GoodScripts sc) : StepKeepsG sc z := by
  intro s B g P x hg hG hx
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
          exact ⟨B, g, P, G_kfail hG⟩
        · simp [he] at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp only [hgf, hsf, Bool.not_true, Bool.false_eq_true, ite_false, ite_true, List.mem_singleton] at hx
            subst hx
            exact ⟨B, g, P, G_deliver false hG hj hop (by simp)⟩
          · by_cases hep : s.errPending = true
            · simp only [hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              have hsf' : s.syncFailed = false := by simpa using hsf
              have h := G_kcheck_err hG hj hop
              simp only [hsf'] at h
              exact ⟨B, g, P, h⟩
            · simp only [hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              have hnl : ¬ Lost s := fun hl => by
                rcases hg hl with h | h | ⟨op', hop', h⟩
                · exact hsf h
                · exact hep h
                · have := List.all_eq_true.1 hgf op' hop'
                  simp [h] at this
              have hsf' : s.syncFailed = false := by simpa using hsf
              have hep' : s.errPending = false := by simpa using hep
              have h := G_kcheck_ok hgd hG hnl hsf' hj hop
              simp only [hsf', hep'] at h
              exact ⟨B, g, P, h⟩
        · simp [hgf] at hx
    · rename_i b hres
      rw [List.mem_singleton] at hx
      subst hx
      exact ⟨B, g, P, G_deliver b hG hj hop (fun h => h ▸ hres)⟩
  rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨c, _ | _, ret⟩ | ⟨c, ret⟩ <;>
    simp only [hjob] at hx
  · have hw : s.writer ≠ some i := not_writer_of_job hG (by simp [hjob])
    have hown := hG.ops.not_owner (i := i) (by simp [hjob]) (by simp [hjob])
    rcases List.mem_append.1 hx with hx | hx
    · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
      · simp at hx
      · cases hwn : s.writer <;> cases hck : s.ckW <;> simp [hwn, hck] at hx
        subst hx
        refine ⟨B, g, P, ?_⟩
        show G sc z (beginTx s i tx) B g P
        unfold beginTx
        exact G_begin hG hi hjob hscr hwn hck rfl rfl rfl
    · by_cases hc : s.ckpts > 0
      · simp only [hc, ite_true] at hx
        obtain ⟨m, hm, rfl⟩ := List.mem_map.1 hx
        have hjob' : (Sys.conn { s with ckpts := s.ckpts - 1 } i).job = .idle := hjob
        exact ⟨B, g, P, G_ckptStart (G_frame hG rfl) hi hw hown hm (.inl rfl)
          (by rw [hjob']; rfl) (by rw [hjob']; rfl)⟩
      · simp [hc] at hx
  · rw [List.mem_singleton] at hx
    subst hx
    by_cases hw : s.writer = some i
    · obtain ⟨P', h⟩ := G_wcore hgd hG hw hjob
      exact ⟨B, g, P', h⟩
    · exact ⟨B, g, P, G_ncore hG hi hw hjob⟩
  · simp at hx
  · rw [List.mem_singleton] at hx
    subst hx
    exact G_wckStep hG hi (not_writer_of_job hG (by simp [hjob])) hjob
  · simp at hx
  · exact G_pckStep hG hi (not_writer_of_job hG (by simp [hjob])) hjob x hx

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

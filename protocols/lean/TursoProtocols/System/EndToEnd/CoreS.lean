import TursoProtocols.System.EndToEnd.CoreW

/-! # Each stage of a commit core keeps `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem lmx_setJ (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (b : Bool)
    (hi : i < s.conns.length) : lmx (setJ s i tx sp c b) i = lmx s i :=
  lmx_upd s i _ hi fun _ => rfl

theorem conn_setJ (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (b : Bool)
    (hi : i < s.conns.length) : (setJ s i tx sp c b).conn i = { s.conn i with job := .core tx sp c b } :=
  conn_upd_self s i _ hi

/-- `G` after a step that changes only the stage of the writer. -/
theorem G_stage {sc z} {s : Sys} {P} {i tx sp c sp' c' b'} (hG : G sc z s P) (hw : s.writer = some i)
    (hj : (s.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hW : WSt (setJ { s with cur := i } i tx sp' c' b') P i tx sp' c' b') :
    G sc z (setJ { s with cur := i } i tx sp' c' b') P :=
  G_set (u := { s with cur := i }) (G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl) hw hj hin hW

/-- `G` after the writer publishes its commit: `tx` joins the published transactions. -/
theorem G_publish {sc z} {s : Sys} {P} {i tx r} (hG : G sc z s P) (hw : s.writer = some i)
    (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx)
    (h1 : lmx s i = mf s + tx.spill.length + tx.pages.length) (h2 : Norm s P (segs tx) [tx.id])
    (h3 : allDur s) :
    G sc z (setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false
      ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false) (P ++ [tx]) := by
  have hi := (hG.wtr i hw).1
  have hi' : i < ({ s with cur := i, maxFrame := (s.conn i).localMax } : Sys).conns.length := hi
  have hsg : (segs tx).length = tx.spill.length + tx.pages.length := by
    simp only [segs, segS, segC, List.length_append, seg_length]
  have hlen : s.wal.length = lmx s i := by
    have := congrArg List.length h2.1
    simp only [List.length_map, List.length_append, hsg, hG.lenP] at this
    omega
  have hN : Norm (setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false
      ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false) (P ++ [tx]) [] [] :=
    ⟨by rw [flat_snoc, List.append_nil]; exact h2.1, h2.2.1,
      by show s.written = _; rw [h2.2.2]; simp [ids]⟩
  refine G_wgen hG hw hown (length_upd _ _ _) (fun j hj => conn_upd_ne _ _ _ _ hj)
    ((congrArg Conn.script (conn_setJ _ i tx false _ false hi')).trans rfl) hw rfl (fun t ht => List.mem_append_left _ ht)
    ?_ (by show mf s ≤ lmx s i; omega) ?_ (by show lmx s i ≤ s.wal.length; omega) ?_ ?_ ?_ ?_ ?_
    hG.vlen ?_ ?_ (by show s.nbackfill ≤ lmx s i; have := hG.nb; omega)
    (TI_full (by show lmx s i ≤ s.wal.length; omega) ⟨[], hN.1, hN.2.1, .inl (by simp)⟩)
    ⟨tx, false, _, false, (congrArg Conn.job (conn_setJ _ i tx false _ false hi')).trans rfl, hin,
      .c14 r (List.mem_append_right _ (List.mem_singleton_self _)) hN⟩
  · intro t ht
    rcases List.mem_append.1 ht with h | h
    · exact hG.pin t h
    · rw [List.mem_singleton.1 h]; exact hin
  · show (flat (P ++ [tx])).length = lmx s i
    rw [flat_snoc, List.length_append, hG.lenP, hsg]; omega
  · show (s.wal.take (lmx s i)).map cnt = _
    rw [← hlen, List.take_length, flat_snoc]; exact h2.1
  · show linked 0 (s.wal.take (lmx s i))
    rw [← hlen, List.take_length]; exact h2.2.1
  · show ∀ f ∈ s.wal.take (lmx s i), _
    rw [← hlen, List.take_length]; exact h3
  · show ids (P ++ [tx]) <+: s.written
    rw [h2.2.2, show ids (P ++ [tx]) = ids P ++ [tx.id] by simp [ids]]
  · show applyC (flat (P ++ [tx])) s.dbDur = _
    rw [flat_snoc, applyC_append, applyC_append, hG.db]
  · show applyC (flat (P ++ [tx])) (merge s.dbDur s.dbVol) = _
    rw [flat_snoc, applyC_append, applyC_append, hG.vol]
  · intro a ha
    simp only [ids, List.map_append, List.mem_append]
    exact .inl (hG.ack a ha)

/-- One step of the core of the writer keeps `G`. -/
theorem G_wcore {sc z} {s : Sys} {P} {i tx sp c} (hgd : GoodScripts sc) (hG : G sc z s P)
    (hw : s.writer = some i) (hj : (s.conn i).job = .core tx sp c false) :
    ∃ P', G sc z (coreStep gateOpts s i tx sp c).2 P' := by
  obtain ⟨hi, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr i hw
  rw [hj] at hj'
  injection hj' with e1 e2 e3 e4
  subst e1 e2 e3 e4
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hb := gs_of hgd hin
  have hG1 : G sc z { s with cur := i } P := G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  have hl : ∀ {sp' c' b'}, lmx (setJ { s with cur := i } i tx sp' c' b') i = lmx s i :=
    fun {_ _ _} => lmx_setJ _ i tx _ _ _ hi
  have hl2 : ∀ {g : Conn → Conn} {sp' c' b'}, (∀ k, (g k).localMax = k.localMax) →
      lmx (setJ ({ s with cur := i }.updConn i g) i tx sp' c' b') i = lmx s i := fun hg =>
    Eq.trans (lmx_setJ _ i tx _ _ _ (by rw [length_upd]; exact hi)) (lmx_upd _ i _ hi hg)
  have hl3 : ∀ {v : U64} {sp' c' b'},
      lmx (setJ ({ s with cur := i }.updConn i fun k => { k with localMax := v }) i tx sp' c' b') i = v.val :=
    Eq.trans (lmx_setJ _ i tx _ _ _ (by rw [length_upd]; exact hi)) (lmx_set _ i _ hi)
  cases hst with
  | s1 h1 h2 h3 => exact ⟨P, by rw [e_s1]; exact G_stage hG hw hj hin (.s2 h1 (hl.trans h2) h3)⟩
  | s2 h1 h2 h3 =>
    refine ⟨P, ?_⟩
    rw [e_s2 _ _ _ (u32_ne0 (fun e => h1 (List.length_eq_zero_iff.1 e)) hb.2.1)]
    exact G_stage hG hw hj hin (.s3 h1 (hl.trans h2) h3)
  | s3 h1 h2 h3 => exact ⟨P, by rw [e_s3]; exact G_stage hG hw hj hin (.s4 h1 (hl.trans h2) h3)⟩
  | s4 h1 h2 h3 => exact G_s4 hgd hG hw hown hin h1 h2 h3
  | s5 r h1 h2 h3 h4 h5 =>
    exact ⟨P, by rw [e_s5]; exact G_stage hG hw hj hin (.s6 r h1 (hl.trans h2) h3 h4 h5)⟩
  | s6 r h1 h2 h3 h4 h5 =>
    exact ⟨P, by rw [e_s6]; exact G_setg hG1 hw hj hin (fun _ => rfl) (.s7 r h1 (hl3.trans h3) h4 h5)⟩
  | s7 r h1 h2 h3 h4 =>
    exact ⟨P, by rw [e_s7]; exact G_stage hG hw hj hin (.s8 r h1 (hl.trans h2) h3 h4)⟩
  | s8 r h1 h2 h3 h4 =>
    exact ⟨P, by rw [e_s8]; exact G_stage hG hw hj hin (.c1 (hl.trans h2) h3 h4)⟩
  | c1 h1 h2 h3 => exact ⟨P, by rw [e_c1]; exact G_stage hG hw hj hin (.c2 (hl.trans h1) h2 h3)⟩
  | c2 h1 h2 h3 => exact ⟨P, by rw [e_c2]; exact G_stage hG hw hj hin (.c3 (hl.trans h1) h2 h3)⟩
  | c3 h1 h2 h3 => exact ⟨P, by rw [e_c3]; exact G_stage hG hw hj hin (.c4 (hl.trans h1) h2 h3)⟩
  | c4 h1 h2 h3 =>
    refine ⟨P, ?_⟩
    rw [e_c4 _ _ _ (u32_ne0 (fun e => hb.1 (List.length_eq_zero_iff.1 e)) hb.2.2)]
    exact G_stage hG hw hj hin (.c5 (hl.trans h1) h2 h3)
  | c5 h1 h2 h3 => exact G_c5 hgd hG hw hown hin h1 h2 h3
  | c6 r h1 h2 h3 h4 =>
    exact ⟨P, by rw [e_c6]; exact G_stage hG hw hj hin (.c7 r (hl.trans h1) h2 h3 h4)⟩
  | c7 r h1 h2 h3 h4 =>
    refine ⟨P, ?_⟩
    cases hsf : s.syncFailed
    · rw [e_c7 _ _ _ _ hsf]
      have hA := G_stage hG hw hj hin (.c8 r (hl.trans h1) h2 (h4 hsf))
      refine G_ops hA rfl rfl rfl rfl rfl rfl (fun h => h) rfl rfl rfl ?_
      exact hA.ops.push hown rfl rfl (by rw [length_upd]; exact hi) rfl (fun _ _ => rfl) rfl
        (.inl ⟨hw, tx, _, (congrArg Conn.job (conn_setJ _ i tx false _ true hi)).trans rfl⟩)
    · rw [e_c7f _ _ _ _ hsf]
      exact G_stage hG hw hj hin (.c13 r _ hsf)
  | c9 r h1 h2 h3 h4 =>
    refine ⟨P, ?_⟩
    rw [e_c9]
    exact G_setg hG1 hw hj hin (fun _ => rfl) (.c11 r ((hl2 (g := fun k => { k with dirty := false }) fun _ => rfl).trans h1) h2 h3 h4)
  | c10 r e h1 =>
    refine ⟨P, ?_⟩
    rw [e_c10]
    exact G_set (u := { s with cur := i, syncFailed := true })
      (G_frame hG rfl rfl rfl rfl rfl rfl rfl h1.symm rfl rfl rfl) hw hj hin (.c13 r _ rfl)
  | c11 r h1 h2 h3 h4 =>
    exact ⟨P, by rw [e_c11]; exact G_setg hG1 hw hj hin (fun _ => rfl) (.c12 r (hl3.trans h2) h3 h4)⟩
  | c12 r h1 h2 h3 => exact ⟨_, by rw [e_c12]; exact G_publish hG hw hown hin h1 h2 h3⟩
  | c13 r e h1 =>
    refine ⟨P, ?_⟩
    rw [e_c13]
    exact G_release (s := { s with cur := i }) hG1 hi hw hown
      (fun h => absurd (h1.symm.trans h) (by decide)) (fun _ h => List.mem_of_mem_drop h) trivial
  | c14 r h1 h2 =>
    refine ⟨P, ?_⟩
    rw [e_c14]
    exact G_release (s := { s with cur := i }) hG1 hi hw hown (fun _ => h2) (fun _ h => h)
      ⟨h1, rfl, rfl, .d1 _ _⟩

/-- `G` after an acknowledgement of a published transaction. -/
theorem G_ack {sc z} {s : Sys} {P} {i a} (hG : G sc z s P) (ha : a ∈ ids P) :
    G sc z { s with cur := i, acked := s.acked ++ [a] } P :=
  { hG with
    ack := fun b hb => by
      rcases List.mem_append.1 hb with h | h
      · exact hG.ack b h
      · rw [List.mem_singleton.1 h]; exact ha
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl rfl id id rfl id⟩ }

/-- One step of a commit core that does not hold the write lock keeps `G`. -/
theorem G_ncore {sc z} {s : Sys} {P} {i tx sp c} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .core tx sp c false) :
    ∃ P', G sc z (coreStep gateOpts s i tx sp c).2 P' := by
  have hN : NJ s P (s.conn i).job := hG.oth i hi hw
  rw [hj] at hN
  obtain ⟨htx, rfl, -, hpost⟩ := hN
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hG1 : G sc z { s with cur := i } P := G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  refine ⟨P, ?_⟩
  cases hpost with
  | d1 rg pg =>
    rcases e_d1 s i tx rg pg with e | e <;> rw [e]
    · exact G_ckptStart hG1 hi hw hown (.inr ⟨tx, rg, pg, htx, rfl⟩)
    · exact G_upd hG1 hi hw hown (fun _ h => h) ⟨htx, rfl, rfl, .d3 _ _ _ _⟩
  | d2 rg pg r =>
    rcases e_d2 s i tx rg pg r with e | ⟨o, e⟩ <;> rw [e]
    · exact hG
    · exact G_upd hG1 hi hw hown (fun _ h => h) ⟨htx, rfl, rfl, .d3 _ _ _ _⟩
  | d3 o rg pg r =>
    rw [e_d3]
    have ha : tx.id ∈ ids P := by simp only [ids]; exact List.mem_map_of_mem htx
    exact G_upd (s := { s with cur := i, acked := s.acked ++ [tx.id] }) (G_ack hG ha) hi hw hown
      (fun _ h => List.mem_of_mem_drop h) trivial

end TursoProtocols.System.EndToEnd

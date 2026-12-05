import TursoProtocols.System.EndToEnd.CoreG

/-! # One step of the core of the writer keeps `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem gs_of {sc} (hgd : GoodScripts sc) {t : Tx} (h : InS sc t) :
    t.pages ≠ [] ∧ t.spill.length < 2 ^ 32 ∧ t.pages.length < 2 ^ 32 :=
  let ⟨l, hl, ht⟩ := h; hgd l hl t ht

theorem lmx_upd (u : Sys) (i : Nat) (f : Conn → Conn) (hi : i < u.conns.length)
    (h : ∀ k, (f k).localMax = k.localMax) : lmx (u.updConn i f) i = lmx u i := by
  simp only [lmx, conn_upd_self u i f hi, h]

theorem lmx_set (u : Sys) (i : Nat) (v : U64) (hi : i < u.conns.length) :
    lmx (u.updConn i fun k => { k with localMax := v }) i = v.val := by
  simp only [lmx, conn_upd_self _ i _ hi]

theorem G_set {sc z} {u : Sys} {P} {i tx sp c sp' c' b'} (hG : G sc z u P) (hw : u.writer = some i)
    (hj : (u.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hW : WSt (setJ u i tx sp' c' b') P i tx sp' c' b') : G sc z (setJ u i tx sp' c' b') P :=
  G_wjob hG (hG.wtr i hw).1 hw (hG.ops.not_owner (by simp [hj]) (by simp [hj])) (fun _ ht => ht)
    ⟨tx, sp', c', b', rfl, hin, hW⟩

theorem G_setg {sc z} {u : Sys} {P} {i tx sp c sp' c' b'} {g : Conn → Conn} (hG : G sc z u P)
    (hw : u.writer = some i) (hj : (u.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hgs : ∀ k, (g k).script = k.script)
    (hW : WSt (setJ (u.updConn i g) i tx sp' c' b') P i tx sp' c' b') :
    G sc z (setJ (u.updConn i g) i tx sp' c' b') P := by
  have e := upd_upd u i g (fun k => { k with job := .core tx sp' c' b' })
  rw [show setJ (u.updConn i g) i tx sp' c' b' = _ from e] at hW ⊢
  exact G_wjob hG (hG.wtr i hw).1 hw (hG.ops.not_owner (by simp [hj]) (by simp [hj]))
    (fun t ht => by rw [← hgs (u.conn i)]; exact ht) ⟨tx, sp', c', b', rfl, hin, hW⟩

/-! ## The write of frames -/

theorem e_ws (s : Sys) (i : Nat) (tx : Tx) (c : CommitCore) (r : FrameRange) d (hc : c.result = none) :
    effect gateOpts s i tx true c (.WriteFrames r d) =
      setJ ((writeFrames s r.first.bv.toNat tx.spill tx.id false).updConn i fun k => { k with dirty := true })
        i tx true { c with result := some .Ok } false := by
  simp only [effect, complete_none _ hc]; rfl

theorem e_wc (s : Sys) (i : Nat) (tx : Tx) (c : CommitCore) (r : FrameRange) d (hc : c.result = none) :
    effect gateOpts s i tx false c (.WriteFrames r d) =
      setJ ({ writeFrames s r.first.bv.toNat tx.pages tx.id true with
          written := (writeFrames s r.first.bv.toNat tx.pages tx.id true).written ++ [tx.id] }.updConn i
          fun k => { k with dirty := true }) i tx false { c with result := some .Ok } false := by
  simp only [effect, complete_none _ hc]; rfl

theorem norm_write {s U : Sys} {P X W W'} {nf : List Frame} {a : Nat} {sg : List Cnt}
    (hN : Norm s P X W) (hlw : s.wal.length = a)
    (hU : U.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length)) (hnc : nf.map cnt = sg)
    (hnk : linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) (hwt : U.written = s.written ++ W') :
    Norm U P (X ++ sg) (W ++ W') := by
  obtain ⟨hc, hk, hw⟩ := hN
  rw [wal_write hlw] at hU
  have hk' := hnk (by rw [← hlw, List.take_length]; exact hk)
  rw [← hlw, List.take_length] at hk'
  exact ⟨by rw [hU, List.map_append, hc, hnc, List.append_assoc], by rw [hU]; exact hk',
    by rw [hwt, hw, List.append_assoc]⟩

/-- `G` after the writer wrote new frames from position `a`. -/
theorem G_wf {sc z} {s V : Sys} {P : List Tx} {i : Nat} {g : Conn → Conn} {tx sp c b}
    (hG : G sc z s P) (hpg : ∀ t, InS sc t → t.pages ≠ [])
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    {a : Nat} (ha1 : mf s ≤ a) (ha2 : a ≤ s.wal.length) {nf : List Frame} (hn : nf ≠ [])
    (hv : ∀ f ∈ nf, f.st = .volatile)
    (hc : V.conns = s.conns) (hwal : V.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length))
    (ho : V.ops = s.ops) (hdd : V.dbDur = s.dbDur) (hdv : V.dbVol = s.dbVol)
    (hm : V.maxFrame = s.maxFrame) (hnb : V.nbackfill = s.nbackfill) (hwr : V.writer = s.writer)
    (hak : V.acked = s.acked) (hwt : s.written <+: V.written)
    (hgs : ∀ k, (g k).script = k.script) (hin : InS sc tx)
    (hW : WSt (setJ (V.updConn i g) i tx sp c b) P i tx sp c b) :
    G sc z (setJ (V.updConn i g) i tx sp c b) P := by
  have e := upd_upd V i g (fun k => { k with job := .core tx sp c b })
  rw [show setJ (V.updConn i g) i tx sp c b = _ from e] at hW ⊢
  set u := V.updConn i ((fun k => { k with job := .core tx sp c b }) ∘ g) with hu
  have hiV : i < V.conns.length := hc ▸ hi
  have hcl : u.conns.length = s.conns.length := by rw [hu, length_upd, hc]
  have hcV : ∀ j, V.conn j = s.conn j := fun j => by simp only [Sys.conn, hc]
  have hmV : mf u = mf s := by show V.maxFrame.val = s.maxFrame.val; rw [hm]
  have hwV : u.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length) := hwal
  have htk : ∀ k ≤ a, u.wal.take k = s.wal.take k := fun k hk => by rw [hwV]; exact take_write ha2 hk
  refine G_wgen hG hw hown hcl (fun j hj => by rw [hu, conn_upd_ne _ _ _ _ hj]; exact hcV j)
    (by rw [hu, conn_upd_self _ _ _ hiV]; show (g _).script = _; rw [hgs, hcV])
    (by show V.writer = _; rw [hwr, hw]) ho (fun _ h => h) hG.pin (le_of_eq hmV.symm)
    (by rw [hmV]; exact hG.lenP) ?_ (by rw [hmV, htk _ ha1]; exact hG.shape)
    (by rw [hmV, htk _ ha1]; exact hG.link) (by rw [hmV, htk _ ha1]; exact hG.dur) (hG.wr.trans hwt)
    (by show applyC _ V.dbDur = _; rw [hdd]; exact hG.db)
    (by show V.dbVol.length = V.dbDur.length; rw [hdd, hdv]; exact hG.vlen)
    (by show applyC _ (merge V.dbDur V.dbVol) = _; rw [hdd, hdv]; exact hG.vol)
    (by show ∀ x ∈ V.acked, _; rw [hak]; exact hG.ack)
    (by show V.nbackfill ≤ V.maxFrame.val; rw [hnb, hm]; exact hG.nb)
    (TI_write hG.tail hpg hG.lenP ha1 ha2 hn hv hwV hmV hwt)
    ⟨tx, sp, c, b, by rw [hu, conn_upd_self _ _ _ hiV]; rfl, hin, hW⟩
  rw [hmV, hwV]; have := len_write (nf := nf) ha2; omega

theorem G_s4 {sc z} {s : Sys} {P} {i tx} (hgd : GoodScripts sc) (hG : G sc z s P) (hw : s.writer = some i)
    (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx)
    (h1 : tx.spill ≠ []) (h2 : lmx s i = mf s) (h3 : NormIf s P [] []) :
    ∃ P', G sc z (coreStep gateOpts s i tx true
      ⟨.ReserveRange 0#u32 (u32 tx.spill.length), appendCfg, none, u32 tx.spill.length, none⟩).2 P' := by
  have hi := (hG.wtr i hw).1
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t h => (gs_of hgd h).1
  have hb := (gs_of hgd hin).2.1
  rcases so_rr appendCfg 0#u32 (u32 tx.spill.length) (u32 tx.spill.length) { s with cur := i } with
    ⟨r, hr1, hr2, hso⟩ | hf
  · refine ⟨P, ?_⟩
    rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_ws _ _ _ _ _ _ rfl]
    have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
    have hr2' : r.last.val = mf s + tx.spill.length := by
      rw [hr2]; show lmx s i + (u32 tx.spill.length).val = _; rw [u32_val hb, h2]
    have hle : lmx s i ≤ s.wal.length := by rw [h2]; exact hG.leM
    obtain ⟨nf, hwf, hnl, hnc, hnk, hnv⟩ := writeFrames_eq { s with cur := i } (lmx s i) tx.spill tx.id false hle
    rw [hf1, hwf]
    have hn : nf ≠ [] := by
      intro e; rw [e] at hnl; exact h1 (List.length_eq_zero_iff.1 hnl.symm)
    have hlen := len_write (nf := nf) hle
    refine G_wf hG hpg hi hw hown (a := lmx s i) (by rw [h2]) hle hn hnv rfl (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]) rfl rfl rfl rfl rfl rfl rfl
      (List.prefix_refl _) (fun _ => rfl) hin (.s5 r h1 ?_ hr2' ?_ ?_)
    · refine Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) (Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) h2)
      · rw [length_upd]; exact hi
      · exact hi
    · show mf s + tx.spill.length ≤ (s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + tx.spill.length)).length
      rw [← hnl]; omega
    · intro hsf
      have hN := h3 hsf
      have hlw : s.wal.length = lmx s i := by
        have := congrArg List.length hN.1; simp at this; rw [h2, ← hG.lenP]; exact this
      exact norm_write (W' := []) hN hlw (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]; rfl) hnc hnk (List.append_nil _).symm
  · rw [coreStep_fail _ _ _ _ _ _ hf]; exact ⟨P, hG⟩

theorem G_c5 {sc z} {s : Sys} {P} {i tx} (hgd : GoodScripts sc) (hG : G sc z s P) (hw : s.writer = some i)
    (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx)
    (h1 : lmx s i = mf s + tx.spill.length) (h2 : mf s + tx.spill.length ≤ s.wal.length)
    (h3 : NormIf s P (segS tx) []) :
    ∃ P', G sc z (coreStep gateOpts s i tx false
      ⟨.ReserveRange (u32 1) (u32 tx.pages.length), commitCfg, none, 0#u32, none⟩).2 P' := by
  have hi := (hG.wtr i hw).1
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t h => (gs_of hgd h).1
  have hb := (gs_of hgd hin).2.2
  rcases so_rr commitCfg (u32 1) (u32 tx.pages.length) 0#u32 { s with cur := i } with
    ⟨r, hr1, hr2, hso⟩ | hf
  · refine ⟨P, ?_⟩
    rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_wc _ _ _ _ _ _ rfl]
    have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
    have hr2' : r.last.val = mf s + tx.spill.length + tx.pages.length := by
      rw [hr2]; show lmx s i + (u32 tx.pages.length).val = _; rw [u32_val hb, h1]
    have hle : lmx s i ≤ s.wal.length := by rw [h1]; exact h2
    obtain ⟨nf, hwf, hnl, hnc, hnk, hnv⟩ := writeFrames_eq { s with cur := i } (lmx s i) tx.pages tx.id true hle
    rw [hf1, hwf]
    have hn : nf ≠ [] := by
      intro e; rw [e] at hnl; exact hpg tx hin (List.length_eq_zero_iff.1 hnl.symm)
    have hlen := len_write (nf := nf) hle
    refine G_wf hG hpg hi hw hown (a := lmx s i) (by rw [h1]; omega) hle hn hnv rfl (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]) rfl rfl rfl rfl rfl
      rfl rfl (List.prefix_append _ _) (fun _ => rfl) hin (.c6 r ?_ hr2' ?_ ?_)
    · refine Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) (Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) h1)
      · rw [length_upd]; exact hi
      · exact hi
    · show mf s + tx.spill.length + tx.pages.length ≤
        (s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + tx.pages.length)).length
      rw [← hnl]; omega
    · intro hsf
      have hN := h3 hsf
      have hlw : s.wal.length = lmx s i := by
        have := congrArg List.length hN.1
        simp [segS, seg_length] at this; rw [h1, ← hG.lenP]; omega
      exact norm_write (W' := [tx.id]) hN hlw (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]; rfl) hnc hnk rfl
  · rw [coreStep_fail _ _ _ _ _ _ hf]; exact ⟨P, hG⟩

end TursoProtocols.System.EndToEnd

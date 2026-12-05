import TursoProtocols.System.EndToEnd.CoreS

/-! # The steps of the checkpoint cores keep `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

theorem setCk_ck (s : Sys) : s.setCk s.ck = s := by cases s; rfl

/-- The checkpoint facts of a job without the guard do not read the state. -/
theorem CkJ.of_noguard {s s' : Sys} {k j k' j' : Nat} {J : Job} (h : CkJ s k j J)
    (hg : guardOf J = false) : CkJ s' k' j' J := by
  cases J with
  | wck c w r =>
    simp only [guardOf] at hg
    obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := h
    exact ⟨a1, a2, a3, a4, a5, a6, a7, fun hp => absurd (a8 hp).1 (by simp [hg])⟩
  | pck c r =>
    simp only [guardOf] at hg
    obtain ⟨a1, a2, a3, a4, a5, a6⟩ := h
    exact ⟨a1, a2, a3, a4, a5, fun h => absurd h (by simp [hg])⟩
  | idle => trivial
  | core => trivial

/-- `G` holds after a change of the job of a connection that does not hold the
write lock and owns no in-flight fsync, and of the guard part of the
checkpoint state, when no other connection holds the guard. -/
theorem G_ckDb {sc z} {s : Sys} {B g P} {i : Nat} {k : CkSh} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ B P (f (s.conn i)).job)
    (hmf : k.maxFrame = s.maxFrame) (hnb : k.nbackfill = s.nbackfill)
    (hoth : ∀ n < s.conns.length, n ≠ i → guardOf (s.conn n).job = false)
    (hdb : ∃ k' j, s.nbackfill ≤ k' ∧ k' ≤ j ∧ j ≤ mf s ∧
      s.dbDur = applyC ((flat P).take k') (applyTxs z B) ∧
      merge s.dbDur s.dbVol = applyC ((flat P).take j) (applyTxs z B) ∧
      (∀ n < s.conns.length, n ≠ i → CkJ s k' j (s.conn n).job) ∧
      CkJ (s.setCk k) k' j (f (s.conn i)).job)
    (hguard : Guard ((s.setCk k).updConn i f)) : G sc z ((s.setCk k).updConn i f) B g P := by
  obtain ⟨m, nb, wr, cl, cw, mk, sl⟩ := k
  simp only at hmf hnb
  subst hmf hnb
  have hc : ∀ j, j ≠ i → ((s.setCk ⟨s.maxFrame, s.nbackfill, wr, cl, cw, mk, sl⟩).updConn i f).conn j = s.conn j :=
    fun j h => conn_upd_ne _ i j f h
  have hci : ((s.setCk ⟨s.maxFrame, s.nbackfill, wr, cl, cw, mk, sl⟩).updConn i f).conn i = f (s.conn i) :=
    conn_upd_self _ i f hi
  have hl := length_upd (s.setCk ⟨s.maxFrame, s.nbackfill, wr, cl, cw, mk, sl⟩) i f
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6, d7⟩ := hdb
  refine { hG with
    db := ⟨k, j, d1, d2, d3, d4, d5, fun n hn => ?_⟩
    wnew := fun w hw' => by
      have hwi : w ≠ i := by rintro rfl; exact hw hw'
      show ∀ x ∈ List.take (wtop (Sys.conn _ w)) s.wal, g < x.seq
      rw [hc w hwi]; exact hG.wnew w hw'
    scr := ?_
    wtr := ?_
    oth := ?_
    ops := ?_
    guard := hguard }
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni; rw [hci]; exact d7
    · rw [hc n hni]; exact (d6 n hn hni).of_noguard (hoth n hn hni)
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro w hw'
    have hwi : w ≠ i := by rintro rfl; exact hw hw'
    obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
    refine ⟨hl ▸ a, tx, sp, c, b, by rw [hc w hwi]; exact h1, h2, h3.congr ?_ rfl (sameF_refl _) id rfl id⟩
    show (Sys.conn _ w).localMax.val = _
    rw [hc w hwi]
  · intro j hj hwj
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; show NJ B P _; rw [hci]; exact hJ
    · show NJ B P _; rw [hc j hji]; exact hG.oth j hj hwj
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

theorem G_ck {sc z} {s : Sys} {B g P} {i : Nat} {k : CkSh} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ B P (f (s.conn i)).job)
    (hmf : k.maxFrame = s.maxFrame) (hnb : k.nbackfill = s.nbackfill)
    (hoth : ∀ n < s.conns.length, n ≠ i → guardOf (s.conn n).job = false)
    (hck : ∀ k' j, CkJ s k' j (s.conn i).job → CkJ (s.setCk k) k' j (f (s.conn i)).job)
    (hguard : Guard ((s.setCk k).updConn i f)) : G sc z ((s.setCk k).updConn i f) B g P := by
  obtain ⟨k', j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  exact G_ckDb hG hi hw hown hs hJ hmf hnb hoth
    ⟨k', j, d1, d2, d3, d4, d5, fun n hn _ => d6 n hn, hck k' j (d6 i hi)⟩ hguard

theorem guard_others {s : Sys} {i : Nat} (h : Guard s) (hi : i < s.conns.length)
    (hg : guardOf (s.conn i).job = true) : ∀ n < s.conns.length, n ≠ i → guardOf (s.conn n).job = false :=
  fun n hn hni => by
    cases e : guardOf (s.conn n).job
    · rfl
    · exact absurd (h.one n hn i hi e hg) hni

/-- The guard after the end of the checkpoint of `i`, which held the guard and
no read slots. -/
theorem guard_end {s : Sys} {i : Nat} {f : Conn → Conn} (h : Guard s) (hi : i < s.conns.length)
    (hg : guardOf (s.conn i).job = true) (hr : restartOf (s.conn i).job = false)
    (hfg : guardOf (f (s.conn i)).job = false) (hfr : restartOf (f (s.conn i)).job = false) :
    Guard ((s.setCk (releaseGuard s.ck)).updConn i f) := by
  have hoth := guard_others h hi hg
  have hrall : ∀ n < s.conns.length, restartOf (s.conn n).job = false := fun n hn => by
    by_cases hni : n = i
    · subst hni; exact hr
    · cases e : restartOf (s.conn n).job
      · rfl
      · have := h.rst n hn e; rw [hoth n hn hni] at this; exact absurd this (by simp)
  have hn : ∀ n < s.conns.length,
      guardOf (((s.setCk (releaseGuard s.ck)).updConn i f).conn n).job = false ∧
      restartOf (((s.setCk (releaseGuard s.ck)).updConn i f).conn n).job = false := fun n hn => by
    by_cases hni : n = i
    · subst hni; rw [conn_upd_self (s.setCk (releaseGuard s.ck)) n f hi]; exact ⟨hfg, hfr⟩
    · rw [conn_upd_ne (s.setCk (releaseGuard s.ck)) i n f hni]; exact ⟨hoth n hn hni, hrall n hn⟩
  have hl := length_upd (s.setCk (releaseGuard s.ck)) i f
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · show false = true ↔ _
    refine ⟨fun h => (nomatch h), fun ⟨n, hn', h⟩ => ?_⟩
    rw [hl] at hn'; rw [(hn n hn').1] at h; exact h
  · intro n hn' _ _ h _
    rw [hl] at hn'; rw [(hn n hn').1] at h; exact absurd h (by simp)
  · intro n hn' h
    rw [hl] at hn'; rw [(hn n hn').2] at h; exact absurd h (by simp)
  · intro n _; exact h.slots n (.inr hrall)
  · intro h; exact absurd h (by simp [Sys.setCk, releaseGuard, Sys.updConn])

/-- The end of a checkpoint that released the guard keeps `G`. -/
theorem G_ckEnd {sc z} {s : Sys} {B g P} {i ret} (ok : Bool) (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hg : guardOf (s.conn i).job = true) (hr : restartOf (s.conn i).job = false) :
    G sc z (ckptEnd (s.setCk (releaseGuard s.ck)) i ret ok) B g P := by
  unfold ckptEnd
  refine G_ck hG hi hw hown (fun t ht => ht) ?_ rfl rfl (guard_others hG.guard hi hg) ?_
    (guard_end hG.guard hi hg hr ?_ ?_)
  · rcases hret with rfl | ⟨tx, rg, pg, htx, rfl⟩
    · exact True.intro
    · exact ⟨htx, rfl, rfl, by rw [complete_none _ rfl]; exact .d2 _ _ _⟩
  · intro k j _; rcases ret with _ | ⟨tx, core⟩ <;> exact True.intro
  · rcases ret with _ | ⟨tx, core⟩ <;> rfl
  · rcases ret with _ | ⟨tx, core⟩ <;> rfl

theorem wck_job {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret) :
    (∀ op ∈ s.ops, op.owner ≠ i) ∧ RetOk B P ret ∧
      ∃ k j, s.nbackfill ≤ k ∧ k ≤ j ∧ j ≤ mf s ∧ WckInv s k j c false := by
  refine ⟨hG.ops.not_owner (by simp [hj]) (by simp [hj]), ?_, ?_⟩
  · have := hG.oth i hi hw; unfold NJob at this; rw [hj] at this; exact this
  · obtain ⟨k, j, d1, d2, d3, -, -, hck⟩ := hG.db
    exact ⟨k, j, d1, d2, d3, by have := hck i hi; rw [hj] at this; exact this⟩

/-! ## The WAL checkpoint core -/

theorem wckInv_det {s : Sys} {k j : Nat} {c : WalCkptCore} (h : WckInv s k j c false)
    (hp : c.phase = .AwaitBackfill) :
    WckInv s k j { c with result := none, phase := .DetermineResult } false := by
  obtain ⟨a1, a2, a3, -, -, -, -, a8⟩ := h
  obtain ⟨b1, b2, b3, b4, b5, -, -, -, b9, b10, -⟩ := a8 (by rw [hp]; simp)
  exact ⟨a1, a2, a3, by simp, by simp, fun h => by simp at h, fun h => by simp at h,
    fun _ => ⟨b1, b2, b3, b4, b5, fun h => by simp at h, fun h => by simp at h, fun h => by simp at h,
      fun _ => b9 (.inl hp), fun h => absurd (b10 h).1 (by simp [hp]), fun h => by simp at h⟩⟩

/-- `AwaitBackfill`: the result `Ok` moves to `DetermineResult`, `Err` fails. -/
theorem G_wck_backfill {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .AwaitBackfill) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, k, j, -, -, -, hinv⟩ := wck_job hG hi hw hj
  refine ⟨B, g, P, ?_⟩
  obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, -, -, -, -, -, -, -, -, hrh, -⟩ := a8 (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh hrh
  subst hp hgh
  have hrh : rh = false := by cases rh <;> simp_all
  subst hrh
  rcases res with _ | _ | n | _
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, none⟩ s.ck =
        fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, some .Ok⟩ s.ck =
        ok (none, ⟨.DetermineResult, cfg, mn, mx, wm, true, false, none⟩, s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.ok, setCk_ck]
    refine G_upd hG hi hw hown (fun t ht => ht) hret ?_ (by rw [hj]; rfl) (by rw [hj]; rfl)
    intro k j h; rw [hj] at h; exact wckInv_det (k := k) h rfl
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, some (.Pages n)⟩
        s.ck = fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, some .Err⟩ s.ck =
        ok (some (.Failed .Io), ⟨.Failed, cfg, mn, mx, wm, false, false, none⟩, releaseGuard s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, WalCkptCore.fail_with, walCkInst]
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEnd false hG hi hw hown hret (by rw [hj]; rfl) (by rw [hj]; rfl)

theorem wckInv_bf {s : Sys} {k j : Nat} {c : WalCkptCore} (h : WckInv s k j c false)
    (hph : c.phase = .AwaitPages ∨ c.phase = .AwaitSyncWal) :
    WckInv s k c.max_frame.val c false ∧
      WckInv s k c.max_frame.val { c with phase := .AwaitBackfill, result := some .Ok } false := by
  have hns : c.phase ≠ .Start := by rcases hph with h | h <;> simp [h]
  have hnf : c.phase ≠ .Finalize := by rcases hph with h | h <;> simp [h]
  obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := h
  obtain ⟨b1, b2, b3, b4, b5, -, b7, b8, -, b10, b11⟩ := a8 hns
  refine ⟨⟨a1, a2, a3, a4, a5, a6, a7, fun _ =>
    ⟨b1, b2, b3, b4, b5, fun _ => le_refl _, b7, b8, fun _ => rfl, b10, b11⟩⟩, ?_⟩
  exact ⟨a1, a2, a3, by simp, by simp, fun h => by simp at h, fun h => by simp at h,
    fun _ => ⟨b1, b2, b3, b4, b5, fun h => by simp at h, fun h => by simp at h, fun h => by simp at h,
      fun _ => rfl, fun h => absurd (b10 h).1 hnf, fun h => by simp at h⟩⟩

/-- The `Backfill` effect after `AwaitPages` or `AwaitSyncWal`: the page cache
then holds the frames up to `max_frame`. -/
theorem G_bf {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hph : c.phase = .AwaitPages ∨ c.phase = .AwaitSyncWal) :
    G sc z (({ s with dbVol := ((frameRange s c.min_frame.bv.toNat c.max_frame.bv.toNat).foldl
        (fun db (f : Frame) => db.set f.page (some f.val)) s.dbVol) }).updConn i
      fun k => { k with job := .wck { c with phase := .AwaitBackfill, result := some .Ok } false ret })
      B g P := by
  obtain ⟨hown, hret, -⟩ := wck_job hG hi hw hj
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv : WckInv s k j c false := by have := d6 i hi; rw [hj] at this; exact this
  obtain ⟨hA, hB⟩ := wckInv_bf hinv hph
  have hns : c.phase ≠ .Start := by rcases hph with h | h <;> simp [h]
  obtain ⟨b1, b2, b3, b4, -, b6, -⟩ := hinv.2.2.2.2.2.2.2 hns
  have hg : guardOf (s.conn i).job = true := by rw [hj]; exact b1
  have hoth := guard_others hG.guard hi hg
  have hfr : (frameRange s c.min_frame.bv.toNat c.max_frame.bv.toNat).map cnt =
      ((flat P).take c.max_frame.val).drop s.nbackfill := by
    have e1 : s.wal.take c.max_frame.val = (s.wal.take (mf s)).take c.max_frame.val := by
      rw [List.take_take, Nat.min_eq_left b4]
    have e2 : c.min_frame.bv.toNat - 1 = s.nbackfill := by
      have : c.min_frame.bv.toNat = s.nbackfill + 1 := b2
      omega
    show ((s.wal.take c.max_frame.val).drop (c.min_frame.bv.toNat - 1)).map cnt = _
    rw [List.map_drop, e1, List.map_take, hG.shape, e2]
  let s1 : Sys := { s with dbVol := ((frameRange s c.min_frame.bv.toNat c.max_frame.bv.toNat).foldl
        (fun db (f : Frame) => db.set f.page (some f.val)) s.dbVol) }
  have hm5 : merge s1.dbDur s1.dbVol = applyC ((flat P).take c.max_frame.val) (applyTxs z B) := by
    show merge s.dbDur (List.foldl _ _ _) = _
    rw [merge_fold _ _ _ hG.vlen.symm, hfr, d5, applyC_drop_take _ (le_trans d1 d2) (b6 hph)]
  have hG1 : G sc z s1 B g P :=
    { hG with
      vlen := by show List.length (List.foldl _ _ _) = _; rw [foldl_set_length]; exact hG.vlen
      wtr := fun w hw' => by
        obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
        exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl (sameF_refl _) id rfl id⟩
      guard := hG.guard.congr rfl (fun _ => rfl) (fun _ => rfl) rfl rfl (fun _ => rfl) rfl
      db := ⟨k, c.max_frame.val, d1, le_trans d2 (b6 hph), b4, d4, hm5, fun n hn => by
        by_cases hni : n = i
        · subst hni; show CkJ _ k _ (s.conn n).job; rw [hj]; exact hA
        · exact (d6 n hn).of_noguard (hoth n hn hni)⟩ }
  have hci := conn_upd_self s1 i (fun k => { k with job := .wck { c with phase := .AwaitBackfill, result := some .Ok } false ret }) hi
  have hgj : ∀ n, guardOf ((s1.updConn i (fun k => { k with job := .wck { c with phase := .AwaitBackfill, result := some .Ok } false ret })).conn n).job = guardOf (s1.conn n).job := fun n => by
    by_cases hni : n = i
    · subst hni; rw [hci]; show _ = guardOf (s.conn n).job; rw [hj]; rfl
    · rw [conn_upd_ne _ _ _ _ hni]
  have hrj : ∀ n, restartOf ((s1.updConn i (fun k => { k with job := .wck { c with phase := .AwaitBackfill, result := some .Ok } false ret })).conn n).job = restartOf (s1.conn n).job := fun n => by
    by_cases hni : n = i
    · subst hni; rw [hci]; show _ = restartOf (s.conn n).job; rw [hj]; rfl
    · rw [conn_upd_ne _ _ _ _ hni]
  have := G_ckDb (k := s1.ck) (f := fun k => { k with job := .wck { c with phase := .AwaitBackfill, result := some .Ok } false ret }) hG1 hi hw hown (fun t ht => ht) hret rfl rfl hoth
    ⟨k, c.max_frame.val, d1, le_trans d2 (b6 hph), b4, d4, hm5,
      fun n hn hni => (d6 n hn).of_noguard (hoth n hn hni), hB⟩
    (by rw [setCk_ck]; exact hG1.guard.congr (length_upd _ _ _) hgj hrj rfl rfl (fun _ => rfl) rfl)
  rwa [setCk_ck] at this

theorem wckInv_sw {s : Sys} {k j : Nat} {cfg mn mx wm n}
    (h : WckInv s k j ⟨.AwaitPages, cfg, mn, mx, wm, true, false, some (.Pages n)⟩ false)
    (hn : n.val ≠ 0) (r : Option wal_checkpoint.WalCkptEffectResult) (w : Bool)
    (hw : w = true → r = none) :
    WckInv s k j ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, r⟩ w := by
  obtain ⟨a1, a2, a3, -, -, -, -, a8⟩ := h
  obtain ⟨b1, b2, b3, b4, b5, b6, -, -, -, -, b11⟩ := a8 (by simp)
  exact ⟨a1, a2, a3, by simp, by simp, fun h => ⟨rfl, hw h⟩, fun h => by simp at h,
    fun _ => ⟨b1, b2, b3, b4, b5, fun _ => b6 (.inl rfl), fun _ => b11 rfl n rfl hn,
      fun h => by simp at h, fun h => by simp at h, fun h => by simp at h, fun h => by simp at h⟩⟩

/-- The `SyncWal` effect: the WAL checkpoint core of connection `i` waits for a
new in-flight fsync. -/
theorem G_sync {sc z} {s : Sys} {B g P} {i c ret} {c' : WalCkptCore} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hj : (s.conn i).job = .wck c false ret)
    (hck : ∀ k j, WckInv s k j c false → WckInv s k j c' true)
    (hg : c'.guard_held = c.guard_held) (hr : c'.restart_held = c.restart_held) :
    G sc z (({ s with ops := s.ops ++ [(⟨i, s.wal.length, none⟩ : Op)] }).updConn i
      fun k => { k with job := .wck c' true ret }) B g P := by
  have hG1 := G_upd (f := fun k => { k with job := .wck c' true ret }) hG hi hw hown
    (fun t ht => ht) hret (fun k j h => by rw [hj] at h; exact hck k j h)
    (by rw [hj]; exact hg) (by rw [hj]; exact hr)
  exact { hG1 with
    tail := hG1.tail.congr rfl (List.prefix_refl _)
    idle := fun h => (hG1.idle h).congr (sameF_refl _) rfl id
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG1.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl (sameF_refl _) id rfl id⟩
    guard := hG1.guard.congr rfl (fun _ => rfl) (fun _ => rfl) rfl rfl (fun _ => rfl) rfl
    ops := hG.ops.push hown rfl (length_upd _ _ _) hi rfl
      (fun j hj => congrArg Conn.job (conn_upd_ne s i j _ hj)) rfl
      (.inr ⟨hw, c', ret, congrArg Conn.job (conn_upd_self s i _ hi)⟩) }

theorem G_wck_start {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Start) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  sorry

theorem G_wck_pages {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .AwaitPages) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, k, j, -, -, -, hinv⟩ := wck_job hG hi hw hj
  refine ⟨B, g, P, ?_⟩
  obtain ⟨hso, -, -, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, -, -, -, -, -, -, -, -, hrh, -⟩ := a8 (by rw [hp]; simp)
  have hbf := G_bf hG hi hw hj (.inl hp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh hrh hso
  subst hp hgh
  have hrh : rh = false := by cases rh <;> simp_all
  subst hrh
  rcases res with _ | _ | n | _
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitPages, cfg, mn, mx, wm, true, false, none⟩ s.ck =
        fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitPages, cfg, mn, mx, wm, true, false, some .Ok⟩ s.ck =
        fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · by_cases hn : n.val = 0
    · have hn0 : n = 0#u64 := by scalar_tac
      subst hn0
      have e : WalCkptCore.step_once walCkInst ⟨.AwaitPages, cfg, mn, mx, wm, true, false, some (.Pages 0#u64)⟩
          s.ck = ok (some (.Emit .Backfill), ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, none⟩, s.ck) := by
        simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, WalCkptCore.emit]
      simp only [wckStep, e, Result.match.ok, setCk_ck, wckEffect]
      rw [completeW_none _ rfl]
      exact hbf
    · have e : WalCkptCore.step_once walCkInst ⟨.AwaitPages, cfg, mn, mx, wm, true, false, some (.Pages n)⟩
          s.ck = ok (some (.Emit .SyncWal), ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, none⟩, s.ck) := by
        simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, WalCkptCore.emit, hn, hso]
      simp only [wckStep, e, Result.match.ok, setCk_ck, wckEffect]
      cases hsf : s.syncFailed
      · simp only [submitSync, hsf, Bool.false_eq_true, ite_false]
        have := G_sync hG hi hw hown hret hj (fun k j h => wckInv_sw h hn none true (fun _ => rfl)) rfl rfl
        rw [hsf] at this
        exact this
      · simp only [submitSync, hsf, ite_true]
        rw [completeW_none _ rfl]
        refine G_upd hG hi hw hown (fun t ht => ht) hret ?_ (by rw [hj]; rfl) (by rw [hj]; rfl)
        intro k j h
        rw [hj] at h
        exact wckInv_sw (k := k) (j := j) h hn (some .Err) false (fun h => nomatch h)
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitPages, cfg, mn, mx, wm, true, false, some .Err⟩ s.ck =
        ok (some (.Failed .Io), ⟨.Failed, cfg, mn, mx, wm, false, false, none⟩, releaseGuard s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, WalCkptCore.fail_with, walCkInst]
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEnd false hG hi hw hown hret (by rw [hj]; rfl) (by rw [hj]; rfl)

theorem G_wck_syncWal {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .AwaitSyncWal) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, k, j, -, -, -, hinv⟩ := wck_job hG hi hw hj
  refine ⟨B, g, P, ?_⟩
  obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, -, -, -, -, -, -, -, -, hrh, -⟩ := a8 (by rw [hp]; simp)
  have hbf := G_bf hG hi hw hj (.inr hp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh hrh
  subst hp hgh
  have hrh : rh = false := by cases rh <;> simp_all
  subst hrh
  rcases res with _ | _ | n | _
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, none⟩ s.ck =
        fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, some .Ok⟩ s.ck =
        ok (some (.Emit .Backfill), ⟨.AwaitBackfill, cfg, mn, mx, wm, true, false, none⟩, s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, WalCkptCore.emit]
    simp only [wckStep, e, Result.match.ok, setCk_ck, wckEffect]
    rw [completeW_none _ rfl]
    exact hbf
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, some (.Pages n)⟩
        s.ck = fail .panic := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [wckStep, e, Result.match.fail]; exact hG
  · have e : WalCkptCore.step_once walCkInst ⟨.AwaitSyncWal, cfg, mn, mx, wm, true, false, some .Err⟩ s.ck =
        ok (some (.Failed .Io), ⟨.Failed, cfg, mn, mx, wm, false, false, none⟩, releaseGuard s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, WalCkptCore.fail_with, walCkInst]
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEnd false hG hi hw hown hret (by rw [hj]; rfl) (by rw [hj]; rfl)

theorem G_wck_determine {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .DetermineResult) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  sorry

theorem G_wck_finalize {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Finalize) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  sorry

/-- One step of the WAL checkpoint core keeps `G`. -/
theorem G_wckStep {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨-, -, -, -, -, -, -, -, -, -, a4, a5, -⟩ := wck_job hG hi hw hj
  cases hp : c.phase
  · exact G_wck_start hG hi hw hj hp
  · exact G_wck_pages hG hi hw hj hp
  · exact G_wck_syncWal hG hi hw hj hp
  · exact G_wck_backfill hG hi hw hj hp
  · exact G_wck_determine hG hi hw hj hp
  · exact G_wck_finalize hG hi hw hj hp
  · exact absurd hp a4
  · exact absurd hp a5

/-! ## The pager checkpoint core -/

theorem G_pck_start {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .Start) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_truncDb {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitTruncateDb) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_syncDb {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitSyncDb) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_proof {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitProof) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_truncWal {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .TruncateWal) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_awaitTruncWal {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitTruncateWal) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

theorem G_pck_finalize {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .Finalize) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

/-- One step of the pager checkpoint core keeps `G`. -/
theorem G_pckStep {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨k, j, -, -, -, -, -, d6⟩ := hG.db
  have hinv : PckInv s k j c := by have := d6 i hi; rw [hj] at this; exact this
  obtain ⟨-, -, a3, a4, -⟩ := hinv
  cases hp : c.phase
  · exact G_pck_start hG hi hw hj hp
  · exact G_pck_truncDb hG hi hw hj hp
  · exact G_pck_syncDb hG hi hw hj hp
  · exact G_pck_proof hG hi hw hj hp
  · exact G_pck_truncWal hG hi hw hj hp
  · exact G_pck_awaitTruncWal hG hi hw hj hp
  · exact G_pck_finalize hG hi hw hj hp
  · exact absurd hp a3
  · exact absurd hp a4

end TursoProtocols.System.EndToEnd

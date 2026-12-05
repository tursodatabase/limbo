import TursoProtocols.System.EndToEnd.CoreS
import TursoProtocols.System.EndToEnd.CkLoops

/-! # The steps of the checkpoint cores keep `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability TursoProtocols.System.CkLoops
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

theorem unlockRestart_getD (k : CkSh) (n : Nat) :
    (unlockRestart k).slotW.getD n false = if n = 0 then k.slotW.getD n false else false := by
  unfold unlockRestart
  simp only [List.getD_eq_getElem?_getD, List.getElem?_mapIdx]
  cases h : k.slotW[n]? <;> by_cases hn : n = 0 <;> simp [hn]

/-- The guard after the end of the checkpoint of `i`, which held the guard.
The checkpoint state `k` has no guard, and a read slot other than slot 0 is
free or stays as it was when `i` held no read slots. -/
theorem unlockRestart_len (k : CkSh) : (unlockRestart k).slotW.length = k.slotW.length := by
  simp [unlockRestart]

theorem guard_endK {s : Sys} {i : Nat} {f : Conn → Conn} {k : CkSh} (h : Guard s)
    (hi : i < s.conns.length) (hg : guardOf (s.conn i).job = true)
    (hl0 : k.ckptLock = false) (hw0 : k.ckW = false)
    (hsl : ∀ n, k.slotW.getD n false = false ∨
      (k.slotW.getD n false = s.slotW.getD n false ∧ (n = 0 ∨ restartOf (s.conn i).job = false)))
    (hfg : guardOf (f (s.conn i)).job = false) (hfr : restartOf (f (s.conn i)).job = false)
    (hlen : k.slotW.length = 5 ∧ k.marks.length = 5) :
    Guard ((s.setCk k).updConn i f) := by
  have hoth := guard_others h hi hg
  have hro : ∀ n < s.conns.length, n ≠ i → restartOf (s.conn n).job = false := fun n hn hni => by
    cases e : restartOf (s.conn n).job
    · rfl
    · have := h.rst n hn e; rw [hoth n hn hni] at this; exact absurd this (by simp)
  have hn : ∀ n < s.conns.length,
      guardOf (((s.setCk k).updConn i f).conn n).job = false ∧
      restartOf (((s.setCk k).updConn i f).conn n).job = false := fun n hn => by
    by_cases hni : n = i
    · subst hni; rw [conn_upd_self (s.setCk k) n f hi]; exact ⟨hfg, hfr⟩
    · rw [conn_upd_ne (s.setCk k) i n f hni]; exact ⟨hoth n hn hni, hro n hn hni⟩
  have hl := length_upd (s.setCk k) i f
  refine ⟨?_, ?_, ?_, ?_, ?_, hlen⟩
  · show k.ckptLock = true ↔ _
    rw [hl0]
    refine ⟨fun h => (nomatch h), fun ⟨n, hn', h⟩ => ?_⟩
    rw [hl] at hn'; rw [(hn n hn').1] at h; exact h
  · intro n hn' _ _ h _
    rw [hl] at hn'; rw [(hn n hn').1] at h; exact absurd h (by simp)
  · intro n hn' h
    rw [hl] at hn'; rw [(hn n hn').2] at h; exact absurd h (by simp)
  · intro n _
    show k.slotW.getD n false = false
    rcases hsl n with e | ⟨e, h0 | hr⟩
    · exact e
    · rw [e]; exact h.slots n (.inl h0)
    · rw [e]; refine h.slots n (.inr fun m hm => ?_)
      by_cases hmi : m = i
      · subst hmi; exact hr
      · exact hro m hm hmi
  · intro h; exact absurd h (by show ¬ k.ckW = true; rw [hw0]; simp)

theorem guard_end {s : Sys} {i : Nat} {f : Conn → Conn} (h : Guard s) (hi : i < s.conns.length)
    (hg : guardOf (s.conn i).job = true) (hr : restartOf (s.conn i).job = false)
    (hfg : guardOf (f (s.conn i)).job = false) (hfr : restartOf (f (s.conn i)).job = false) :
    Guard ((s.setCk (releaseGuard s.ck)).updConn i f) :=
  guard_endK h hi hg rfl rfl (fun _ => .inr ⟨rfl, .inr hr⟩) hfg hfr h.len

/-- The end of a checkpoint that released the guard keeps `G`. -/
theorem G_ckEndK {sc z} {s : Sys} {B g P} {i ret} {k : CkSh} (ok : Bool) (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hg : guardOf (s.conn i).job = true)
    (hmf : k.maxFrame = s.maxFrame) (hnb : k.nbackfill = s.nbackfill)
    (hl0 : k.ckptLock = false) (hw0 : k.ckW = false)
    (hsl : ∀ n, k.slotW.getD n false = false ∨
      (k.slotW.getD n false = s.slotW.getD n false ∧ (n = 0 ∨ restartOf (s.conn i).job = false)))
    (hlen : k.slotW.length = 5 ∧ k.marks.length = 5) :
    G sc z (ckptEnd (s.setCk k) i ret ok) B g P := by
  unfold ckptEnd
  refine G_ck hG hi hw hown (fun t ht => ht) ?_ hmf hnb (guard_others hG.guard hi hg) ?_
    (guard_endK hG.guard hi hg hl0 hw0 hsl ?_ ?_ hlen)
  · rcases hret with rfl | ⟨tx, rg, pg, htx, rfl⟩
    · exact True.intro
    · exact ⟨htx, rfl, rfl, by rw [complete_none _ rfl]; exact .d2 _ _ _⟩
  · intro k j _; rcases ret with _ | ⟨tx, core⟩ <;> exact True.intro
  · rcases ret with _ | ⟨tx, core⟩ <;> rfl
  · rcases ret with _ | ⟨tx, core⟩ <;> rfl

theorem G_ckEnd {sc z} {s : Sys} {B g P} {i ret} (ok : Bool) (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hg : guardOf (s.conn i).job = true) (hr : restartOf (s.conn i).job = false) :
    G sc z (ckptEnd (s.setCk (releaseGuard s.ck)) i ret ok) B g P :=
  G_ckEndK ok hG hi hw hown hret hg rfl rfl rfl rfl (fun _ => .inr ⟨rfl, .inr hr⟩) hG.guard.len

/-- The pager core fails while it holds the guard and no read slots. -/
theorem G_pckFail {sc z} {s : Sys} {B g P} {i ret} (ok : Bool) (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hg : guardOf (s.conn i).job = true) :
    G sc z (ckptEnd (s.setCk (releaseGuard (unlockRestart s.ck))) i ret ok) B g P :=
  G_ckEndK ok hG hi hw hown hret hg rfl rfl rfl rfl (fun n => by
    simp only [releaseGuard, unlockRestart_getD]
    by_cases hn : n = 0
    · exact .inr ⟨by simp [hn]; rfl, .inl hn⟩
    · exact .inl (by simp [hn]))
    ⟨(unlockRestart_len s.ck).trans hG.guard.len.1, hG.guard.len.2⟩

theorem pck_job {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret) :
    (∀ op ∈ s.ops, op.owner ≠ i) ∧ RetOk B P ret ∧
      ∃ k j, s.nbackfill ≤ k ∧ k ≤ j ∧ j ≤ mf s ∧
        s.dbDur = applyC ((flat P).take k) (applyTxs z B) ∧
        merge s.dbDur s.dbVol = applyC ((flat P).take j) (applyTxs z B) ∧ PckInv s k j c := by
  refine ⟨hG.ops.not_owner (by simp [hj]) (by simp [hj]), ?_, ?_⟩
  · have := hG.oth i hi hw; unfold NJob at this; rw [hj] at this; exact this
  · obtain ⟨k, j, d1, d2, d3, d4, d5, hck⟩ := hG.db
    exact ⟨k, j, d1, d2, d3, d4, d5, by have := hck i hi; rw [hj] at this; exact this⟩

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

theorem restarts_log_eq (m : CkptMode) : wal_checkpoint.restarts_log m = ok (restarts m) := by
  cases m <;> rfl

theorem requires_all_eq (m : CkptMode) : wal_checkpoint.requires_all m = ok (reqAll m) := by
  cases m <;> rfl

theorem u64_add1_ok (x : U64) (h : x.val < 2 ^ 64 - 1) : ∃ b : U64, x + 1#u64 = ok b ∧ b.val = x.val + 1 := by
  have hs := U64.add_spec (x := x) (y := 1#u64) (by scalar_tac)
  generalize x + 1#u64 = m at hs ⊢
  cases m with
  | ret r => exact ⟨r, rfl, by simp_all⟩
  | vis i k => simp at hs
  | div => simp_all

theorem G_wck_start {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Start) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, -⟩ := wck_job hG hi hw hj
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  refine ⟨B, g, P, ?_⟩
  obtain ⟨a1, a2, a3, -, -, -, a7, -⟩ := hinv
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  obtain ⟨hres, hgh, hrh⟩ := a7 hp
  simp only at hp hres hgh hrh a1 a2 a3
  subst hp hres hgh hrh
  have hnb : s.nbackfill ≤ s.maxFrame.val := by unfold mf at d3; omega
  have hNB : (u64 s.nbackfill).val = s.nbackfill := by
    have := s.maxFrame.bv.isLt
    show (BitVec.ofNat 64 s.nbackfill).toNat = _
    simp only [BitVec.toNat_ofNat]
    exact Nat.mod_eq_of_lt (by have : s.maxFrame.val = s.maxFrame.bv.toNat := rfl; omega)
  have hlel : s.maxFrame ≤ u64 s.nbackfill ↔ s.maxFrame.val ≤ s.nbackfill := by
    rw [UScalar.le_equiv, hNB]
  by_cases hD : s.maxFrame.val ≤ s.nbackfill ∧ restarts cfg.mode = false
  · have e : WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, false, none⟩ s.ck =
        ok (some (.Done ⟨s.maxFrame, u64 s.nbackfill, 0#u64, false, false⟩),
          ⟨.Done, cfg, mn, mx, wm, false, false, none⟩, s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.finish, walCkInst, Sys.ck,
        restarts_log_eq, a2, hNB, Nat.not_lt.mpr hD.1, hD.2]
    simp only [wckStep, e, Result.match.ok]
    show G sc z ((s.setCk s.ck).updConn i fun k =>
      { k with job := .pck (newPck cfg.mode ⟨s.maxFrame, u64 s.nbackfill, 0#u64, false, false⟩) ret }) B g P
    rw [setCk_ck]
    have htr : isTrunc cfg.mode = false := by
      have := hD.2; cases hm : cfg.mode <;> simp_all [isTrunc, restarts]
    refine G_upd hG hi hw hown (fun t ht => ht) hret (fun _ _ _ => ?_) (by rw [hj]; rfl) (by rw [hj]; rfl)
    exact ⟨rfl, a3, by simp [newPck], by simp [newPck], fun _ => ⟨rfl, rfl, htr, .inl rfl⟩,
      fun h => absurd h (by simp [newPck])⟩
  by_cases hacq : s.ckptLock = true ∨ (reqAll cfg.mode = true ∧ s.writer.isSome = true)
  · have e : WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, false, none⟩ s.ck =
        ok (some (.Failed .Busy), ⟨.Failed, cfg, mn, mx, wm, false, false, none⟩, s.ck) := by
      by_cases hle : s.maxFrame.val ≤ s.nbackfill
      · have hr : restarts cfg.mode = true := by
          cases h : restarts cfg.mode
          · exact absurd ⟨hle, h⟩ hD
          · rfl
        simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.fail_with, walCkInst, Sys.ck,
          restarts_log_eq, requires_all_eq, a2, hNB, Nat.not_lt.mpr hle, hr, hacq]
      · simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.fail_with, walCkInst, Sys.ck,
          requires_all_eq, a2, hNB, hle, hacq]
    simp only [wckStep, e, Result.match.ok, setCk_ck]
    unfold ckptEnd
    refine G_upd hG hi hw hown (fun t ht => ht) ?_ (fun _ _ _ => ?_) ?_ ?_
    · rcases hret with rfl | ⟨tx, rg, pg, htx, rfl⟩
      · exact True.intro
      · exact ⟨htx, rfl, rfl, by rw [complete_none _ rfl]; exact .d2 _ _ _⟩
    · rcases ret with _ | ⟨tx, core⟩ <;> exact True.intro
    · rw [hj]; rcases ret with _ | ⟨tx, core⟩ <;> rfl
    · rw [hj]; rcases ret with _ | ⟨tx, core⟩ <;> rfl
  have hl0 : s.ckptLock = false := by cases h : s.ckptLock <;> simp_all
  have hwr : reqAll cfg.mode = true → s.writer = none := fun h => by
    cases hw' : s.writer <;> simp_all
  have hoth : ∀ n < s.conns.length, guardOf (s.conn n).job = false := fun n hn => by
    cases e : guardOf (s.conn n).job
    · rfl
    · exact absurd (hG.guard.lock.2 ⟨n, hn, e⟩) (by simp [hl0])
  have hnr : ∀ n < s.conns.length, restartOf (s.conn n).job = false := fun n hn => by
    cases e : restartOf (s.conn n).job
    · rfl
    · exact absurd (hG.guard.rst n hn e) (by simp [hoth n hn])
  have hfree : ∀ n, s.slotW.getD n false = false := fun n => hG.guard.slots n (.inr hnr)
  have hW := hG.guard.len.1
  have hM := hG.guard.len.2
  by_cases hsm : s.maxFrame.val ≤ 4294967295
  swap
  · have e : WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, false, none⟩ s.ck =
        fail .assertionFailure := by
      have hbig : ¬ s.maxFrame.val ≤ U32.rMax := by simp [U32.rMax]; omega
      by_cases hle : s.maxFrame.val ≤ s.nbackfill
      · have hr : restarts cfg.mode = true := by
          cases h : restarts cfg.mode
          · exact absurd ⟨hle, h⟩ hD
          · rfl
        simp [WalCkptCore.step_once, WalCkptCore.start, walCkInst, Sys.ck, wal_checkpoint.max_safe_frame,
          massert, lift, restarts_log_eq, requires_all_eq, a2, hNB, Nat.not_lt.mpr hle, hr, hacq, hbig]
      · simp [WalCkptCore.step_once, WalCkptCore.start, walCkInst, Sys.ck, wal_checkpoint.max_safe_frame,
          massert, lift, requires_all_eq, a2, hNB, hle, hacq, hbig]
    simp only [wckStep, e, Result.match.fail]; exact hG
  have hmsf := max_safe_frame_free ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, s.marks, s.slotW⟩
    s.maxFrame hsm hM (fun n _ _ => hfree n)
  obtain ⟨X, hX, hXv⟩ := u64_add1_ok (u64 s.nbackfill) (by rw [hNB]; omega)
  have hsm' : s.maxFrame.val ≤ U32.rMax := by simp [U32.rMax]; omega
  have hmodes : cfg.mode = .Passive none ∨ cfg.mode = .Full ∨ cfg.mode = .Restart ∨
      cfg.mode = .Truncate none := by simpa [ckModes] using a3
  have e : WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, false, none⟩ s.ck =
      ok (some (.Emit (.PrepareBackfill X s.maxFrame)), ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, none⟩,
        ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, msfMarks s.maxFrame s.marks, s.slotW⟩) := by
    by_cases hle : s.maxFrame.val ≤ s.nbackfill
    · have hr : restarts cfg.mode = true := by
        cases h : restarts cfg.mode
        · exact absurd ⟨hle, h⟩ hD
        · rfl
      rcases hmodes with hm | hm | hm | hm <;> rw [hm] at hr hacq hmsf ⊢ <;>
        simp_all [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, walCkInst, Sys.ck,
          restarts_log_eq, requires_all_eq, restarts, reqAll]
    · rcases hmodes with hm | hm | hm | hm <;> rw [hm] at hacq hmsf ⊢ <;>
        simp_all [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, walCkInst, Sys.ck,
          requires_all_eq, reqAll]
  simp only [wckStep, e, Result.match.ok, wckEffect]
  have hcw : ∀ r, completeW ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, none⟩ r =
      ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, some r⟩ := fun r => by
    simp [completeW, WalCkptCore.complete, massert, core.option.Option.is_none]
  rw [hcw]
  generalize hK : (⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, msfMarks s.maxFrame s.marks,
    s.slotW⟩ : CkSh) = K
  have hfr0 : s.maxFrame.val ≤ s.nbackfill →
      frameRange (s.setCk K) X.bv.toNat s.maxFrame.bv.toNat = [] := fun h => by
    subst hK
    show (s.wal.take s.maxFrame.val).drop (X.val - 1) = []
    apply List.drop_eq_nil_of_le
    simp; omega
  generalize hN : u64 ((frameRange (s.setCk K) X.bv.toNat s.maxFrame.bv.toNat).map (·.page)).eraseDups.length = N
  have hN0 : N.val ≠ 0 → s.nbackfill < s.maxFrame.val := fun h0 => by
    by_contra hc
    rw [hfr0 (by omega)] at hN
    subst hN
    exact h0 rfl
  subst hK
  have hci := conn_upd_self (s.setCk ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode,
    msfMarks s.maxFrame s.marks, s.slotW⟩) i
    (fun k => { k with job := .wck ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, some (.Pages N)⟩ false ret }) hi
  have hc : ∀ n, n ≠ i → ((s.setCk ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode,
      msfMarks s.maxFrame s.marks, s.slotW⟩).updConn i fun k =>
        { k with job := .wck ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, some (.Pages N)⟩ false ret }).conn n =
      s.conn n := fun n h => conn_upd_ne _ i n _ h
  have hl' := length_upd (s.setCk ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode,
    msfMarks s.maxFrame s.marks, s.slotW⟩) i
    (fun k => { k with job := .wck ⟨.AwaitPages, cfg, X, s.maxFrame, wm, true, false, some (.Pages N)⟩ false ret })
  refine G_ckDb hG hi hw hown (fun t ht => ht) hret rfl rfl (fun n hn _ => hoth n hn)
    ⟨k, j, d1, d2, d3, d4, d5, fun n hn _ => d6 n hn, ?_⟩ ?_
  · exact ⟨a1, a2, a3, by simp, by simp, fun h => by simp at h, fun h => by simp at h,
      fun _ => ⟨rfl, by show X.val = s.nbackfill + 1; rw [hXv, hNB], hnb, le_refl _,
        fun hr => ⟨hr, rfl⟩, fun _ => d3, fun h => by simp at h, fun h => by simp at h,
        fun h => by simp at h, fun h => by simp at h,
        fun _ n hn hn0 => by simp at hn; subst hn; exact hN0 hn0⟩⟩
  · refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
    · exact ⟨fun _ => ⟨i, by rw [hl']; exact hi, by rw [hci]; rfl⟩, fun _ => rfl⟩
    · intro n hn n' hn' a b
      rw [hl'] at hn hn'
      by_cases h1 : n = i
      · by_cases h2 : n' = i
        · rw [h1, h2]
        · rw [hc n' h2, hoth n' hn'] at b; simp at b
      · rw [hc n h1, hoth n hn] at a; simp at a
    · intro n hn a
      rw [hl'] at hn
      by_cases h1 : n = i
      · subst h1; rw [hci] at a; simp [restartOf] at a
      · rw [hc n h1] at a; rw [hnr n hn] at a; simp at a
    · intro n _; exact hfree n
    · intro h; exact ⟨rfl, hwr h⟩
    · exact ⟨hW, by show (msfMarks s.maxFrame s.marks).length = 5; simp [msfMarks]; exact hM⟩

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

theorem wckInv_fin {s : Sys} {k j : Nat} {c : WalCkptCore} (h : WckInv s k j c false)
    (hp : c.phase = .DetermineResult) (hr : restarts c.cfg.mode = false) (m) :
    WckInv s k j { c with phase := .Finalize, wal_max := m } false := by
  obtain ⟨a1, a2, a3, -, -, -, -, a8⟩ := h
  obtain ⟨b1, b2, b3, b4, b5, -, -, -, b9, b10, -⟩ := a8 (by rw [hp]; simp)
  have hrh : c.restart_held = false := by
    cases e : c.restart_held
    · rfl
    · exact absurd (b10 e).1 (by simp [hp])
  exact ⟨a1, a2, a3, by simp, by simp, fun h => by simp at h, fun h => by simp at h,
    fun _ => ⟨b1, b2, b3, b4, b5, fun h => by simp at h, fun h => by simp at h,
      fun _ => by simp [hrh, hr], fun _ => b9 (.inr (.inl hp)), fun h => by simp [hrh] at h,
      fun h => by simp at h⟩⟩

/-- `DetermineResult` in a mode that starts a new WAL generation: the core takes
the restart lock (`lock_restart`, a loop over the read slots). -/
theorem G_wck_determine_restart {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .DetermineResult) (hr : restarts c.cfg.mode = true) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, -⟩ := wck_job hG hi hw hj
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  refine ⟨B, g, P, ?_⟩
  obtain ⟨a1, a2, a3, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, b2, b3, b4, b5, -, -, -, b9, b10, -⟩ := a8 (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh b2 b3 b4 b5 b9 b10 a1 a2 a3 hr
  subst hp hgh
  have hrh : rh = false := by cases rh <;> simp_all
  subst hrh
  have b9' := b9 (.inr (.inl rfl))
  clear a8 b9 b10
  have hreq : reqAll cfg.mode = true := by cases hm : cfg.mode <;> simp_all [restarts, reqAll]
  have hW := hG.guard.len.1
  have hM := hG.guard.len.2
  by_cases hb : s.maxFrame.val ≠ mx.val
  · obtain ⟨c', e⟩ : ∃ c', WalCkptCore.step_once walCkInst
        ⟨.DetermineResult, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (some (.Failed .Busy), c', releaseGuard s.ck) :=
        ⟨⟨.Failed, cfg, mn, mx, s.maxFrame, false, false, res⟩, by
      simp [WalCkptCore.step_once, WalCkptCore.determine_result, WalCkptCore.fail_with, walCkInst,
        Sys.ck, requires_all_eq, hreq, hb]⟩
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEnd false hG hi hw hown hret (by rw [hj]; rfl) (by rw [hj]; rfl)
  by_cases hall : ∀ n, 1 ≤ n → n < 5 → s.slotW.getD n false = false
  · have hl := lock_restart_free s.ck hW hM hall
    have e : WalCkptCore.step_once walCkInst ⟨.DetermineResult, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (none, ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩, lockRestartSh s.ck) := by
      simp only [WalCkptCore.step_once, WalCkptCore.determine_result, walCkInst]
      simp [requires_all_eq, restarts_log_eq, hreq, hr, hl] at hb ⊢
      exact fun h => absurd hb h
    simp only [wckStep, e, Result.match.ok]
    have hc : ∀ n, n ≠ i → ((s.setCk (lockRestartSh s.ck)).updConn i fun k =>
        { k with job := .wck ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩ false ret }).conn n =
        s.conn n := fun n h => conn_upd_ne _ i n _ h
    have hci : ((s.setCk (lockRestartSh s.ck)).updConn i fun k =>
        { k with job := .wck ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩ false ret }).conn i =
        { s.conn i with job := .wck ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩ false ret } :=
      conn_upd_self _ i _ hi
    have hl' := length_upd (s.setCk (lockRestartSh s.ck)) i fun k =>
        { k with job := .wck ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩ false ret }
    have hgj : ∀ n, guardOf (((s.setCk (lockRestartSh s.ck)).updConn i fun k =>
        { k with job := .wck ⟨.Finalize, cfg, mn, mx, s.ck.maxFrame, true, true, res⟩ false ret }).conn n).job =
        guardOf (s.conn n).job := fun n => by
      by_cases hni : n = i
      · subst hni; rw [hci, hj]; rfl
      · rw [hc n hni]
    refine G_ckDb hG hi hw hown (fun t ht => ht) hret rfl rfl (guard_others hG.guard hi (by rw [hj]; rfl))
      ⟨k, j, d1, d2, d3, d4, d5, fun n hn _ => d6 n hn, ?_⟩ ?_
    · exact ⟨a1, a2, a3, by simp, by simp, fun h => by simp at h, fun h => by simp at h,
        fun _ => ⟨rfl, b2, b3, b4, b5, fun h => by simp at h, fun h => by simp at h,
          fun _ => by simp [hr], fun _ => b9', fun _ => ⟨rfl, hr⟩, fun h => by simp at h⟩⟩
    · refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
      · show s.ckptLock = true ↔ _
        rw [hG.guard.lock, hl']
        exact ⟨fun ⟨n, hn, h⟩ => ⟨n, hn, (hgj n).trans h⟩, fun ⟨n, hn, h⟩ => ⟨n, hn, (hgj n).symm.trans h⟩⟩
      · intro n hn n' hn' a b
        rw [hl'] at hn hn'; rw [hgj] at a b
        exact hG.guard.one n hn n' hn' a b
      · intro n hn a
        rw [hgj]
        rw [hl'] at hn
        by_cases hni : n = i
        · subst hni; rw [hj]; rfl
        · rw [hc n hni] at a; exact hG.guard.rst n hn a
      · intro n hn
        rcases hn with rfl | hn
        · have h0 := hG.guard.slots 0 (.inl rfl)
          show (s.slotW.mapIdx fun i b => if i == 0 then b else true).getD 0 false = false
          cases hs : s.slotW with
          | nil => rfl
          | cons w ws => rw [hs] at h0; simpa using h0
        · have := hn i (by rw [hl']; exact hi)
          rw [hci] at this; simp [restartOf] at this
      · exact hG.guard.ckw
      · exact ⟨by show (lockRestartSh s.ck).slotW.length = 5; simp [lockRestartSh]; exact hW,
          by show (lockRestartSh s.ck).marks.length = 5; simp [lockRestartSh]; exact hM⟩
  · have hex : ∃ n, 1 ≤ n ∧ n < 5 ∧ s.slotW.getD n false = true := by
      by_contra hne
      exact hall fun n h1 h5 => by
        cases h : s.slotW.getD n false
        · rfl
        · exact absurd ⟨n, h1, h5, h⟩ hne
    classical
    obtain ⟨jj, hm1, hm5, hmb, hfree⟩ : ∃ jj, 1 ≤ jj ∧ jj < 5 ∧ s.ck.slotW.getD jj false = true ∧
        ∀ n, 1 ≤ n → n < jj → s.ck.slotW.getD n false = false := by
      refine ⟨Nat.find hex, (Nat.find_spec hex).1, (Nat.find_spec hex).2.1, (Nat.find_spec hex).2.2,
        fun n h1 hn => ?_⟩
      have := Nat.find_min hex hn
      show s.slotW.getD n false = false
      cases h : s.slotW.getD n false
      · rfl
      · exact absurd ⟨h1, lt_trans hn (Nat.find_spec hex).2.1, h⟩ this
    have hl := lock_restart_busy s.ck jj hW hM hm1 hm5 hmb hfree
    obtain ⟨c', e⟩ : ∃ c', WalCkptCore.step_once walCkInst
        ⟨.DetermineResult, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (some (.Failed .Busy), c', releaseGuard { s.ck with marks := s.ck.marks.mapIdx fun i k =>
          if 1 ≤ i && i < jj then wal_read.READMARK_NOT_USED else k }) := by
      refine ⟨⟨.Failed, cfg, mn, mx, s.ck.maxFrame, false, false, res⟩, ?_⟩
      simp only [WalCkptCore.step_once, WalCkptCore.determine_result, walCkInst]
      simp [requires_all_eq, restarts_log_eq, hreq, hr, hl, WalCkptCore.fail_with] at hb ⊢
      exact fun h => absurd hb h
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEndK false hG hi hw hown hret (by rw [hj]; rfl) rfl rfl rfl rfl
      (fun _ => .inr ⟨rfl, .inr (by rw [hj]; rfl)⟩)
      ⟨hW, by show (s.ck.marks.mapIdx _).length = 5; simp; exact hM⟩

theorem G_wck_determine {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .DetermineResult) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  cases hr : restarts c.cfg.mode
  swap
  · exact G_wck_determine_restart hG hi hw hj hp hr
  obtain ⟨hown, hret, k, j, -, -, -, hinv⟩ := wck_job hG hi hw hj
  refine ⟨B, g, P, ?_⟩
  obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, -, -, -, -, -, -, -, -, hrh, -⟩ := a8 (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh hrh hr
  subst hp hgh
  have hrh : rh = false := by cases rh <;> simp_all
  subst hrh
  by_cases hb : reqAll cfg.mode = true ∧ s.maxFrame.val ≠ mx.val
  · obtain ⟨c', e⟩ : ∃ c', WalCkptCore.step_once walCkInst
        ⟨.DetermineResult, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (some (.Failed .Busy), c', releaseGuard s.ck) :=
        ⟨⟨.Failed, cfg, mn, mx, s.maxFrame, false, false, res⟩, by
      simp [WalCkptCore.step_once, WalCkptCore.determine_result, WalCkptCore.fail_with, walCkInst,
        Sys.ck, requires_all_eq, hb.1, hb.2]⟩
    simp only [wckStep, e, Result.match.ok]
    exact G_ckEnd false hG hi hw hown hret (by rw [hj]; rfl) (by rw [hj]; rfl)
  · have e : WalCkptCore.step_once walCkInst ⟨.DetermineResult, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (none, ⟨.Finalize, cfg, mn, mx, s.maxFrame, true, false, res⟩, s.ck) := by
      rcases not_and_or.mp hb with h | h <;>
        simp [WalCkptCore.step_once, WalCkptCore.determine_result, walCkInst, Sys.ck,
          requires_all_eq, restarts_log_eq, hr, h]
    simp only [wckStep, e, Result.match.ok, setCk_ck]
    refine G_upd hG hi hw hown (fun t ht => ht) hret ?_ (by rw [hj]; rfl) (by rw [hj]; rfl)
    intro k j h; rw [hj] at h; exact wckInv_fin (k := k) h rfl hr _

theorem u64_sub_ok (x y : U64) (h : y.val ≤ x.val) : ∃ b : U64, x - y = ok b ∧ b.val = x.val - y.val := by
  have hs := U64.sub_spec (x := x) (y := y) h
  generalize x - y = m at hs ⊢
  cases m with
  | ret r => exact ⟨r, rfl, by simp_all⟩
  | vis i k => simp at hs
  | div => simp_all

theorem bf_ok (mx bm : U64) : ∃ bf : U64, (if bm.val < mx.val then mx - bm else ok 0#u64) = ok bf ∧
    (bf.val = 0 → mx.val ≤ bm.val) := by
  by_cases hlt : bm.val < mx.val
  · obtain ⟨b, hb, hbv⟩ := u64_sub_ok mx bm (by omega)
    exact ⟨b, by simp [hlt, hb], fun h => by omega⟩
  · exact ⟨0#u64, by simp [hlt], fun _ => by omega⟩

theorem G_wck_finalize {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Finalize) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  obtain ⟨hown, hret, -⟩ := wck_job hG hi hw hj
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  refine ⟨B, g, P, ?_⟩
  obtain ⟨a1, -, a3, -, -, -, -, a8⟩ := hinv
  obtain ⟨hgh, b2, b3, b4, b5, -, -, b8, b9, b10, -⟩ := a8 (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, rh, res⟩
  simp only at hp hgh b2 b3 b4 b5 b8 b9 b10 a1 a3
  subst hp hgh
  have b8' := b8 rfl
  have b9' := b9 (.inr (.inr rfl))
  clear a8 b8 b9
  obtain ⟨bm, hbm, hbmv⟩ := u64_sub_ok mn 1#u64 (by simp; omega)
  obtain ⟨bf, hbf, hbfv⟩ := bf_ok mx bm
  replace hbmv : bm.val = s.nbackfill := by simp at hbmv; omega
  by_cases hR : wm ≠ mx ∧ bf = 0#u64 ∧ rh = false
  · obtain ⟨h1, h2, h3⟩ := hR
    subst h3
    have e : WalCkptCore.step_once walCkInst ⟨.Finalize, cfg, mn, mx, wm, true, false, res⟩ s.ck =
        ok (some (.Done ⟨wm, mx, bf, false, false⟩), ⟨.Done, cfg, mn, mx, wm, false, false, res⟩,
          releaseGuard s.ck) := by
      simp [WalCkptCore.step_once, WalCkptCore.finalize, WalCkptCore.finish, walCkInst, Sys.ck, hbm, hbf, h1, h2]
    simp only [wckStep, e, Result.match.ok]
    show G sc z ((s.setCk (releaseGuard s.ck)).updConn i fun k =>
      { k with job := .pck (newPck cfg.mode ⟨wm, mx, bf, false, false⟩) ret }) B g P
    have htr : isTrunc cfg.mode = false := by
      cases e : isTrunc cfg.mode
      · rfl
      · exact absurd (b8'.2 (by cases hm : cfg.mode <;> simp_all [isTrunc, restarts])) (by simp)
    refine G_ck hG hi hw hown (fun t ht => ht) hret rfl rfl (guard_others hG.guard hi (by rw [hj]; rfl))
      (fun _ _ _ => ?_) (guard_end hG.guard hi (by rw [hj]; rfl) (by rw [hj]; rfl) rfl rfl)
    exact ⟨rfl, a3, by simp [newPck], by simp [newPck], fun _ => ⟨by subst h2; rfl, rfl, htr, .inl rfl⟩,
      fun h => absurd h (by simp [newPck])⟩
  · have e : WalCkptCore.step_once walCkInst ⟨.Finalize, cfg, mn, mx, wm, true, rh, res⟩ s.ck =
        ok (some (.Done ⟨wm, mx, bf, rh, true⟩), ⟨.Done, cfg, mn, mx, wm, true, rh, res⟩, s.ck) := by
      by_cases h1 : wm = mx
      · subst h1
        simp [WalCkptCore.step_once, WalCkptCore.finalize, WalCkptCore.finish, walCkInst, Sys.ck, hbm, hbf]
      by_cases h2 : bf = 0#u64
      · have h3 : rh = true := by
          cases rh
          · exact absurd ⟨h1, h2, rfl⟩ hR
          · rfl
        subst h3
        simp [WalCkptCore.step_once, WalCkptCore.finalize, WalCkptCore.finish, walCkInst, Sys.ck, hbm, hbf, h1, h2]
      · simp [WalCkptCore.step_once, WalCkptCore.finalize, WalCkptCore.finish, walCkInst, Sys.ck, hbm, hbf, h1, h2]
    simp only [wckStep, e, Result.match.ok]
    show G sc z ((s.setCk s.ck).updConn i fun k =>
      { k with job := .pck (newPck cfg.mode ⟨wm, mx, bf, rh, true⟩) ret }) B g P
    have hreq : restarts cfg.mode = true → reqAll cfg.mode = true := by
      intro h; cases hm : cfg.mode <;> simp_all [restarts, reqAll]
    refine G_ckDb hG hi hw hown (fun t ht => ht) hret rfl rfl (guard_others hG.guard hi (by rw [hj]; rfl))
      ⟨k, j, d1, d2, d3, d4, d5, fun n hn _ => d6 n hn, ?_⟩ ?_
    · rw [setCk_ck]
      exact ⟨rfl, a3, by simp [newPck], by simp [newPck], fun h => absurd h (by simp [newPck]),
        fun _ => ⟨fun _ => ⟨by show mx.val ≤ j; omega, fun h0 => by
            have := hbfv h0; show mx.val ≤ k; omega⟩,
          fun h => absurd h (by simp [newPck]), fun h => absurd h (by simp [newPck]),
          fun hrh => ⟨(b5 (hreq (b8'.1 hrh))).2, (b5 (hreq (b8'.1 hrh))).1, b8'.1 hrh,
            fun h => by simp [newPck] at h⟩,
          fun hr _ _ => b8'.2 hr, fun h => by simp [newPck] at h, fun _ => rfl,
          fun h => by simp [newPck] at h⟩⟩
    · rw [setCk_ck]
      refine hG.guard.congr (length_upd s i _) (fun n => ?_) (fun n => ?_) rfl rfl (fun _ => rfl) rfl
      all_goals
        by_cases h : n = i
        · subst h; rw [conn_upd_self s n _ hi, hj]; rfl
        · rw [conn_upd_ne s i n _ h]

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

theorem is_truncate_eq (m : CkptMode) : wal_checkpoint.is_truncate m = ok (isTrunc m) := by
  cases m <;> rfl

theorem completeP_none (ph cfg w r) :
    completeP ⟨ph, cfg, w, none⟩ r = ⟨ph, cfg, w, some r⟩ := by
  simp [completeP, PagerCkptCore.complete, core.option.Option.is_none]

theorem unlockRestart_idem (k : CkSh) : unlockRestart (unlockRestart k) = unlockRestart k := by
  cases k
  simp only [unlockRestart, List.mapIdx_mapIdx, CkSh.mk.injEq, true_and]
  congr 1
  funext n b
  by_cases h : n = 0 <;> simp [h]

/-- A core that is not at `Start` or `Finalize` holds the guard. -/
theorem pckInv_guard {s : Sys} {k j : Nat} {c : PagerCkptCore} (h : PckInv s k j c)
    (h1 : c.phase ≠ .Start) (h2 : c.phase ≠ .Finalize) : c.wal.guard_held = true := by
  cases e : c.wal.guard_held
  · rcases (h.2.2.2.2.1 e).2.2.2 with h' | h'
    · exact absurd h' h1
    · exact absurd h' h2
  · rfl

/-- The core goes to `TruncateWal` or `Finalize` when the durable database file
holds its frames. -/
theorem restarts_of_isTrunc {m : CkptMode} (h : isTrunc m = true) : restarts m = true := by
  cases m <;> simp_all [isTrunc, restarts]

theorem pckInv_after {s : Sys} {k j : Nat} {ph cfg w r q} (h : PckInv s k j ⟨ph, cfg, w, r⟩)
    (hgh : w.guard_held = true) (hq : q = .TruncateWal ∨ q = .Finalize) (hk : w.total.val ≤ k)
    (hrh : restarts cfg.mode = true → q = .TruncateWal → w.restart_held = true)
    (htr : q = .TruncateWal → isTrunc cfg.mode = true) :
    PckInv s k j ⟨q, cfg, w, none⟩ := by
  obtain ⟨a1, a2, -, -, -, a6⟩ := h
  obtain ⟨-, -, -, b4, -, -, -⟩ := a6 hgh
  refine ⟨a1, a2, by rcases hq with rfl | rfl <;> simp, by rcases hq with rfl | rfl <;> simp,
    fun h => ?_, fun _ => ⟨fun h => ?_, fun h => ?_, fun h => ?_,
      fun h => ⟨(b4 h).1, (b4 h).2.1, (b4 h).2.2.1, fun _ => hk⟩, fun hr _ h2 => ?_, fun h => ?_,
      fun _ => rfl, fun hq' => hrh (restarts_of_isTrunc (htr hq')) hq'⟩⟩
  · have h' : w.guard_held = false := h
    rw [h'] at hgh; cases hgh
  all_goals first
    | (rcases hq with rfl | rfl <;> simp at h)
    | (rcases hq with rfl | rfl
       · exact hrh hr rfl
       · exact absurd rfl h2)

/-- `G` holds after a change of the database file, of `nbackfill` and of the
pager checkpoint core of `i`, which holds the guard. -/
theorem G_pckDb {sc z} {s : Sys} {B g P} {i c c' ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hret : RetOk B P ret) (hj : (s.conn i).job = .pck c ret) (hgh : c.wal.guard_held = true)
    (hg : c'.wal.guard_held = c.wal.guard_held) (hr : c'.wal.restart_held = c.wal.restart_held)
    (d : List Nat) (v : List (Option Nat)) (e nb : Nat) (hv : v.length = d.length)
    (hdb : ∃ k j, nb ≤ k ∧ k ≤ j ∧ j ≤ mf s ∧
      d = applyC ((flat P).take k) (applyTxs z B) ∧
      merge d v = applyC ((flat P).take j) (applyTxs z B) ∧ PckInv s k j c') :
    G sc z (({ s with dbDur := d, dbVol := v, errs := e, nbackfill := nb }).updConn i
      fun k => { k with job := .pck c' ret }) B g P := by
  let f : Conn → Conn := fun k => { k with job := .pck c' ret }
  let s1 : Sys := { s with dbDur := d, dbVol := v, errs := e, nbackfill := nb }
  have hc : ∀ j, j ≠ i → (s1.updConn i f).conn j = s.conn j := fun j h => conn_upd_ne s1 i j f h
  have hci : (s1.updConn i f).conn i = f (s.conn i) := conn_upd_self s1 i f hi
  have hl := length_upd s1 i f
  have hoth := guard_others hG.guard hi (by rw [hj]; exact hgh)
  have hgj : ∀ n, guardOf ((s1.updConn i f).conn n).job = guardOf (s.conn n).job := fun n => by
    by_cases hni : n = i
    · subst hni; rw [hci, hj]; exact hg
    · rw [hc n hni]
  have hrj : ∀ n, restartOf ((s1.updConn i f).conn n).job = restartOf (s.conn n).job := fun n => by
    by_cases hni : n = i
    · subst hni; rw [hci, hj]; exact hr
    · rw [hc n hni]
  obtain ⟨k0, j0, -, -, -, -, -, d6⟩ := hG.db
  obtain ⟨k, j, d1, d2, d3, d4, d5, d7⟩ := hdb
  refine { hG with
    vlen := hv
    db := ⟨k, j, d1, d2, d3, d4, d5, fun n hn => ?_⟩
    wnew := fun w hw' => by
      have hwi : w ≠ i := by rintro rfl; exact hw hw'
      show ∀ x ∈ List.take (wtop (Sys.conn _ w)) s.wal, g < x.seq
      rw [hc w hwi]; exact hG.wnew w hw'
    scr := ?_
    wtr := ?_
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun _ => rfl) rfl }
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni; rw [hci]; exact d7
    · rw [hc n hni]; exact (d6 n hn).of_noguard (hoth n hn hni)
  · intro n hn t ht
    rw [hl] at hn
    by_cases hni : n = i
    · rw [hni, hci] at ht; exact hG.scr n hn t (hni ▸ ht)
    · rw [hc n hni] at ht; exact hG.scr n hn t ht
  · intro w hw'
    have hwi : w ≠ i := by rintro rfl; exact hw hw'
    obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
    refine ⟨hl ▸ a, tx, sp, c, b, by rw [hc w hwi]; exact h1, h2, h3.congr ?_ rfl (sameF_refl _) id rfl id⟩
    show (Sys.conn _ w).localMax.val = _
    rw [hc w hwi]
  · intro n hn hwn
    rw [hl] at hn
    by_cases hni : n = i
    · rw [hni]; show NJ B P _; rw [hci]; exact hret
    · show NJ B P _; rw [hc n hni]; exact hG.oth n hn hwn
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

/-- A step that only changes the pager checkpoint core of `i` keeps `G`. -/
theorem G_pckUpd {sc z} {s : Sys} {B g P} {i c c' ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hg : c'.wal.guard_held = c.wal.guard_held) (hr : c'.wal.restart_held = c.wal.restart_held)
    (hck : ∀ k j, PckInv s k j c → PckInv s k j c') :
    G sc z (s.updConn i fun k => { k with job := .pck c' ret }) B g P := by
  obtain ⟨hown, hret, -⟩ := pck_job hG hi hw hj
  exact G_upd hG hi hw hown (fun t ht => ht) hret (fun k j h => by rw [hj] at h; exact hck k j h)
    (by rw [hj]; exact hg) (by rw [hj]; exact hr)

/-- The facts of the core after the `SyncDb` effect that it emits at `Start`
or `AwaitTruncateDb`. -/
theorem pck_sync_inv {s : Sys} {k j : Nat} {ph cfg w r} (h : PckInv s k j ⟨ph, cfg, w, r⟩)
    (hgh : w.guard_held = true) (hph : ph = .Start ∨ ph = .AwaitTruncateDb) (hkj : k ≤ j) :
    PckInv s j j ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ ∧ PckInv s k k ⟨.AwaitSyncDb, cfg, w, some .Err⟩ := by
  obtain ⟨a1, a2, -, -, -, a6⟩ := h
  obtain ⟨b1, -, -, b4, b5, -, -⟩ := a6 hgh
  have hph' : ph ≠ .AwaitTruncateWal ∧ ph ≠ .Finalize := by rcases hph with rfl | rfl <;> simp
  have hng : ¬ w.guard_held = false := by simp [hgh]
  refine ⟨⟨a1, a2, by simp, by simp, fun h => absurd h hng, fun _ => ⟨fun h => by simp at h,
      fun _ _ => (b1 hph).1, fun h => by simp at h,
      fun h => ⟨(b4 h).1, (b4 h).2.1, (b4 h).2.2.1, fun h' => by simp at h'⟩,
      fun h _ _ => b5 h hph'.1 hph'.2, fun h => by simp at h, fun h => by simp at h,
        fun h => by simp at h⟩⟩,
    ⟨a1, a2, by simp, by simp, fun h => absurd h hng, fun _ => ⟨fun h => by simp at h,
      fun _ h => by simp at h, fun h => by simp at h,
      fun h => ⟨(b4 h).1, (b4 h).2.1, (b4 h).2.2.1, fun h' => by simp at h'⟩,
      fun h _ _ => b5 h hph'.1 hph'.2, fun h => by simp at h, fun h => by simp at h,
        fun h => by simp at h⟩⟩⟩

/-- The `SyncDb` effect: the durable database file then holds the page cache. -/
theorem G_pckSync {sc z} {s : Sys} {B g P} {i c ret cfg w} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hgh : c.wal.guard_held = true) (hgw : w.guard_held = c.wal.guard_held)
    (hrw : w.restart_held = c.wal.restart_held)
    (he : PagerCkptCore.step_once pagerCkInst c s.ck =
      ok (some (.Emit .SyncDb), ⟨.AwaitSyncDb, cfg, w, none⟩, s.ck))
    (hinv : ∀ k j, k ≤ j → PckInv s k j c →
      PckInv s j j ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ ∧ PckInv s k k ⟨.AwaitSyncDb, cfg, w, some .Err⟩) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨hown, hret, k, j, d1, d2, d3, d4, d5, hinv0⟩ := pck_job hG hi hw hj
  obtain ⟨hok, herr⟩ := hinv k j d2 hinv0
  intro x hx
  simp only [pckStep, he, Result.match.ok, setCk_ck, completeP_none, List.mem_append,
    List.mem_singleton] at hx
  have hl1 : (s.dbDur.zipWith (fun d v => v.getD d) s.dbVol).length = s.dbDur.length := by
    simp [List.length_zipWith, hG.vlen]
  rcases hx with rfl | hx
  · refine ⟨B, g, P, G_pckDb hG hi hw hown hret hj hgh hgw hrw _ _ s.errs s.nbackfill
      (by rw [hl1]; simp [hG.vlen]) ⟨j, j, le_trans d1 d2, le_refl _, d3, d5, ?_, hok⟩⟩
    show merge (merge s.dbDur s.dbVol) _ = _
    rw [merge_none _ _ (by simp only [merge]; rw [hl1, hG.vlen]), d5]
  · by_cases hlt : s.errs > 0
    · rw [ite_cond_eq_true _ _ (eq_true hlt), List.mem_singleton] at hx
      subst hx
      refine ⟨B, g, P, G_pckDb hG hi hw hown hret hj hgh hgw hrw _ _ (s.errs - 1) s.nbackfill
        (by simp [hG.vlen]) ⟨k, k, d1, le_refl _, le_trans d2 d3, d4, ?_, herr⟩⟩
      rw [merge_none _ _ hG.vlen.symm, d4]
    · rw [ite_cond_eq_false _ _ (eq_false hlt)] at hx; cases hx

/-- A failed effect: the core releases the guard and the read slots. -/
theorem G_pckErr {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hgh : c.wal.guard_held = true)
    (he : ∃ c', PagerCkptCore.step_once pagerCkInst c s.ck =
      ok (some (.Failed .Io), c', releaseGuard (unlockRestart s.ck))) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨hown, hret, -⟩ := pck_job hG hi hw hj
  obtain ⟨c', e⟩ := he
  intro x hx
  simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
  subst hx
  exact ⟨B, g, P, G_pckFail false hG hi hw hown hret (by rw [hj]; exact hgh)⟩

theorem G_pck_start {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .Start) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨-, -, k, j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp
  subst hp
  have a1 : cfg.sync_off = false := hinv.1
  cases hgh : w.guard_held
  · obtain ⟨hbf, -, htr, -⟩ := hinv.2.2.2.2.1 hgh
    have hbf' : w.backfilled = 0#u64 := by scalar_tac
    have e : PagerCkptCore.step_once pagerCkInst ⟨.Start, cfg, w, res⟩ s.ck =
        ok (none, ⟨.Finalize, cfg, w, res⟩, s.ck) := by
      simp [PagerCkptCore.step_once, is_truncate_eq, htr, hbf']
    intro x hx
    simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck] at hx
    subst hx
    refine ⟨B, g, P, G_pckUpd hG hi hw hj rfl rfl fun k j h => ?_⟩
    obtain ⟨a1, a2, -, -, a5, -⟩ := h
    refine ⟨a1, a2, by simp, by simp, fun h => ?_, fun h => ?_⟩
    · obtain ⟨b1, b2, b3, -⟩ := a5 h; exact ⟨b1, b2, b3, .inr rfl⟩
    · have h' : w.guard_held = true := h
      rw [h'] at hgh; cases hgh
  · obtain ⟨b1, -, -, b4, b5, -, b7, -⟩ := hinv.2.2.2.2.2 hgh
    have hres : res = none := b7 (.inl rfl)
    subst hres
    by_cases hT : isTrunc cfg.mode = true ∧ w.wal_max = w.total
    · have e : PagerCkptCore.step_once pagerCkInst ⟨.Start, cfg, w, none⟩ s.ck =
          ok (some (.Emit .TruncateDb), ⟨.AwaitTruncateDb, cfg, w, none⟩, s.ck) := by
        simp [PagerCkptCore.step_once, PagerCkptCore.emit, is_truncate_eq, hT.1, hT.2]
      intro x hx
      simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck, completeP_none] at hx
      subst hx
      refine ⟨B, g, P, G_pckUpd hG hi hw hj rfl rfl fun k j h => ?_⟩
      obtain ⟨a1, a2, -, -, -, a6⟩ := h
      obtain ⟨b1, -, -, b4, b5, -, -⟩ := a6 hgh
      refine ⟨a1, a2, by simp, by simp, fun h => ?_, fun _ => ⟨fun _ => b1 (.inl rfl),
        fun h => by simp at h, fun h => by simp at h,
        fun h => ⟨(b4 h).1, (b4 h).2.1, (b4 h).2.2.1, fun h' => by simp at h'⟩,
        fun h _ _ => b5 h (by simp) (by simp), fun h => by simp at h, fun h => by simp at h,
        fun h => by simp at h⟩⟩
      have h' : w.guard_held = false := h
      rw [h'] at hgh; cases hgh
    · have hT' : isTrunc cfg.mode = true → w.wal_max ≠ w.total := fun a b => hT ⟨a, b⟩
      by_cases hb : w.backfilled.val = 0
      · have hbf' : w.backfilled = 0#u64 := by scalar_tac
        have e : PagerCkptCore.step_once pagerCkInst ⟨.Start, cfg, w, none⟩ s.ck =
            ok (none, ⟨.Finalize, cfg, w, none⟩, s.ck) := by
          cases ht : isTrunc cfg.mode
          · simp [PagerCkptCore.step_once, is_truncate_eq, ht, hbf']
          · simp [PagerCkptCore.step_once, is_truncate_eq, ht, hbf', hT' ht]
        intro x hx
        simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck] at hx
        subst hx
        exact ⟨B, g, P, G_pckUpd hG hi hw hj rfl rfl fun k j h =>
          pckInv_after h hgh (.inr rfl) (((h.2.2.2.2.2 hgh).1 (.inl rfl)).2 hb)
            (fun _ h => by cases h) (fun h => by cases h)⟩
      · have hbf' : w.backfilled ≠ 0#u64 := by intro h; apply hb; scalar_tac
        have e : PagerCkptCore.step_once pagerCkInst ⟨.Start, cfg, w, none⟩ s.ck =
            ok (some (.Emit .SyncDb), ⟨.AwaitSyncDb, cfg, w, none⟩, s.ck) := by
          cases ht : isTrunc cfg.mode
          · simp [PagerCkptCore.step_once, PagerCkptCore.emit, is_truncate_eq, ht, hbf', a1]
          · simp [PagerCkptCore.step_once, PagerCkptCore.emit, is_truncate_eq, ht, hbf', a1, hT' ht]
        exact G_pckSync hG hi hw hj hgh rfl rfl e fun k j hkj h => pck_sync_inv h hgh (.inl rfl) hkj

theorem G_pck_truncDb {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitTruncateDb) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨-, -, k, j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  have hgh := pckInv_guard hinv (by rw [hp]; simp) (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp hgh
  subst hp
  have a1 : cfg.sync_off = false := hinv.1
  rcases res with _ | _ | _
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitTruncateDb, cfg, w, none⟩ s.ck = fail .panic := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    intro x hx
    simp only [pckStep, e, Result.match.fail, List.mem_singleton] at hx
    subst hx; exact ⟨B, g, P, hG⟩
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitTruncateDb, cfg, w, some .Ok⟩ s.ck =
        ok (some (.Emit .SyncDb), ⟨.AwaitSyncDb, cfg, w, none⟩, s.ck) := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, PagerCkptCore.emit, a1]
    exact G_pckSync hG hi hw hj hgh rfl rfl e fun k j hkj h => pck_sync_inv h hgh (.inr rfl) hkj
  · exact G_pckErr hG hi hw hj hgh (by
      cases hrh : w.restart_held <;>
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.fail_with, pagerCkInst, hrh, hgh, unlockRestart_idem])

theorem G_pck_syncDb {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitSyncDb) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨-, -, k, j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  have hgh := pckInv_guard hinv (by rw [hp]; simp) (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp hgh
  subst hp
  have a1 : cfg.sync_off = false := hinv.1
  rcases res with _ | _ | _
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitSyncDb, cfg, w, none⟩ s.ck = fail .panic := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    intro x hx
    simp only [pckStep, e, Result.match.fail, List.mem_singleton] at hx
    subst hx; exact ⟨B, g, P, hG⟩
  · have b2 : ∀ k j, PckInv s k j ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ → w.total.val ≤ k :=
      fun k j h => (h.2.2.2.2.2 hgh).2.1 rfl rfl
    by_cases hpp : w.backfilled.val ≠ 0 ∧ restarts cfg.mode = false
    · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ s.ck =
          ok (some (.Emit (.PublishProof w.total)), ⟨.AwaitProof, cfg, w, none⟩, s.ck) := by
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.emit, restarts_log_eq, hpp.1, hpp.2]
      intro x hx
      simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck, completeP_none] at hx
      subst hx
      refine ⟨B, g, P, G_pckUpd hG hi hw hj rfl rfl fun k j h => ?_⟩
      have hk := b2 k j h
      obtain ⟨a1, a2, -, -, -, a6⟩ := h
      obtain ⟨-, -, -, b4, b5, -, -⟩ := a6 hgh
      refine ⟨a1, a2, by simp, by simp, fun h => ?_, fun _ => ⟨fun h => by simp at h,
        fun h => by simp at h, fun _ => hk,
        fun h => ⟨(b4 h).1, (b4 h).2.1, (b4 h).2.2.1, fun h' => by simp at h'⟩,
        fun h _ _ => b5 h (by simp) (by simp), fun h => by simp at h, fun h => by simp at h,
        fun h => by simp at h⟩⟩
      have h' : w.guard_held = false := h
      rw [h'] at hgh; cases hgh
    · have fin : ∀ q, (q = .TruncateWal ∨ q = .Finalize) →
          (q = .TruncateWal → isTrunc cfg.mode = true) →
          PagerCkptCore.step_once pagerCkInst ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ s.ck =
            ok (none, ⟨q, cfg, w, none⟩, s.ck) →
          ∀ x ∈ pckStep s i ⟨.AwaitSyncDb, cfg, w, some .Ok⟩ ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
        intro q hq htr e x hx
        simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck] at hx
        subst hx
        exact ⟨B, g, P, G_pckUpd hG hi hw hj rfl rfl fun k j h => pckInv_after h hgh hq (b2 k j h)
          (fun hr _ => (h.2.2.2.2.2 hgh).2.2.2.2.1 hr (by simp) (by simp)) htr⟩
      have hbr : w.backfilled = 0#u64 ∨ restarts cfg.mode = true := by
        rcases not_and_or.mp hpp with h | h
        · left; have : w.backfilled.val = 0 := by simpa using h
          scalar_tac
        · right; simpa using h
      cases ht : isTrunc cfg.mode
      · refine fin .Finalize (.inr rfl) (fun h => by cases h) ?_
        rcases hbr with h | h
        · simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
            core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq, ht, h]
        · by_cases hb : 0#u64 < w.backfilled <;>
            simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
              core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq,
              restarts_log_eq, ht, h, hb]
      · refine fin .TruncateWal (.inl rfl) (fun _ => ht) ?_
        rcases hbr with h | h
        · simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
            core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq, ht, h]
        · by_cases hb : 0#u64 < w.backfilled <;>
            simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
              core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq,
              restarts_log_eq, ht, h, hb]
  · exact G_pckErr hG hi hw hj hgh (by
      cases hrh : w.restart_held <;>
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.fail_with, pagerCkInst, hrh, hgh, unlockRestart_idem])

theorem G_pck_proof {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitProof) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨-, -, k, j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  have hgh := pckInv_guard hinv (by rw [hp]; simp) (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp hgh
  subst hp
  have a1 : cfg.sync_off = false := hinv.1
  rcases res with _ | _ | _
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitProof, cfg, w, none⟩ s.ck = fail .panic := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    intro x hx
    simp only [pckStep, e, Result.match.fail, List.mem_singleton] at hx
    subst hx; exact ⟨B, g, P, hG⟩
  · obtain ⟨hown, hret, k, j, d1, d2, d3, d4, d5, hinv⟩ := pck_job hG hi hw hj
    have b3 : w.total.val ≤ k := (hinv.2.2.2.2.2 hgh).2.2.1 rfl
    by_cases hc : w.total.val ≤ w.wal_max.val ∧ s.nbackfill ≤ w.total.val ∧
        w.total.val ≤ s.maxFrame.val
    · have fin : ∀ q, (q = .TruncateWal ∨ q = .Finalize) →
          (q = .TruncateWal → isTrunc cfg.mode = true) →
          PagerCkptCore.step_once pagerCkInst ⟨.AwaitProof, cfg, w, some .Ok⟩ s.ck =
            ok (none, ⟨q, cfg, w, none⟩,
              ⟨s.maxFrame, w.total.val, s.writer, s.ckptLock, s.ckW, s.marks, s.slotW⟩) →
          ∀ x ∈ pckStep s i ⟨.AwaitProof, cfg, w, some .Ok⟩ ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
        intro q hq htr e x hx
        simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
        subst hx
        have := G_pckDb (c' := ⟨q, cfg, w, none⟩) hG hi hw hown hret hj hgh rfl rfl s.dbDur s.dbVol
          s.errs w.total.val
          hG.vlen ⟨k, j, b3, d2, d3, d4, d5, pckInv_after hinv hgh hq b3
            (fun hr _ => (hinv.2.2.2.2.2 hgh).2.2.2.2.1 hr (by simp) (by simp)) htr⟩
        exact ⟨B, g, P, this⟩
      cases ht : isTrunc cfg.mode
      · refine fin .Finalize (.inr rfl) (fun h => by cases h) ?_
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq, ht, pagerCkInst,
          Sys.ck, massert, hc.1, hc.2.1, hc.2.2]
      · refine fin .TruncateWal (.inl rfl) (fun _ => ht) ?_
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.after_publish, is_truncate_eq, ht, pagerCkInst,
          Sys.ck, massert, hc.1, hc.2.1, hc.2.2]
    · have e : ∃ er, PagerCkptCore.step_once pagerCkInst ⟨.AwaitProof, cfg, w, some .Ok⟩ s.ck =
          fail er := by
        by_cases hm : w.total.val ≤ w.wal_max.val
        · have h : ¬(s.nbackfill ≤ w.total.val ∧ w.total.val ≤ s.maxFrame.val) := fun h => hc ⟨hm, h⟩
          refine ⟨.panic, ?_⟩
          rcases not_and_or.mp h with h | h <;>
            simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
              core.option.Option.expect, pagerCkInst, Sys.ck, massert, hm, h]
        · exact ⟨.assertionFailure, by
            simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
              core.option.Option.expect, massert, hm]⟩
      obtain ⟨er, e⟩ := e
      intro x hx
      simp only [pckStep, e, Result.match.fail, List.mem_singleton] at hx
      subst hx; exact ⟨B, g, P, hG⟩
  · exact G_pckErr hG hi hw hj hgh (by
      cases hrh : w.restart_held <;>
        simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
          core.option.Option.expect, PagerCkptCore.fail_with, pagerCkInst, hrh, hgh, unlockRestart_idem])

/-- The database file holds all frames of `P` when the indices of `G.db`
reach `mf s`. -/
theorem db_full {sc z} {s : Sys} {B g P} {k j : Nat} (hG : G sc z s B g P) (hk : k = mf s)
    (hj : j = mf s) (d4 : s.dbDur = applyC ((flat P).take k) (applyTxs z B))
    (d5 : merge s.dbDur s.dbVol = applyC ((flat P).take j) (applyTxs z B)) :
    s.dbDur = applyTxs z (B ++ P) ∧ merge s.dbDur s.dbVol = applyTxs z (B ++ P) := by
  have htk : (flat P).take (mf s) = flat P := by rw [← hG.lenP, List.take_length]
  rw [hk, htk, applyC_flat, ← applyTxs_append] at d4
  rw [hj, htk, applyC_flat, ← applyTxs_append] at d5
  exact ⟨d4, d5⟩

/-- The end of a checkpoint after a restart step of the same connection. -/
theorem ckptEnd_restart (s : Sys) (i : Nat) (ret : Option (Tx × CommitCore)) (ok : Bool)
    (K0 K : CkSh) (J : Job) :
    ckptEnd (((s.setCk K0).updConn i fun k => { k with job := J }).setCk K) i ret ok =
      ckptEnd (s.setCk K) i ret ok := by
  unfold ckptEnd
  rw [show ((s.setCk K0).updConn i fun k => { k with job := J }).setCk K =
      (s.setCk K).updConn i (fun k => { k with job := J }) by cases s; rfl, upd_upd]
  rfl

/-- The restart of the WAL (`finish_restart`) by the checkpoint of `i` starts a
new WAL generation: `B ++ P` moves to the earlier generations. The checkpoint
holds the guard, and the database file holds all frames of the WAL. `J` is the
new job of `i`, and `wl` is the WAL after the step: as it was or truncated. -/
theorem G_restart {sc z} {s : Sys} {B g P} {i : Nat} {J : Job} {wl : List Frame}
    (hG : G sc z s B g P) (hi : i < s.conns.length) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hJ : NJ (B ++ P) [] J) (hg : guardOf (s.conn i).job = true) (hgJ : guardOf J = true)
    (hrJ : restartOf J = false) (hcw : s.ckW = true)
    (hd : s.dbDur = applyTxs z (B ++ P)) (hv : merge s.dbDur s.dbVol = applyTxs z (B ++ P))
    (hinv : ∀ s' : Sys, CkJ s' 0 0 J) (hwl : wl = s.wal ∨ wl = []) :
    G sc z (({ s.setCk (unlockRestart (applyRestart s.ck)) with wal := wl }).updConn i
      fun k => { k with job := J }) (B ++ P) s.seq [] := by
  have hwn : s.writer = none := (hG.guard.ckw hcw).2
  let f : Conn → Conn := fun k => { k with job := J }
  let s1 : Sys := { s.setCk (unlockRestart (applyRestart s.ck)) with wal := wl }
  have hc : ∀ n, n ≠ i → (s1.updConn i f).conn n = s.conn n := fun n h => conn_upd_ne s1 i n f h
  have hci : (s1.updConn i f).conn i = f (s.conn i) := conn_upd_self s1 i f hi
  have hl : (s1.updConn i f).conns.length = s.conns.length := length_upd s1 i f
  have hm0 : mf (s1.updConn i f) = 0 := by
    show (u64 0).val = 0
    rfl
  have hoth := guard_others hG.guard hi hg
  have hro : ∀ n < s.conns.length, n ≠ i → restartOf (s.conn n).job = false := fun n hn hni => by
    cases e : restartOf (s.conn n).job
    · rfl
    · have := hG.guard.rst n hn e; rw [hoth n hn hni] at this; exact absurd this (by simp)
  have hgj : ∀ n, guardOf ((s1.updConn i f).conn n).job = guardOf (s.conn n).job := fun n => by
    by_cases hni : n = i
    · subst hni; rw [hci]; exact hgJ.trans hg.symm
    · rw [hc n hni]
  have hrj : ∀ n < s.conns.length, restartOf ((s1.updConn i f).conn n).job = false := fun n hn => by
    by_cases hni : n = i
    · subst hni; rw [hci]; exact hrJ
    · rw [hc n hni]; exact hro n hn hni
  have hwal : ∀ x ∈ wl, x.prev < x.seq ∧ x.seq ≤ s.seq := by
    rcases hwl with h | h <;> rw [h]
    · exact hG.seqs.1
    · simp
  obtain ⟨k0, j0, -, -, -, -, -, d6⟩ := hG.db
  refine
    { pin := fun t ht => hG.pin t (by simpa using ht)
      lenP := by rw [hm0]; simp [flat]
      leM := by rw [hm0]; exact Nat.zero_le _
      shape := by rw [hm0]; simp [flat]
      link := by rw [hm0]; simp [linked]
      dur := by rw [hm0]; simp
      seqs := ⟨hwal, le_refl _⟩
      gen := by rw [hm0]; simp
      wnew := fun w hw' => by
        have : s.writer = some w := hw'
        rw [hwn] at this; cases this
      wr := by rw [List.append_nil]; exact hG.wr
      vlen := hG.vlen
      db := ⟨0, 0, le_refl _, le_refl _, Nat.zero_le _, hd, hv, fun n hn => ?_⟩
      ack := fun a ha => by rw [List.append_nil]; exact hG.ack a ha
      tail := ?_
      scr := ?_
      idle := fun _ hsf => ?_
      wtr := fun w hw' => by
        have : s.writer = some w := hw'
        rw [hwn] at this; cases this
      oth := ?_
      ops := ?_
      guard := ?_ }
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni; rw [hci]; exact hinv _
    · rw [hc n hni]; exact (d6 n hn).of_noguard (hoth n hn hni)
  · rcases hwl with h | h
    · obtain ⟨L, Y, B1, Q, a, b, c, d, e, f', -, y⟩ := hG.tail
      have ht : TI sc s (B ++ P) s.seq [] :=
        ⟨L, Y, B1, Q, by rw [List.append_nil]; exact a, b, c, d, e, f',
          .inr ⟨rfl, fun x hx => (hG.seqs.1 x (List.mem_of_mem_take hx)).2⟩,
          by rw [List.append_nil]; exact y⟩
      exact ht.congr h (List.prefix_refl _)
    · subst h
      refine ⟨0, [], B ++ P, [], rfl, ?_, ?_, ?_, ?_, ?_, .inl rfl, .inl (by simp)⟩ <;>
        simp [flat, linked, Sys.updConn]
  · intro n hn t ht
    rw [hl] at hn
    by_cases hni : n = i
    · subst hni; rw [hci] at ht; exact hG.scr n hn t ht
    · rw [hc n hni] at ht; exact hG.scr n hn t ht
  · obtain ⟨A, J', -, -, -, -, -, hwr⟩ := hG.idle hwn hsf
    refine ⟨[], wl, rfl, by simp [flat], by simp [linked], by simp, fun x hx => (hwal x hx).2, ?_⟩
    simp only [List.append_nil] at hwr ⊢
    exact hwr
  · intro n hn _
    rw [hl] at hn
    show NJ _ _ _
    by_cases hni : n = i
    · subst hni; rw [hci]; exact hJ
    · rw [hc n hni]
      exact NJ.congr (hG.oth n hn (by rw [hwn]; simp)) (fun t ht => by simpa using ht)
  · refine ⟨hG.ops.1, fun op hop => ?_⟩
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨by rw [hl]; exact a, .inr ⟨by show s.writer ≠ _; rw [hwn]; simp, ?_⟩⟩
    rcases b with ⟨b1, -⟩ | ⟨-, c, r, hj⟩
    · rw [hwn] at b1; cases b1
    · exact ⟨c, r, by rw [hc _ (hown op hop)]; exact hj⟩
  · refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
    · show s.ckptLock = true ↔ _
      rw [hG.guard.lock, hl]
      exact ⟨fun ⟨n, hn, h⟩ => ⟨n, hn, (hgj n).trans h⟩, fun ⟨n, hn, h⟩ => ⟨n, hn, (hgj n).symm.trans h⟩⟩
    · intro n hn n' hn' a b
      rw [hl] at hn hn'; rw [hgj] at a b
      exact hG.guard.one n hn n' hn' a b
    · intro n hn a
      rw [hl] at hn; rw [hrj n hn] at a; cases a
    · intro n _
      show (unlockRestart (applyRestart s.ck)).slotW.getD n false = false
      rw [unlockRestart_getD]
      split_ifs with h0
      · subst h0; exact hG.guard.slots 0 (.inl rfl)
      · rfl
    · intro _; exact ⟨(hG.guard.ckw hcw).1, hwn⟩
    · exact ⟨(unlockRestart_len _).trans hG.guard.len.1, by show (unlockRestart (applyRestart s.ck)).marks.length = 5; rfl⟩

theorem G_pck_truncWal {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .TruncateWal) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨hown, hret, k, j, d1, d2, d3, d4, d5, hinv⟩ := pck_job hG hi hw hj
  have hgh := pckInv_guard hinv (by rw [hp]; simp) (by rw [hp]; simp)
  obtain ⟨a1, a2, -, -, -, a6⟩ := hinv
  obtain ⟨-, -, -, b4, -, -, b7, b8⟩ := a6 hgh
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp hgh b4 b7 b8
  subst hp
  have hrh : w.restart_held = true := b8 rfl
  have hres : res = none := b7 (.inr rfl)
  subst hres
  obtain ⟨hmf, hcw, -, hk⟩ := b4 hrh
  have hk' := hk (.inl rfl)
  obtain ⟨hd, hv⟩ := db_full hG (by omega) (by omega) d4 d5
  have e : PagerCkptCore.step_once pagerCkInst ⟨.TruncateWal, cfg, w, none⟩ s.ck =
      ok (some (.Emit .TruncateWal), ⟨.AwaitTruncateWal, cfg, { w with restart_held := false }, none⟩,
        unlockRestart (applyRestart s.ck)) := by
    simp [PagerCkptCore.step_once, PagerCkptCore.finish_restart, PagerCkptCore.emit, pagerCkInst,
      wal_checkpoint.finish_restart, restartInst, hrh]
  intro x hx
  simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
  subst hx
  simp only [completeP_none]
  refine ⟨B ++ P, s.seq, [], G_restart hG hi hown (RetOk.congr hret fun t ht => by simpa using ht)
    (by rw [hj]; exact hgh) hgh rfl hcw hd hv (fun _ => ?_) (.inr rfl)⟩
  refine ⟨a1, a2, by simp, by simp, fun h => ?_, fun _ => ⟨fun h => by simp at h,
    fun h => by simp at h, fun h => by simp at h, fun h => by simp at h, fun _ h => absurd rfl h,
    fun _ => rfl, fun h => by simp at h, fun h => by simp at h⟩⟩
  have h' : w.guard_held = false := h
  rw [h'] at hgh; cases hgh

theorem G_pck_awaitTruncWal {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .AwaitTruncateWal) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨hown, hret, k, j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  obtain ⟨a1, a2, -, -, a5, a6⟩ := hinv
  have hgh : c.wal.guard_held = true := by
    cases e : c.wal.guard_held
    · rcases (a5 e).2.2.2 with h | h <;> rw [hp] at h <;> cases h
    · rfl
  obtain ⟨-, -, -, -, -, hrh0, -⟩ := a6 hgh
  have hrh1 := hrh0 hp
  rcases c with ⟨ph, cfg, w, res⟩
  have hrh : w.restart_held = false := hrh1
  replace hgh : w.guard_held = true := hgh
  simp only at hp
  subst hp
  intro x hx
  refine ⟨B, g, P, ?_⟩
  rcases res with _ | _ | _
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitTruncateWal, cfg, w, none⟩ s.ck = fail .panic := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [pckStep, e, Result.match.fail, List.mem_singleton] at hx
    subst hx; exact hG
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitTruncateWal, cfg, w, some .Ok⟩ s.ck =
        ok (none, ⟨.Finalize, cfg, w, none⟩, s.ck) := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect]
    simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck] at hx
    subst hx
    refine G_upd hG hi hw hown (fun t ht => ht) hret ?_ (by rw [hj]; rfl) (by rw [hj]; rfl)
    intro k j h
    rw [hj] at h
    obtain ⟨a1, a2, -, -, -, a6⟩ := h
    refine ⟨a1, a2, by simp, by simp, fun h => ?_, fun _ => ?_⟩
    · have h' : w.guard_held = false := h
      rw [h'] at hgh; cases hgh
    refine ⟨fun h => by simp at h, fun h => by simp at h, fun h => by simp at h,
      fun h => ?_, fun _ _ h => absurd rfl h, fun h => by simp at h, fun h => by simp at h,
      fun h => by simp at h⟩
    have h' : w.restart_held = true := h
    rw [h'] at hrh; cases hrh
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.AwaitTruncateWal, cfg, w, some .Err⟩ s.ck =
        ok (some (.Failed .Io), ⟨.Failed, cfg, { w with restart_held := false, guard_held := false }, none⟩,
          releaseGuard (unlockRestart s.ck)) := by
      simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
        core.option.Option.expect, PagerCkptCore.fail_with, pagerCkInst, hrh, hgh]
    simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
    subst hx
    exact G_pckFail false hG hi hw hown hret (by rw [hj]; exact hgh)

theorem G_pck_finalize {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret)
    (hp : c.phase = .Finalize) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  obtain ⟨hown, hret, k, j, d1, d2, d3, d4, d5, hinv⟩ := pck_job hG hi hw hj
  obtain ⟨a1, a2, -, -, a5, a6⟩ := hinv
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hp a5 a6
  subst hp
  intro x hx
  cases hgh : w.guard_held
  · have hrh : w.restart_held = false := (a5 hgh).2.1
    have e : PagerCkptCore.step_once pagerCkInst ⟨.Finalize, cfg, w, res⟩ s.ck =
        ok (some .Done, ⟨.Done, cfg, w, res⟩, s.ck) := by
      simp [PagerCkptCore.step_once, PagerCkptCore.finish_restart, hrh, hgh]
    simp only [pckStep, e, Result.match.ok, List.mem_singleton, setCk_ck] at hx
    subst hx
    refine ⟨B, g, P, G_upd hG hi hw hown (fun t ht => ht) ?_ ?_ ?_ ?_⟩
    · rcases hret with rfl | ⟨tx, rg, pg, htx, rfl⟩
      · exact True.intro
      · exact ⟨htx, rfl, rfl, by rw [complete_none _ rfl]; exact .d2 _ _ _⟩
    · intro k j _; rcases ret with _ | ⟨tx, core⟩ <;> exact True.intro
    · rw [hj]; rcases ret with _ | ⟨tx, core⟩ <;> simp [guardOf, hgh]
    · rw [hj]; rcases ret with _ | ⟨tx, core⟩ <;> simp [restartOf, hrh]
  cases hrh : w.restart_held
  · have e : PagerCkptCore.step_once pagerCkInst ⟨.Finalize, cfg, w, res⟩ s.ck =
        ok (some .Done, ⟨.Done, cfg, { w with guard_held := false }, res⟩,
          releaseGuard (unlockRestart s.ck)) := by
      simp [PagerCkptCore.step_once, PagerCkptCore.finish_restart, pagerCkInst, hrh, hgh]
    simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
    subst hx
    exact ⟨B, g, P, G_pckFail true hG hi hw hown hret (by rw [hj]; exact hgh)⟩
  obtain ⟨-, -, -, b4, -⟩ := a6 hgh
  obtain ⟨hmf, hcw, -, hk⟩ := b4 hrh
  have hk' := hk (.inr rfl)
  obtain ⟨hd, hv⟩ := db_full hG (by omega) (by omega) d4 d5
  have e : PagerCkptCore.step_once pagerCkInst ⟨.Finalize, cfg, w, res⟩ s.ck =
      ok (some .Done, ⟨.Done, cfg, { w with restart_held := false, guard_held := false }, res⟩,
        releaseGuard (unlockRestart (unlockRestart (applyRestart s.ck)))) := by
    simp [PagerCkptCore.step_once, PagerCkptCore.finish_restart, pagerCkInst,
      wal_checkpoint.finish_restart, restartInst, hrh, hgh]
  simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
  subst hx
  let c1 : PagerCkptCore := ⟨.Finalize, cfg, { w with restart_held := false }, res⟩
  have hG1 := G_restart (J := .pck c1 ret) (wl := s.wal) hG hi hown
    (RetOk.congr hret fun t ht => by simpa using ht) (by rw [hj]; exact hgh) hgh rfl hcw hd hv
    (fun _ => ?_) (.inl rfl)
  · have hc1 := conn_upd_self ({ s.setCk (unlockRestart (applyRestart s.ck)) with wal := s.wal }) i
      (fun k => { k with job := .pck c1 ret }) hi
    have := G_pckFail true hG1 (by rw [length_upd]; exact hi) hw hown
      (RetOk.congr hret fun t ht => by simpa using ht) (by rw [hc1]; exact hgh)
    refine ⟨B ++ P, s.seq, [], ?_⟩
    show G sc z (ckptEnd (s.setCk (releaseGuard (unlockRestart (unlockRestart (applyRestart s.ck)))))
      i ret true) _ _ _
    rw [← ckptEnd_restart s i ret true (unlockRestart (applyRestart s.ck))
      (releaseGuard (unlockRestart (unlockRestart (applyRestart s.ck)))) (.pck c1 ret)]
    exact this
  refine ⟨a1, a2, by simp [c1], by simp [c1], fun h => ?_, fun _ => ⟨fun h => by simp [c1] at h,
    fun h => by simp [c1] at h, fun h => by simp [c1] at h, fun h => by simp [c1] at h,
    fun _ _ h => absurd rfl h, fun h => by simp [c1] at h, fun h => by simp [c1] at h,
    fun h => by simp [c1] at h⟩⟩
  have h' : w.guard_held = false := h
  rw [h'] at hgh; cases hgh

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

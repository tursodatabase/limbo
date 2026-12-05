import TursoProtocols.System.Model

/-! # The read-slot loops of the WAL checkpoint core on `CkSh`

`max_safe_frame` and `lock_restart` (protocols/src/wal_checkpoint.rs) loop over
read slots 1..4. These lemmas give their exact result on the shared state `CkSh`
of the system model. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.System.CkLoops

theorem usize_add_lit {x y z : Usize} (h : x.val + y.val = z.val) (hz : z.val < 2^32) :
    x + y = ok z := by
  have hb := UScalar.add_equiv x y
  have hn : 2^32 ≤ 2^UScalarTy.Usize.numBits := by
    simp [UScalarTy.numBits]; rcases System.Platform.numBits_eq with h | h <;> simp [h]
  have hn' : 2^32 ≤ 2^System.Platform.numBits := by
    rcases System.Platform.numBits_eq with h | h <;> simp [h]
  split at hb
  · rename_i r heq
    rw [Result.match.isOk] at heq
    rw [heq]; congr 1; apply UScalar.eq_of_val_eq; omega
  · simp at hb; omega
  · exact hb.elim

theorem add_1_1 : (1#usize + 1#usize) = ok 2#usize := usize_add_lit (by simp) (by simp)
theorem add_2_1 : (2#usize + 1#usize) = ok 3#usize := usize_add_lit (by simp) (by simp)
theorem add_3_1 : (3#usize + 1#usize) = ok 4#usize := usize_add_lit (by simp) (by simp)
theorem add_4_1 : (4#usize + 1#usize) = ok 5#usize := usize_add_lit (by simp) (by simp)

/-- The state after `lock_restart` takes read slots 1..4: the slots are
write-held and, because `restart_clears_marks` is true, their marks are unused. -/
def lockRestartSh (s : CkSh) : CkSh :=
  { s with slotW := s.slotW.mapIdx fun i b => if i == 0 then b else true,
           marks := s.marks.mapIdx fun i k => if i == 0 then k else wal_read.READMARK_NOT_USED }

theorem lock_restart_free (sh : CkSh) (hW : sh.slotW.length = 5) (hM : sh.marks.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false) :
    wal_checkpoint.lock_restart ckSlotsInst sh = ok (true, lockRestartSh sh) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws⟩ := sh
  match ws, hW, ks, hM with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _ =>
  have h1 := hfree 1 (by omega) (by omega)
  have h2 := hfree 2 (by omega) (by omega)
  have h3 := hfree 3 (by omega) (by omega)
  have h4 := hfree 4 (by omega) (by omega)
  simp at h1 h2 h3 h4
  subst h1 h2 h3 h4
  simp [wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0, ckSlotsInst]
  iterate 5
    rw [loop]
    simp [wal_checkpoint.lock_restart_loop0.body, slotsInst, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1]
  simp [lockRestartSh]

/-- Unfolds every `lock_restart` loop until the result is a value. -/
local macro "lr_unroll" : tactic => `(tactic| (
  simp [wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0, ckSlotsInst]
  repeat
    rw [loop]
    simp [wal_checkpoint.lock_restart_loop0.body, wal_checkpoint.lock_restart_loop0_loop0,
      wal_checkpoint.lock_restart_loop0_loop0.body, slotsInst, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1]))

/-- When slot `j` is the first of slots 1..4 that is write-held, `lock_restart`
fails. It unlocks the slots 1..j-1 that it took, so `slotW` does not change, but
it does not restore their marks: they stay unused. -/
theorem lock_restart_busy (sh : CkSh) (j : Nat) (hW : sh.slotW.length = 5)
    (hM : sh.marks.length = 5) (hj1 : 1 ≤ j) (hj5 : j < 5)
    (hbusy : sh.slotW.getD j false = true)
    (hfree : ∀ i, 1 ≤ i → i < j → sh.slotW.getD i false = false) :
    wal_checkpoint.lock_restart ckSlotsInst sh =
      ok (false, { sh with marks := sh.marks.mapIdx fun i k =>
        if 1 ≤ i && i < j then wal_read.READMARK_NOT_USED else k }) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws⟩ := sh
  match ws, hW, ks, hM with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _ =>
  simp at hbusy hfree
  obtain rfl | rfl | rfl | rfl : j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 := by omega
  · simp at hbusy; subst hbusy; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    simp at hbusy h1; subst hbusy h1; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    have h2 := hfree 2 (by omega) (by omega)
    simp at hbusy h1 h2; subst hbusy h1 h2; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    have h2 := hfree 2 (by omega) (by omega)
    have h3 := hfree 3 (by omega) (by omega)
    simp at hbusy h1 h2 h3; subst hbusy h1 h2 h3; lr_unroll

theorem set_getD_self {α} (l : List α) (i : Nat) (d : α) : l.set i (l.getD i d) = l := by
  induction l generalizing i with
  | nil => simp
  | cons b l ih => cases i <;> simp_all

theorem set_getD_false {l : List Bool} {i : Nat} (h : l.getD i false = false) :
    l.set i false = l := by
  conv => lhs; rw [← h]
  exact set_getD_self l i false

/-- The new mark of read slot `i` after `max_safe_frame` with limit `m` when the
checkpointer gets the slot: a mark below `m` becomes `m` in slot 1 and unused in
the other slots. -/
def msfMark (m : Std.U64) (i : Nat) (k : Std.U32) : Std.U32 :=
  if k.val < m.val then (if i = 1 then UScalar.cast .U32 m else wal_read.READMARK_NOT_USED)
  else k

/-- The marks after `max_safe_frame` with limit `m` when slots 1..4 are free. -/
def msfMarks (m : Std.U64) (l : List Std.U32) : List Std.U32 :=
  l.mapIdx fun i k => if i == 0 then k else msfMark m i k

/-- `max_safe_frame` updates the mark of read slot `i`. -/
def msfSet (m : Std.U64) (i : Nat) (l : List Std.U32) : List Std.U32 :=
  l.set i (msfMark m i (l.getD i wal_read.READMARK_NOT_USED))

theorem msf_body_free (sh : CkSh) (m : Std.U64) (idx : Usize) (hidx : idx.val < 5)
    (hfree : sh.slotW.getD idx.val false = false) :
    wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh m idx =
      (do let idx1 ← idx + 1#usize
          ok (.cont ({ sh with marks := msfSet m idx.val sh.marks }, m, idx1))) := by
  have hlt : idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
  have hc : ∀ k : Std.U32, (UScalar.cast .U64 k < m) ↔ k.val < m.val := by
    intro k; rw [UScalar.lt_equiv, U32.cast_U64_val_eq]
  have h1 : (idx = 1#usize) ↔ idx.val = 1 := by
    constructor
    · rintro rfl; rfl
    · intro h; apply UScalar.eq_of_val_eq; simp [h]
  simp only [wal_checkpoint.max_safe_frame_loop.body, hlt, ite_true, ckSlotsInst, slotsInst]
  simp only [lift, bind_ok, hc, h1, msfSet, msfMark]
  have hm := set_getD_self sh.marks idx.val wal_read.READMARK_NOT_USED
  generalize sh.marks.getD idx.val wal_read.READMARK_NOT_USED = k at hm
  have hs := set_getD_false hfree
  generalize idx + 1#usize = r
  simp only [List.getD_eq_getElem?_getD] at hfree
  by_cases hk : k.val < m.val
  · by_cases hi : idx.val = 1
    · simp only [hi] at hs hfree ⊢
      simp [hk, hfree, hs]
    · simp [hk, hi, hfree, hs]
  · simp [hk, hm]

theorem msf_loop_step {mf nb w cl cw ks ws} (m : Std.U64) (idx idx' : Usize) (hidx : idx.val < 5)
    (hfree : ws.getD idx.val false = false) (hadd : idx + 1#usize = ok idx') :
    loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (⟨mf, nb, w, cl, cw, ks, ws⟩, m, idx) =
      loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (⟨mf, nb, w, cl, cw, msfSet m idx.val ks, ws⟩, m, idx') := by
  rw [loop]; simp only [msf_body_free ⟨mf, nb, w, cl, cw, ks, ws⟩ m idx hidx hfree, hadd, bind_ok]

theorem max_safe_frame_free (sh : CkSh) (m : Std.U64) (hm : m.val ≤ 4294967295)
    (hM : sh.marks.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false) :
    wal_checkpoint.max_safe_frame ckSlotsInst sh m =
      ok (m, { sh with marks := msfMarks m sh.marks }) := by
  have hmax : m ≤ UScalar.cast .U64 core.num.U32.MAX := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq]; simp [U32.rMax]; omega
  obtain ⟨mf, nb, w, cl, cw, ks, ws⟩ := sh
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, bind_ok,
    massert, hmax, ite_true]
  rw [msf_loop_step _ 1#usize 2#usize (by simp) (hfree 1 (by omega) (by omega)) add_1_1,
    msf_loop_step _ 2#usize 3#usize (by simp) (hfree 2 (by omega) (by omega)) add_2_1,
    msf_loop_step _ 3#usize 4#usize (by simp) (hfree 3 (by omega) (by omega)) add_3_1,
    msf_loop_step _ 4#usize 5#usize (by simp) (hfree 4 (by omega) (by omega)) add_4_1]
  rw [loop]
  simp [wal_checkpoint.max_safe_frame_loop.body, wal_read.READ_SLOTS, ckSlotsInst]
  match ks, hM with
  | [k0, k1, k2, k3, k4], _ => simp [msfSet, msfMarks]

theorem usize_add_ok_val {x y z : Usize} (h : x + y = ok z) : z.val = x.val + y.val := by
  have hb := UScalar.add_equiv x y
  rw [h, Result.match.ok] at hb
  exact hb.2.1

theorem msf_body_cont {sh sh' : CkSh} {ms ms' : Std.U64} {idx idx' : Usize}
    (h : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx = ok (.cont (sh', ms', idx'))) :
    ms'.val ≤ ms.val ∧ idx'.val = idx.val + 1 ∧ idx.val < 5 := by
  have hlt : idx.val < 5 := by
    by_contra hn
    simp only [wal_checkpoint.max_safe_frame_loop.body, wal_read.READ_SLOTS] at h
    simp [hn] at h
  cases hadd : idx + 1#usize with
  | ret r =>
    have hr := usize_add_ok_val hadd
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)
    all_goals
      obtain ⟨_, rfl, rfl⟩ := h
      refine ⟨?_, by simp [hr], hlt⟩
      simp at * <;> omega
  | vis i k =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)
  | div =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)

theorem msf_body_done {sh sh' : CkSh} {ms ms' : Std.U64} {idx : Usize}
    (h : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx = ok (.done (sh', ms'))) :
    ms' = ms := by
  cases hadd : idx + 1#usize with
  | ret r =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm
  | vis i k =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm
  | div =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm

theorem msf_loop_le (n : Nat) : ∀ (sh sh' : CkSh) (ms r : Std.U64) (idx : Usize),
    5 - idx.val ≤ n →
    loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
      (sh, ms, idx) = ok (sh', r) → r.val ≤ ms.val := by
  induction n with
  | zero =>
    intro sh sh' ms r idx hn h
    rw [loop] at h
    cases hb : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx with
    | ret v =>
      simp only [hb, bind_ok] at h
      cases v with
      | cont p =>
        have := (msf_body_cont hb).2.2
        omega
      | done p =>
        obtain ⟨s2, m2⟩ := p
        have := msf_body_done hb
        simp at h
        obtain ⟨_, rfl⟩ := h
        simp [this]
    | vis i k => simp [hb] at h
    | div => simp [hb] at h
  | succ n ih =>
    intro sh sh' ms r idx hn h
    rw [loop] at h
    cases hb : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx with
    | ret v =>
      simp only [hb, bind_ok] at h
      cases v with
      | cont p =>
        obtain ⟨s2, m2, i2⟩ := p
        obtain ⟨hm, hi, hl⟩ := msf_body_cont hb
        have := ih s2 sh' m2 r i2 (by omega) h
        omega
      | done p =>
        obtain ⟨s2, m2⟩ := p
        have := msf_body_done hb
        simp at h
        obtain ⟨_, rfl⟩ := h
        simp [this]
    | vis i k => simp [hb] at h
    | div => simp [hb] at h

/-- The safe frame is never above the limit `m`. -/
theorem max_safe_frame_le {sh sh' : CkSh} {m r : Std.U64}
    (h : wal_checkpoint.max_safe_frame ckSlotsInst sh m = ok (r, sh')) : r.val ≤ m.val := by
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, bind_ok,
    massert] at h
  split at h
  · simp only [bind_ok] at h
    generalize hl : loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (sh, m, 1#usize) = res at h
    cases res with
    | ret v =>
      obtain ⟨s1, ms⟩ := v
      have := msf_loop_le 5 sh s1 m ms 1#usize (by omega) hl
      simp [ckSlotsInst] at h
      obtain ⟨rfl, _⟩ := h
      exact this
    | vis i k => simp at h
    | div => simp at h
  · simp at h

end TursoProtocols.System.CkLoops

import TursoProtocols.System.Durability

/-! # End-to-end durability of the system model with the WAL fsync gate

`durable_reach`: with `serialSync := true`, in every state that `succs`
reaches from `init`, a crash recovers the result of a prefix of the
transactions that wrote a commit frame, in write order, and the prefix holds
every acked transaction. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-! ## Recovery with a stop frame -/

theorem valid_stop : ∀ (p : Nat) (a : List Frame) (g : Frame) (b : List Frame),
    g.st ≠ .durable → (recover.valid (a ++ g :: b) p).length ≤ a.length := by
  intro p a
  induction a generalizing p with
  | nil => intro g b hg; simp [recover.valid, hg]
  | cons f a ih =>
    intro g b hg
    simp only [List.cons_append, recover.valid]
    split
    · simpa using ih _ g b hg
    · simp

/-- Recovery when the WAL holds `flat P ++ Y` up to `L`, linked and durable up
to the end of `P`, and the frame at `L` (if any) is not durable. -/
theorem recover_gen (s : Sys) (P : List Tx) (L : Nat) (Y : List Cnt) (z : List Nat)
    (hML : (flat P).length ≤ L) (hL : L ≤ s.wal.length)
    (hsh : (s.wal.take L).map cnt = flat P ++ Y) (hlk : linked 0 (s.wal.take L))
    (hdur : ∀ f ∈ s.wal.take (flat P).length, f.st = .durable)
    (hstop : ∀ h : L < s.wal.length, s.wal[L].st ≠ .durable)
    (hP : ∀ t ∈ P, t.pages ≠ [])
    (Q : Tx → Prop) (hY : (∀ x ∈ Y, x.2.2 = false) ∨ ∃ F, Y = segs F ∧ F.pages ≠ [] ∧ Q F)
    (hdb : applyC (flat P) s.dbDur = applyC (flat P) z) :
    recover s = applyTxs z P ∨ ∃ F, Q F ∧ recover s = applyTxs z (P ++ [F]) := by
  rw [recover_eq]
  have hl := congrArg List.length hsh
  simp only [List.length_map, List.length_take, List.length_append, Nat.min_eq_left hL] at hl
  generalize hMd : (flat P).length = M at hML hdur hl
  have eL : s.wal.take L = s.wal.take M ++ (s.wal.take L).drop M := by
    conv_lhs => rw [← List.take_append_drop M (s.wal.take L)]
    rw [List.take_take, Nat.min_eq_left hML]
  have hlink := hlk
  rw [eL, linked_append] at hlink
  have hv := valid_append 0 (s.wal.take M) (s.wal.drop M) hlink.1 hdur
  rw [List.take_append_drop] at hv
  have hge : M ≤ (recover.valid s.wal 0).length := by
    rw [hv]; simp; omega
  have hle : (recover.valid s.wal 0).length ≤ L := by
    by_cases hL' : L < s.wal.length
    · have e := List.take_append_drop L s.wal
      rw [List.drop_eq_getElem_cons hL'] at e
      have hb := valid_stop 0 (s.wal.take L) s.wal[L] (s.wal.drop (L + 1)) (hstop hL')
      rw [e] at hb
      simpa [Nat.min_eq_left (Nat.le_of_lt hL')] using hb
    · have := (valid_prefix s.wal 0).length_le; omega
  have hpre : recover.valid s.wal 0 = s.wal.take (recover.valid s.wal 0).length :=
    List.prefix_iff_eq_take.mp (valid_prefix s.wal 0)
  generalize hvv : (recover.valid s.wal 0).length = v at hpre hge hle
  obtain ⟨k, rfl⟩ : ∃ k, v = M + k := ⟨v - M, by omega⟩
  have hW : (s.wal.map cnt).take L = flat P ++ Y := by rw [← List.map_take]; exact hsh
  have hpm : (recover.valid s.wal 0).map cnt = flat P ++ Y.take k := by
    rw [hpre, List.map_take, ← Nat.min_eq_left hle, ← List.take_take, hW, List.take_append,
      List.take_of_length_le (by omega), hMd, Nat.add_sub_cancel_left]
  rw [hpm]
  have hfl := endsCommit_flat P hP
  by_cases hnc : ∀ x ∈ Y.take k, x.2.2 = false
  · left
    rw [cutC_append_nocommit _ _ hnc, cutC_ends _ hfl, List.take_left' rfl, hdb, applyC_flat]
  · rcases hY with hY | ⟨F, rfl, hF, hQ⟩
    · exact absurd (fun x hx => hY x (List.mem_of_mem_take hx)) hnc
    · right
      refine ⟨F, hQ, ?_⟩
      have hk : k = (segs F).length := by
        by_contra hne
        exact hnc (segs_take_nocommit F hF k (by omega))
      rw [hk, List.take_length, ← flat_snoc, cutC_ends _ (endsCommit_flat _ (by
        intro t ht; simp at ht; rcases ht with ht | rfl; exact hP t ht; exact hF)),
        List.take_length, flat_snoc, applyC_append, hdb, ← applyC_append, ← flat_snoc, applyC_flat]

/-! ## The database file -/

/-- The page-cache view of the database file. -/
def merge (d : List Nat) (v : List (Option Nat)) : List Nat := List.zipWith (fun d v => v.getD d) d v

theorem merge_set (d : List Nat) (v : List (Option Nat)) (h : d.length = v.length) (p x : Nat) :
    merge d (v.set p (some x)) = (merge d v).set p x := by
  apply List.ext_getElem
  · simp [merge]
  · intro i h1 h2
    simp only [merge, List.getElem_zipWith, List.getElem_set]
    split <;> simp

theorem merge_fold (fs : List Frame) : ∀ (d : List Nat) (v : List (Option Nat)), d.length = v.length →
    merge d (fs.foldl (fun db f => db.set f.page (some f.val)) v) = applyC (fs.map cnt) (merge d v) := by
  induction fs with
  | nil => intro d v _; rfl
  | cons f fs ih =>
    intro d v h
    rw [List.foldl_cons, ih d _ (by simp [h]), merge_set d v h]
    rfl

theorem merge_none (d : List Nat) (v : List (Option Nat)) (h : d.length = v.length) :
    merge d (v.map fun _ => none) = d := by
  apply List.ext_getElem <;> simp [merge, h]

/-! ## Writing frames -/

theorem lastSeq_eq (p : Nat) (l : List Frame) (h : 0 < l.length) :
    lastSeq p l = (l[l.length - 1]'(by omega)).seq := by
  simp [lastSeq, List.getLast?_eq_getElem?, List.getElem?_eq_getElem (show l.length - 1 < l.length by omega)]

theorem wf_aux (s : Sys) (a : Nat) (ps : List Nat) (v : Nat) (c : Bool) (ha : a ≤ s.wal.length) :
    ∀ m ≤ ps.length, ∃ nf : List Frame, nf.length = m ∧
      (List.range m).foldl (fun s j =>
        let pos := a + 1 + j
        let prev := if pos ≤ 1 then 0 else (s.wal.getD (pos - 2) writeFrames.default).seq
        let f : Frame := { page := ps.getD j 0, val := v, commit := c && j + 1 == ps.length,
                           seq := s.seq + 1, prev, st := .volatile }
        let wal := if pos - 1 < s.wal.length then s.wal.set (pos - 1) f else s.wal ++ [f]
        { s with wal, seq := s.seq + 1 }) s =
        { s with wal := s.wal.take a ++ nf ++ s.wal.drop (a + m), seq := s.seq + m } ∧
      nf.map cnt = (seg ps v c).take m ∧
      (linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) ∧
      ∀ f ∈ nf, f.st = .volatile := by
  have hta : (s.wal.take a).length = a := by simp; omega
  intro m
  induction m with
  | zero => intro _; exact ⟨[], rfl, by cases s; simp, by simp, by simp, by simp⟩
  | succ m ih =>
    intro hm
    obtain ⟨nf, hlen, hf, hc, hl, hv⟩ := ih (by omega)
    rw [List.range_succ, List.foldl_append, hf]
    simp only [List.foldl_cons, List.foldl_nil]
    have hA : (s.wal.take a ++ nf).length = a + m := by simp [hta, hlen]
    have hw : ∀ f : Frame, (if a + 1 + m - 1 < (s.wal.take a ++ nf ++ s.wal.drop (a + m)).length
        then (s.wal.take a ++ nf ++ s.wal.drop (a + m)).set (a + 1 + m - 1) f
        else s.wal.take a ++ nf ++ s.wal.drop (a + m) ++ [f]) =
        s.wal.take a ++ (nf ++ [f]) ++ s.wal.drop (a + (m + 1)) := by
      intro f
      split
      · rename_i hlt
        have hlt' : a + m < s.wal.length := by
          simp only [List.length_append, List.length_drop, hta, hlen] at hlt; omega
        rw [List.drop_eq_getElem_cons hlt', show a + 1 + m - 1 = (s.wal.take a ++ nf).length by omega,
          show a + (m + 1) = a + m + 1 by omega]
        simp only [List.set_append, List.length_append, lt_self_iff_false, ite_false, Nat.sub_self]
        rw [List.set_cons_zero]
        simp
      · rename_i hlt
        have h1 : s.wal.drop (a + m) = [] := by
          simp only [List.length_append, List.length_drop, hta, hlen] at hlt
          simp; omega
        have h2 : s.wal.drop (a + (m + 1)) = [] := by simp at h1 ⊢; omega
        simp [h1, h2]
    refine ⟨nf ++ [Frame.mk (ps.getD m 0) v (c && m + 1 == ps.length) (s.seq + m + 1)
      (if a + 1 + m ≤ 1 then 0 else
        ((s.wal.take a ++ nf ++ s.wal.drop (a + m)).getD (a + 1 + m - 2) writeFrames.default).seq)
      .volatile], by simp [hlen], ?_, ?_, ?_, ?_⟩
    · rw [hw, Nat.add_assoc s.seq m 1]
    · rw [List.map_append, hc, List.take_add_one]
      simp [seg, show m < ps.length by omega, cnt]
    · intro h0
      rw [← List.append_assoc, linked_append]
      refine ⟨hl h0, ?_⟩
      simp only [linked, and_true]
      split
      · rename_i h1
        have : a = 0 ∧ m = 0 := by omega
        obtain ⟨rfl, rfl⟩ := this
        simp at hlen; subst hlen; simp [lastSeq]
      · rw [lastSeq_eq _ _ (by omega), List.getD_eq_getElem?_getD,
          show a + 1 + m - 2 = (s.wal.take a ++ nf).length - 1 by omega,
          List.getElem?_append_left (by omega), List.getElem?_eq_getElem (by omega)]
        rfl
    · intro f hf
      simp only [List.mem_append, List.mem_singleton] at hf
      rcases hf with hf | rfl
      · exact hv f hf
      · rfl

/-- `writeFrames` from position `a + 1` replaces the frames from `a` with new
volatile frames that hold `seg ps v c`. -/
theorem writeFrames_eq (s : Sys) (a : Nat) (ps : List Nat) (v : Nat) (c : Bool) (ha : a ≤ s.wal.length) :
    ∃ nf : List Frame, writeFrames s (a + 1) ps v c =
        { s with wal := s.wal.take a ++ nf ++ s.wal.drop (a + ps.length), seq := s.seq + ps.length } ∧
      nf.length = ps.length ∧ nf.map cnt = seg ps v c ∧
      (linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) ∧ ∀ f ∈ nf, f.st = .volatile := by
  obtain ⟨nf, hlen, h1, h2, h3, h4⟩ := wf_aux s a ps v c ha ps.length le_rfl
  refine ⟨nf, ?_, hlen, ?_, h3, h4⟩
  · unfold writeFrames; exact h1
  · rw [h2, List.take_of_length_le (by simp [seg_length])]

theorem newCore_commit : newCore commitCfg = ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ := by
  simp [newCore, CommitCore.new, commitCfg]

theorem newCore_append : newCore appendCfg = ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ := by
  simp [newCore, CommitCore.new, appendCfg, massert]


/-! ## The invariant -/

/-- `t` is a transaction of one of the scripts. -/
def InS (sc : List (List Tx)) (t : Tx) : Prop := ∃ l ∈ sc, t ∈ l

/-- The scripts that the theorem covers: each transaction has commit pages,
and the page counts fit in a `u32`. -/
def GoodScripts (sc : List (List Tx)) : Prop :=
  ∀ l ∈ sc, ∀ t ∈ l, t.pages ≠ [] ∧ t.spill.length < 2 ^ 32 ∧ t.pages.length < 2 ^ 32

def ids (P : List Tx) : List Nat := P.map (·.id)

def allDur (s : Sys) : Prop := ∀ f ∈ s.wal, f.st = .durable

/-- The WAL holds the frames of `P` and then `X`, linked, and `written` holds the
ids of `P` and then `W`. -/
def Norm (s : Sys) (P : List Tx) (X : List Cnt) (W : List Nat) : Prop :=
  s.wal.map cnt = flat P ++ X ∧ linked 0 s.wal ∧ s.written = ids P ++ W

/-- `Norm` while no WAL fsync failed. -/
def NormIf (s : Sys) (P : List Tx) (X : List Cnt) (W : List Nat) : Prop :=
  s.syncFailed = false → Norm s P X W

abbrev lmx (s : Sys) (i : Nat) : Nat := (s.conn i).localMax.val
abbrev mf (s : Sys) : Nat := s.maxFrame.val

/-- The stages of the core of the writer `i` that runs `tx`. `P` are the
published transactions. -/
inductive WSt (s : Sys) (P : List Tx) (i : Nat) : Tx → Bool → CommitCore → Bool → Prop
  | s1 {tx} : tx.spill ≠ [] → lmx s i = mf s → NormIf s P [] [] →
      WSt s P i tx true ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ false
  | s2 {tx} : tx.spill ≠ [] → lmx s i = mf s → NormIf s P [] [] →
      WSt s P i tx true ⟨.AwaitPages 0#u32, appendCfg, none, 0#u32, some (.Pages (u32 tx.spill.length))⟩ false
  | s3 {tx} : tx.spill ≠ [] → lmx s i = mf s → NormIf s P [] [] →
      WSt s P i tx true ⟨.CheckHeader, appendCfg, none, u32 tx.spill.length, none⟩ false
  | s4 {tx} : tx.spill ≠ [] → lmx s i = mf s → NormIf s P [] [] →
      WSt s P i tx true ⟨.ReserveRange 0#u32 (u32 tx.spill.length), appendCfg, none, u32 tx.spill.length, none⟩ false
  | s5 {tx} (r : FrameRange) : tx.spill ≠ [] → lmx s i = mf s → r.last.val = mf s + tx.spill.length →
      mf s + tx.spill.length ≤ s.wal.length → NormIf s P (segS tx) [] →
      WSt s P i tx true ⟨.AwaitWrites, appendCfg, some r, u32 tx.spill.length, some .Ok⟩ false
  | s6 {tx} (r : FrameRange) : tx.spill ≠ [] → lmx s i = mf s → r.last.val = mf s + tx.spill.length →
      mf s + tx.spill.length ≤ s.wal.length → NormIf s P (segS tx) [] →
      WSt s P i tx true ⟨.PublishFrames, appendCfg, some r, u32 tx.spill.length, none⟩ false
  | s7 {tx} (r : FrameRange) : tx.spill ≠ [] → lmx s i = mf s + tx.spill.length →
      mf s + tx.spill.length ≤ s.wal.length → NormIf s P (segS tx) [] →
      WSt s P i tx true ⟨.AwaitMarkSpilled, appendCfg, some r, u32 tx.spill.length, some .Ok⟩ false
  | s8 {tx} (r : FrameRange) : tx.spill ≠ [] → lmx s i = mf s + tx.spill.length →
      mf s + tx.spill.length ≤ s.wal.length → NormIf s P (segS tx) [] →
      WSt s P i tx true ⟨.Done .Appended, appendCfg, some r, u32 tx.spill.length, none⟩ false
  | c1 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s P (segS tx) [] → WSt s P i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false
  | c2 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s P (segS tx) [] → WSt s P i tx false ⟨.GetDbSize, commitCfg, none, 0#u32, none⟩ false
  | c3 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s P (segS tx) [] →
      WSt s P i tx false ⟨.AwaitDbSize, commitCfg, none, 0#u32, some (.DbSize (u32 1))⟩ false
  | c4 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s P (segS tx) [] →
      WSt s P i tx false ⟨.AwaitPages (u32 1), commitCfg, none, 0#u32, some (.Pages (u32 tx.pages.length))⟩ false
  | c5 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s P (segS tx) [] →
      WSt s P i tx false ⟨.ReserveRange (u32 1) (u32 tx.pages.length), commitCfg, none, 0#u32, none⟩ false
  | c6 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length →
      mf s + tx.spill.length + tx.pages.length ≤ s.wal.length → NormIf s P (segs tx) [tx.id] →
      WSt s P i tx false ⟨.AwaitWrites, commitCfg, some r, 0#u32, some .Ok⟩ false
  | c7 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length →
      mf s + tx.spill.length + tx.pages.length ≤ s.wal.length → NormIf s P (segs tx) [tx.id] →
      WSt s P i tx false ⟨.CheckSync, commitCfg, some r, 0#u32, none⟩ false
  | c8 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s P (segs tx) [tx.id] →
      WSt s P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ true
  | c9 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s P (segs tx) [tx.id] → allDur s →
      WSt s P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some .Ok⟩ false
  | c10 {tx} (r : FrameRange) (e : IoError) : s.syncFailed = true →
      WSt s P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some (.Err e)⟩ false
  | c11 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s P (segs tx) [tx.id] → allDur s →
      WSt s P i tx false ⟨.PublishFrames, commitCfg, some r, 0#u32, none⟩ false
  | c12 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length + tx.pages.length →
      Norm s P (segs tx) [tx.id] → allDur s →
      WSt s P i tx false ⟨.PublishCommit, commitCfg, some r, 0#u32, none⟩ false
  | c13 {tx} (r : FrameRange) (e : CommitError) : s.syncFailed = true →
      WSt s P i tx false ⟨.Failed e, commitCfg, some r, 0#u32, none⟩ false
  | c14 {tx} (r : FrameRange) : tx ∈ P → Norm s P [] [] →
      WSt s P i tx false ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false

/-- The stages of a commit core after it released the write lock. -/
inductive Post : CommitCore → Prop
  | d1 (rg pg) : Post ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩
  | d2 (rg pg r) : Post ⟨.AwaitCheckpoint, commitCfg, rg, pg, r⟩
  | d3 (rg pg o r) : Post ⟨.Done o, commitCfg, rg, pg, r⟩

def ckBound : Ck → Nat
  | .syncWal b | .copy b | .syncDb b => b

/-- A job that a connection without the write lock can have. -/
def NJ (s : Sys) (P : List Tx) : Job → Prop
  | .idle => True
  | .core tx sp c w => tx ∈ P ∧ sp = false ∧ w = false ∧ Post c
  | .ckpt k ret => ckBound k ≤ mf s ∧ (ret = none ∨ ∃ tx rg pg, tx ∈ P ∧
      ret = some (tx, ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩))

/-- The job of a connection that does not hold the write lock. -/
def NJob (s : Sys) (P : List Tx) (i : Nat) : Prop := NJ s P (s.conn i).job

/-- Each in-flight fsync belongs to a different connection, which waits for it:
the writer at `AwaitSync`, or a checkpoint at `syncWal`. -/
def OpsOk (s : Sys) : Prop :=
  (s.ops.map (·.owner)).Nodup ∧ ∀ op ∈ s.ops, op.owner < s.conns.length ∧
    ((s.writer = some op.owner ∧ (∃ tx c, (s.conn op.owner).job = .core tx false c true) ∧
        op.upto = s.wal.length ∧ (op.res = some true → allDur s)) ∨
      (s.writer ≠ some op.owner ∧ ∃ b ret, (s.conn op.owner).job = .ckpt (.syncWal b) ret))

/-- The tail of the WAL that recovery can read: up to `L` the WAL holds `P` and
then `Y`, linked, and the frame at `L` is not durable. -/
def TI (sc : List (List Tx)) (s : Sys) (P : List Tx) : Prop :=
  ∃ L Y, mf s ≤ L ∧ L ≤ s.wal.length ∧ (s.wal.take L).map cnt = flat P ++ Y ∧
    linked 0 (s.wal.take L) ∧ (∀ h : L < s.wal.length, s.wal[L].st ≠ .durable) ∧
    ((∀ x ∈ Y, x.2.2 = false) ∨ ∃ F, Y = segs F ∧ InS sc F ∧ ids P ++ [F.id] <+: s.written)

/-- The invariant of the reachable states. `P`: the published transactions. -/
structure G (sc : List (List Tx)) (z : List Nat) (s : Sys) (P : List Tx) : Prop where
  pin : ∀ t ∈ P, InS sc t
  lenP : (flat P).length = mf s
  leM : mf s ≤ s.wal.length
  shape : (s.wal.take (mf s)).map cnt = flat P
  link : linked 0 (s.wal.take (mf s))
  dur : ∀ f ∈ s.wal.take (mf s), f.st = .durable
  wr : ids P <+: s.written
  db : applyC (flat P) s.dbDur = applyC (flat P) z
  vlen : s.dbVol.length = s.dbDur.length
  vol : applyC (flat P) (merge s.dbDur s.dbVol) = applyC (flat P) z
  ack : ∀ a ∈ s.acked, a ∈ ids P
  nb : s.nbackfill ≤ mf s
  tail : TI sc s P
  scr : ∀ i < s.conns.length, ∀ t ∈ (s.conn i).script, InS sc t
  idle : s.writer = none → NormIf s P [] []
  wtr : ∀ w, s.writer = some w → w < s.conns.length ∧
    ∃ tx sp c b, (s.conn w).job = .core tx sp c b ∧ InS sc tx ∧ WSt s P w tx sp c b
  oth : ∀ i < s.conns.length, s.writer ≠ some i → NJob s P i
  ops : OpsOk s

/-! ## Recovery from the invariant -/

theorem recover_of_G {sc : List (List Tx)} {z : List Nat} {s : Sys} {P : List Tx}
    (hgd : GoodScripts sc) (hG : G sc z s P) :
    ∃ S : List Tx, recover s = applyTxs z S ∧ ids S <+: s.written ∧ (∀ t ∈ S, InS sc t) ∧
      ∀ a ∈ s.acked, a ∈ ids S := by
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t ⟨l, hl, ht⟩ => (hgd l hl t ht).1
  obtain ⟨L, Y, hML, hL, hsh, hlk, hst, hY⟩ := hG.tail
  have hY' : (∀ x ∈ Y, x.2.2 = false) ∨
      ∃ F, Y = segs F ∧ F.pages ≠ [] ∧ (InS sc F ∧ ids P ++ [F.id] <+: s.written) := by
    rcases hY with h | ⟨F, rfl, hF, hw⟩
    · exact .inl h
    · exact .inr ⟨F, rfl, hpg F hF, hF, hw⟩
  have hdur : ∀ f ∈ s.wal.take (flat P).length, f.st = .durable := by rw [hG.lenP]; exact hG.dur
  rcases recover_gen s P L Y z (by rw [hG.lenP]; exact hML) hL hsh hlk hdur hst
      (fun t ht => hpg t (hG.pin t ht)) _ hY' hG.db with h | ⟨F, ⟨hF, hw⟩, h⟩
  · exact ⟨P, h, hG.wr, hG.pin, hG.ack⟩
  · refine ⟨P ++ [F], h, by simpa [ids] using hw, ?_, ?_⟩
    · intro t ht
      simp only [List.mem_append, List.mem_singleton] at ht
      rcases ht with ht | rfl
      · exact hG.pin t ht
      · exact hF
    · intro a ha
      simp only [ids, List.map_append, List.mem_append]
      exact .inl (hG.ack a ha)

/-! ## The initial state -/

theorem init_conn (sc : List (List Tx)) (pages errs ckpts i : Nat) (hi : i < sc.length) :
    (init sc pages errs ckpts).conn i = ⟨sc[i], .idle, ⟨0⟩, false⟩ := by
  simp [Sys.conn, init, hi]

theorem G_init (sc : List (List Tx)) (pages errs ckpts : Nat) :
    G sc (List.replicate pages 0) (init sc pages errs ckpts) [] := by
  have hl : (init sc pages errs ckpts).conns.length = sc.length := by simp [init]
  have h0 : (init sc pages errs ckpts).maxFrame.val = 0 := rfl
  refine ⟨by simp, by simp [flat, mf, h0], by simp [mf, h0], by simp [init, flat],
    by simp [init, linked], by simp [init], by simp [ids, init], rfl, by simp [init], ?_,
    by simp [init], by simp [mf, h0, init], ?_, ?_, ?_, ?_, ?_, ?_⟩
  · show merge (List.replicate pages 0) (List.replicate pages none) = List.replicate pages 0
    have := merge_none (List.replicate pages 0) (List.replicate pages (none : Option Nat)) (by simp)
    simpa using this
  · exact ⟨0, [], by simp [mf, h0], by simp [init], by simp [init, flat], by simp [init, linked],
      fun h => absurd h (by simp [init]), .inl (by simp)⟩
  · intro i hi t ht
    rw [hl] at hi
    rw [init_conn sc pages errs ckpts i hi] at ht
    exact ⟨_, List.getElem_mem _, ht⟩
  · intro _ _
    exact ⟨by simp [init, flat], by simp [init, linked], by simp [init, ids]⟩
  · intro w hw; simp [init] at hw
  · intro i hi _
    rw [hl] at hi
    simp only [NJob, NJ, init_conn sc pages errs ckpts i hi]
  · exact ⟨by simp [init], by simp [init]⟩

/-! ## The end-to-end theorem, given the step lemma -/

/-- The step lemma: each step of the gated system keeps `G`. -/
def StepKeepsG (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (P : List Tx) (x : Label × Sys), GateInv s → G sc z s P → x ∈ succs gateOpts s →
    ∃ P', G sc z x.2 P'

theorem G_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {s : Sys}
    (hstep : StepKeepsG scripts (List.replicate pages 0))
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts) s) :
    ∃ P, G scripts (List.replicate pages 0) s P := by
  induction h with
  | refl => exact ⟨[], G_init scripts pages errs ckpts⟩
  | tail hr hn ih =>
    obtain ⟨P, hP⟩ := ih
    obtain ⟨l, hl⟩ := hn
    exact hstep _ P _ (gate_reach hr) hP hl

theorem durable_reach_of_step {scripts : List (List Tx)} {pages errs ckpts : Nat} {s : Sys}
    (hgd : GoodScripts scripts) (hstep : StepKeepsG scripts (List.replicate pages 0))
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts) s) :
    ∃ S : List Tx, recover s = applyTxs (List.replicate pages 0) S ∧ ids S <+: s.written ∧
      (∀ t ∈ S, InS scripts t) ∧ ∀ a ∈ s.acked, a ∈ ids S := by
  obtain ⟨P, hP⟩ := G_reach hstep h
  exact recover_of_G hgd hP

end TursoProtocols.System.EndToEnd

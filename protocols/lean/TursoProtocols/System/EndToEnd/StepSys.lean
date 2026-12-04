import TursoProtocols.System.EndToEnd.Frame

/-! # Steps of the system that do not run a core

The kernel steps of an in-flight fsync, the delivery of its result, the start
and the phases of a checkpoint, and the start of a transaction keep `G`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem complete_none {c : CommitCore} (r : EffectResult) (h : c.result = none) :
    complete c r = { c with result := some r } := by
  rcases c with ⟨ph, cfg, rg, pg, res⟩
  simp only at h
  subst h
  simp [complete, CommitCore.complete, massert, core.option.Option.is_none]

/-! ## Frames that change only their state -/

/-- `f'` is `f` with another state, and it is durable when `f` is. -/
def SameF (f f' : Frame) : Prop := f' = { f with st := f'.st } ∧ (f.st = .durable → f'.st = .durable)

theorem SameF.prev {f f' : Frame} (h : SameF f f') : f'.prev = f.prev := by
  have := congrArg Frame.prev h.1; exact this
theorem SameF.seq {f f' : Frame} (h : SameF f f') : f'.seq = f.seq := by
  have := congrArg Frame.seq h.1; exact this
theorem SameF.cnt {f f' : Frame} (h : SameF f f') : cnt f' = cnt f := by
  have := congrArg Durability.cnt h.1; exact this

theorem sameF_refl (w : List Frame) : List.Forall₂ SameF w w :=
  List.forall₂_same.2 fun _ _ => ⟨rfl, id⟩

theorem linked_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    ∀ {p : Nat}, linked p w → linked p w' := by
  induction h with
  | nil => exact id
  | cons hf _ ih =>
    intro p hl
    refine ⟨hf.prev.trans hl.1, ?_⟩
    rw [hf.seq]; exact ih hl.2

theorem cnt_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') : w'.map cnt = w.map cnt := by
  induction h with
  | nil => rfl
  | cons hf _ ih => simp only [List.map_cons, hf.cnt, ih]

theorem dur_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    (∀ f ∈ w, f.st = .durable) → ∀ f ∈ w', f.st = .durable := by
  induction h with
  | nil => simp
  | cons hf _ ih =>
    intro hd f hm
    simp only [List.mem_cons] at hm hd
    rcases hm with rfl | hm
    · exact hf.2 (hd _ (.inl rfl))
    · exact ih (fun g hg => hd g (.inr hg)) f hm

theorem sameF_dropVolatile (w : List Frame) : List.Forall₂ SameF w (dropVolatile w) := by
  rw [dropVolatile, List.forall₂_map_right_iff, List.forall₂_same]
  intro f _
  rcases f with ⟨a, b, c, d, e, st⟩
  cases st <;> simp [SameF]

theorem sameF_makeDurable (w : List Frame) (u : Nat) : List.Forall₂ SameF w (makeDurable w u) := by
  rw [List.forall₂_iff_get]
  refine ⟨by simp [makeDurable], fun i h1 h2 => ?_⟩
  simp only [List.get_eq_getElem, makeDurable, List.getElem_mapIdx]
  generalize w[i] = f
  rcases f with ⟨a, b, c, d, e, st⟩
  cases st <;> split <;> simp_all [SameF]

/-- `G` holds after a change of the states of the frames and of the parts that
`G` does not read, when the tail and the in-flight fsyncs are still good. -/
theorem G_wal {sc z} {s s' : Sys} {P} (hG : G sc z s P) (hw : List.Forall₂ SameF s.wal s'.wal)
    (hc : s'.conns = s.conns) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s.syncFailed = true → s'.syncFailed = true) (hwr : s'.writer = s.writer)
    (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked) (htail : TI sc s' P) (hops : OpsOk s') : G sc z s' P := by
  cases s'
  simp only at hc hdd hdv hm hnb hsf hwr hwt hak hw htail hops
  subst hc hdd hdv hm hnb hwr hwt hak
  have hcnt := cnt_sameF hw
  have hk := @linked_sameF _ _ hw 0
  have hd := dur_sameF hw
  have hwt := List.forall₂_take (mf s) hw
  exact { hG with
    leM := hw.length_eq ▸ hG.leM
    shape := by rw [cnt_sameF hwt]; exact hG.shape
    link := linked_sameF hwt hG.link
    dur := dur_sameF hwt hG.dur
    tail := htail
    idle := fun h => (hG.idle h).congr hcnt hk rfl hsf
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl hcnt hk hd rfl hsf⟩
    ops := hops }

/-- `G` holds after a change of the in-flight fsyncs and of the parts that `G`
does not read. -/
theorem G_ops {sc z} {s s' : Sys} {P} (hG : G sc z s P)
    (hc : s'.conns = s.conns) (hw : s'.wal = s.wal) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s.syncFailed = true → s'.syncFailed = true) (hwr : s'.writer = s.writer)
    (hwt : s'.written = s.written) (hak : s'.acked = s.acked) (hops : OpsOk s') : G sc z s' P :=
  G_wal hG (hw ▸ sameF_refl _) hc hdd hdv hm hnb hsf hwr hwt hak
    (hG.tail.congr hw (by simp [mf, hm]) (by rw [hwt])) hops

/-! ## The tail when no fsync failed -/

/-- The WAL holds `P` and then frames that end without a commit or the frames
of one written transaction. -/
def NormT (sc : List (List Tx)) (s : Sys) (P : List Tx) : Prop :=
  ∃ X, s.wal.map cnt = flat P ++ X ∧ linked 0 s.wal ∧
    ((∀ x ∈ X, x.2.2 = false) ∨ ∃ F, X = segs F ∧ InS sc F ∧ ids P ++ [F.id] <+: s.written)

theorem G_normT {sc z} {s : Sys} {P} (hG : G sc z s P) (hsf : s.syncFailed = false) : NormT sc s P := by
  have h0 : Norm s P [] [] → NormT sc s P := fun ⟨a, b, _⟩ => ⟨[], a, b, .inl (by simp)⟩
  cases hw : s.writer with
  | none => exact h0 (hG.idle hw hsf)
  | some w =>
    obtain ⟨_, tx, sp, c, b, _, hin, hst⟩ := hG.wtr w hw
    have h1 : Norm s P (segS tx) [] → NormT sc s P :=
      fun ⟨a, b, _⟩ => ⟨segS tx, a, b, .inl (seg_nocommit _ _)⟩
    have h2 : Norm s P (segs tx) [tx.id] → NormT sc s P :=
      fun ⟨a, b, c⟩ => ⟨segs tx, a, b, .inr ⟨tx, rfl, hin, by rw [c]⟩⟩
    cases hst <;> first
      | exact h0 (by assumption) | exact h1 (by assumption) | exact h2 (by assumption)
      | exact h0 (‹NormIf _ _ _ _› hsf) | exact h1 (‹NormIf _ _ _ _› hsf)
      | exact h2 (‹NormIf _ _ _ _› hsf)
      | exact absurd ‹s.syncFailed = true› (by rw [hsf]; decide)

theorem TI_full {sc} {s : Sys} {P} (hm : mf s ≤ s.wal.length) (h : NormT sc s P) : TI sc s P := by
  obtain ⟨X, hc, hk, hX⟩ := h
  exact ⟨s.wal.length, X, hm, le_rfl, by rw [List.take_length]; exact hc,
    by rw [List.take_length]; exact hk, fun h => absurd h (lt_irrefl _), hX⟩

theorem NormT.congr {sc} {s s' : Sys} {P} (h : NormT sc s P) (hw : List.Forall₂ SameF s.wal s'.wal)
    (hwt : s'.written = s.written) : NormT sc s' P := by
  obtain ⟨X, hc, hk, hX⟩ := h
  refine ⟨X, (cnt_sameF hw).trans hc, linked_sameF hw hk, ?_⟩
  rw [hwt]; exact hX

/-! ## The kernel steps of an in-flight fsync -/

theorem OpsOk.set {s s' : Sys} {j : Nat} {op : Op} {r : Option Bool} (h : OpsOk s)
    (hj : j < s.ops.length) (hop : s.ops[j] = op)
    (ho : s'.ops = s.ops.set j { op with res := r }) (hw : s'.writer = s.writer)
    (hjob : ∀ i, (s'.conn i).job = (s.conn i).job) (hn : s'.conns.length = s.conns.length)
    (hl : s'.wal.length = s.wal.length) (hd : allDur s → allDur s')
    (hnew : r = some true → s.writer = some op.owner → allDur s') : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  have hm : s'.ops.map (·.owner) = s.ops.map (·.owner) := by
    rw [ho]
    apply List.ext_getElem (by simp)
    intro n _ _
    simp only [List.getElem_map, List.getElem_set]
    split
    · subst hop; simp_all
    · rfl
  refine ⟨hm ▸ h1, fun o' ho' => ?_⟩
  rw [ho] at ho'
  rcases List.mem_or_eq_of_mem_set ho' with ho' | rfl
  · obtain ⟨a, b⟩ := h2 o' ho'
    refine ⟨hn ▸ a, ?_⟩
    rw [hw, hjob, hl]
    rcases b with ⟨b1, b2, b3, b4⟩ | ⟨b1, b2⟩
    · exact .inl ⟨b1, b2, b3, fun h => hd (b4 h)⟩
    · exact .inr ⟨b1, b2⟩
  · obtain ⟨a, b⟩ := h2 op (hop ▸ List.getElem_mem hj)
    refine ⟨hn ▸ a, ?_⟩
    rw [hw, hjob, hl]
    rcases b with ⟨b1, b2, b3, _⟩ | ⟨b1, b2⟩
    · exact .inl ⟨b1, b2, b3, fun h => hnew h b1⟩
    · exact .inr ⟨b1, b2⟩

theorem G_kfail {sc z} {s s' : Sys} {P} (hG : G sc z s P) (hw : s'.wal = dropVolatile s.wal)
    (hc : s'.conns = s.conns) (ho : s'.ops = s.ops) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s'.syncFailed = s.syncFailed) (hwr : s'.writer = s.writer) (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked) : G sc z s' P := by
  have hs : List.Forall₂ SameF s.wal s'.wal := hw ▸ sameF_dropVolatile s.wal
  have hlen := hs.length_eq
  refine G_wal hG hs hc hdd hdv hm hnb (fun h => hsf.trans h) hwr hwt hak ?_ ?_
  · obtain ⟨L, Y, a, b, c, d, e, f⟩ := hG.tail
    have ht := List.forall₂_take L hs
    refine ⟨L, Y, by simp [mf, hm]; exact a, hlen ▸ b, (cnt_sameF ht).trans c, linked_sameF ht d,
      fun h => ?_, by rw [hwt]; exact f⟩
    have hL : L < s.wal.length := hlen ▸ h
    have := e hL
    simp only [hw, dropVolatile, List.getElem_map]
    split
    · simp
    · exact this
  · exact hG.ops.congr ho hwr (fun op _ => by simp [Sys.conn, hc]) (by rw [hc]) hlen.symm
      (dur_sameF hs)

theorem allDur_makeDurable {s s' : Sys} (hnl : ¬ Lost s) (hw : s'.wal = makeDurable s.wal s.wal.length) :
    allDur s' := by
  intro f hf
  rw [hw, makeDurable, List.mem_mapIdx] at hf
  obtain ⟨i, h, rfl⟩ := hf
  have hnot : s.wal[i].st ≠ .lost := fun e => hnl ⟨_, List.getElem_mem h, e⟩
  split
  · rfl
  · rename_i hc
    cases hs : s.wal[i].st <;> simp_all

/-- A kernel check that finds no error makes the frames below `upto` durable. -/
theorem G_kcheck_ok {sc z} {s s' : Sys} {P} {j : Nat} {op : Op} (hG : G sc z s P)
    (hnl : ¬ Lost s) (hsf0 : s.syncFailed = false) (hj : j < s.ops.length)
    (hop : s.ops.getD j ⟨0, 0, none⟩ = op)
    (hw : s'.wal = makeDurable s.wal op.upto) (ho : s'.ops = s.ops.set j { op with res := some true })
    (hc : s'.conns = s.conns) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s'.syncFailed = s.syncFailed) (hwr : s'.writer = s.writer) (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked) : G sc z s' P := by
  have hs : List.Forall₂ SameF s.wal s'.wal := hw ▸ sameF_makeDurable s.wal op.upto
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  refine G_wal hG hs hc hdd hdv hm hnb (fun h => hsf.trans h) hwr hwt hak ?_ ?_
  · exact TI_full (by rw [← hs.length_eq]; simp only [mf, hm]; exact hG.leM)
      ((G_normT hG hsf0).congr hs hwt)
  · refine hG.ops.set hj hop' ho hwr (fun i => by simp [Sys.conn, hc]) (by rw [hc]) hs.length_eq.symm
      (dur_sameF hs) (fun _ hwo => ?_)
    obtain ⟨_, b⟩ := hG.ops.2 op (hop' ▸ List.getElem_mem hj)
    rcases b with ⟨_, _, b3, _⟩ | ⟨b1, _⟩
    · exact allDur_makeDurable hnl (b3 ▸ hw)
    · exact absurd hwo b1

/-- A kernel check that finds the pending error reports it in the op. -/
theorem G_kcheck_err {sc z} {s s' : Sys} {P} {j : Nat} {op : Op} (hG : G sc z s P)
    (hj : j < s.ops.length) (hop : s.ops.getD j ⟨0, 0, none⟩ = op)
    (hw : s'.wal = s.wal) (ho : s'.ops = s.ops.set j { op with res := some false })
    (hc : s'.conns = s.conns) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s'.syncFailed = s.syncFailed) (hwr : s'.writer = s.writer) (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked) : G sc z s' P := by
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  refine G_ops hG hc hw hdd hdv hm hnb (fun h => hsf.trans h) hwr hwt hak ?_
  exact hG.ops.set hj hop' ho hwr (fun i => by simp [Sys.conn, hc]) (by rw [hc]) (by rw [hw])
    (fun h => by unfold allDur; rw [hw]; exact h) (fun h => by simp at h)

/-! ## The in-flight fsyncs -/

theorem OpsOk.erase {s s' : Sys} {j : Nat} (h : OpsOk s) (ho : s'.ops = s.ops.eraseIdx j)
    (hc : s'.conns = s.conns) (hw : s'.writer = s.writer) (hwal : s'.wal = s.wal) : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨?_, fun op hop => ?_⟩
  · rw [ho]; exact ((List.eraseIdx_sublist _ _).map _).nodup h1
  · rw [ho] at hop
    have hconn : ∀ x, s'.conn x = s.conn x := fun x => by simp [Sys.conn, hc]
    obtain ⟨a, b⟩ := h2 op (List.mem_of_mem_eraseIdx hop)
    refine ⟨hc ▸ a, ?_⟩
    rw [hw, hconn, hwal]
    rcases b with ⟨b1, b2, b3, b4⟩ | b
    · exact .inl ⟨b1, b2, b3, fun h => by unfold allDur; rw [hwal]; exact b4 h⟩
    · exact .inr b

theorem owner_erase {ops : List Op} {j : Nat} (hn : (ops.map (·.owner)).Nodup) (hj : j < ops.length) :
    ∀ o ∈ ops.eraseIdx j, o.owner ≠ ops[j].owner := by
  intro o ho he
  obtain ⟨i, hi, hij, rfl⟩ := List.mem_eraseIdx_iff_getElem.1 ho
  exact hij ((hn.getElem_inj_iff (hi := by simpa using hi) (hj := by simpa using hj)).1 (by simpa using he))

theorem OpsOk.push {s s' : Sys} {i : Nat} (h : OpsOk s) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (ho : s'.ops = s.ops ++ [⟨i, s.wal.length, none⟩]) (hn : s'.conns.length = s.conns.length)
    (hi : i < s.conns.length) (hw : s'.writer = s.writer)
    (hjob : ∀ j, j ≠ i → (s'.conn j).job = (s.conn j).job) (hwal : s'.wal = s.wal)
    (hnew : (s'.writer = some i ∧ ∃ tx c, (s'.conn i).job = .core tx false c true) ∨
      (s'.writer ≠ some i ∧ ∃ b ret, (s'.conn i).job = .ckpt (.syncWal b) ret)) : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨?_, fun op hop => ?_⟩
  · rw [ho, List.map_append, List.nodup_append]
    refine ⟨h1, by simp, fun a ha b hb => ?_⟩
    simp only [List.map_cons, List.map_nil, List.mem_singleton] at hb
    obtain ⟨o, ho', rfl⟩ := List.mem_map.1 ha
    rw [hb]; exact hown o ho'
  · rw [ho, List.mem_append, List.mem_singleton] at hop
    rcases hop with hop | rfl
    · obtain ⟨a, b⟩ := h2 op hop
      refine ⟨hn ▸ a, ?_⟩
      rw [hw, hjob _ (hown op hop), hwal]
      rcases b with ⟨b1, b2, b3, b4⟩ | b
      · exact .inl ⟨b1, b2, b3, fun h => by unfold allDur; rw [hwal]; exact b4 h⟩
      · exact .inr b
    · refine ⟨hn ▸ hi, ?_⟩
      rcases hnew with ⟨a, b⟩ | ⟨a, b⟩
      · exact .inl ⟨a, b, by rw [hwal], fun h => by simp at h⟩
      · exact .inr ⟨a, b⟩

/-! ## Changes of one connection -/

/-- `G` holds after a change of the job of the writer when the new job has a
good stage and the writer owns no in-flight fsync. -/
theorem G_wjob {sc z} {s : Sys} {P} {i : Nat} {f : Conn → Conn} (hG : G sc z s P)
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : ∃ tx sp c b, (f (s.conn i)).job = .core tx sp c b ∧ InS sc tx ∧
      WSt (s.updConn i f) P i tx sp c b) :
    G sc z (s.updConn i f) P := by
  have hc : ∀ j, j ≠ i → (s.updConn i f).conn j = s.conn j := fun j h => conn_upd_ne s i j f h
  have hci : (s.updConn i f).conn i = f (s.conn i) := conn_upd_self s i f hi
  have hl := length_upd s i f
  refine { hG with scr := ?_, wtr := ?_, oth := ?_, ops := ?_ }
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro w hw'
    have hwi : w = i := by
      have h' : s.writer = some w := hw'
      rw [hw] at h'; exact (Option.some.inj h').symm
    subst hwi
    obtain ⟨tx, sp, c, b, h1, h2, h3⟩ := hJ
    exact ⟨hl ▸ hi, tx, sp, c, b, by rw [hci]; exact h1, h2, h3⟩
  · intro j hj hwj
    rw [hl] at hj
    have hji : j ≠ i := by rintro rfl; exact hwj hw
    show NJ _ P _; rw [hc j hji]; exact hG.oth j hj hwj
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

theorem G_ckptEnd {sc z} {s : Sys} {P} {i : Nat} {k ret} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hj : NJ s P (.ckpt k ret))
    (ok : Bool) : G sc z (ckptEnd s i ret ok) P := by
  have h1 : G sc z { s with ckptLock := false } P := G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  refine G_upd h1 hi hw hown (fun t ht => ht) ?_
  obtain ⟨_, hr⟩ := hj
  rcases hr with rfl | ⟨tx, rg, pg, htx, rfl⟩
  · trivial
  · refine ⟨htx, rfl, rfl, ?_⟩
    show Post (complete _ _)
    rw [complete_none _ rfl]; exact .d2 _ _ _

theorem G_ckptStart {sc z} {s : Sys} {P} {i : Nat} {ret} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hr : ret = none ∨ ∃ tx rg pg, tx ∈ P ∧ ret = some (tx, ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩)) :
    G sc z (ckptStart gateOpts s i ret) P := by
  have hj0 : NJ s P (.ckpt (.syncWal 0) ret) := ⟨Nat.zero_le _, hr⟩
  have hL : G sc z { s with ckptLock := true } P := G_frame hG rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl
  unfold ckptStart
  dsimp only
  split
  · exact G_ckptEnd hG hi hw hown hj0 false
  · split
    · exact G_ckptEnd hL hi hw hown hj0 true
    · by_cases hsf : s.syncFailed = true
      · simp only [submitSync, hsf, ↓reduceIte]
        have hL' : G sc z { s with ckptLock := true, syncFailed := true } P :=
          G_frame hG rfl rfl rfl rfl rfl rfl rfl hsf.symm rfl rfl rfl
        exact G_ckptEnd hL' hi hw hown hj0 false
      · simp only [submitSync, hsf, Bool.false_eq_true, ↓reduceIte]
        have h1 : G sc z ({ s with ckptLock := true }.updConn i fun c =>
            { c with job := .ckpt (.syncWal s.maxFrame.bv.toNat) ret }) P :=
          G_upd hL hi hw hown (fun t ht => ht) ⟨le_of_eq rfl, hr⟩
        refine G_ops h1 rfl rfl rfl rfl rfl rfl (fun h => absurd h hsf) rfl rfl rfl ?_
        refine hG.ops.push hown rfl (by simp [Sys.updConn, setAt]) hi rfl (fun j hj => ?_) rfl
          (.inr ⟨hw, s.maxFrame.bv.toNat, ret, ?_⟩)
        · exact congrArg Conn.job (conn_upd_ne _ i j _ hj)
        · exact congrArg Conn.job (conn_upd_self _ i _ hi)

/-! ## The delivery of an fsync result -/

/-- The end of the delivery: the owner `w` gets the result `ok`. -/
def dlvTail (s : Sys) (w : Nat) (ok : Bool) : Sys :=
  match (s.conn w).job with
  | .core tx sp c _ =>
    s.updConn w fun k => { k with job := .core tx sp (complete c (if ok then .Ok else .Err .Effect)) false }
  | .ckpt (.syncWal b) ret =>
    if ok then s.updConn w fun k => { k with job := .ckpt (.copy b) ret }
    else ckptEnd s w ret false
  | _ => s

/-- The delivery step of `succs gateOpts` for the op at `j`. -/
def dlv (s : Sys) (j : Nat) (op : Op) (ok : Bool) : Sys :=
  dlvTail (let s := { s with ops := s.ops.eraseIdx j }
    if !ok && (gateOpts.ckptMarks || !(s.conn op.owner).job.isCkpt) then { s with syncFailed := true }
    else s) op.owner ok

theorem G_dlvTail {sc z} {s : Sys} {P} {w : Nat} {ok : Bool} (hG : G sc z s P) (hw : w < s.conns.length)
    (hown : ∀ o ∈ s.ops, o.owner ≠ w) (hfail : ok = false → s.syncFailed = true)
    (hcase : (s.writer = some w ∧ (∃ tx c, (s.conn w).job = .core tx false c true) ∧ (ok = true → allDur s)) ∨
      (s.writer ≠ some w ∧ ∃ b ret, (s.conn w).job = .ckpt (.syncWal b) ret)) :
    G sc z (dlvTail s w ok) P := by
  rcases hcase with ⟨hwr, ⟨tx, c, hj⟩, hdur⟩ | ⟨hwr, b, ret, hj⟩
  · obtain ⟨_, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr w hwr
    rw [hj] at hj'
    injection hj' with e1 e2 e3 e4
    subst e1 e2 e3 e4
    cases hst
    rename_i r hl hr hn
    unfold dlvTail
    rw [hj]
    dsimp only
    refine G_wjob hG hw hwr hown (fun t ht => ht) ⟨tx, false, _, false, rfl, hin, ?_⟩
    cases ok
    · rw [complete_none _ rfl]; exact .c10 r .Effect (hfail rfl)
    · rw [complete_none _ rfl]
      exact .c9 r (by simp only [lmx, conn_upd_self _ _ _ hw]; exact hl) hr hn (hdur rfl)
  · have hJ : NJ s P (.ckpt (.syncWal b) ret) := by
      have := hG.oth w hw hwr; unfold NJob at this; rw [hj] at this; exact this
    unfold dlvTail
    rw [hj]
    dsimp only
    cases ok
    · exact G_ckptEnd hG hw hwr hown hJ false
    · exact G_upd hG hw hwr hown (fun t ht => ht) ⟨hJ.1, hJ.2⟩

theorem G_deliver {sc z} {s : Sys} {P} {j : Nat} {op : Op} (ok : Bool) (hG : G sc z s P)
    (hj : j < s.ops.length) (hop : s.ops.getD j ⟨0, 0, none⟩ = op)
    (hok : ok = true → op.res = some true) : G sc z (dlv s j op ok) P := by
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  obtain ⟨hw, hcase⟩ := hG.ops.2 op (hop' ▸ List.getElem_mem hj)
  have hne : ∀ o ∈ s.ops.eraseIdx j, o.owner ≠ op.owner := hop' ▸ owner_erase hG.ops.1 hj
  cases ok
  · have h2 : G sc z { s with ops := s.ops.eraseIdx j, syncFailed := true } P :=
      G_ops hG rfl rfl rfl rfl rfl rfl (fun _ => rfl) rfl rfl rfl (hG.ops.erase rfl rfl rfl rfl)
    refine G_dlvTail h2 hw hne (fun _ => rfl) ?_
    rcases hcase with ⟨a, b, _, _⟩ | ⟨a, b⟩
    · exact .inl ⟨a, b, fun h => by simp at h⟩
    · exact .inr ⟨a, b⟩
  · have h2 : G sc z { s with ops := s.ops.eraseIdx j } P :=
      G_ops hG rfl rfl rfl rfl rfl rfl id rfl rfl rfl (hG.ops.erase rfl rfl rfl rfl)
    refine G_dlvTail h2 hw hne (fun h => by simp at h) ?_
    rcases hcase with ⟨a, b, _, d⟩ | ⟨a, b⟩
    · exact .inl ⟨a, b, fun _ => d (hok rfl)⟩
    · exact .inr ⟨a, b⟩

/-! ## The phases of a checkpoint -/

theorem foldl_set_length (fs : List Frame) : ∀ v : List (Option Nat),
    (fs.foldl (fun db f => db.set f.page (some f.val)) v).length = v.length := by
  induction fs with
  | nil => intro v; rfl
  | cons f fs ih => intro v; rw [List.foldl_cons, ih]; simp

/-- The volatile database after a checkpoint copies the WAL frames below `b`. -/
def copyVol (s : Sys) (b : Nat) : List (Option Nat) :=
  ((s.wal.take b).drop s.nbackfill).foldl (fun db f => db.set f.page (some f.val)) s.dbVol

theorem G_db {sc z} {s s' : Sys} {P} (hG : G sc z s P)
    (hc : s'.conns = s.conns) (hw : s'.wal = s.wal) (ho : s'.ops = s.ops) (hm : s'.maxFrame = s.maxFrame)
    (hsf : s'.syncFailed = s.syncFailed) (hwr : s'.writer = s.writer) (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked)
    (hdb : applyC (flat P) s'.dbDur = applyC (flat P) z) (hvl : s'.dbVol.length = s'.dbDur.length)
    (hvol : applyC (flat P) (merge s'.dbDur s'.dbVol) = applyC (flat P) z) (hnb : s'.nbackfill ≤ mf s) :
    G sc z s' P := by
  cases s'
  simp only at hc hw ho hm hsf hwr hwt hak hdb hvl hvol hnb
  subst hc hw ho hm hsf hwr hwt hak
  refine { hG with db := hdb, vlen := hvl, vol := hvol, nb := hnb, wtr := fun w hw' => ?_ }
  obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
  exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl rfl id id rfl id⟩

theorem nj_ckpt {sc z} {s : Sys} {P} {i k ret} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .ckpt k ret) : NJ s P (.ckpt k ret) := by
  have := hG.oth i hi hw; unfold NJob at this; rw [hj] at this; exact this

theorem G_ckCopy {sc z} {s : Sys} {P} {i b ret} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .ckpt (.copy b) ret) :
    G sc z ({ s with dbVol := copyVol s b }.updConn i
      fun k => { k with job := .ckpt (.syncDb b) ret }) P := by
  have hJ := nj_ckpt hG hi hw hj
  have hb : b ≤ mf s := hJ.1
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hsub : ∀ x ∈ ((s.wal.take b).drop s.nbackfill).map cnt, x.1 ∈ (flat P).map (·.1) := by
    intro x hx
    obtain ⟨f, hf, rfl⟩ := List.mem_map.1 hx
    have e : s.wal.take b = (s.wal.take (mf s)).take b := by rw [List.take_take, Nat.min_eq_left hb]
    have hf' : f ∈ s.wal.take (mf s) := List.mem_of_mem_take (e ▸ List.mem_of_mem_drop hf)
    exact List.mem_map_of_mem (hG.shape ▸ List.mem_map_of_mem hf')
  have h1 : G sc z { s with dbVol := copyVol s b } P := by
    refine G_db hG rfl rfl rfl rfl rfl rfl rfl rfl hG.db ?_ ?_ hG.nb
    · rw [copyVol, foldl_set_length]; exact hG.vlen
    · show applyC (flat P) (merge s.dbDur (copyVol s b)) = _
      rw [copyVol, merge_fold _ _ _ hG.vlen.symm, applyC_absorb _ _ _ hsub, hG.vol]
  exact G_upd h1 hi hw hown (fun t ht => ht) ⟨hb, hJ.2⟩

theorem G_ckDb {sc z} {s : Sys} {P} {i b ret} (hG : G sc z s P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .ckpt (.syncDb b) ret) :
    G sc z (ckptEnd { s with dbDur := s.dbDur.zipWith (fun d v => v.getD d) s.dbVol, dbVol := s.dbVol.map fun _ => none, nbackfill := b } i ret true) P ∧
    G sc z (ckptEnd { s with dbVol := s.dbVol.map fun _ => none, errs := s.errs - 1 } i ret false) P := by
  have hJ := nj_ckpt hG hi hw hj
  have hb : b ≤ mf s := hJ.1
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hzl : (s.dbDur.zipWith (fun d v => v.getD d) s.dbVol).length = s.dbVol.length := by
    simp [hG.vlen]
  have h1 : G sc z { s with dbDur := s.dbDur.zipWith (fun d v => v.getD d) s.dbVol, dbVol := s.dbVol.map fun _ => none, nbackfill := b } P := by
    refine G_db hG rfl rfl rfl rfl rfl rfl rfl rfl hG.vol (by rw [List.length_map, hzl]) ?_ hb
    show applyC (flat P) (merge _ (s.dbVol.map fun _ => none)) = _
    rw [merge_none _ _ hzl]; exact hG.vol
  have h2 : G sc z { s with dbVol := s.dbVol.map fun _ => none, errs := s.errs - 1 } P := by
    refine G_db hG rfl rfl rfl rfl rfl rfl rfl rfl hG.db (by rw [List.length_map, hG.vlen]) ?_ hG.nb
    show applyC (flat P) (merge s.dbDur (s.dbVol.map fun _ => none)) = _
    rw [merge_none _ _ hG.vlen.symm]; exact hG.db
  exact ⟨G_ckptEnd h1 hi hw hown hJ true, G_ckptEnd h2 hi hw hown hJ false⟩

/-! ## The start of a transaction -/

theorem wst_begin {s : Sys} {P i tx} (hl : lmx s i = mf s) (hle : mf s ≤ s.wal.length)
    (hn : NormIf s P [] []) :
    WSt s P i tx (!tx.spill.isEmpty) (newCore (if tx.spill.isEmpty then commitCfg else appendCfg)) false := by
  by_cases he : tx.spill = []
  · have h0 : segS tx = [] := by simp [segS, seg, he]
    simp only [he, List.isEmpty_nil, Bool.not_true, ↓reduceIte, newCore_commit]
    exact .c1 (by rw [he, List.length_nil, Nat.add_zero]; exact hl)
      (by rw [he, List.length_nil, Nat.add_zero]; exact hle) (h0 ▸ hn)
  · have he' : tx.spill.isEmpty = false := by simpa using he
    simp only [he', Bool.not_false, Bool.false_eq_true, ↓reduceIte, newCore_append]
    exact .s1 he hl hn

theorem G_begin {sc z} {s : Sys} {P} {i tx rest} {f : Conn → Conn} (hG : G sc z s P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .idle) (hs : (s.conn i).script = tx :: rest)
    (hw : s.writer = none) (hfl : (f (s.conn i)).localMax = s.maxFrame)
    (hfs : (f (s.conn i)).script = (s.conn i).script)
    (hfj : (f (s.conn i)).job =
      .core tx (!tx.spill.isEmpty) (newCore (if tx.spill.isEmpty then commitCfg else appendCfg)) false) :
    G sc z { s.updConn i f with writer := some i } P := by
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hin : InS sc tx := hG.scr i hi tx (by rw [hs]; simp)
  have hc : ∀ j, j ≠ i → Sys.conn { s.updConn i f with writer := some i } j = s.conn j :=
    fun j h => conn_upd_ne s i j f h
  have hci : Sys.conn { s.updConn i f with writer := some i } i = f (s.conn i) := conn_upd_self s i f hi
  have hl : ({ s.updConn i f with writer := some i } : Sys).conns.length = s.conns.length := length_upd s i f
  refine { hG with scr := ?_, idle := fun h => absurd h (by simp), wtr := ?_, oth := ?_, ops := ?_ }
  · intro j hj' t ht
    rw [hl] at hj'
    by_cases hji : j = i
    · subst hji; rw [hci, hfs] at ht; exact hG.scr j hj' t ht
    · rw [hc j hji] at ht; exact hG.scr j hj' t ht
  · intro w hw'
    have hwi : w = i := (Option.some.inj hw').symm
    subst hwi
    refine ⟨hl ▸ hi, tx, _, _, false, by rw [hci, hfj], hin, wst_begin ?_ hG.leM (hG.idle hw)⟩
    show (Sys.conn _ w).localMax.val = s.maxFrame.val
    rw [hci, hfl]
  · intro j hj' hwj
    rw [hl] at hj'
    have hji : j ≠ i := by rintro rfl; exact hwj rfl
    show NJ _ P _; rw [hc j hji]; exact hG.oth j hj' (by rw [hw]; simp)
  · refine ⟨hG.ops.1, fun op hop => ?_⟩
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨hl ▸ a, ?_⟩
    rcases b with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; simp at b1
    · refine .inr ⟨fun h => hown op hop (Option.some.inj h).symm, ?_⟩
      rw [hc _ (hown op hop)]; exact b2

end TursoProtocols.System.EndToEnd

import TursoProtocols.System.EndToEnd.Base

/-! # Congruence of the invariant `G`

Lemmas that move `G` to a state that changes only parts that `G` does not
read, or only the job of one connection. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem conn_upd_self (s : Sys) (i : Nat) (f : Conn → Conn) (h : i < s.conns.length) :
    (s.updConn i f).conn i = f (s.conn i) := by
  simp [Sys.conn, Sys.updConn, setAt, List.getD_eq_getElem?_getD, List.getElem?_modify, h]

theorem conn_upd_ne (s : Sys) (i j : Nat) (f : Conn → Conn) (h : j ≠ i) :
    (s.updConn i f).conn j = s.conn j := by
  simp [Sys.conn, Sys.updConn, setAt, List.getD_eq_getElem?_getD, List.getElem?_modify, Ne.symm h]

theorem length_upd (s : Sys) (i : Nat) (f : Conn → Conn) :
    (s.updConn i f).conns.length = s.conns.length := by
  simp [Sys.updConn, setAt]

theorem upd_upd (s : Sys) (i : Nat) (f g : Conn → Conn) :
    (s.updConn i f).updConn i g = s.updConn i (g ∘ f) := by
  simp only [Sys.updConn, setAt]
  congr 1
  apply List.ext_getElem?
  intro j
  simp only [List.getElem?_modify, Function.comp_apply]
  cases s.conns[j]? <;> split <;> rfl

theorem Norm.congr {s s' : Sys} {P X W} (h : Norm s P X W) (hc : s'.wal.map cnt = s.wal.map cnt)
    (hk : linked 0 s.wal → linked 0 s'.wal) (hwr : s'.written = s.written) : Norm s' P X W :=
  ⟨hc.trans h.1, hk h.2.1, hwr.trans h.2.2⟩

theorem NormIf.congr {s s' : Sys} {P X W} (h : NormIf s P X W) (hc : s'.wal.map cnt = s.wal.map cnt)
    (hk : linked 0 s.wal → linked 0 s'.wal) (hwr : s'.written = s.written)
    (hsf : s.syncFailed = true → s'.syncFailed = true) : NormIf s' P X W := by
  intro hs
  refine (h ?_).congr hc hk hwr
  cases h' : s.syncFailed
  · rfl
  · rw [hsf h'] at hs; exact absurd hs (by decide)

theorem WSt.congr {s s' : Sys} {P i tx sp c b} (h : WSt s P i tx sp c b)
    (hl : lmx s' i = lmx s i) (hm : mf s' = mf s) (hc : s'.wal.map cnt = s.wal.map cnt)
    (hk : linked 0 s.wal → linked 0 s'.wal) (hd : allDur s → allDur s')
    (hwr : s'.written = s.written) (hsf : s.syncFailed = true → s'.syncFailed = true) :
    WSt s' P i tx sp c b := by
  have hlen : s'.wal.length = s.wal.length := by simpa using congrArg List.length hc
  have hN : ∀ {X W}, Norm s P X W → Norm s' P X W := fun h => h.congr hc hk hwr
  have hNI : ∀ {X W}, NormIf s P X W → NormIf s' P X W := fun h => h.congr hc hk hwr hsf
  cases h <;> constructor <;> first | assumption | exact hN ‹_› | exact hNI ‹_› | exact hd ‹_› | exact hsf ‹_› | (simp only [hl, hm, hlen]; assumption)

theorem NJ.congr {s s' : Sys} {P P' : List Tx} {J : Job} (h : NJ s P J) (hm : mf s ≤ mf s')
    (hP : ∀ t ∈ P, t ∈ P') : NJ s' P' J := by
  cases J with
  | idle => trivial
  | core tx sp c w => exact ⟨hP _ h.1, h.2⟩
  | ckpt k ret =>
    obtain ⟨h1, h2⟩ := h
    refine ⟨le_trans h1 hm, ?_⟩
    rcases h2 with h2 | ⟨tx, rg, pg, ht, rfl⟩
    · exact .inl h2
    · exact .inr ⟨tx, rg, pg, hP _ ht, rfl⟩

theorem OpsOk.congr {s s' : Sys} (h : OpsOk s) (ho : s'.ops = s.ops) (hw : s'.writer = s.writer)
    (hj : ∀ op ∈ s.ops, (s'.conn op.owner).job = (s.conn op.owner).job)
    (hn : s'.conns.length = s.conns.length)
    (hl : s'.wal.length = s.wal.length) (hd : allDur s → allDur s') : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨by rw [ho]; exact h1, fun op hop => ?_⟩
  rw [ho] at hop
  obtain ⟨a, b⟩ := h2 op hop
  refine ⟨hn ▸ a, ?_⟩
  rw [hw, hj op hop, hl]
  rcases b with ⟨b1, b2, b3, b4⟩ | ⟨b1, b2⟩
  · exact .inl ⟨b1, b2, b3, fun h => hd (b4 h)⟩
  · exact .inr ⟨b1, b2⟩

/-- No in-flight fsync belongs to a connection that does not wait for one. -/
theorem OpsOk.not_owner {s : Sys} {i : Nat} (h : OpsOk s)
    (h1 : ∀ tx c, (s.conn i).job ≠ .core tx false c true)
    (h2 : ∀ b ret, (s.conn i).job ≠ .ckpt (.syncWal b) ret) : ∀ op ∈ s.ops, op.owner ≠ i := by
  intro op hop he
  subst he
  rcases (h.2 op hop).2 with ⟨_, ⟨tx, c, hj⟩, _⟩ | ⟨_, b, ret, hj⟩
  · exact h1 tx c hj
  · exact h2 b ret hj

theorem TI.congr {sc} {s s' : Sys} {P} (h : TI sc s P) (hw : s'.wal = s.wal) (hm : mf s' = mf s)
    (hwr : s.written <+: s'.written) : TI sc s' P := by
  obtain ⟨L, Y, a, b, c, d, e, f⟩ := h
  refine ⟨L, Y, hm ▸ a, hw ▸ b, hw ▸ c, hw ▸ d, ?_, ?_⟩
  · simp only [hw]; exact e
  · rcases f with f | ⟨F, h1, h2, h3⟩
    · exact .inl f
    · exact .inr ⟨F, h1, h2, h3.trans hwr⟩

/-- `G` holds after a change of the parts of the state that it does not read. -/
theorem G_frame {sc z} {s s' : Sys} {P} (hG : G sc z s P)
    (hc : s'.conns = s.conns) (hw : s'.wal = s.wal) (ho : s'.ops = s.ops) (hdd : s'.dbDur = s.dbDur)
    (hdv : s'.dbVol = s.dbVol) (hm : s'.maxFrame = s.maxFrame) (hnb : s'.nbackfill = s.nbackfill)
    (hsf : s'.syncFailed = s.syncFailed) (hwr : s'.writer = s.writer) (hwt : s'.written = s.written)
    (hak : s'.acked = s.acked) : G sc z s' P := by
  cases s'
  simp only at hc hw ho hdd hdv hm hnb hsf hwr hwt hak
  subst hc hw ho hdd hdv hm hnb hsf hwr hwt hak
  exact { hG with
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl rfl id id rfl id⟩ }

/-- `G` holds after a change of the job (and script) of a connection that
does not hold the write lock and owns no in-flight fsync. -/
theorem G_upd {sc z} {s : Sys} {P} {i : Nat} {f : Conn → Conn} (hG : G sc z s P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ s P (f (s.conn i)).job) : G sc z (s.updConn i f) P := by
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
    have hwi : w ≠ i := by rintro rfl; exact hw hw'
    obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
    refine ⟨hl ▸ a, tx, sp, c, b, by rw [hc w hwi]; exact h1, h2, h3.congr ?_ rfl rfl id id rfl id⟩
    show (Sys.conn _ w).localMax.val = _
    rw [hc w hwi]
  · intro j hj hwj
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; show NJ _ P _; rw [hci]; exact hJ
    · show NJ _ P _; rw [hc j hji]; exact hG.oth j hj hwj
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

end TursoProtocols.System.EndToEnd

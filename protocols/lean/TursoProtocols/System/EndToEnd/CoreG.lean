import TursoProtocols.System.EndToEnd.StepCore

/-! # The invariant `G` after one step of the writer core -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-! ## Writing frames over the WAL -/

theorem at_old {w w' nf : List Frame} {a k : Nat} (hu : w' = w.take a ++ nf ++ w.drop (a + nf.length))
    (ha : a ≤ w.length) (hk : k < a) : w'[k]? = w[k]? := by
  rw [hu, List.append_assoc, List.getElem?_append_left (by simp; omega), List.getElem?_take]
  simp [hk]

theorem at_new {w w' nf : List Frame} {a : Nat} (hu : w' = w.take a ++ nf ++ w.drop (a + nf.length))
    (ha : a ≤ w.length) (hn : nf ≠ []) : ∃ f ∈ nf, w'[a]? = some f := by
  obtain ⟨f, nf', rfl⟩ := List.exists_cons_of_ne_nil hn
  refine ⟨f, by simp, ?_⟩
  rw [hu, List.append_assoc, List.getElem?_append_right (by simp)]
  simp [Nat.min_eq_left ha]

theorem linked_take {p : Nat} {l : List Frame} (k : Nat) (h : linked p l) : linked p (l.take k) := by
  rw [← List.take_append_drop k l, linked_append] at h
  exact h.1

theorem take_write {w nf : List Frame} {a k : Nat} (ha : a ≤ w.length) (hk : k ≤ a) :
    (w.take a ++ nf ++ w.drop (a + nf.length)).take k = w.take k := by
  rw [List.append_assoc, List.take_append_of_le_length (by simp; omega), List.take_take, Nat.min_eq_left hk]

theorem len_write {w nf : List Frame} {a : Nat} (ha : a ≤ w.length) :
    a + nf.length ≤ (w.take a ++ nf ++ w.drop (a + nf.length)).length := by
  simp; omega

theorem wal_write {w nf : List Frame} {a : Nat} (hw : w.length = a) :
    w.take a ++ nf ++ w.drop (a + nf.length) = w ++ nf := by
  subst hw; simp

/-- The tail rule of the invariant after a write of new volatile frames from
position `a`. -/
theorem TI_write {sc} {s u : Sys} {P : List Tx} (h : TI sc s P) (hpg : ∀ t, InS sc t → t.pages ≠ [])
    (hlen : (flat P).length = mf s) {a : Nat} (ha1 : mf s ≤ a) (ha2 : a ≤ s.wal.length)
    {nf : List Frame} (hn : nf ≠ []) (hv : ∀ f ∈ nf, f.st = .volatile)
    (hu : u.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length)) (hm : mf u = mf s)
    (hwr : s.written <+: u.written) : TI sc u P := by
  obtain ⟨L, Y, h1, h2, h3, h4, h5, h6⟩ := h
  have hul : a + nf.length ≤ u.wal.length := by
    rw [hu]; simp; omega
  have hnl : 0 < nf.length := List.length_pos_iff.2 hn
  have hY6 : ((∀ x ∈ Y, x.2.2 = false) ∨ ∃ F, Y = segs F ∧ InS sc F ∧ ids P ++ [F.id] <+: u.written) := by
    rcases h6 with h6 | ⟨F, a1, a2, a3⟩
    · exact .inl h6
    · exact .inr ⟨F, a1, a2, a3.trans hwr⟩
  have hstopA : ∀ hA : a < u.wal.length, u.wal[a].st ≠ .durable := by
    intro hA
    obtain ⟨f, hf, he⟩ := at_new hu ha2 hn
    rw [List.getElem?_eq_getElem hA, Option.some.injEq] at he
    rw [he, hv f hf]; simp
  have htk : ∀ k ≤ a, u.wal.take k = s.wal.take k := fun k hk => by
    rw [hu]; exact take_write ha2 hk
  by_cases hLa : L ≤ a
  · refine ⟨L, Y, hm ▸ h1, by omega, by rw [htk L hLa]; exact h3, by rw [htk L hLa]; exact h4, ?_, hY6⟩
    intro hL
    rcases Nat.lt_or_eq_of_le hLa with hlt | rfl
    · have e := at_old hu ha2 hlt
      have hL' : L < s.wal.length := by omega
      rw [List.getElem?_eq_getElem hL, List.getElem?_eq_getElem hL', Option.some.injEq] at e
      rw [e]; exact h5 hL'
    · exact hstopA hL
  · have hLa' : a < L := by omega
    have hYl : Y.length = L - mf s := by
      have := congrArg List.length h3
      simp only [List.length_map, List.length_take, List.length_append, Nat.min_eq_left h2, hlen] at this
      omega
    have hsh : (s.wal.take a).map cnt = flat P ++ Y.take (a - mf s) := by
      have e : s.wal.take a = (s.wal.take L).take a := by rw [List.take_take, Nat.min_eq_left (by omega)]
      rw [e, List.map_take, h3, List.take_append, List.take_of_length_le (by omega), hlen]
    refine ⟨a, Y.take (a - mf s), hm ▸ ha1, by omega, by rw [htk a le_rfl]; exact hsh, ?_, hstopA, ?_⟩
    · rw [htk a le_rfl]
      have e : s.wal.take a = (s.wal.take L).take a := by rw [List.take_take, Nat.min_eq_left (by omega)]
      rw [e]; exact linked_take a h4
    · rcases h6 with h6 | ⟨F, rfl, hF, _⟩
      · exact .inl fun x hx => h6 x (List.mem_of_mem_take hx)
      · exact .inl (segs_take_nocommit F (hpg F hF) _ (by omega))

/-! ## A generic writer step -/

/-- `G` holds in `u` when `u` changes only the writer connection `i` (which owns
no in-flight fsync) and the parts of the state that the field hypotheses cover. -/
theorem G_wgen {sc z} {s u : Sys} {P P' : List Tx} {i : Nat} (hG : G sc z s P)
    (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hcl : u.conns.length = s.conns.length) (hcj : ∀ j, j ≠ i → u.conn j = s.conn j)
    (hsi : (u.conn i).script = (s.conn i).script) (huw : u.writer = some i) (hops : u.ops = s.ops)
    (hPP : ∀ t ∈ P, t ∈ P') (hpin : ∀ t ∈ P', InS sc t) (hmf : mf s ≤ mf u)
    (hlenP : (flat P').length = mf u) (hleM : mf u ≤ u.wal.length)
    (hshape : (u.wal.take (mf u)).map cnt = flat P') (hlink : linked 0 (u.wal.take (mf u)))
    (hdur : ∀ f ∈ u.wal.take (mf u), f.st = .durable) (hwr : ids P' <+: u.written)
    (hdb : applyC (flat P') u.dbDur = applyC (flat P') z) (hvlen : u.dbVol.length = u.dbDur.length)
    (hvol : applyC (flat P') (merge u.dbDur u.dbVol) = applyC (flat P') z)
    (hack : ∀ a ∈ u.acked, a ∈ ids P') (hnb : u.nbackfill ≤ mf u) (htail : TI sc u P')
    (hJ : ∃ tx sp c b, (u.conn i).job = .core tx sp c b ∧ InS sc tx ∧ WSt u P' i tx sp c b) :
    G sc z u P' := by
  refine ⟨hpin, hlenP, hleM, hshape, hlink, hdur, hwr, hdb, hvlen, hvol, hack, hnb, htail,
    ?_, (fun h => by rw [huw] at h; cases h), ?_, ?_, ?_⟩
  · intro j hj t ht
    rw [hcl] at hj
    by_cases hji : j = i
    · subst hji; rw [hsi] at ht; exact hG.scr j hj t ht
    · rw [hcj j hji] at ht; exact hG.scr j hj t ht
  · intro w hw'
    rw [huw] at hw'
    cases hw'
    exact ⟨hcl ▸ (hG.wtr i hw).1, hJ⟩
  · intro j hj hwj
    rw [hcl] at hj
    have hji : j ≠ i := by rintro rfl; exact hwj huw
    show NJ _ P' _
    rw [hcj j hji]
    exact (hG.oth j hj (by rw [hw]; exact fun h => hji (Option.some.inj h).symm)).congr hmf hPP
  · refine ⟨by rw [hops]; exact hG.ops.1, fun op hop => ?_⟩
    rw [hops] at hop
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨hcl ▸ a, ?_⟩
    rcases b with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; exact absurd (Option.some.inj b1).symm (hown op hop)
    · refine .inr ⟨by rw [huw]; exact fun h => hown op hop (Option.some.inj h).symm, ?_⟩
      rw [hcj _ (hown op hop)]; exact b2

/-! ## The release of the write lock -/

theorem G_release {sc z} {s : Sys} {P : List Tx} {i : Nat} {f : Conn → Conn} (hG : G sc z s P)
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hN : NormIf s P [] []) (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ s P (f (s.conn i)).job) : G sc z ({ s with writer := none }.updConn i f) P := by
  have hc : ∀ j, j ≠ i → Sys.conn ({ s with writer := none }.updConn i f) j = s.conn j :=
    fun j h => conn_upd_ne _ i j f h
  have hci : Sys.conn ({ s with writer := none }.updConn i f) i = f (s.conn i) := conn_upd_self _ i f hi
  have hl : ({ s with writer := none }.updConn i f).conns.length = s.conns.length := length_upd _ i f
  refine ⟨hG.pin, hG.lenP, hG.leM, hG.shape, hG.link, hG.dur, hG.wr, hG.db, hG.vlen, hG.vol, hG.ack,
    hG.nb, hG.tail, ?_, fun _ => hN, ?_, ?_, ?_⟩
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro w h; simp [Sys.updConn] at h
  · intro j hj _
    rw [hl] at hj
    show NJ _ P _
    by_cases hji : j = i
    · subst hji; rw [hci]; exact hJ
    · rw [hc j hji]; exact hG.oth j hj (by rw [hw]; exact fun h => hji (Option.some.inj h).symm)
  · refine ⟨hG.ops.1, fun op hop => ?_⟩
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨hl ▸ a, ?_⟩
    rcases b with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; exact absurd (Option.some.inj b1).symm (hown op hop)
    · refine .inr ⟨by simp [Sys.updConn], ?_⟩
      rw [hc _ (hown op hop)]; exact b2

end TursoProtocols.System.EndToEnd

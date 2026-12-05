import TursoProtocols.System.EndToEnd.CoreS

/-! # The steps of the checkpoint cores keep `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-- One step of the WAL checkpoint core keeps `G`. -/
theorem G_wckStep {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .wck c false ret) :
    ∃ B' g' P', G sc z (wckStep gateOpts s i c ret).2 B' g' P' := by
  sorry

/-- One step of the pager checkpoint core keeps `G`. -/
theorem G_pckStep {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret) :
    ∀ x ∈ pckStep s i c ret, ∃ B' g' P', G sc z x.2 B' g' P' := by
  sorry

end TursoProtocols.System.EndToEnd

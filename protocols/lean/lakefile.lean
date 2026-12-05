import Lake
open Lake DSL

require aeneas from git "https://github.com/AeneasVerif/aeneas" @ "7d2dc3990a5947c7769da8ef5e16c028fc49b592" / "backends/lean"

package turso_protocols

@[default_target] lean_lib TursoProtocols where
  roots := #[`TursoProtocols.Types, `TursoProtocols.FunsExternal, `TursoProtocols.Funs,
    `TursoProtocols.Proofs.WalCommit, `TursoProtocols.Proofs.Steps, `TursoProtocols.Proofs.Theorems, `TursoProtocols.System.Model, `TursoProtocols.System.Durability]
  -- FIXME: add `TursoProtocols.System.EndToEnd back when `durable_reach` is proved
  -- again for the checkpoint cores.

/-- Bounded search over the system model: `lake exe wal_search [config-name-part]`. -/
lean_exe wal_search where
  root := `TursoProtocols.System.Search

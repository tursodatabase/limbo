# Lean proofs for the WAL commit core

These proofs are about `CommitCore` in `protocols/src/wal_commit.rs`. Aeneas translates the Rust code to Lean.

`TursoProtocols/Proofs/Theorems.lean` proves these properties for each run that a shell gives valid effect results:

1. `durability_order`: with `sync_full`, the core does not publish frames or the commit before a successful WAL sync.
2. `sync_failed_no_sync`: with `sync_full`, after a failed sync the core does not sync again and does not publish.
3. `err_fails`: an error result of an effect other than `Checkpoint` makes the run end with `Failed`.
4. `append_no_commit`: append mode does not call `publish_commit` and ends only with `Done Appended`.
5. `release_on_done`: with `release_locks`, a run that ends with `Done` calls `release_locks`.
6. `effect_bound`: a run emits 8 effects or fewer.

To make the Lean files again after a change to the Rust code, run `protocols/lean/extract.sh`. It needs `charon` and `aeneas` in `PATH`.

To check the proofs, run `lake build` in `protocols/lean`.

# vdbe-lean
A Lean 4 model of Turso VDBE bytecode and a decider for "no sink reads an undefined register".

The files are in three directories:

- `Vdbe/Spec/` is trusted. A human must read it. It says what the model is and what is proved.
  - `Model.lean`: the state, `Step`, `Reachable`, `Bad` and `Safe` (as `Prop`). `Halts`: each run is finite when the database delivers a finite number of rows and conflicts. `HaltsOut` is weaker: each run is finite when also the client reads a finite number of result rows.
  - `Debug.lean` parses the Rust `Debug` text of an `Insn`. `Fields.lean` reads its fields.
  - `Opcodes.lean`: the registry of opcodes. One arm of `insn` for each opcode turns an `Insn` into branches (`br cond ops target`). Each arm has a comment with the `core/vdbe/execute.rs` function. Control-flow opcodes are precise. The other opcodes use a footprint (register reads, writes and jumps). An unknown opcode is rejected. `HashInfo` finds, for each hash table, the smallest payload width of its build entries and the smallest key count of its buffered probe rows. When a hash opcode reads no more values than that, it writes all of its payload or key registers.
  - `Cursors.lean`: a pass that adds cursor flags (`CurFlag`: null row, empty b-tree, non-empty ephemeral b-tree). The flags remove infeasible branches of `Next`, `Prev`, `Rewind` and `Last`.
  - `Program.lean`: decodes a whole program.
- `Vdbe/Proof/` is not trusted. The kernel checks it. It can change freely while `check_sound` still holds.
  - `Decider.lean`: `search` finds a context and an invariant. `checkCert` checks them. `check` runs the search with a small state cap, then with a 32 times larger cap. All searches of one program share a work budget (`defaultFuel`, or FUEL). A search that uses all of it gives `undecided`. The verdict does not depend on the speed of the machine.
  - `Sound/`: `checkCert_sound` and `check_sound : check p = true → Safe p` (Main.lean). A human reads only this statement. The proofs use only the axioms propext, Classical.choice and Quot.sound. `Example.lean` shows a program that is not `Safe`, and a progress lemma: only a `halt` target or an unresolved dynamic target has no next state. `Corpus.lean` proves 3 corpus programs safe with `checkCert_sound` and `decide +kernel`. `Halt.lean` proves `checkHaltAll_sound : checkHaltAll p = true → Halts p` and `checkHaltOutAll_sound : checkHaltOutAll p = true → HaltsOut p`.
- `Vdbe/Tools/Trace.lean` is a test tool: `replay` checks a differential trace of a Turso run against the model. Each step must be a step of `Program.branches`, `Cond.holds` and the register operations of the model.
- `Main.lean`: the `vdbe-check` runner. It reads only `nregs`, `cursors` and `insns[i].d` of each dump line, and accepts a program only when `checkCert` gives `true` (see `checkCert_sound`). `cursors` gives the kind of each cursor; a missing or unknown kind gives no fact.

Build and run (Lean 4.35.0, core and Std only):

    lake build Vdbe vdbe-check
    rg '^\{"prog"' TRACE > DUMP                        # the programs of a trace (see below)
    .lake/build/bin/vdbe-check DUMP [FUEL] > out.jsonl  # one JSON line per program, then a summary
    .lake/build/bin/vdbe-check --halt DUMP          # also checks Halts, then HaltsOut when Halts fails
    .lake/build/bin/vdbe-check --inv DUMP IDX       # prints the invariant of one program
    .lake/build/bin/vdbe-check --lean DUMP IDX NAME # prints a program, its context and invariant as Lean
    .lake/build/bin/vdbe-check --trace FILE         # replays a differential trace on the model

To make a trace, run Turso with `TURSO_VDBE_DIFF_TRACE=FILE`. The file has one program line
(`prog`, `sql`, `nregs`, `cursors`, `insns`) for each program and one run line (`run`, `init`,
`steps`, `end`) for each execution. A step gives the pc of an instruction and the registers that
it changed. The value of a register is `"u"` (undefined), `"n"` (NULL), an integer, or `"o"`
(other). For each run that fails, `--trace` prints one JSON line with the step, the pc, the
instruction, the registers (number, value before, value after) and the reason: `init` (a register
is defined at the start, or the first pc is not 0), `undef-read` (a sink reads an undefined
register), `no branch matches` (no branch can change the registers as Turso did), `target` (no
branch goes to the next pc), `flags overflow`, `bad-pc`, `no-prog`, `bad-run` or `decode`. The
trace does not contain the flags, so the replay keeps all flag stores that are possible (64 at
most). The last line is a summary.

`vdbe-check DUMP` gives the verdict `skip` to a program with more than `VDBE_MAX_INSNS`
instructions (default `defaultMaxInsns` in `Main.lean`), because the search on a very large
program does not stop in a useful time. A skip is not a failure. The exit code of
`vdbe-check DUMP` is 1 when a verdict is not `accept` or `skip`. The exit code of
`vdbe-check --trace` is 1 when a run fails.

`ci.sh` does all of the steps for the sqltest suite. The CI job `.github/workflows/vdbe-lean.yml`
runs it. The script runs `make -C sqlite/conformance run-rust` with a debug build (only debug
builds write the trace), builds `vdbe-check`, checks each program and replays the trace. It
prints the skipped programs, and the programs that are not `accept` (index, verdict, `e`, SQL).
Its exit code is not 0 when the build fails, when a sqltest fails, when a program is not `accept`
or `skip`, or when a run fails. It does not run the snapshot tests, because their EXPLAIN output
differs in a debug build. The work files go to `VDBE_CI_DIR` (default `target/vdbe-lean-ci`). The trace is approximately 650 MB.

    formal/vdbe-lean/ci.sh

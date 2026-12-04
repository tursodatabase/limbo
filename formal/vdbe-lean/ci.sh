#!/usr/bin/env bash
# Checks each VDBE program of the sqltest suite with the Lean checker.
#
# 1. Runs the sqltest suite (Rust backend) with TURSO_VDBE_DIFF_TRACE.
# 2. Builds vdbe-check.
# 3. Checks each program of the trace. Each program must be "accept" or "skip".
# 4. Replays each run of the trace on the model. No run can fail.
#
# The exit code is 1 when a step fails. The work files go to VDBE_CI_DIR
# (default target/vdbe-lean-ci). VDBE_MAX_INSNS sets the size cap (Main.lean).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LEAN_DIR=$ROOT/formal/vdbe-lean
WORK=${VDBE_CI_DIR:-$ROOT/target/vdbe-lean-ci}
TRACE=$WORK/trace.jsonl
DUMP=$WORK/programs.jsonl
CHECK_OUT=$WORK/check.jsonl
REPLAY_OUT=$WORK/replay.jsonl
CHECK=$LEAN_DIR/.lake/build/bin/vdbe-check

mkdir -p "$WORK"
rm -f "$TRACE"

# Only debug builds write the trace (core/vdbe/diff_trace.rs). CI= makes the
# Makefile use the debug profile also when the CI variable is set. The
# snapshot tests compare EXPLAIN output, which differs in a debug build, so
# they do not run. A failed sqltest stops the script, because then the trace
# can miss programs.
echo "== sqltest (Rust backend, debug) with TURSO_VDBE_DIFF_TRACE=$TRACE"
make -C "$ROOT/sqlite/conformance" build-runner CI=
TURSO_VDBE_DIFF_TRACE=$TRACE make -C "$ROOT/sqlite/conformance" run-rust CI= \
  ARGS='--snapshot-filter __never__'

echo "== lake build"
(cd "$LEAN_DIR" && lake build Vdbe vdbe-check)

# Each program in test/no-halt.jsonl loops forever in Turso. A halting proof for
# one of them shows that a trusted rule is wrong.
echo "== vdbe-check --halt test/no-halt.jsonl"
NO_HALT=$("$CHECK" --halt "$LEAN_DIR/test/no-halt.jsonl" | tail -n 1)
echo "$NO_HALT"
if [ "$(jq '.summary.halts' <<< "$NO_HALT")" != 0 ]; then
  echo "== a program in test/no-halt.jsonl has a halting proof"
  exit 1
fi

grep '^{"prog"' "$TRACE" > "$DUMP"
echo "== vdbe-check: $(wc -l < "$DUMP") programs"
if [ ! -s "$DUMP" ]; then
  echo "== the trace has no programs"
  exit 1
fi
status=0
"$CHECK" "$DUMP" > "$CHECK_OUT" || status=1
tail -n 1 "$CHECK_OUT"

# Prints the program lines of the dump for the check lines that $1 selects.
show() {
  jq -r "select($1) | .i" "$CHECK_OUT" > "$WORK/idx"
  awk 'NR == FNR { want[$1 + 1] = 1; next } FNR in want { print FNR - 1 "\t" $0 }' \
    "$WORK/idx" "$DUMP" |
    while IFS=$'\t' read -r i line; do
      jq -c --argjson i "$i" --slurpfile c <(jq -c --argjson i "$i" 'select(.i == $i)' "$CHECK_OUT") \
        '{i: $i, v: $c[0].v, why: $c[0].why, e: $c[0].e, insns: (.insns | length), sql}' <<< "$line"
    done
}

echo "== skipped programs"
show '.v == "skip"'
if [ "$status" -ne 0 ]; then
  echo "== programs that are not accept"
  show '.v != null and .v != "accept" and .v != "skip"'
fi

echo "== vdbe-check --trace"
"$CHECK" --trace "$TRACE" > "$REPLAY_OUT" || status=1
tail -n 1 "$REPLAY_OUT"
if [ "$(wc -l < "$REPLAY_OUT")" -gt 1 ]; then
  echo "== failing runs (first 50)"
  head -n 50 "$REPLAY_OUT"
fi

exit "$status"

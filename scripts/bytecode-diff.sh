#!/bin/bash
# bytecode-diff.sh - Compare the bytecode that two builds emit for the .sqltest corpus
#
# Usage:
#   scripts/bytecode-diff.sh dump <dir> [--exact] [--pg]   # run the corpus, write the bytecode to <dir>
#   scripts/bytecode-diff.sh compare <dir-a> <dir-b>
#
# `dump` runs the SQLite corpus. With --pg it runs the PostgreSQL corpus
# (postgres/conformance, embedded backend) and not the SQLite one. Use one
# directory for each corpus.
#
# Typical use, to show that a change to translator code keeps the bytecode:
#   git stash            # or check out the base commit
#   scripts/bytecode-diff.sh dump /tmp/bytecode-before
#   git stash pop        # or check out the changed commit
#   scripts/bytecode-diff.sh dump /tmp/bytecode-after
#   scripts/bytecode-diff.sh compare /tmp/bytecode-before /tmp/bytecode-after
#
# Without --exact, registers and cursors are renamed to the order of first use,
# so two programs are equal when a renaming of registers and cursors turns one
# into the other. With --exact, the numbers must be equal too.
#
# `compare` prints the SQL of each program that only one side has, and exits
# with status 1 when there is one. A statement that is compiled with different
# schemas has several programs; each must have an equal program on the other side.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

case "${1:-}" in
dump)
    DIR="${2:?usage: bytecode-diff.sh dump <dir> [--exact]}"
    mkdir -p "$DIR"
    DIR="$(cd "$DIR" && pwd)"
    rm -f "$DIR"/*.txt
    PG=
    for flag in "${@:3}"; do
        case "$flag" in
        --exact) export TURSO_BYTECODE_DUMP_EXACT=1 ;;
        --pg) PG=1 ;;
        *)
            echo "unknown flag: $flag"
            exit 64
            ;;
        esac
    done
    if [ -n "$PG" ]; then
        # The PostgreSQL runner does not turn the dump on by default.
        TURSO_BYTECODE_DUMP="$DIR" make -k -C "$ROOT/postgres/conformance" run-embedded \
            CARGO_PROFILE='--features turso_core/test_helper' >"$DIR/run.log" 2>&1 ||
            echo "WARNING: some tests failed; see $DIR/run.log. The dump is still written."
    else
        TURSO_BYTECODE_DUMP="$DIR" make -k -C "$ROOT/sqlite/conformance" run-rust \
            ARGS='--snapshot-filter __never__' >"$DIR/run.log" 2>&1 ||
            echo "WARNING: some tests failed; see $DIR/run.log. The dump is still written."
    fi
    # The text that CREATE TYPE ... AS ENUM stores ends with a random
    # identity, so it differs on each run. Replace it with a fixed word.
    cat "$DIR"/*.txt | sed -E 's/\) IDENTITY [0-9]+/) IDENTITY N/g' | LC_ALL=C sort -u >"$DIR/programs.sorted"
    echo "$(wc -l <"$DIR/programs.sorted") distinct programs in $DIR/programs.sorted"
    ;;
compare)
    A="${2:?usage: bytecode-diff.sh compare <dir-a> <dir-b>}/programs.sorted"
    B="${3:?usage: bytecode-diff.sh compare <dir-a> <dir-b>}/programs.sorted"
    ONLY_A="$(LC_ALL=C comm -23 "$A" "$B" | cut -f1 | LC_ALL=C sort -u)"
    ONLY_B="$(LC_ALL=C comm -13 "$A" "$B" | cut -f1 | LC_ALL=C sort -u)"
    if [ -z "$ONLY_A" ] && [ -z "$ONLY_B" ]; then
        echo "SAME: $(wc -l <"$A") programs"
        exit 0
    fi
    echo "DIFFERENT: statements with a program that only one side has"
    { echo "$ONLY_A"; echo "$ONLY_B"; } | LC_ALL=C sort -u | sed '/^$/d' | head -200
    exit 1
    ;;
*)
    sed -n '2,26p' "$0"
    exit 64
    ;;
esac

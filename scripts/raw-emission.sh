#!/bin/bash
# raw-emission.sh - Count the places where translator code emits bytecode by hand
#
# Usage:
#   scripts/raw-emission.sh count     # print the count of each file, and the total
#   scripts/raw-emission.sh check     # fail when the count of a file is above its budget
#   scripts/raw-emission.sh update    # write the counts of today as the new budget
#
# Translator code is moving onto the operations of core/ops (see core/ops/SPEC.md).
# The budget in core/ops/raw-emission.budget holds, for each file of
# core/translate, core/dialect and postgres/frontend, the number of calls that
# allocate a register, a label or a cursor, or emit an instruction, by hand.
# A change may lower a count. It may not raise one: new code uses an operation.
# After a change that lowers counts, run `update` and commit the budget.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUDGET="$ROOT/core/ops/raw-emission.budget"
PATTERN='\b(emit_insn|emit_result_row|emit_int|emit_bool|emit_null|emit_string8|emit_string8_new_reg|alloc_register|alloc_registers|allocate_label|alloc_cursor_id|alloc_cursor_id_keyed|preassign_label_to_next_insn)\('

count() {
    cd "$ROOT"
    # One line for each file: "<count> <path>", sorted by path. A file with
    # no call is not listed.
    grep -rEc --include='*.rs' "$PATTERN" core/translate core/dialect postgres/frontend |
        awk -F: '$2 > 0 { print $2, $1 }' | LC_ALL=C sort -k2
}

case "${1:-}" in
count)
    count
    count | awk '{ total += $1 } END { print total, "total" }'
    ;;
update)
    count >"$BUDGET"
    echo "wrote $BUDGET: $(awk '{ total += $1 } END { print total }' "$BUDGET") calls in $(wc -l <"$BUDGET") files"
    ;;
check)
    # Join the budget and the counts on the path. A file that is not in the
    # budget has a budget of zero.
    FAILED="$(count | awk -v budget="$BUDGET" '
        BEGIN { while ((getline line < budget) > 0) { split(line, f, " "); allowed[f[2]] = f[1] } }
        { if ($1 > allowed[$2] + 0) print "  " $2 ": " $1 " calls, budget " allowed[$2] + 0 }')"
    if [ -n "$FAILED" ]; then
        echo "These files emit more bytecode by hand than their budget allows:"
        echo "$FAILED"
        echo "Use an operation of core/ops. See core/ops/SPEC.md."
        exit 1
    fi
    echo "OK: no file is above its budget"
    ;;
*)
    sed -n '2,15p' "$0"
    exit 64
    ;;
esac

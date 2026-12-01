#!/bin/sh
# Lists the Rust definitions that a branch adds or removes: fn, struct, enum, union,
# trait, type, const, static and macro_rules. A name counts as new when the diff adds
# a definition with that name and does not also remove one. Code that only moves is
# not listed, because a move removes and adds the same name.
#
# Usage: scripts/new-definitions.sh [base] [head]
#   base  defaults to the merge base of origin/main and head
#   head  defaults to HEAD (committed code only)
#
# Files under tests/ directories and files named tests.rs are skipped.
# Definitions inside #[cfg(test)] modules of other files are listed.
set -eu

head=${2:-HEAD}
base=${1:-$(git merge-base origin/main "$head")}

visibility='(pub([(][^)]*[)])?[[:space:]]+)?'
name='[A-Za-z_][A-Za-z0-9_]*'
item="^[[:space:]]*${visibility}((async|const|unsafe)[[:space:]]+)*(extern[[:space:]]+(\"[^\"]*\"[[:space:]]+)?)?(fn|struct|enum|union|trait|type)[[:space:]]+${name}"
value="^[[:space:]]*${visibility}(const|static([[:space:]]+mut)?)[[:space:]]+${name}[[:space:]]*:"
macro="^[[:space:]]*macro_rules![[:space:]]*${name}"

# Prints "path name" for each definition on the lines that the diff adds ("+") or removes ("-").
definitions_in_diff() {
    git diff --no-renames "$base" "$head" -- '*.rs' ':(glob,exclude)**/tests/**' ':(glob,exclude)**/tests.rs' |
        awk -v sign="$1" -v item="$item" -v value="$value" -v macro="$macro" '
            /^\+\+\+ / { if (sign == "+") file = substr($2, 3); next }
            /^--- /    { if (sign == "-") file = substr($2, 3); next }
            substr($0, 1, 1) != sign { next }
            {
                line = substr($0, 2)
                if (match(line, item) || match(line, value) || match(line, macro)) {
                    text = substr(line, RSTART, RLENGTH)
                    sub(/[[:space:]]*:$/, "", text)
                    n = split(text, words, /[[:space:]!]+/)
                    if (words[n] != "_") print file " " words[n]
                }
            }
        ' | sort -u
}

# Prints the lines of "path name" input whose name is not a line of file $1.
without_names_in() {
    while read -r file name; do
        grep -qxF "$name" "$1" || printf '  %s: %s\n' "$file" "$name"
    done
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
definitions_in_diff + > "$tmp/added"
definitions_in_diff - > "$tmp/removed"
awk '{print $2}' "$tmp/added" | sort -u > "$tmp/added_names"
awk '{print $2}' "$tmp/removed" | sort -u > "$tmp/removed_names"

new=$(without_names_in "$tmp/removed_names" < "$tmp/added")
removed=$(without_names_in "$tmp/added_names" < "$tmp/removed")

count() { [ -z "$1" ] && echo 0 || printf '%s\n' "$1" | wc -l | tr -d ' '; }

echo "Comparing $(git rev-parse --short "$base")..$(git rev-parse --short "$head")"
echo "New definitions: $(count "$new")"
[ -n "$new" ] && printf '%s\n' "$new"
echo "Removed definitions: $(count "$removed")"
[ -n "$removed" ] && printf '%s\n' "$removed"
exit 0

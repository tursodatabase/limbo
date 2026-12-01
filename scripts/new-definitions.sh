#!/bin/sh
# Lists the Rust functions, structs, enums, traits and type aliases that a branch adds
# or removes. A name counts as new when no definition with that name exists at the
# base, so code that only moves is not listed.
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

definition='^[[:space:]]*(pub([(][^)]*[)])?[[:space:]]+)?((async|const|unsafe)[[:space:]]+)*(fn|struct|enum|trait|type)[[:space:]]+[A-Za-z_][A-Za-z0-9_]*'

# Prints "path name" for each definition on the lines that the diff adds ("+") or removes ("-").
definitions_in_diff() {
    git diff --no-renames "$base" "$head" -- '*.rs' ':!**/tests/**' ':!**/tests.rs' |
        awk -v sign="$1" -v definition="$definition" '
            /^\+\+\+ / { if (sign == "+") file = substr($2, 3); next }
            /^--- /    { if (sign == "-") file = substr($2, 3); next }
            substr($0, 1, 1) == sign && match(substr($0, 2), definition) {
                n = split(substr($0, 2 + RSTART - 1, RLENGTH), words, /[[:space:]]+/)
                print file " " words[n]
            }
        ' | sort -u
}

# Prints the name of every definition at commit $1, one per line.
names_at() {
    git grep -h -o -E '(fn|struct|enum|trait|type)[[:space:]]+[A-Za-z_][A-Za-z0-9_]*' "$1" -- '*.rs' |
        awk '{print $2}' | sort -u
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
names_at "$base" > "$tmp/base"
names_at "$head" > "$tmp/head"

new=$(definitions_in_diff + | while read -r file name; do
    grep -qxF "$name" "$tmp/base" || printf '  %s: %s\n' "$file" "$name"
done)
removed=$(definitions_in_diff - | while read -r file name; do
    grep -qxF "$name" "$tmp/head" || printf '  %s: %s\n' "$file" "$name"
done)

count() { [ -z "$1" ] && echo 0 || printf '%s\n' "$1" | wc -l | tr -d ' '; }

echo "Comparing $(git rev-parse --short "$base")..$(git rev-parse --short "$head")"
echo "New definitions: $(count "$new")"
[ -n "$new" ] && printf '%s\n' "$new"
echo "Removed definitions: $(count "$removed")"
[ -n "$removed" ] && printf '%s\n' "$removed"
exit 0

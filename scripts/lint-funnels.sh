#!/usr/bin/env bash
# Checks that code does not go around a funnel: the one function that does a
# job, which other code must call instead of doing the job by hand.
#
# A funnel is marked in the source with #[turso_macros::funnel(id, bans, scope)].
# This script reads these attributes, makes one ast-grep rule for each funnel,
# and runs the rules. A rule bans the `bans` patterns in the `scope` files,
# except in `mod tests`, in the funnel itself, and in code marked with
# #[turso_macros::funnel_bypass(id = ..., reason = ...)] or wrapped in
# turso_macros::funnel_bypass_expr!(...). Exits nonzero on a hit.
#
# Usage: scripts/lint-funnels.sh [DIR]
#   DIR  tree to scan (default: the repository root). The funnels always come
#        from this repository, so you can scan an old commit that is checked
#        out in another directory.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
root="$(cd "${1:-$repo}" && pwd)"

if ! command -v ast-grep >/dev/null; then
    echo "lint-funnels: ast-grep is not installed (cargo install ast-grep)" >&2
    exit 2
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/rules"
printf 'ruleDirs:\n  - rules\n' >"$work/sgconfig.yml"

find_attrs() { # $1: directory, $2: regex on the attribute text
    ast-grep scan --json=compact --inline-rules "
id: find
language: rust
rule:
  any:
    - kind: attribute_item
      regex: '$2'
    - kind: macro_invocation
      regex: '$2'
" "$1/core" "$1/postgres"
}

find_attrs "$repo" '^#\[(turso_macros::)?funnel\(' >"$work/funnels.json"
find_attrs "$root" '^(#\[(turso_macros::)?funnel_bypass\(|(turso_macros::)?funnel_bypass_expr!)' \
    >"$work/bypasses.json"

python3 -I - "$work" "$repo" <<'EOF'
import json, re, sys

work, repo = sys.argv[1], sys.argv[2]

def parse_args(text):
    """Parses `key = "str"` and `key = ["str", ...]` pairs of a funnel attribute."""
    args, i = {}, 0
    def string(i):
        assert text[i] == '"'
        out, i = [], i + 1
        while text[i] != '"':
            if text[i] == "\\":
                i += 1
            out.append(text[i])
            i += 1
        return "".join(out), i + 1
    for m in re.finditer(r'\b(id|bans|scope|ignores|reason)\s*=\s*', text):
        if m.start() < i:
            continue
        key, i = m.group(1), m.end()
        if text[i] == '"':
            args[key], i = string(i)
        elif text[i] == "[":
            items, i = [], i + 1
            while True:
                while text[i] in " \t\r\n,":
                    i += 1
                if text[i] == "]":
                    break
                if text[i:i + 2] == "//":
                    i = text.index("\n", i)
                    continue
                s, i = string(i)
                items.append(s)
            args[key], i = items, i + 1
    return args

def load(name):
    with open(f"{work}/{name}") as f:
        return json.load(f)

errors = []
defs, members = {}, set()
for hit in load("funnels.json"):
    where = f"{hit['file'].removeprefix(repo + '/')}:{hit['range']['start']['line'] + 1}"
    args = parse_args(hit["text"])
    members.add(args["id"])
    if "bans" in args:
        if args["id"] in defs:
            errors.append(f"{where}: funnel {args['id']!r} has two definitions")
        defs[args["id"]] = (where, args)
for fid in sorted(members - defs.keys()):
    errors.append(f"funnel {fid!r} has no definition with `bans` and `scope`")
for hit in load("bypasses.json"):
    fid = parse_args(hit["text"]).get("id")
    if fid not in defs:
        line = hit["range"]["start"]["line"] + 1
        errors.append(f"{hit['file']}:{line}: funnel_bypass names unknown funnel {fid!r}")

for fid, (where, args) in defs.items():
    exempt_attr = r'^#\[(turso_macros::)?funnel(_bypass)?\(\s*id\s*=\s*"' + re.escape(fid) + '"'
    rule = {
        "id": fid,
        "language": "rust",
        "severity": "error",
        "message": f"This code goes around the funnel {fid!r} ({where}). Call the funnel, "
        f"or mark the code with #[turso_macros::funnel_bypass(id = \"{fid}\", reason = \"...\")].",
        "rule": {"all": [
            {"any": [{"pattern": p} for p in args["bans"]]},
            {"not": {"inside": {"stopBy": "end", "kind": "mod_item",
                                "has": {"field": "name", "regex": "^tests$"}}}},
            {"not": {"inside": {
                "stopBy": "end",
                "any": [{"kind": k} for k in ("function_item", "impl_item", "mod_item", "trait_item")],
                # In tree-sitter, an attribute is a sibling before its item.
                "follows": {
                    "stopBy": {"not": {"any": [{"kind": "attribute_item"}, {"kind": "line_comment"}, {"kind": "block_comment"}]}},
                    "kind": "attribute_item",
                    "regex": exempt_attr,
                },
            }}},
        ]},
        "files": args["scope"],
    }
    if args.get("ignores"):
        rule["ignores"] = args["ignores"]
    with open(f"{work}/rules/{fid}.yml", "w") as f:
        json.dump(rule, f, indent=1)

for e in errors:
    print(f"lint-funnels: {e}", file=sys.stderr)
sys.exit(1 if errors else 0)
EOF

cd "$root"
# ast-grep exits 1 when it finds an error-level match.
ast-grep scan --config "$work/sgconfig.yml" .

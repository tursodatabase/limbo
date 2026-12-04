#!/usr/bin/env bash
# Translates the turso_protocols crate to Lean with Charon and Aeneas and
# writes TursoProtocols/{Types,Funs,FunsExternal}.lean.
# Needs charon and aeneas on PATH (Charon e24d7237, Aeneas 7d2dc399).
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
crate="$(cd "$here/.." && pwd)"
out="$here/TursoProtocols"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# Aeneas names the Lean modules after the .llbc file: TursoProtocols.*.
charon cargo --preset=aeneas --dest-file "$tmp/turso_protocols.llbc" -- \
  --manifest-path "$crate/Cargo.toml" -p turso_protocols
aeneas -backend lean -split-files "$tmp/turso_protocols.llbc" -dest "$tmp/lean"

mkdir -p "$out"
cp "$tmp/lean/Types.lean" "$tmp/lean/Funs.lean" "$out/"
# The template declares the external functions as axioms. Keep them as axioms.
cp "$tmp/lean/FunsExternal_Template.lean" "$out/FunsExternal.lean"
grep -q '^public import TursoProtocols.Types$' "$out/Funs.lean"

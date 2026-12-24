#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"

entry=src/bud-three-join-check.coil
expected=fixtures/bud/three-join.expected
"$coil" build "$entry" --debug-checks -o "$out/three-join-debug"
"$coil" build "$entry" --release -o "$out/three-join-release"
env -i PATH=/nonexistent "$out/three-join-debug" | LC_ALL=C sort > "$out/three-join-debug.txt"
env -i PATH=/nonexistent "$out/three-join-release" | LC_ALL=C sort > "$out/three-join-release.txt"
env -i PATH=/nonexistent BLOOM_REFERENCE=1 "$out/three-join-release" | LC_ALL=C sort > "$out/three-join-reference.txt"
for mode in debug release reference; do
  diff -u "$expected" "$out/three-join-$mode.txt"
done
if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-three-join-upstream.rb "$BUD_CHECKOUT" | LC_ALL=C sort > "$out/three-join-bud.txt"
  diff -u "$expected" "$out/three-join-bud.txt"
  echo 'Pinned Bud and Coil agree on all 22 three-input join observations'
fi

if (cd fixtures/bud-invalid && "$coil" build ambiguous-join.coil --release \
    -o "$out/three-join-invalid") > "$out/three-join-invalid.txt" 2>&1; then
  echo 'Ambiguous three-input join compiled' >&2
  exit 1
fi
rg -F 'ambiguous-join.bloom:8:48: ambiguous join column' "$out/three-join-invalid.txt"
echo 'Three-input natural and explicit joins pass in debug, release, and reference modes'

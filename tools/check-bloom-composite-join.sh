#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"
entry=src/bud-composite-join-check.coil
"$coil" fmt --check "$entry"
"$coil" build "$entry" --debug-checks -o "$out/composite-join-debug"
"$coil" build "$entry" --release -o "$out/composite-join-release"
env -i PATH=/nonexistent "$out/composite-join-debug" > "$out/composite-join-debug.txt"
env -i PATH=/nonexistent "$out/composite-join-release" > "$out/composite-join-release.txt"
env -i PATH=/nonexistent BLOOM_REFERENCE=1 "$out/composite-join-release" > "$out/composite-join-reference.txt"
cmp "$out/composite-join-release.txt" "$out/composite-join-debug.txt"
cmp "$out/composite-join-release.txt" "$out/composite-join-reference.txt"
if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-composite-join-upstream.rb "$BUD_CHECKOUT" > "$out/composite-join-bud.txt"
  cmp "$out/composite-join-release.txt" "$out/composite-join-bud.txt"
  echo 'Pinned Bud and Coil agree on all 27 composite-join observations'
fi
echo 'Explicit and natural joins preserve both keys, ignore predicate order, and observe deferred updates next tick'

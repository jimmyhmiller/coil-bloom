#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
ruby=${RUBY:-ruby}
cd "$repo"

source=fixtures/bud/quorum-provenance.bloom
runner=tools/bloom-omissions.rb
"$coil" build src/bud-provenance-check.coil --debug-checks -o "$out/bloom-provenance-debug"
"$coil" build src/bud-provenance-check.coil --release -o "$out/bloom-provenance"
"$ruby" "$runner" "$out/bloom-provenance" "$source" --check "$out/provenance"
"$ruby" "$runner" "$out/bloom-provenance-debug" "$source" --replay "$out/provenance/counterexample.json" \
  > "$out/provenance/counterexample-debug.trace"
cmp "$out/provenance/counterexample.trace" "$out/provenance/counterexample-debug.trace"
env -i PATH=/nonexistent "$out/bloom-provenance" 1 bug forward trace \
  > "$out/provenance/counterexample-native.trace"
cmp "$out/provenance/counterexample.trace" "$out/provenance/counterexample-native.trace"

"$coil" emit-ir src/bud-provenance-check.coil --release > "$out/provenance/traced.ll"
"$coil" emit-ir src/bud-node.coil --release > "$out/provenance/normal.ll"
if rg -q 'langkit\.(reader|peg)|bloom\.bud-compiler' "$out/provenance/traced.ll" ||
   rg -q 'bloom\.bud-provenance' "$out/provenance/normal.ll"; then
  echo 'unexpected compiler or provenance code in native Bloom IR' >&2
  exit 1
fi
if ! rg -q 'bud-provenance.fire-row' "$out/provenance/traced.ll"; then
  echo 'traced Bloom IR has no generated provenance calls' >&2
  exit 1
fi

awk '/^define .*quorum_provenance\.tick!"\(/{reading=1} reading {print} reading && /^}$/ {exit}' \
  "$out/provenance/traced.ll" > "$out/provenance/plain-tick.ll"
if [[ ! -s "$out/provenance/plain-tick.ll" ]] ||
   rg -q 'bud-provenance|tick-traced' "$out/provenance/plain-tick.ll"; then
  echo 'the ordinary tick of the opted-in module is missing or traced' >&2
  exit 1
fi

work=$(mktemp -d "$out/provenance-negative.XXXXXXXX")
cp -R src fixtures "$work/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" Coil.toml > "$work/Coil.toml"
sed 's/    admitted <= stage2/    admitted <+ stage2/' "$source" > "$work/$source"
if (cd "$work" && "$coil" build src/bud-provenance-check.coil --release \
    -o "$out/bloom-provenance-negative") > "$out/provenance/unsupported.txt" 2>&1; then
  echo 'Unsupported deferred rule compiled with provenance enabled' >&2
  exit 1
fi
rg 'quorum-provenance\.bloom:[0-9]+:[0-9]+: provenance supports immediate positive rules' \
   "$out/provenance/unsupported.txt"

if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-provenance-upstream.rb "$BUD_CHECKOUT" |
    tee "$out/provenance/bud-threshold.txt"
fi

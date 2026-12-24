#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"

entry=src/bud-lattice-fields-check.coil
guest=fixtures/bud/lattice-fields.bloom
"$coil" build "$entry" --debug-checks -o "$out/bloom-lattice-fields-debug"
"$coil" build "$entry" --release -o "$out/bloom-lattice-fields"
env -i PATH=/nonexistent "$out/bloom-lattice-fields-debug" > "$out/lattice-fields-debug.txt"
env -i PATH=/nonexistent "$out/bloom-lattice-fields" > "$out/lattice-fields.txt"
env -i PATH=/nonexistent BLOOM_REFERENCE=1 "$out/bloom-lattice-fields" > "$out/lattice-fields-reference.txt"
cmp "$out/lattice-fields.txt" "$out/lattice-fields-debug.txt"
cmp "$out/lattice-fields.txt" "$out/lattice-fields-reference.txt"
cmp "$out/lattice-fields.txt" fixtures/bud/lattice-fields.expected
cat "$out/lattice-fields.txt"
if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-lattice-fields-upstream.rb "$BUD_CHECKOUT" > "$out/lattice-fields-bud.txt"
  cmp "$out/lattice-fields.txt" "$out/lattice-fields-bud.txt"
  echo 'Pinned Bud and native traces agree on the same lattice-field source'
fi

workspace=$(mktemp -d "$out/lattice-fields-negative.XXXXXXXX")
cp -R src fixtures "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" Coil.toml > "$workspace/Coil.toml"
# Introduce a second writer with a distinct nominal class but the same carrier.
sed '/    scores <= reading/p; s/^    scores <= reading .*$/    scores <= reading { |r| [r.key, FieldFloor.new(r.score), FieldFloor.new(r.floor), '\''unit'\''] }/' \
  "$guest" > "$workspace/$guest"
if (cd "$workspace" && "$coil" build "$entry" --release -o "$out/lattice-fields-invalid") > "$out/lattice-fields-invalid.txt" 2>&1; then
  echo 'incompatible lattice tuple fields compiled' >&2
  exit 1
fi
rg 'lattice-fields\.bloom:[0-9]+:[0-9]+: tuple field constructs a different lattice type' \
   "$out/lattice-fields-invalid.txt"

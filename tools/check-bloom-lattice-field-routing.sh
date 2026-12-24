#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"

entry=src/bud-lattice-field-routing-check.coil
guest=fixtures/bud/lattice-field-routing.bloom
"$coil" build "$entry" --debug-checks -o "$out/bloom-field-routing-debug"
"$coil" build "$entry" --release -o "$out/bloom-field-routing"
env -i PATH=/nonexistent "$out/bloom-field-routing-debug" > "$out/field-routing-debug.txt"
env -i PATH=/nonexistent "$out/bloom-field-routing" > "$out/field-routing.txt"
env -i PATH=/nonexistent BLOOM_REFERENCE=1 "$out/bloom-field-routing" > "$out/field-routing-reference.txt"
cmp "$out/field-routing.txt" "$out/field-routing-debug.txt"
cmp "$out/field-routing.txt" "$out/field-routing-reference.txt"
cmp "$out/field-routing.txt" fixtures/bud/lattice-field-routing.expected
cat "$out/field-routing.txt"

if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-lattice-field-routing.rb "$BUD_CHECKOUT" > "$out/field-routing-bud.txt"
  cmp "$out/field-routing.txt" "$out/field-routing-bud.txt"
  echo 'Pinned Bud and native traces agree on the same routing rules'
fi

workspace=$(mktemp -d "$out/field-routing-negative.XXXXXXXX")
cp -R src fixtures "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" Coil.toml > "$workspace/Coil.toml"
negative() {
  local variant=$1 edit=$2 expected=$3
  sed "$edit" "$guest" > "$workspace/$guest"
  if (cd "$workspace" && "$coil" build "$entry" --release -o "$out/field-routing-invalid-$variant") \
      > "$out/field-routing-invalid-$variant.txt" 2>&1; then
    echo "Invalid lattice field program compiled ($variant)" >&2
    exit 1
  fi
  rg 'lattice-field-routing\.bloom:[0-9]+:[0-9]+:' "$out/field-routing-invalid-$variant.txt" | rg -F "$expected"
}
negative method "s/p.data.bucket_score('main')/p.data.unknown('main')/" 'unknown method on this lattice type'
negative arity "s/p.data.bucket_score('main')/p.data.bucket_score()/" 'wrong number of lattice method arguments'
negative receiver "s/p.data.bucket_score('main')/p.name.bucket_score('main')/" 'method receiver must be a lattice tuple field'
negative mixed '/    chosen <= /a\
    chosen <= projected { |p| [p.name, p.data] }
' 'tuple field has a different lattice type'

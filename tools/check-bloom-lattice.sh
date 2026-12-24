#!/usr/bin/env bash
set -euo pipefail
out=$1
coil=$2
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"

"$coil" build src/bud-lattice-check.coil --debug-checks -o "$out/bloom-lattice-debug"
"$coil" build src/bud-lattice-check.coil --release -o "$out/bloom-lattice"
env -i PATH=/nonexistent "$out/bloom-lattice-debug" > "$out/bloom-lattice-debug.txt"
env -i PATH=/nonexistent "$out/bloom-lattice" > "$out/bloom-lattice.txt"
env -i PATH=/nonexistent BLOOM_REFERENCE=1 "$out/bloom-lattice" > "$out/bloom-lattice-reference.txt"
cmp "$out/bloom-lattice-debug.txt" "$out/bloom-lattice.txt"
cmp "$out/bloom-lattice-reference.txt" "$out/bloom-lattice.txt"
rg '^upstream ' "$out/bloom-lattice.txt" > "$out/bloom-lattice-upstream-derived.txt"
cmp fixtures/bud/custom-lattice.expected "$out/bloom-lattice-upstream-derived.txt"
cat "$out/bloom-lattice.txt"
if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-lattice-upstream.rb "$BUD_CHECKOUT" \
    > "$out/bloom-lattice-bud.txt"
  cmp "$out/bloom-lattice-bud.txt" "$out/bloom-lattice-upstream-derived.txt"
  echo 'Pinned Bud and native Coil agree on the same guest source'
fi

"$coil" emit-ir src/bud-lattice-check.coil --release > "$out/bloom-lattice.ll"
if rg -q 'langkit\.(reader|peg)|bloom\.bud-compiler' "$out/bloom-lattice.ll"; then
  echo 'The custom lattice runner contains reader code' >&2
  exit 1
fi

work=$(mktemp -d "$out/lattice-negative.XXXXXXXX")
cp -R src fixtures "$work/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" Coil.toml > "$work/Coil.toml"
source_file=fixtures/bud/custom-lattice.bloom
target=$work/$source_file

variant() {
  sed "$1" "$source_file" > "$target"
  if cmp -s "$source_file" "$target"; then
    echo "Lattice fixture mutation made no change" >&2
    return 1
  fi
}

negative() {
  local name=$1 edit=$2 diagnostic=$3
  variant "$edit"
  if (cd "$work" && "$coil" build src/bud-lattice-check.coil --release \
      -o "$out/bloom-lattice-$name") > "$out/bloom-lattice-$name.txt" 2>&1; then
    echo "Invalid lattice compiled ($name)" >&2
    exit 1
  fi
  rg 'custom-lattice\.bloom:[0-9]+:[0-9]+:' "$out/bloom-lattice-$name.txt" | rg -F "$diagnostic"
}
negative mixed 's/replica <= scores/replica <= lowest/' 'cannot merge different lattice types'
negative arity "s/empty_map.at('absent')/empty_map.at()/" 'wrong number of lattice method arguments'
negative undeclared "s/empty_map.at('absent')/empty_map.unknown('absent')/" 'unknown method on this lattice type'
negative reveal-cycle 's/counted <= scores.cardinality()/counted <= sizes/' 'same-tick dependency cycle'
negative wrong-result 's/self.class.new(\[@v, other.reveal\].compact.max)/Floor.new(0)/' 'method returns a different lattice type'

variant "s/'j' => Score.new(20)/'j' => Floor.new(20)/"
(cd "$work" && "$coil" build src/bud-lattice-check.coil --release -o "$out/bloom-lattice-mixed-key")
env -i PATH=/nonexistent BLOOM_LATTICE_EXPECT_REJECTION=1 "$out/bloom-lattice-mixed-key"

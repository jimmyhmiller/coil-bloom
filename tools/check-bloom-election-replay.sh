#!/usr/bin/env bash
set -euo pipefail
out=$1
coil=$2
repo=$(cd "$(dirname "$0")/.." && pwd)
mkdir "$out/election-replay"
replay() {
  local program=$1 path=$out/election-replay/$2
  mkdir -p "$path/a" "$path/b" "$path/c"
  /usr/bin/env -i PATH=/nonexistent "$program" "$path/a" "$path/b" "$path/c"
}

replay "$out/bloom-election-replay-debug" debug > "$out/bloom-election-replay-debug.txt"
replay "$out/bloom-election-replay" release > "$out/bloom-election-replay.txt"
replay "$out/bloom-election-replay" repeated > "$out/bloom-election-repeated.txt"
cmp "$out/bloom-election-replay-debug.txt" "$out/bloom-election-replay.txt"
cmp "$out/bloom-election-repeated.txt" "$out/bloom-election-replay.txt"
cat "$out/bloom-election-replay.txt"

workspace=$out/election-mutation
mkdir "$workspace"
cp -R "$repo/src" "$repo/fixtures" "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" "$repo/Coil.toml" > "$workspace/Coil.toml"
target=$workspace/fixtures/bud/election.bloom

mutant() {
  local name=$1 script=$2 code=$3 diagnostic=$4 observed=0
  sed "$script" "$repo/fixtures/bud/election.bloom" > "$target"
  if cmp -s "$repo/fixtures/bud/election.bloom" "$target"; then echo "mutation made no change" >&2; return 1; fi
  (cd "$workspace" && "$coil" build src/bud-election-replay.coil --release -o "$out/bloom-election-$name")
  replay "$out/bloom-election-$name" "$name" > "$out/bloom-election-$name.txt" || observed=$?
  [[ $observed == "$code" ]]
  rg -Fx "$diagnostic" "$out/bloom-election-$name.txt"
}

mutant duplicate 's/\[a.term\] if a.voter != b.voter/[a.term]/' 65   'distinct-voter check failed: one voter produced a quorum'
mutant unsynced 's/requests <= (done \* tail)/requests <= (plan * tail)/' 66   'durability fence failed before self-vote completion'

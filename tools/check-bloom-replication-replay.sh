#!/usr/bin/env bash
set -euo pipefail
out=$1
coil=$2
repo=$(cd "$(dirname "$0")/.." && pwd)
mkdir "$out/replication-replay"
replay() {
  local program=$1 path=$out/replication-replay/$2
  mkdir -p "$path/a" "$path/b" "$path/c"
  /usr/bin/env -i PATH=/nonexistent BLOOM_REFERENCE="${BLOOM_REFERENCE:-0}" "$program" "$path/a" "$path/b" "$path/c"
}

replay "$out/bloom-replication-replay-debug" debug > "$out/bloom-replication-replay-debug.txt"
replay "$out/bloom-replication-replay" release > "$out/bloom-replication-replay.txt"
replay "$out/bloom-replication-replay" repeated > "$out/bloom-replication-repeated.txt"
cmp "$out/bloom-replication-replay-debug.txt" "$out/bloom-replication-replay.txt"
cmp "$out/bloom-replication-repeated.txt" "$out/bloom-replication-replay.txt"
BLOOM_REFERENCE=1 replay "$out/bloom-replication-replay" reference > "$out/bloom-replication-reference.txt"
cmp "$out/bloom-replication-replay.txt" "$out/bloom-replication-reference.txt"
for node in a b c; do
  for image in bloom.snapshot bloom.wal; do
    cmp "$out/replication-replay/release/$node/$image" "$out/replication-replay/reference/$node/$image"
  done
done
cat "$out/bloom-replication-replay.txt"
echo 'Reference and optimized Raft replay agree on output and exact durable bytes'

workspace=$out/replication-mutation
mkdir "$workspace"
cp -R "$repo/src" "$repo/fixtures" "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" "$repo/Coil.toml" > "$workspace/Coil.toml"
source_file=$repo/fixtures/bud/election.bloom
mutant=$workspace/fixtures/bud/election.bloom
sed 's/ if g.entry_term == b.term//' "$source_file" > "$mutant"
if cmp -s "$source_file" "$mutant"; then echo "current-term mutation made no change" >&2; exit 1; fi
(cd "$workspace" && "$coil" build src/bud-replication-replay.coil --release -o "$out/bloom-replication-without-term-guard")
status=0
replay "$out/bloom-replication-without-term-guard" no-guard > "$out/bloom-replication-without-term-guard.txt" || status=$?
[[ $status == 67 ]]
rg -Fx 'current-term guard failed: an older-term majority proposed a commit' "$out/bloom-replication-without-term-guard.txt"

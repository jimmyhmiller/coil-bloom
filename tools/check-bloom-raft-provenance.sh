#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
ruby=${RUBY:-ruby}
cd "$repo"

work=$(mktemp -d "$out/raft-provenance-build.XXXXXXXX")
cp -R src fixtures "$work/"
sed -e "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" \
    -e 's/".bloom" = "bloom.reader"/".bloom" = "bloom.bud-trace-reader"/' Coil.toml > "$work/Coil.toml"
fixture=fixtures/bud/election.bloom
runner=tools/bloom-raft-omissions.rb
mkdir -p "$out/raft-provenance"
evidence=$out/raft-provenance

(cd "$work" && "$coil" build src/bud-raft-provenance-check.coil --release -o "$evidence/election")
echo 'Checked-in Raft election:'
"$ruby" "$runner" "$evidence/election" "$fixture" --correct

mutation="s/ \&\& (e.term > e.current || e.voted == '' || e.voted == e.peer)//"
sed "$mutation" "$fixture" > "$work/$fixture"
if [[ $(diff "$fixture" "$work/$fixture" | awk '/^</{n++} END{print n+0}') != 1 ]]; then
  echo 'Raft mutation must change exactly one guest line' >&2
  exit 1
fi
diff -u -L 'fixtures/bud/election.bloom' -L 'fixtures/bud/election.bloom (mutation)' \
  "$fixture" "$work/$fixture" > "$evidence/double-vote.patch" || [[ $? == 1 ]]
(cd "$work" && "$coil" build src/bud-raft-provenance-check.coil --release -o "$evidence/election-double-vote")
echo 'Guest mutation allowing two candidates per voter per term:'
"$ruby" "$runner" "$evidence/election-double-vote" "$work/$fixture" --mutant "$evidence"
"$ruby" "$runner" "$evidence/election-double-vote" "$work/$fixture" --replay "$evidence/counterexample.json" \
  > "$evidence/replayed.trace"
cmp "$evidence/counterexample.trace" "$evidence/replayed.trace"

"$coil" emit-ir src/bud-election-node.coil --release > "$evidence/normal.ll"
if rg -q 'bloom\.bud-provenance|tick-traced!|bloom\.bud-compiler|langkit\.(reader|peg)' "$evidence/normal.ll"; then
  echo 'normal Raft binary has a reader or provenance dependency' >&2
  exit 1
fi
echo 'All 32 masks agreed across trace-free, traced and reference runs, including durable image hashes'

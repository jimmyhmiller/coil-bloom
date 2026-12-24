#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"

"$coil" fmt --check src/bud-*.coil src/reader.coil fixtures/bud-invalid/*.coil
"$coil" build src/bud-check.coil --debug-checks -o "$out/bloom-debug"
"$coil" build src/bud-check.coil --release -o "$out/bloom-release"
"$out/bloom-debug" > "$out/bloom-debug.txt"
"$out/bloom-release" > "$out/bloom-release.txt"
cmp "$out/bloom-debug.txt" "$out/bloom-release.txt"
BLOOM_REFERENCE=1 "$out/bloom-release" > "$out/bloom-reference.txt"
cmp "$out/bloom-release.txt" "$out/bloom-reference.txt"
"$coil" emit-ir src/bud-check.coil --release > "$out/bloom.ll"
if rg -q 'langkit\.(reader|peg)|bloom\.bud-compiler' "$out/bloom.ll"; then
  echo 'Bloom compiler code is present in the compiled program' >&2
  exit 1
fi
./tools/check-bloom-composite-join.sh "$out" "$coil"
./tools/check-bloom-three-join.sh "$out" "$coil"
"$coil" build src/bud-kafka-cursor-check.coil --debug-checks -o "$out/bloom-kafka-cursor-debug"
"$coil" build src/bud-kafka-cursor-check.coil --release -o "$out/bloom-kafka-cursor"
"$out/bloom-kafka-cursor-debug" > "$out/bloom-kafka-cursor-debug.txt"
"$out/bloom-kafka-cursor" > "$out/bloom-kafka-cursor.txt"
BLOOM_REFERENCE=1 "$out/bloom-kafka-cursor" > "$out/bloom-kafka-cursor-reference.txt"
cmp "$out/bloom-kafka-cursor-debug.txt" "$out/bloom-kafka-cursor.txt"
cmp "$out/bloom-kafka-cursor-reference.txt" "$out/bloom-kafka-cursor.txt"
cat "$out/bloom-kafka-cursor.txt"
./tools/check-bloom-lattice.sh "$out" "$coil" | tee "$out/bloom-lattice-gate.txt"
./tools/check-bloom-lattice-fields.sh "$out" "$coil" | tee "$out/bloom-lattice-fields-gate.txt"
./tools/check-bloom-lattice-field-routing.sh "$out" "$coil" | tee "$out/bloom-lattice-field-routing-gate.txt"
./tools/check-bloom-lattice-channel.sh "$out" "$coil" | tee "$out/bloom-lattice-channel-gate.txt"
./tools/check-bloom-provenance.sh "$out" "$coil" | tee "$out/bloom-provenance-gate.txt"
./tools/check-bloom-raft-provenance.sh "$out" "$coil" | tee "$out/bloom-raft-provenance-gate.txt"
"$coil" build src/bud-node.coil --release -o "$out/bloom-node"
"$coil" build src/bud-replay.coil --debug-checks -o "$out/bloom-replay-debug"
"$coil" build src/bud-replay.coil --release -o "$out/bloom-replay"
"$out/bloom-replay-debug" > "$out/bloom-replay-debug.txt"
env -i PATH=/nonexistent "$out/bloom-replay" > "$out/bloom-replay.txt"
env -i PATH=/nonexistent "$out/bloom-replay" > "$out/bloom-replayed.txt"
cmp "$out/bloom-replay-debug.txt" "$out/bloom-replay.txt"
cmp "$out/bloom-replay.txt" "$out/bloom-replayed.txt"
./tools/check-bloom-network.sh "$out"
"$coil" build src/bud-net-cli.coil --release -o "$out/bloom-net"
"$coil" build src/bud-wide-channel-check-node.coil --release -o "$out/bloom-wide-channel"
./tools/check-bloom-wide-channel.sh "$out" | tee "$out/bloom-wide-channel.txt"
"$coil" build src/bud-durable-node.coil --release -o "$out/bloom-durable-node"
"$coil" build src/bud-vote-node.coil --release -o "$out/bloom-vote-node"
"$coil" build src/bud-receipts-check.coil --debug-checks -o "$out/bloom-receipts-debug"
"$coil" build src/bud-receipts-check.coil --release -o "$out/bloom-receipts"
env -i PATH=/nonexistent "$out/bloom-receipts-debug" > "$out/bloom-receipts-debug.txt"
env -i PATH=/nonexistent "$out/bloom-receipts" > "$out/bloom-receipts.txt"
cmp "$out/bloom-receipts-debug.txt" "$out/bloom-receipts.txt"
cat "$out/bloom-receipts.txt"
./tools/check-bloom-durability.sh "$out" | tee "$out/bloom-durability.txt"
"$coil" build src/bud-wal-capacity-check.coil --release -o "$out/bloom-wal-capacity"
./tools/check-bloom-wal-capacity.sh "$out" | tee "$out/bloom-wal-capacity.txt"
BLOOM_WAL_REFS=1 ./tools/check-bloom-wal-capacity.sh "$out" | tee "$out/bloom-wal-ref-capacity.txt"
"$coil" build src/bud-wal-cache-check.coil --release -o "$out/bloom-wal-cache"
./tools/check-bloom-wal-cache.sh "$out" | tee "$out/bloom-wal-cache.txt"
./tools/check-bloom-vote.sh "$out" | tee "$out/bloom-votes.txt"
"$coil" build src/bud-election-node.coil --release -o "$out/bloom-election-node"
"$coil" build src/bud-election-replay.coil --debug-checks -o "$out/bloom-election-replay-debug"
"$coil" build src/bud-election-replay.coil --release -o "$out/bloom-election-replay"
./tools/check-bloom-election.sh "$out" 2>&1 | tee "$out/bloom-election-live.txt"
./tools/check-bloom-election.sh "$out" batches 2>&1 | tee "$out/bloom-batches-live.txt"
./tools/check-bloom-election.sh "$out" producer-identity 2>&1 | tee "$out/bloom-producer-identity.txt"
if [[ $(uname -s) == Darwin ]]; then
  ./tools/check-bloom-election.sh "$out" page-cache 2>&1 | tee "$out/bloom-page-cache.txt"
fi
"$coil" build src/bud-batch-cut.coil --release -o "$out/bloom-batch-cut"
./tools/check-bloom-batch-cuts.sh "$out" | tee "$out/bloom-batch-cuts.txt"
BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1 ./tools/check-bloom-batch-cuts.sh "$out" \
  | tee "$out/bloom-group-batch-cuts.txt"
./tools/check-bloom-election-replay.sh "$out" "$coil"
"$coil" build src/bud-replication-replay.coil --debug-checks -o "$out/bloom-replication-replay-debug"
"$coil" build src/bud-replication-replay.coil --release -o "$out/bloom-replication-replay"
./tools/check-bloom-replication-replay.sh "$out" "$coil"
"$coil" build src/bud-history-check.coil --release -o "$out/bloom-history-check"
history_sizes=(64)
if [[ ${BLOOM_HISTORY_DEEP:-0} == 1 ]]; then history_sizes+=(4100); fi
BLOOM_PIPELINE=0 ./tools/check-bloom-history.sh "$out/bloom-history-check" "$out/history" "${history_sizes[@]}"
BLOOM_PIPELINE=1 ./tools/check-bloom-history.sh "$out/bloom-history-check" "$out/history-pipelined" 64
if [[ $(uname -s) == Darwin ]]; then
  "$coil" build src/bud-pipeline-replay.coil --debug-checks -o "$out/bloom-pipeline-debug"
  "$coil" build src/bud-pipeline-replay.coil --release -o "$out/bloom-pipeline"
  ./tools/check-bloom-pipeline.sh "$out" | tee "$out/bloom-pipeline.txt"
  "$coil" build src/bud-append-group-replay.coil --debug-checks -o "$out/bloom-append-group-debug"
  "$coil" build src/bud-append-group-replay.coil --release -o "$out/bloom-append-group"
  ./tools/check-bloom-append-group.sh "$out" | tee "$out/bloom-append-group.txt"
fi
if [[ ${BLOOM_HISTORY_DEEP:-0} == 1 ]]; then
  ./tools/check-bloom-history-recovery.sh "$out" | tee "$out/bloom-history-recovery.txt"
fi
negative() {
  local fixture=$1 diagnostic=$2
  if (cd fixtures/bud-invalid && "$coil" build "$fixture.coil" --release \
      -o "$out/bloom-$fixture") > "$out/bloom-$fixture.txt" 2>&1; then
    echo "invalid Bloom compiled: $fixture" >&2
    exit 1
  fi
  rg -F "$diagnostic" "$out/bloom-$fixture.txt"
}
negative binding 'binding.bloom:6:29: unbound tuple variable'
negative operator 'operator.bloom:5:10: asynchronous merge requires a channel target'
negative width 'width.bloom:5:12: tuple width does not match collection'
negative schema 'schema.bloom:2:28: duplicate column'
negative negation 'negation.bloom:7:23: same-tick dependency cycle through negation or aggregation'
negative aggregate 'aggregate.bloom:5:13: same-tick dependency cycle through negation or aggregation'
negative parse 'parse.bloom:5:7: expected one of'
negative location 'location.bloom:2:3: addressed channel requires one @ column'
negative readonly 'readonly.bloom:5:3: periodic collection is read-only'
negative duration 'duration.bloom:2:21: period requires whole milliseconds'
negative include 'include.bloom:3:11: include requires an earlier module in this file'
negative growth 'growth.bloom:5:14: same-tick dependency cycle through negation or aggregation or value generation'
negative direct-write 'direct-write.bloom:5:3: durable collection requires a persist effect'
negative fake-receipt 'fake-receipt.bloom:6:3: persistence completion is read-only'
negative persist-target 'persist-target.bloom:3:20: persist requires a durable target'
negative persist-type 'persist-type.bloom:2:29: expected i64, text, or time'
negative byte-arity 'byte-arity.bloom:6:29: wrong number of arguments to byte primitive'
cat "$out/bloom-release.txt" "$out/bloom-replay.txt"
if [[ ${KAFKA_VERIFY:-0} == 1 ]]; then
  ./tools/check-bloom-kafka-wire.sh "$out" "$coil"
fi

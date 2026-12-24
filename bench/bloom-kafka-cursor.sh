#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 3 ]]; then
  printf 'usage: %s <new-output-directory> <old-binary-directory> <new-binary-directory>\n' "$0" >&2
  exit 2
fi
old=$(cd "$2" && pwd)
new=$(cd "$3" && pwd)
mkdir "$1"
out=$(cd "$1" && pwd)
cd "$(dirname "$0")/.."

export BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1
export BENCH_TARGET=bloom BENCH_PRODUCERS=1 BENCH_RECORD_BYTES=1024 BENCH_MAX_REQUEST_BYTES=8192
export BENCH_PROFILE=0 BENCH_WAL_IO=0 BENCH_PRODUCER_BATCH_BYTES=6400 BENCH_VERIFY_SECONDS=180
unset BLOOM_TICK_TRACE BLOOM_STAGE_CPU BLOOM_REFERENCE
for arm in a-3-old a-3-new a-6-new a-6-old b-6-old b-6-new b-3-new b-3-old; do
  printf '\n=== %s ===\n' "$arm"
  uptime
  binaries=$old
  if [[ $arm == *-new ]]; then binaries=$new; fi
  BENCH_BATCH_RECORDS="${arm:2:1}" BENCH_BINARIES="$binaries" \
    ./bench/bloom-kafka-throughput.sh "$out/$arm" 5 12
  uptime
done

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out=$1
warm=${2:-4}
batches=${3:-24}
mkdir "$out"
out=$(cd "$out" && pwd)
export BENCH_WIDE_SHAPE=extended BENCH_PROFILE=0 BENCH_IDEMP_INFLIGHT=5 BENCH_JOURNAL_DEPTH=1
export BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1
window=${BENCH_EXTENDED_WINDOW:-0}
case $window in
  0|1) ;;
  *) echo 'BENCH_EXTENDED_WINDOW must be 0 or 1' >&2; exit 64 ;;
esac
export BLOOM_SEQUENCE_WINDOW=$window BLOOM_PRODUCE_PIPELINE=$window BLOOM_PARTITION_QUEUE=$window
export BLOOM_PIPELINE=0
unset BENCH_WIDE_WIRE_TRACE BLOOM_STREAM_BUFFER_TRACE BLOOM_TICK_TRACE BLOOM_STAGE_CPU BLOOM_TCP_QUEUE_TRACE
for arm in bloom-1 apache-1 apache-2 bloom-2; do
  printf '%s before\n' "$arm" >> "$out/ambient.txt"
  uptime >> "$out/ambient.txt"
  BENCH_TARGET=${arm%-*} ./bench/bloom-kafka-throughput.sh "$out/$arm" "$warm" "$batches"
  printf '%s after\n' "$arm" >> "$out/ambient.txt"
  uptime >> "$out/ambient.txt"
  if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$out/$arm"; fi
done

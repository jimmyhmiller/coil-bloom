#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out=$1
shape=${2:-wide}
total=${3:-640}
if [[ ! $total =~ ^[1-9][0-9]{0,3}$ ]] || (( total < 9 || total > 1000 )); then
  echo "Expected 9–1000 total batches per partition" >&2
  exit 64
fi
case $shape in
  wide) export BENCH_EXTENDED_SMALL_CONTROL=0 ;;
  small) export BENCH_EXTENDED_SMALL_CONTROL=1 ;;
  *) echo 'Expected wide or small' >&2; exit 64 ;;
esac
export BENCH_TARGET=bloom BENCH_EXTENDED_PENDING_BATCHES=1 BENCH_EXTENDED_DEPTH=1000
export BENCH_WIDE_SHAPE=extended BENCH_PROFILE=0 BENCH_IDEMP_INFLIGHT=5 BENCH_JOURNAL_DEPTH=1
export BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1
export BLOOM_SEQUENCE_WINDOW=0 BLOOM_PRODUCE_PIPELINE=0 BLOOM_PARTITION_QUEUE=0 BLOOM_PIPELINE=0
export BLOOM_TCP_DEADLINE_TRACE=1 BLOOM_TCP_QUEUE_TRACE=1 BLOOM_STREAM_BUFFER_TRACE=1
export BLOOM_WAL_REF_TRACE=1 BLOOM_STAGE_CPU=1
export BLOOM_TICK_TRACE=admission,authorized_append,sequence_offer,sequence_match,entry_cached,new_local_entry,send_beat,reprobe,commit_route,initial_route,append_entries,append_result,cache_commit,sequenced_ack,reply_later
unset BENCH_WIDE_WIRE_TRACE
exec ./bench/bloom-kafka-throughput.sh "$out" 8 "$((total - 8))"

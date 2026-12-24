#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=$1
warm=${2:-20}
batches=${3:-180}
mkdir "$out"
out=$(cd "$out" && pwd)
export BENCH_TARGET=bloom BENCH_PROFILE=0 BENCH_WAL_IO=0 BENCH_JOURNAL_DEPTH=1 BENCH_IDEMP_INFLIGHT=5
export BLOOM_FAST_PRODUCE=1 BLOOM_PIPELINE=1 BLOOM_REUSE_WAL=1 BLOOM_GROUP_APPEND=0
export BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1 BLOOM_PARTITION_QUEUE=1 BLOOM_PRODUCE_PIPELINE=1
unset BENCH_WIDE_WIRE_TRACE BLOOM_TICK_TRACE BLOOM_STAGE_CPU BLOOM_TCP_QUEUE_TRACE BLOOM_WORK_PROFILE
relations=frame,admission,record_cursor,publishable,check_producer,producer_lookup,producer_checked,authorized_append,client_intent,entry_receipt,append_entries,append_result,commit_intent,sequenced_ack,reply_later,retired,sequence_reserved
for arm in 1-few-off 1-many-off 2-many-off 2-few-off 3-few-off 3-many-off few-trace many-trace; do
  if [[ $arm == *-trace ]]; then
    shape=${arm%-trace}
    export BENCH_WIDE_WIRE_TRACE=1 BLOOM_TICK_TRACE="$relations" BLOOM_STAGE_CPU=1 BLOOM_TCP_QUEUE_TRACE=1
  else
    shape=${arm#*-}
    shape=${shape%-off}
  fi
  printf '%s before\n' "$arm" >>"$out/ambient.txt"
  uptime >>"$out/ambient.txt"
  BENCH_WIDE_SHAPE="$shape" ./bench/bloom-kafka-throughput.sh "$out/$arm" "$warm" "$batches"
  printf '%s after\n' "$arm" >>"$out/ambient.txt"
  uptime >>"$out/ambient.txt"
  if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$out/$arm"; fi
  if [[ $arm == *-trace ]]; then
    "${RUBY:-ruby}" tools/kafka-bench-inflight.rb "$out/$arm/bloom/producer.log" >"$out/$arm/wire.txt"
    "${RUBY:-ruby}" tools/bloom-produce-profile.rb "$out/$arm/bloom" >"$out/$arm/stages.txt"
  fi
done

unset BENCH_WIDE_WIRE_TRACE BLOOM_TICK_TRACE BLOOM_STAGE_CPU BLOOM_TCP_QUEUE_TRACE
BENCH_WIDE_SHAPE=many BENCH_PROFILE=1 BENCH_WIDE_SAMPLE_GATEWAY=1 \
  ./bench/bloom-kafka-throughput.sh "$out/many-gateway-sample" "$warm" "$batches"

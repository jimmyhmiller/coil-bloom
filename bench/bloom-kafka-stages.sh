#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=$1
warm=${2:-5}
seconds=${3:-12}
ruby=${RUBY:-ruby}
mkdir "$out"
out=$(cd "$out" && pwd)
export BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1
export BENCH_TARGET=bloom BENCH_PRODUCERS=1 BENCH_RECORD_BYTES=1024 BENCH_MAX_REQUEST_BYTES=8192
export BENCH_PROFILE=0 BENCH_WAL_IO=0 BENCH_PRODUCER_BATCH_BYTES=6400 BENCH_VERIFY_SECONDS=180
unset BENCH_BINARIES
relations=admission,record_cursor,publishable,batch_append_cached,client_intent,cache_entry,entry_cached,append_entries,append_result,cache_commit,commit_cached,cache_application,application_cached,batch_ack,reply_later
for item in a-3-off a-3-on a-6-on a-6-off b-6-off b-6-on b-3-on b-3-off; do
  printf '\n=== %s ===\n' "$item"
  if [[ $item == *-on ]]; then
    export BLOOM_TICK_TRACE=$relations BLOOM_STAGE_CPU=1
  else
    unset BLOOM_TICK_TRACE BLOOM_STAGE_CPU
  fi
  uptime
  BENCH_BATCH_RECORDS="${item:2:1}" ./bench/bloom-kafka-throughput.sh "$out/$item" "$warm" "$seconds"
  if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$out/$item"; fi
  uptime
done
for item in a-3-on a-6-on b-6-on b-3-on; do
  "$ruby" tools/bloom-produce-stages.rb "$out/$item/bloom" --cpu > "$out/$item/stages.txt"
done

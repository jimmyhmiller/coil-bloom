#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=$1
warm=${2:-5}
seconds=${3:-20}
pairs=${4:-3}
[[ $pairs =~ ^[1-9][0-9]*$ ]]
mkdir "$out"
out=$(cd "$out" && pwd)
export BENCH_IDEMP_BULK_PRODUCERS=3 BENCH_IDEMP_INFLIGHT=5 BENCH_IDEMP_REQUEST_BYTES=8192
export BENCH_ENABLE_IDEMPOTENCE=1 BENCH_PROFILE=0 BENCH_WAL_IO=0
export BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1
export BLOOM_PRODUCE_PIPELINE=1 BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1
unset BLOOM_TICK_TRACE BLOOM_TCP_QUEUE_TRACE BLOOM_STAGE_CPU BLOOM_WORK_PROFILE
printf 'pair,backend,arm\n' >"$out/order.csv"
for ((pair=1; pair<=pairs; pair++)); do
  if ((pair%2)); then arms=(bloom apache); else arms=(apache bloom); fi
  for target in "${arms[@]}"; do
    arm=$out/pair-$pair-$target
    printf '%s,%s,%s\n' "$pair" "$target" "$arm" >>"$out/order.csv"
    printf '%s before\n' "${arm##*/}" >>"$out/ambient.txt"
    uptime >>"$out/ambient.txt"
    BENCH_TARGET="$target" ./bench/bloom-kafka-throughput.sh "$arm" "$warm" "$seconds"
    printf '%s after\n' "${arm##*/}" >>"$out/ambient.txt"
    uptime >>"$out/ambient.txt"
    ruby tools/kafka-bench-inflight.rb "$arm/$target/producer.log" | tee "$arm/wire.txt"
    if [[ $target == bloom ]]; then
      for node in "$arm"/bloom/node-*; do
        printf '%s ' "${node##*/}"
        find "$node" -maxdepth 1 -name 'bloom.wal*' -type f -exec stat -f '%z' {} + |
          awk '{bytes+=$1; if ($1>max) max=$1} END {printf "segments=%d bytes=%d max_segment=%d\n", NR, bytes, max}'
      done >"$arm/wal.txt"
    fi
    if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$arm"; fi
  done
done

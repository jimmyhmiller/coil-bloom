#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=$1
warm=${2:-5}
seconds=${3:-12}
pairs=${4:-4}
[[ $pairs =~ ^[1-9][0-9]*$ ]]
mkdir "$out"
out=$(cd "$out" && pwd)
export BENCH_PRODUCERS=1 BENCH_RECORD_BYTES=1024 BENCH_MAX_REQUEST_BYTES=8192
export BENCH_PROFILE=0 BENCH_WAL_IO=0 BENCH_PRODUCER_BATCH_BYTES=6400 BENCH_VERIFY_SECONDS=180
export BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1
unset BLOOM_TICK_TRACE BLOOM_TCP_QUEUE_TRACE
if [[ ${BENCH_PAIRED_IDEMP:-0} != 1 ]]; then unset BENCH_BINARIES; fi
printf 'pair,shape,implementation,records_per_request,output\n' > "$out/order.csv"
ambient() {
  printf '%s %s %s\n' "$1" "$2" "$(date -u +%FT%TZ)"
  top -l 2 -s 1 -n 0 | awk '/^Load Avg:|^CPU usage:/{print}'
}
if [[ ${BENCH_PAIRED_IDEMP:-0} == 1 ]]; then
  printf 'pair,inflight,implementation,output\n' > "$out/order.csv"
  for ((pair=1; pair<=pairs; pair++)); do
    if ((pair % 2)); then arms=(1-bloom 1-apache 5-apache 5-bloom)
    else arms=(5-bloom 5-apache 1-apache 1-bloom); fi
    for arm in "${arms[@]}"; do
      inflight=${arm%-*}
      target=${arm#*-}
      run=$out/pair-$pair-$arm
      printf '%s,%s,%s,%s\n' "$pair" "$inflight" "$target" "$run" >> "$out/order.csv"
      uptime >> "$out/ambient.txt"
      BENCH_TARGET="$target" BENCH_IDEMP_INFLIGHT="$inflight" \
        ./bench/bloom-kafka-throughput.sh "$run" "$warm" "$seconds"
      uptime >> "$out/ambient.txt"
      if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$run"; fi
    done
  done
  exit 0
fi

for ((pair=1; pair<=pairs; pair++)); do
  if ((pair % 2)); then
    shapes=(small large)
  else
    shapes=(large small)
  fi
  for shape in "${shapes[@]}"; do
    if [[ $shape == small ]]; then records=3; else records=6; fi
    if [[ $shape == "${shapes[0]}" ]]; then
      targets=(bloom apache)
    else
      targets=(apache bloom)
    fi
    for target in "${targets[@]}"; do
      run=$out/pair-$pair-$shape-$target
      printf '%s,%s,%s,%s,%s\n' "$pair" "$shape" "$target" "$records" "$run" >> "$out/order.csv"
      printf '\nPair %s, %s batch, %s\n' "$pair" "$shape" "$target"
      ambient "$run" before >> "$out/ambient.txt"
      BENCH_TARGET="$target" BENCH_BATCH_RECORDS="$records" \
        ./bench/bloom-kafka-throughput.sh "$run" "$warm" "$seconds"
      ambient "$run" after >> "$out/ambient.txt"
      if [[ -z ${BENCH_BINARIES:-} ]]; then export BENCH_BINARIES="$run"; fi
    done
  done
done

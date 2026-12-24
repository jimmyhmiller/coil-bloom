#!/usr/bin/env bash
# Same pinned producer workload for both native modes and Apache Kafka.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
build=$(cd "$1" && pwd)
mkdir "$2"
out=$(cd "$2" && pwd)

native_run() {
  local label=$1 fresh=$2 profile=$3 scratch
  mkdir "$out/$label"
  KAFKA_TCP_COUNTS=1 KAFKA_FRESH_BACKEND="$fresh" KAFKA_CONTROL_SAMPLE="$profile"     "$repo/native/kafka-check.sh" "$build" control     > "$out/$label/result.json" 2> "$out/$label/run.stderr"
  scratch=$(tail -1 "$out/$label/run.stderr")
  cp "$scratch/control.err" "$scratch/raft-metrics.txt" "$out/$label/"
  for i in 0 1 2; do cp "$scratch/gateway-$i" "$out/$label/"; done
  if [[ $profile == 1 ]]; then
    for file in "$scratch"/*sample.log "$scratch"/*cpu.txt; do
      if [[ -f "$file" ]]; then cp "$file" "$out/$label/"; fi
    done
  fi
  for log in "$out/$label"/gateway-[012]; do
    awk '/^tcp_opens / { opens = $0 } /^produce_profile / { profile = $0 }
         END { if (opens) print opens; if (profile) print profile }' "$log"
  done > "$out/$label/gateway-metrics.txt"
}

{
  sw_vers
  sysctl -n machdep.cpu.brand_string
  coil --version
  /usr/libexec/java_home -v 21
  printf '%s\n' "timed_batches=${KAFKA_CONTROL_SAMPLES:-320}"
  printf '%s\n' "replay: KAFKA_CONTROL_SAMPLES=${KAFKA_CONTROL_SAMPLES:-320} native/kafka-perf.sh BUILD NEW_OUTPUT"
} > "$out/environment.txt"

native_run fresh-1 1 0
native_run reuse-1 0 0
native_run reuse-2 0 0
native_run fresh-2 1 0
"$repo/native/kafka-control.sh" "$build" "$out/apache" > "$out/apache-run.stdout" 2> "$out/apache-run.stderr"
native_run reuse-profile 0 1

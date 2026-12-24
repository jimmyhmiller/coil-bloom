#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
mkdir "$1"
out=$(cd "$1" && pwd)
kafka=$(cd "${KAFKA_HOME:-$repo/../bloom-remake/.tools/kafka_2.13-4.0.0}" && pwd)
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
export KAFKA_HEAP_OPTS='-Xms128m -Xmx512m'
java=$JAVA_HOME/bin/java
base=$(python3 tools/fixture-port-block.py 12)
bootstrap="127.0.0.1:$base,127.0.0.1:$((base+1)),127.0.0.1:$((base+2))"
quorum="1@127.0.0.1:$((base+3)),2@127.0.0.1:$((base+4)),3@127.0.0.1:$((base+5))"
work=$(mktemp -d "$out/cluster.XXXXXXXX")
pids=()
clients=()
sampler=
cleanup() {
  if [[ -n $sampler ]]; then kill -TERM "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; fi
  for pid in "${clients[@]+"${clients[@]}"}" "${pids[@]+"${pids[@]}"}"; do
    [[ -n $pid ]] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  for pid in "${clients[@]+"${clients[@]}"}" "${pids[@]+"${pids[@]}"}"; do
    [[ -n $pid ]] || continue
    wait "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
{
  sw_vers
  sysctl -n machdep.cpu.brand_string hw.logicalcpu
  "$java" -version
  df -h "$out"
} >"$out/host.txt" 2>&1
cluster_id=$("$kafka/bin/kafka-storage.sh" random-uuid)
mkdir "$out/sync"
clang -dynamiclib -O2 -Wall -Wextra -o "$out/sync.dylib" bench/darwin-sync-count.c
mkdir "$out/classes"
"$JAVA_HOME/bin/javac" -proc:none -cp "$kafka/libs/*" -d "$out/classes" bench/KafkaStockOffsetSampler.java
for id in 1 2 3; do
  port=$((base+id-1))
  control=$((base+id+2))
  cat >"$out/broker-$id.properties" <<CONFIG
process.roles=broker,controller
node.id=$id
controller.quorum.voters=$quorum
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$control
advertised.listeners=PLAINTEXT://127.0.0.1:$port
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$work/data-$id
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=3
unclean.leader.election.enable=false
log.flush.interval.messages=9223372036854775807
log.flush.interval.ms=9223372036854775807
offsets.topic.replication.factor=3
CONFIG
  "$kafka/bin/kafka-storage.sh" format -t "$cluster_id" -c "$out/broker-$id.properties" >"$out/format-$id.log" 2>&1
  (
    export BENCH_SYNC_DIR="$out/sync" BENCH_SYNC_PATH='/sat-' BENCH_SYNC_SUFFIX=.log DYLD_INSERT_LIBRARIES="$out/sync.dylib"
    exec "$java" -Xms512m -Xmx768m "-Dkafka.logs.dir=$work/logs-$id" \
      "-Dlog4j2.configurationFile=$kafka/config/log4j2.yaml" -cp "$kafka/libs/*" \
      kafka.Kafka "$out/broker-$id.properties"
  ) >"$out/broker-$id.log" 2>&1 &
  pids+=("$!")
done
for id in 1 2 3; do
  for _ in {1..600}; do
    if rg -q 'Kafka Server started' "$out/broker-$id.log"; then break; fi
    kill -0 "${pids[$((id-1))]}"
    sleep .1
  done
  rg -q 'Kafka Server started' "$out/broker-$id.log"
done
topics() {
  gtimeout 45 "$kafka/bin/kafka-topics.sh" --bootstrap-server "$bootstrap" "$@"
}
describe_isr() {
  local topic=$1 destination=$2 partitions=$3
  for _ in {1..4}; do
    topics --describe --topic "$topic" >"$destination"
    if awk -v n="$partitions" '
      /Partition:/ { for(i=1;i<=NF;i++) if($i=="Isr:") {
        if(split($(i+1),replicas,",")==3) full++
      }}
      END {exit full!=n}
    ' "$destination"; then return 0; fi
    sleep 1
  done
  return 1
}
sync_counts() {
  ruby -e 'totals=Array.new(10,0); ARGV.each { |p| File.binread(p).unpack("Q<*").each_with_index { |v,i| totals[i]+=v } }; p totals' "$out"/sync/*.bin
}
arm() {
  local label=$1 batch=$2 lanes=$3 count=$4 replicas=$5 partitions=$6 request=$7
  local topic=sat-$label dir=$out/$label lane failure=0 node partition replica
  mkdir "$dir"
  topics --create --topic "$topic" --replica-assignment "$replicas" \
    --config min.insync.replicas=3 --config file.delete.delay.ms=1000 >"$dir/create.txt"
  describe_isr "$topic" "$dir/isr-before.txt" "$partitions"
  sync_counts >"$dir/sync-before.txt"
  uptime >"$dir/ambient.txt"
  clients=()
  gtimeout --kill-after=5 120 "$java" -cp "$out/classes:$kafka/libs/*" KafkaStockOffsetSampler \
    "$bootstrap" "$topic" "$partitions" "$((lanes*count))" >"$dir/offset-samples.csv" 2>"$dir/offset-samples.err" &
  sampler=$!
  for _ in {1..150}; do
    if [[ $(wc -l <"$dir/offset-samples.csv") -ge 2 ]]; then break; fi
    kill -0 "$sampler"
    sleep .1
  done
  [[ $(wc -l <"$dir/offset-samples.csv") -ge 2 ]]
  ruby -e 'puts (Time.now.to_f * 1000).to_i' >"$dir/started-ms"
  for ((lane=0; lane<lanes; lane++)); do
    command=(gtimeout --kill-after=5 100 "$kafka/bin/kafka-producer-perf-test.sh"
      --topic "$topic" --num-records "$count" --record-size 1024 --throughput -1 --print-metrics
      --producer-props "bootstrap.servers=$bootstrap" "client.id=$label-$lane"
      acks=all enable.idempotence=true compression.type=none "batch.size=$batch" linger.ms=5
      "max.request.size=$request" max.in.flight.requests.per.connection=5
      buffer.memory=33554432 enable.metrics.push=false)
    printf '%q ' "${command[@]}" >"$dir/command-$lane.txt"
    printf '\n' >>"$dir/command-$lane.txt"
    "${command[@]}" >"$dir/producer-$lane.txt" 2>"$dir/producer-$lane.err" &
    clients+=("$!")
  done
  for pid in "${clients[@]}"; do wait "$pid" || failure=1; done
  clients=()
  ruby -e 'puts (Time.now.to_f * 1000).to_i' >"$dir/completed-ms"
  uptime >>"$dir/ambient.txt"
  sync_counts >"$dir/sync-after.txt"
  [[ $failure == 0 ]]
  wait "$sampler"
  sampler=
  for ((lane=0; lane<lanes; lane++)); do
    rg -q "^$count records sent, .*99th" "$dir/producer-$lane.txt"
    if rg -qi 'Exception|^ERROR|terminal send' "$dir/producer-$lane.err"; then
      cat "$dir/producer-$lane.err" >&2
      return 1
    fi
  done
  describe_isr "$topic" "$dir/isr-after.txt" "$partitions"
  files=()
  for ((partition=0; partition<partitions; partition++)); do
    node=$(awk -v p="$partition" '/Partition:/ { for(i=1;i<=NF;i++) if($i=="Partition:" && $(i+1)==p) for(j=1;j<=NF;j++) if($j=="Leader:") print $(j+1) }' "$dir/isr-after.txt")
    files+=("$work/data-$node/$topic-$partition/"*.log)
  done
  ruby bench/kafka-stock-batch-mix.rb "${files[@]}" >"$dir/batches.csv"
  grep -Fxq "records=$((lanes*count)) $(head -1 "$dir/batches.csv" | cut -d ' ' -f 2-)" "$dir/batches.csv"
  topics --delete --topic "$topic" >"$dir/delete.txt"
  rg 'records sent,' "$dir"/producer-*.txt | tail -16
}
balanced='1:2:3,2:3:1,3:1:2,1:2:3,2:3:1,3:1:2'
case ${BENCH_STOCK_PLAN:-sweep} in
  sweep)
    arm small 6400 1 12000 '1:2:3,1:2:3' 2 8192
    arm batch64 65536 1 480000 '1:2:3,1:2:3' 2 1048576
    arm spread256 262144 1 1000000 "$balanced" 6 1048576
    arm spread256x3 262144 3 400000 "$balanced" 6 1048576
    arm spread256x6 262144 6 200000 "$balanced" 6 1048576
    arm spread256-repeat 262144 1 1000000 "$balanced" 6 1048576
    ;;
  spread)
    arm spread256 262144 1 1000000 "$balanced" 6 1048576
    arm spread256x3 262144 3 400000 "$balanced" 6 1048576
    arm spread256x6 262144 6 200000 "$balanced" 6 1048576
    arm spread256-repeat 262144 1 1000000 "$balanced" 6 1048576
    ;;
  followup)
    arm colocated256 262144 1 640000 '1:2:3,1:2:3' 2 1048576
    arm spread1024x3 1048576 3 480000 "$balanced" 6 4194304
    arm spread1024x6 1048576 6 240000 "$balanced" 6 4194304
    ;;
  *) echo 'BENCH_STOCK_PLAN must be sweep, spread, or followup' >&2; exit 64 ;;
esac
du -sh "$work" >"$out/cluster-final-size.txt"
cleanup
pids=()
# The data directory belongs only to this run. Keep the small evidence above.
rm -rf -- "$work"

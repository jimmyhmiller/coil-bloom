#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
output=$1
seconds=${2:-2}
window=${KAFKA_WINDOW:-4}
comparison=${KAFKA_COMPARISON:-native-default}
mkdir -- "$output"
output=$(cd "$output" && pwd)
root=$(mktemp -d "${TMPDIR:-/tmp}/coil-kafka-rf3.XXXXXXXX")
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
kafka=$(cd "${KAFKA_HOME:-../bloom-remake/.tools/kafka_2.13-4.0.0}" && pwd)
java_home=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
java="$java_home/bin/java"
cp="$kafka/libs/*"
config="$kafka/config"
base=${KAFKA_PORT_BASE:-19470}
brokers=""
controllers=""
for i in 1 2 3; do
  brokers+="127.0.0.1:$((base + i)),"
  controllers+="$i@127.0.0.1:$((base + i + 10)),"
done
{
  sw_vers
  sysctl -n machdep.cpu.brand_string
  df -P "$root"
  "$java" -version 2>&1
} > "$output/host.txt"
shasum -a 256 bench/{raft_kafka.sh,KafkaRaftBytes.java,raft_bytes.py} > "$output/source-sha256.txt"
"$java_home/bin/javac" -proc:none -cp "$cp" -d "$root" bench/KafkaRaftBytes.java
cluster_id=$("$java" -cp "$cp" kafka.tools.StorageTool random-uuid)
for i in 1 2 3; do
  port=$((base + i))
  controller=$((port + 10))
  mkdir "$root/logs-$i"
  cat > "$output/kafka-$i.properties" <<CONFIG
process.roles=broker,controller
node.id=$i
controller.quorum.voters=${controllers%,}
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$controller
advertised.listeners=PLAINTEXT://127.0.0.1:$port
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$root/data-$i
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
log.flush.interval.messages=9223372036854775807
log.flush.interval.ms=9223372036854775807
CONFIG
  "$java" -cp "$cp" kafka.tools.StorageTool format -t "$cluster_id" -c "$output/kafka-$i.properties" \
    > "$output/format-$i.log" 2>&1
done
for i in 1 2 3; do
  "$java" -Xms1g -Xmx1g "-Dkafka.logs.dir=$root/logs-$i" \
    "-Dlog4j2.configurationFile=$config/log4j2.yaml" -cp "$cp" kafka.Kafka "$output/kafka-$i.properties" \
    > "$output/broker-$i.log" 2>&1 &
  pids+=("$!")
done
ready=false
for ((attempt = 0; attempt < 60; attempt++)); do
  if grep -Fq 'Kafka Server started' "$output/broker-1.log" &&
     grep -Fq 'Kafka Server started' "$output/broker-2.log" &&
     grep -Fq 'Kafka Server started' "$output/broker-3.log"; then
    ready=true
    break
  fi
  for pid in "${pids[@]}"; do kill -0 "$pid"; done
  sleep 1
done
if [[ $ready != true ]]; then
  echo "Kafka RF3 did not start, see $output/broker-*.log" >&2
  exit 1
fi
python3 - "$root/payload.bin" <<'PY'
import sys
from bench.raft_bytes import value
with open(sys.argv[1], "wb") as output:
    for sequence in range(1, 262145):
        output.write(value(sequence))
PY
"$java" -Xms1g -Xmx1g "-Dlog4j2.configurationFile=$config/tools-log4j2.yaml" \
  -cp "$root:$cp" KafkaRaftBytes "${brokers%,}" "$seconds" 64 "$window" "$root/payload.bin" \
  "$(IFS=,; echo "${pids[*]}")" "$comparison" > "$output/result.json" 2> "$output/client.stderr"

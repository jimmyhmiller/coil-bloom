#!/usr/bin/env bash
# Same Java client workload against a dedicated local Apache Kafka RF3 control.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
build=$(cd "$1" && pwd)
mkdir -p "$2"
out=$(cd "$2" && pwd)
kafka=$(cd "${KAFKA_HOME:-$repo/../bloom-remake/.tools/kafka_2.13-4.0.0}" && pwd)
java_home=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
java=$java_home/bin/java
cp="$build/kafka-classes:$kafka/libs/*"
scratch=$(mktemp -d "$build/apache-control.XXXXXXXX")
base=$((36000 + RANDOM % 8000))
bootstrap="127.0.0.1:$((base+1)),127.0.0.1:$((base+2)),127.0.0.1:$((base+3))"
voters="1@127.0.0.1:$((base+11)),2@127.0.0.1:$((base+12)),3@127.0.0.1:$((base+13))"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT
id=$("$java" -cp "$cp" kafka.tools.StorageTool random-uuid)
for i in 1 2 3; do
  cat > "$out/apache-$i.properties" <<CONFIG
process.roles=broker,controller
node.id=$i
controller.quorum.voters=$voters
listeners=PLAINTEXT://127.0.0.1:$((base+i)),CONTROLLER://127.0.0.1:$((base+10+i))
advertised.listeners=PLAINTEXT://127.0.0.1:$((base+i))
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$scratch/$i
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
log.flush.interval.messages=9223372036854775807
log.flush.interval.ms=9223372036854775807
CONFIG
  "$java" -cp "$cp" kafka.tools.StorageTool format -t "$id" -c "$out/apache-$i.properties" > "$out/apache-format-$i.log" 2>&1
done
for i in 1 2 3; do
  "$java" -Xms512m -Xmx512m "-Dlog4j2.configurationFile=$kafka/config/log4j2.yaml"     "-Dkafka.logs.dir=$scratch/log-$i" -cp "$cp" kafka.Kafka "$out/apache-$i.properties"     > "$out/apache-$i.log" 2>&1 &
  pids+=("$!")
done
ready=false
for attempt in {1..35}; do
  if rg -l 'Kafka Server started' "$out"/apache-[123].log | wc -l | awk '$1 == 3 {found=1} END {exit !found}'; then
    ready=true
    break
  fi
  for pid in "${pids[@]}"; do kill -0 "$pid"; done
  sleep 1
done
[[ $ready == true ]]
"$java" "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" -cp "$cp" KafkaControl prepare "$bootstrap" bloom-bytes   > "$out/apache-prepare.stdout" 2> "$out/apache-prepare.stderr"
"$java" "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" -cp "$cp" KafkaControl run "$bootstrap" bloom-bytes   > "$out/apache-result.json" 2> "$out/apache-client.stderr"

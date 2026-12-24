#!/usr/bin/env bash
set -euo pipefail

bench=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
mode=${1:-coil}
if [[ $# -gt 2 || ( $mode != coil && $mode != kafka && $mode != all ) ]]; then
  echo "usage: $0 [coil|kafka|all] [new-output-directory]" >&2
  exit 2
fi
if [[ $# -eq 2 ]]; then
  mkdir -- "$2"
  output=$(cd "$2" && pwd)
else
  output=$(mktemp -d "${TMPDIR:-/tmp}/coil-bloom-results.XXXXXXXX")
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/coil-bloom-work.XXXXXXXX")
broker_pid=
cleanup() {
  if [[ -n $broker_pid ]]; then
    kill "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" 2>/dev/null || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
echo "Evidence directory: $output"

{
  date -u '+%Y-%m-%dT%H:%M:%SZ'
  uname -a
  if [[ $(uname -s) == Darwin ]]; then
    sw_vers
    system_profiler SPHardwareDataType | awk '/Chip:|Total Number of Cores:|Memory:/'
    mount | awk '/ on \/System\/Volumes\/Data /'
  else
    lscpu
  fi
  df -P "$work"
} > "$output/host.txt" 2> "$output/host.stderr"
(
  cd "$bench"
  shasum -a 256 run.sh segment.coil ../src/segment.coil summarize.py KafkaControl.java
) > "$output/source-sha256.txt"

if [[ $mode == coil || $mode == all ]]; then
  compiler=${COIL:-coil}
  "$compiler" --version > "$output/coil-version.txt"
  (cd "$bench/.." && "$compiler" build "$bench/segment.coil" -O3 -o "$work/segment") \
    > "$output/coil-build.log" 2>&1
  for run in 1 2 3; do
    (cd "$work" && ./segment) > "$output/coil-$run.csv" 2> "$output/coil-$run.stderr"
  done
  python3 "$bench/summarize.py" "$output"/coil-{1,2,3}.csv | tee "$output/coil-summary.csv"
fi

if [[ $mode == kafka || $mode == all ]]; then
  default_kafka="$bench/../../bloom-remake/.tools/kafka_2.13-4.0.0"
  kafka=$(cd "${KAFKA_HOME:-$default_kafka}" && pwd)
  classpath="$kafka/libs/*"
  if [[ -z ${JAVA_HOME:-} && $(uname -s) == Darwin ]]; then
    JAVA_HOME=$(/usr/libexec/java_home -v 21)
  fi
  : "${JAVA_HOME:?set JAVA_HOME to a Java 21 JDK}"
  "$JAVA_HOME/bin/java" -version > "$output/java-version.txt" 2>&1
  if ! grep -Eq 'version "21[."]' "$output/java-version.txt"; then
    echo 'Kafka control requires Java 21' >&2
    exit 2
  fi
  mkdir "$work/logs"
  java="$JAVA_HOME/bin/java"
  tools_java=("$java" "-Dkafka.logs.dir=$work/logs"
    "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" -cp "$classpath")
  broker_port=${KAFKA_BROKER_PORT:-19092}
  controller_port=${KAFKA_CONTROLLER_PORT:-19292}
  for port in "$broker_port" "$controller_port"; do
    if [[ ! $port =~ ^[1-9][0-9]{0,4}$ ]] || (( port > 65535 )); then
      echo "Invalid Kafka port: $port" >&2
      exit 2
    fi
  done
  if [[ $broker_port == "$controller_port" ]]; then
    echo 'Kafka broker and controller ports must differ' >&2
    exit 2
  fi
  bootstrap="127.0.0.1:$broker_port"
  cat > "$output/kafka-rf1.properties" <<CONFIG
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$controller_port
listeners=PLAINTEXT://$bootstrap,CONTROLLER://127.0.0.1:$controller_port
advertised.listeners=PLAINTEXT://$bootstrap
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$work/kafka-data
auto.create.topics.enable=false
default.replication.factor=1
min.insync.replicas=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.flush.interval.messages=9223372036854775807
log.flush.interval.ms=9223372036854775807
CONFIG

  "$JAVA_HOME/bin/javac" -proc:none -cp "$classpath" -d "$work" "$bench/KafkaControl.java" \
    > "$output/kafka-client-build.log" 2>&1
  "${tools_java[@]}" org.apache.kafka.tools.TopicCommand --version > "$output/kafka-version.txt" 2>&1
  cluster_id=$("${tools_java[@]}" kafka.tools.StorageTool random-uuid)
  "${tools_java[@]}" kafka.tools.StorageTool format -t "$cluster_id" -c "$output/kafka-rf1.properties" \
    > "$output/kafka-format.log" 2>&1
  "$java" -Xms1g -Xmx1g "-Dkafka.logs.dir=$work/logs" \
    "-Dlog4j2.configurationFile=$kafka/config/log4j2.yaml" -cp "$classpath" \
    kafka.Kafka "$output/kafka-rf1.properties" \
    > "$output/kafka-broker.log" 2>&1 &
  broker_pid=$!

  # Wait until this broker reports startup. A conflicting listener cannot satisfy this check.
  ready=false
  for ((attempt = 0; attempt < 60; attempt++)); do
    if ! kill -0 "$broker_pid" 2>/dev/null; then
      break
    fi
    if grep -Fq 'Kafka Server started' "$output/kafka-broker.log"; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ $ready != true ]]; then
    echo "Kafka RF1 broker did not start. See $output/kafka-broker.log" >&2
    exit 1
  fi
  "$java" -Xms1g -Xmx1g "-Dkafka.logs.dir=$work/logs" \
    "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" \
    -cp "$work:$classpath" KafkaControl "$bootstrap" "$broker_pid" \
    > "$output/kafka-rf1.csv" 2> "$output/kafka-client.stderr"
  python3 "$bench/summarize.py" "$output/kafka-rf1.csv" | tee "$output/kafka-summary.csv"
fi

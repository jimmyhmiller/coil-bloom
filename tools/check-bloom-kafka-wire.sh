#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
kafka=${KAFKA_HOME:-"$repo/../bloom-remake/.tools/kafka_2.13-4.0.0"}
kafka=$(cd "$kafka" && pwd)
test -f "$kafka/libs/kafka-clients-4.0.0.jar"
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
cd "$repo"

"$coil" build src/bud-kafka-node.coil --debug-checks -o "$out/bloom-kafka-debug"
"$coil" build src/bud-kafka-node.coil --release -o "$out/bloom-kafka-release"
"$coil" emit-ir src/bud-kafka-node.coil --release > "$out/bloom-kafka.ll"
if rg -q 'langkit\.(reader|peg)|bloom\.bud-compiler' "$out/bloom-kafka.ll"; then
  echo 'Bloom reader code is present in the native Kafka listener' >&2
  exit 1
fi
mkdir "$out/kafka-wire-classes"
"$JAVA_HOME/bin/javac" -proc:none -cp "$kafka/libs/*" -d "$out/kafka-wire-classes" \
  fixtures/bud-wire/KafkaStreamCheck.java fixtures/bud-wire/KafkaMetadataCheck.java \
  fixtures/bud-wire/KafkaRecordBatchCheck.java fixtures/bud-wire/KafkaDataCheck.java \
  fixtures/bud-wire/KafkaFetchBudgetCheck.java fixtures/bud-wire/KafkaFetchWaitCheck.java fixtures/bud-wire/KafkaLargeProduceCheck.java \
  fixtures/bud-wire/StreamLifetimeCheck.java fixtures/bud-wire/KafkaProduceNegativeCheck.java \
  fixtures/bud-wire/KafkaProducerScopeCheck.java fixtures/bud-wire/KafkaLostAckCheck.java
cat > "$out/kafka-wire-log4j2.properties" <<'PROPERTIES'
appender.console.type = Console
appender.console.name = CONSOLE
appender.console.target = SYSTEM_ERR
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %level %logger - %msg%n
rootLogger.level = warn
rootLogger.appenderRef.console.ref = CONSOLE
logger.network.name = org.apache.kafka.clients.NetworkClient
logger.network.level = debug
PROPERTIES
export KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties"

pid=
stop() {
  if [[ -n $pid ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT

run_listener() {
  local mode=$1
  port=$((40000 + RANDOM % 16000))
  local log=$out/bloom-kafka-$mode-node.txt
  /usr/bin/env -i PATH=/nonexistent "$out/bloom-kafka-$mode" "$port" > "$log" 2>&1 &
  pid=$!
  for _ in {1..100}; do
    if rg -Fxq "ready 127.0.0.1:$port" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .02
  done
  cat "$log" >&2
  return 1
}

for mode in debug release; do
  run_listener "$mode"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaStreamCheck "$port" | tee "$out/bloom-kafka-$mode-wire.txt"
  if [[ $mode == release ]]; then
    "$kafka/bin/kafka-topics.sh" --bootstrap-server "127.0.0.1:$port" --list \
      > "$out/bloom-kafka-stock-topics.txt" 2> "$out/bloom-kafka-stock-topics-trace.txt"
    rg -Fx 'bloom' "$out/bloom-kafka-stock-topics.txt"
    "$kafka/bin/kafka-broker-api-versions.sh" --bootstrap-server "127.0.0.1:$port" \
      > "$out/bloom-kafka-stock-versions.txt" 2> "$out/bloom-kafka-stock-versions-trace.txt"
    rg 'Metadata\(3\): 4|ApiVersions\(18\): 0' "$out/bloom-kafka-stock-versions.txt"
    for header in 'API_VERSIONS, apiVersion=4' 'API_VERSIONS, apiVersion=0' 'METADATA, apiVersion=4'; do
      rg -m1 "RequestHeader\(apiKey=$header" "$out/bloom-kafka-stock-topics-trace.txt"
    done
    rg -m1 'Received API_VERSIONS .*apiVersion=4.*errorCode=35' "$out/bloom-kafka-stock-topics-trace.txt"
    rg -m1 'Received API_VERSIONS .*apiVersion=0.*errorCode=0' "$out/bloom-kafka-stock-topics-trace.txt"
    rg -m1 "Received METADATA .*apiVersion=4.*name='bloom'.*leaderId=-1" "$out/bloom-kafka-stock-topics-trace.txt"
    "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
      -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaMetadataCheck "127.0.0.1:$port" \
      2> "$out/bloom-kafka-stock-named-trace.txt" | tee "$out/bloom-kafka-stock-named.txt"
    rg -m1 "Sending METADATA .*apiVersion=4.*MetadataRequestTopic\(.*name='bloom'" "$out/bloom-kafka-stock-named-trace.txt"
  fi
  kill -0 "$pid"
  stop
done
cmp "$out/bloom-kafka-debug-wire.txt" "$out/bloom-kafka-release-wire.txt"

classpath="$out/kafka-wire-classes:$kafka/libs/*"
"$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck wide > "$out/kafka-wide-raft-batch.bin"
./tools/check-bloom-election.sh "$out" wide-batch "$out/kafka-wide-raft-batch.bin" 2>&1 \
  | tee "$out/bloom-kafka-wide-raft.txt"
"$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck > "$out/kafka-record-batch.hex"
./tools/check-bloom-election.sh "$out" batches "$out/kafka-record-batch.hex" "$out/kafka-recovered-batch.hex" \
  2>&1 | tee "$out/bloom-kafka-batch-raft.txt"
cmp "$out/kafka-record-batch.hex" "$out/kafka-recovered-batch.hex"
"$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck "$out/kafka-recovered-batch.hex" \
  | tee "$out/bloom-kafka-batch-decoded.txt"

mkdir "$out/sequence-batches"
sequence_batch() {
  local name=$1
  shift
  "$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck sequenced "$@" \
    > "$out/sequence-batches/$name.hex"
}
sequence_batch first    1 0 0 0
sequence_batch second   1 0 3 3
sequence_batch third    1 0 6 6
sequence_batch conflict 1 0 0 9
sequence_batch unknown 99 0 0 0
sequence_batch epoch    1 1 0 0
BLOOM_PIPELINE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1 \
  ./tools/check-bloom-election.sh "$out" producer-sequences "$out/sequence-batches" \
  2>&1 | tee "$out/bloom-producer-sequences.txt"

"$coil" build src/bud-producer-barrier-replay.coil --debug-checks -o "$out/bloom-producer-barrier"
mkdir "$out/replay-barrier-p0" "$out/replay-barrier-p1"
"$out/bloom-producer-barrier" "$out/replay-barrier-p0" "$out/replay-barrier-p1" \
  "$(cat "$out/sequence-batches/first.hex")" | tee "$out/bloom-producer-barrier.txt"

./tools/check-bloom-stream-lifetime.sh "$out" "$coil" | tee "$out/bloom-stream-lifetime.txt"
BLOOM_PIPELINE=0 BLOOM_FAST_PRODUCE=0 BLOOM_GROUP_APPEND=0 BLOOM_REUSE_WAL=0 \
  ./tools/check-bloom-kafka-data.sh "$out" "$kafka" \
  | tee "$out/bloom-kafka-data.txt"
BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1 \
  ./tools/check-bloom-kafka-data.sh "$out" "$kafka" \
  | tee "$out/bloom-kafka-data-pipelined.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" \
  | tee "$out/bloom-kafka-partitions.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" budgets \
  | tee "$out/bloom-kafka-fetch-budget.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" long-poll \
  | tee "$out/bloom-kafka-fetch-wait.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" large-fetch \
  | tee "$out/bloom-kafka-fetch-large.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" large-produce \
  | tee "$out/bloom-kafka-produce-large.txt"

BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" wide-produce \
  | tee "$out/bloom-kafka-produce-wide.txt"
for history in 8 96; do
  BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" wide-wal-refs "$history" \
    | tee "$out/bloom-kafka-wal-refs-$history.txt"
done

BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-scope \
  | tee "$out/bloom-kafka-producer-scope.txt"

BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-stock \
  | tee "$out/bloom-kafka-producer-stock.txt"

./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" group-lookup \
  | tee "$out/bloom-kafka-group-foundation.txt"
./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" group-membership \
  | tee "$out/bloom-kafka-group-membership.txt"

if [[ $(uname -s) == Darwin ]]; then
  mkdir "$out/window-batches"
  for batch in 0 1 2 3 4 5; do
    sequence_batch "../window-batches/$batch" 2 0 "$((batch*3))" "$((batch*3))"
  done
  "$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck sequenced-range 2 18 288 > "$out/window-batches/deep.hex"
  "$JAVA_HOME/bin/java" -cp "$classpath" KafkaRecordBatchCheck sequenced 2 0 0 999 > "$out/window-batches/conflict.hex"
  ./tools/check-bloom-election.sh "$out" producer-window "$out/window-batches" \
    2>&1 | tee "$out/bloom-producer-window.txt"
  BLOOM_SEQUENCE_INDEX=1 ./tools/check-bloom-election.sh "$out" producer-window "$out/window-batches" \
    2>&1 | tee "$out/bloom-producer-index.txt"
  ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-disabled \
    | tee "$out/bloom-kafka-producer-cache-disabled.txt"
  BLOOM_PRODUCE_PIPELINE="${BLOOM_PRODUCER_CHECK_SHARE:-0}" BLOOM_FAST_PRODUCE=1 \
    ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache \
    | tee "$out/bloom-kafka-producer-cache.txt"
  BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-stock \
    | tee "$out/bloom-kafka-producer-cache-stock.txt"
  BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-overlap \
    | tee "$out/bloom-kafka-producer-overlap.txt"
  BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-lost-ack \
    | tee "$out/bloom-kafka-producer-lost-ack.txt"
  BLOOM_PRODUCE_PIPELINE=1 BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-overlap \
    | tee "$out/bloom-kafka-producer-pipeline-overlap.txt"
  BLOOM_SEQUENCE_WINDOW=1 BLOOM_PRODUCE_PIPELINE=1 BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-lost-ack \
    | tee "$out/bloom-kafka-producer-pipeline-lost-ack.txt"
  BLOOM_SEQUENCE_WINDOW=1 BLOOM_PRODUCE_PIPELINE=1 BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-overlap \
    | tee "$out/bloom-kafka-producer-gateway-window.txt"
  BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1 BLOOM_PRODUCE_PIPELINE=1 BLOOM_FAST_PRODUCE=1 \
    ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-cache-lost-ack \
    | tee "$out/bloom-kafka-producer-index-lost-ack.txt"
  for queue_check in producer-cache-queue-close producer-cache-stock producer-cache-lost-ack \
      wide-producer-cache-stock wide-producer-cache-lost-ack; do
    BLOOM_PARTITION_QUEUE=1 BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1 BLOOM_PRODUCE_PIPELINE=1 BLOOM_FAST_PRODUCE=1 \
      ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" "$queue_check" \
      | tee "$out/bloom-kafka-queue-$queue_check.txt"
  done
  BLOOM_TEST_WAL_REFS=1 BLOOM_SEQUENCE_INDEX=1 ./tools/check-bloom-election.sh "$out" producer-window "$out/window-batches" \
    2>&1 | tee "$out/bloom-kafka-wal-refs-window.txt"
  for count in 8 96; do
    BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1 BLOOM_PARTITION_QUEUE=1 BLOOM_PRODUCE_PIPELINE=1 \
      ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" wide-wal-refs-cache "$count" \
      | tee "$out/bloom-kafka-wal-refs-cache-$count.txt"
  done
  BLOOM_SEQUENCE_WINDOW="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_PARTITION_QUEUE="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_PRODUCE_PIPELINE="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1 \
    ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" wide-wal-refs-extended \
    | tee "$out/bloom-kafka-extended.txt"
  BLOOM_SEQUENCE_WINDOW="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_PARTITION_QUEUE="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_PRODUCE_PIPELINE="${BLOOM_TEST_EXTENDED_WINDOW:-0}" \
  BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1 BLOOM_TEST_EXTENDED_COLD=1 BLOOM_WAL_REF_TRACE=1 \
    ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" wide-wal-refs-extended \
    | tee "$out/bloom-kafka-extended-cold.txt"
  for phase in stock lost-ack; do
    BLOOM_TEST_WAL_REFS=1 BLOOM_WAL_REF_TRACE=1 BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1 BLOOM_PARTITION_QUEUE=1 BLOOM_PRODUCE_PIPELINE=1 \
      ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" "wide-producer-cache-$phase" \
      | tee "$out/bloom-kafka-wal-refs-$phase.txt"
  done
fi

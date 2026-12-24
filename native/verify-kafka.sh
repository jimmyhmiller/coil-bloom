#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$(cd "$1" && pwd)
coil=$2
kafka=$(cd "${KAFKA_HOME:-$here/../../bloom-remake/.tools/kafka_2.13-4.0.0}" && pwd)
test -f "$kafka/libs/kafka-clients-4.0.0.jar"
java_home=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
cd "$here"

"$coil" build kafka-main.coil --release -o "$out/native-kafka"
"$coil" build kafka-trace.coil --release -o "$out/native-kafka-trace"
"$coil" build kafka-cut.coil --release -o "$out/native-kafka-cut"
"$coil" build kafka-channel-check.coil --release -o "$out/native-kafka-channel-check"
"$coil" emit-ir kafka-main.coil --release > "$out/native-kafka.ll"
if rg 'native\.kafka\.evaluate-trace|derive [0-9]+:[0-9]+' "$out/native-kafka.ll"; then
  echo 'provenance leaked into the native Kafka listener' >&2
  exit 1
fi
mkdir "$out/kafka-classes"
"$java_home/bin/javac" -proc:none -cp "$kafka/libs/*" -d "$out/kafka-classes" \
  ../kafka_gateway/StockClient.java KafkaWireCheck.java KafkaControl.java StockIdempotent.java KafkaChannelCheck.java
./kafka-check.sh "$out" reconnect > "$out/native-kafka-reconnect.txt"
./kafka-check.sh "$out" plain > "$out/native-kafka-stock.txt"
KAFKA_FRESH_BACKEND=1 ./kafka-check.sh "$out" plain > "$out/native-kafka-fresh.txt"
cmp "$out/native-kafka-stock.txt" "$out/native-kafka-fresh.txt"
./kafka-check.sh "$out" trace > "$out/native-kafka-traced.txt"
cmp "$out/native-kafka-stock.txt" "$out/native-kafka-traced.txt"
rg -q '^derive [0-9]+:[0-9]+ outcome\(0,' "$out"/kafka-trace.*/gateway-*
./kafka-check.sh "$out" isr > "$out/native-kafka-isr.txt"
./kafka-check.sh "$out" idem > "$out/native-kafka-idempotent.txt"
./kafka-check.sh "$out" overlap > "$out/native-kafka-overlap.txt"
echo 'Native Kafka 4.0.0 produce, fetch, late-reply reconnect, lost-reply idempotence, cold restart, captured ISR and fresh/reuse/trace equivalence passed'

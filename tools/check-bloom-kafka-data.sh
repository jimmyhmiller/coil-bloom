#!/usr/bin/env bash
set -euo pipefail
out=$1
kafka=$2
work=$(mktemp -d "$out/kafka-data.XXXXXXXX")
raft=$out/bloom-election-node
broker=$out/bloom-kafka-release
client=$out/bloom-net
base=$((41000 + RANDOM % 12000))
peers=("127.0.0.1:$base" "127.0.0.1:$((base+1))" "127.0.0.1:$((base+2))")
ports=("$((base+3))" "$((base+4))" "$((base+5))")
peer_config=("${peers[0]}" "${ports[0]}" "${peers[1]}" "${ports[1]}" "${peers[2]}" "${ports[2]}")
bootstrap="127.0.0.1:${ports[0]},127.0.0.1:${ports[1]},127.0.0.1:${ports[2]}"
observer="127.0.0.1:$((base+6))"
rafts=("" "" "")
brokers=("" "" "")
clean() {
  for pid in "${rafts[@]}" "${brokers[@]}"; do
    if [[ -n $pid ]]; then kill -KILL "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
}
trap clean EXIT
ready() {
  local log=$1 pid=$2 endpoint=$3
  for _ in {1..150}; do
    if rg -Fxq "ready $endpoint" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .02
  done
  cat "$log" >&2
  return 1
}
start_raft() {
  local i=$1 generation=$2 log=$work/raft-$1-$2.txt
  (cd "$work/$i" && exec /usr/bin/env -i PATH=/nonexistent \
    BLOOM_PIPELINE="${BLOOM_PIPELINE:-0}" BLOOM_GROUP_APPEND="${BLOOM_GROUP_APPEND:-0}" \
    BLOOM_REUSE_WAL="${BLOOM_REUSE_WAL:-0}" "$raft" "${peers[$i]}" "${peers[@]}") > "$log" 2>&1 &
  rafts[$i]=$!
  ready "$log" "${rafts[$i]}" "${peers[$i]}"
}
start_broker() {
  local i=$1 log=$work/broker-$1.txt
  /usr/bin/env -i PATH=/nonexistent BLOOM_FAST_PRODUCE="${BLOOM_FAST_PRODUCE:-0}" \
    "$broker" "${ports[$i]}" "${peer_config[@]}" > "$log" 2>&1 &
  brokers[$i]=$!
  ready "$log" "${brokers[$i]}" "127.0.0.1:${ports[$i]}"
}
stock() {
  local label=$1
  shift
  local log=$work/$label.txt
  if "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
      -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaDataCheck "$bootstrap" "$@" 2> "$log"; then
    return
  fi
  tail -35 "$log" >&2
  for file in "$work"/broker-*.txt "$work"/raft-*.txt; do tail -8 "$file" >&2; done
  return 1
}
await_applied() {
  local i=$1 index=$2 answer
  for _ in {1..100}; do
    answer=$(/usr/bin/env -i PATH=/nonexistent "$client" "$observer" "${peers[$i]}" \
      client_read read_reply 140 "s=$observer" i=99 "i=$index") || answer=
    if [[ $answer == "read_reply i=99 i=$index i=$index i=$index i=$index "* ]]; then
      echo "Raft node $i has exactly $index applied batch entries"
      return
    fi
    sleep .025
  done
  echo "node $i did not reach exactly $index applied batches, last: $answer" >&2
  return 1
}
for i in 0 1 2; do
  mkdir "$work/$i"
  (cd "$work/$i" && /usr/bin/env -i PATH=/nonexistent "$raft" init)
  start_raft "$i" initial
done
for i in 0 1 2; do start_broker "$i"; done
old=$(stock old-leader leader)
[[ $old =~ ^[012]$ ]]
echo "Stock Metadata reported leader broker $old"
stock default-producer no-idempotence-advertised
"$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaProduceNegativeCheck \
  "${ports[$old]}" "${ports[$(( (old+1) % 3 ))]}" "$out/kafka-record-batch.hex"
stock produce-before produce 0 3
stock fetch-before fetch 0 3
for i in 0 1 2; do await_applied "$i" 1; done

kill -KILL "${rafts[$old]}" "${brokers[$old]}"
wait "${rafts[$old]}" 2>/dev/null || true
wait "${brokers[$old]}" 2>/dev/null || true
rafts[$old]=
brokers[$old]=
new=$(stock new-leader leader)
[[ $new =~ ^[012]$ && $old != "$new" ]]
echo "Killed Raft leader and its broker $old; stock Metadata reported new leader $new"
stock fetch-prior fetch 0 3
stock produce-after produce 3 6
stock fetch-after fetch 0 6
start_raft "$old" restarted
start_broker "$old"
for i in 0 1 2; do await_applied "$i" 2; done
stock fetch-restarted fetch 1 6
for i in 0 1 2; do
  if [[ $i != "$new" ]]; then kill -STOP "${rafts[$i]}"; fi
done
"$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaProduceNegativeCheck \
  "${ports[$new]}" minority "$out/kafka-record-batch.hex"
uncommitted=$(/usr/bin/env -i PATH=/nonexistent "$client" "$observer" "${peers[$new]}" \
  client_read read_reply 500 "s=$observer" i=99 i=3)
[[ $uncommitted == 'read_reply i=99 i=3 i=2 i=2 i=3 i=0 i=0' ]]
echo "Raft confirmed the minority write occupied index 3 locally while commit and apply stayed at index 2"
rg -m1 'Sending PRODUCE request.*apiVersion=4' "$work/produce-before.txt"
rg -m1 'Sending FETCH request.*apiVersion=4' "$work/fetch-after.txt"

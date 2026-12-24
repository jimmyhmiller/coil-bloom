#!/usr/bin/env bash
set -euo pipefail
ulimit -c 0
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$(cd "$1" && pwd)
mode=$2
gateway=$out/native-kafka
[[ $mode != trace ]] || gateway=$out/native-kafka-trace
raft=$out/native-raft
[[ $mode != isr ]] || raft=$out/native-raft-replay
[[ $mode != overlap ]] || raft=$out/native-raft-trace
ctl=$out/native-raftctl
kafka=$(cd "${KAFKA_HOME:-$repo/../bloom-remake/.tools/kafka_2.13-4.0.0}" && pwd)
java_home=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}
classpath="$out/kafka-classes:$kafka/libs/*"
topic=bloom-bytes
scratch=$(mktemp -d "$out/kafka-$mode.XXXXXXXX")
base=$("${PYTHON:-python3}" "$repo/tools/fixture-port-block.py" 8)
raft_ports=("$base" "$((base+1))" "$((base+2))")
kafka_ports=("$((base+3))" "$((base+4))" "$((base+5))")
raft_pids=()
all_pids=()
cleanup() {
  for pid in "${all_pids[@]}"; do kill -KILL "$pid" 2>/dev/null || true; done
  for pid in "${all_pids[@]}"; do wait "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT
fail() { echo "native kafka $mode failed: $*. Logs: $scratch" >&2; exit 1; }
java() {
  "$java_home/bin/java" "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" -cp "$classpath" "$@"
}
java_exec() {
  exec "$java_home/bin/java" "-Dlog4j2.configurationFile=$kafka/config/tools-log4j2.yaml" -cp "$classpath" "$@"
}
status() {
  "$ctl" request "${raft_ports[$1]}" 6 -1 0 "${2:-0}" 0 0 0 0 2>/dev/null
}
wait_status() {
  local match=$1 id=$2 selector=${3:-0} result attempt
  for attempt in {1..200}; do
    result=$(status "$id" "$selector" || true)
    [[ $result != $match ]] || return 0
    sleep .015
  done
  fail "expected $match from node $id, got $result"
}
pulse() {
  local rc=0
  "$ctl" request "${raft_ports[$1]}" 8 -1 0 "$2" 0 0 0 0 || rc=$?
  [[ $rc == 75 ]] || fail "replay tick failed: $rc"
}
leader_above() {
  local old=$1 result id term role unused attempt
  for attempt in {1..200}; do
    for id in 0 1 2; do
      result=$(status "$id" || true)
      read -r unused term role unused <<< "$result"
      if [[ $role == 2 && $term -gt $old ]]; then echo "$id $term"; return 0; fi
    done
    sleep .015
  done
  fail "no leader above term $old"
}
await_log() {
  local match=$1 path=$2 pid=$3 attempt
  for attempt in {1..240}; do
    if rg -q "$match" "$path"; then return 0; fi
    kill -0 "$pid" 2>/dev/null || fail "child $pid exited before '$match'"
    sleep .025
  done
  fail "no '$match' in $path"
}

raft_start() {
  local id=$1
  (cd "$scratch/$id"; exec /usr/bin/env -i PATH=/nonexistent "$raft" "$id" "${raft_ports[@]}")     >> "$scratch/raft-$id" 2>&1 &
  raft_pids[id]=$!
  all_pids+=("$!")
}
raft_stop() {
  kill -KILL "${raft_pids[$1]}"
  wait "${raft_pids[$1]}" 2>/dev/null || true
}
gateway_pids=()
for i in 0 1 2; do
  mkdir "$scratch/$i"
  (cd "$scratch/$i"; /usr/bin/env -i PATH=/nonexistent "$ctl" init)
  raft_start "$i"
done
old=-1
if [[ $mode == idem ]]; then
  read -r old term <<< "$(leader_above 0)"
  for i in 0 1 2; do wait_status "0 $term * $old 0 0 0" "$i"; done
fi
for i in 0 1 2; do
  binary=$gateway
  if [[ $mode == idem && $i == "$old" ]]; then binary=$out/native-kafka-cut; fi
  /usr/bin/env -i PATH=/nonexistent KAFKA_TCP_COUNTS="${KAFKA_TCP_COUNTS:-}" KAFKA_FRESH_BACKEND="${KAFKA_FRESH_BACKEND:-}" "$binary" "$i" "${raft_ports[@]}" "${kafka_ports[@]}" "$topic"     > "$scratch/gateway-$i" 2>&1 &
  gateway_pids[i]=$!
  all_pids+=("$!")
  await_log '^kafka listening ' "$scratch/gateway-$i" "$!"
done

if [[ $mode == idem ]]; then
  bootstrap="127.0.0.1:${kafka_ports[0]},127.0.0.1:${kafka_ports[1]},127.0.0.1:${kafka_ports[2]}"
  java_exec StockIdempotent "$bootstrap" "$topic" "$old" >"$scratch/stock.out" 2>"$scratch/stock.err" &
  stock=$!
  all_pids+=("$stock")
  await_log '^withheld [0-9]+ 0 0$' "$scratch/gateway-$old" "${gateway_pids[old]}"
  read -r event pid sequence offset <<< "$(rg '^withheld ' "$scratch/gateway-$old" | head -1)"
  [[ $pid == 2 && $sequence == 0 && $offset == 0 ]] || fail "unexpected withheld response"
  wait_status "0 $term 2 $old 3 3 0" "$old"
  echo "withheld committed response: producer $pid sequence $sequence original base offset $offset"
  raft_stop "$old"
  read -r replacement next_term <<< "$(leader_above "$term")"
  kill -KILL "${gateway_pids[old]}"
  wait "${gateway_pids[old]}" 2>/dev/null || true
  await_log 'verified 147 exact records' "$scratch/stock.out" "$stock"
  wait "$stock" || fail "default stock producer failed"
  cat "$scratch/stock.out"
  echo "leader $old killed at term $term, automatic retry reached leader $replacement at term $next_term"
  java KafkaWireCheck "${kafka_ports[replacement]}" "$topic" producer-errors "$pid"
  java KafkaWireCheck "${kafka_ports[replacement]}" "$topic" duplicate "$pid"
  # Make the original member catch up before the full restart.
  raft_start "$old"
  read -r code live_term role lead commit last unused <<< "$(status "$replacement")"
  wait_status "0 $live_term 0 $replacement $commit $last 0" "$old"
  for i in 0 1 2; do raft_stop "$i"; done
  # Reopen the cut listener's port as a normal listener. All Raft processes
  # start with empty volatile state and the existing synced journals.
  /usr/bin/env -i PATH=/nonexistent KAFKA_TCP_COUNTS="${KAFKA_TCP_COUNTS:-}" "$gateway" "$old" "${raft_ports[@]}" "${kafka_ports[@]}" "$topic"     > "$scratch/gateway-restart-$old" 2>&1 &
  all_pids+=("$!")
  await_log '^kafka listening' "$scratch/gateway-restart-$old" "$!"
  for i in 0 1 2; do raft_start "$i"; done
  read -r cold cold_term <<< "$(leader_above "$next_term")"
  for i in 0 1 2; do wait_status "0 $cold_term * $cold 0 $last 0" "$i"; done
  java KafkaWireCheck "${kafka_ports[cold]}" "$topic" duplicate "$pid"
  read -r code live_term role lead cold_commit cold_last unused <<< "$(status "$cold")"
  [[ $cold_commit == "$((last + 1))" && $cold_last == "$cold_commit" ]] ||
    fail "retry appended more than the current-term fence"
  echo "cold restart in term $cold_term rebuilt duplicate history from the journal"
  other=$(((cold+1)%3))
  next_pid=$(java KafkaWireCheck "${kafka_ports[other]}" "$topic" init)
  [[ $next_pid == "$((cold_last + 1))" && $next_pid != "$pid" ]] ||
    fail "allocation did not reserve a distinct committed identity"
  [[ $(java KafkaWireCheck "${kafka_ports[cold]}" "$topic" idembatch "$next_pid" 0 147 1) == '0 147' ]] ||
    fail "new producer sequence zero was not admitted at the next logical offset"
  echo "producer $next_pid started its own sequence zero at offset 147"
  exit 0
fi

if [[ $mode == overlap ]]; then
  for i in 0 1 2; do wait_status '0 0 0 -1 0 0 0' "$i"; pulse "$i" 0; done
  pulse 0 300
  for i in 0 1 2; do wait_status '0 1 * 0 0 0 0' "$i"; done
  java_exec KafkaWireCheck "${kafka_ports[1]}" "$topic" init > "$scratch/init" 2> "$scratch/init.err" &
  waiting_init=$!
  all_pids+=("$waiting_init")
  wait_status '0 1 2 0 0 1 0' 0
  pulse 0 341
  for i in 2 3; do wait_status '6 1 2 0 0 1 2' 0 "$i"; done
  pulse 0 342
  wait_status '0 1 2 0 1 2 0' 0
  pulse 0 343
  for i in 2 3; do wait_status '6 1 2 0 1 2 3' 0 "$i"; done
  pulse 0 344
  wait "$waiting_init" || fail "initial producer allocation"
  pid=$(cat "$scratch/init")
  [[ $pid == 2 ]] || fail "allocation did not identify the control index"

  request_batch() {
    java_exec KafkaWireCheck "${kafka_ports[0]}" "$topic" idembatch "$pid" "$2" "$3" "$4"       > "$scratch/$1" 2> "$scratch/$1.err" &
    all_pids+=("$!")
  }
  request_batch first 0 0 12
  first_pid=$!
  wait_status '0 1 2 0 2 3 0' 0
  request_batch duplicate 0 0 12
  duplicate_pid=$!
  await_log '^derive .* duplicate\(3,1,0,12\)' "$scratch/raft-0" "${raft_pids[0]}"
  request_batch next 12 12 4
  next_pid=$!
  wait_status '0 1 2 0 2 4 0' 0
  [[ ! -s "$scratch/first" && ! -s "$scratch/duplicate" && ! -s "$scratch/next" ]] ||
    fail "a local or duplicate append acknowledged before commit"
  pulse 0 345
  for i in 2 3; do wait_status '6 1 2 0 2 3 4' 0 "$i"; done
  pulse 0 346
  wait "$first_pid" && wait "$duplicate_pid" || fail "overlapping equivalent requests timed out"
  [[ $(cat "$scratch/first") == '0 0' && $(cat "$scratch/duplicate") == '0 0' &&
     ! -s "$scratch/next" ]] || fail "overlapping offsets or next-batch visibility"
  pulse 0 386
  for i in 2 3; do wait_status '6 1 2 0 3 4 5' 0 "$i"; done
  pulse 0 387
  wait "$next_pid" || fail "next sequence timed out"
  [[ $(cat "$scratch/next") == '0 12' ]] || fail "next sequence returned the wrong logical offset"
  wait_status '0 1 2 0 4 4 0' 0
  echo 'replay: exact pending duplicate shared index 3 and base 0, next sequence used index 4 and base 12'
  exit 0
fi

if [[ $mode == isr ]]; then
  for i in 0 1 2; do wait_status '0 0 0 -1 0 0 0' "$i"; pulse "$i" 0; done
  pulse 0 300
  for i in 0 1 2; do wait_status '0 1 * 0 0 0 0' "$i"; done
  java_exec KafkaWireCheck "${kafka_ports[0]}" "$topic" produce > "$scratch/produce" 2> "$scratch/produce.err" &
  producer=$!
  all_pids+=("$producer")
  wait_status '0 1 2 0 0 1 0' 0
  java KafkaWireCheck "${kafka_ports[0]}" "$topic" empty
  kill -KILL "${raft_pids[2]}"
  wait "${raft_pids[2]}" 2>/dev/null || true
  pulse 0 341
  wait_status '6 1 2 0 0 1 2' 0 2
  pulse 0 342
  wait_status '0 1 2 0 1 1 0' 0
  [[ ! -s "$scratch/produce" ]] || fail "majority prematurely acknowledged a captured three-replica request"
  pulse 0 3301
  wait "$producer" || fail "wire client did not receive timeout"
  [[ $(cat "$scratch/produce") == 7 ]] || fail "captured third replica was silently dropped"
  echo 'majority committed, captured ISR of three stayed pending and Produce returned timeout 7'
  exit 0
fi

read -r old term <<< "$(leader_above 0)"
for i in 0 1 2; do wait_status "0 $term * $old 0 0 0" "$i"; done
bootstrap="127.0.0.1:${kafka_ports[0]},127.0.0.1:${kafka_ports[1]},127.0.0.1:${kafka_ports[2]}"
if [[ $mode == reconnect ]]; then
  java KafkaChannelCheck "$out/native-kafka-channel-check" "$old" "${raft_pids[old]}" "${raft_ports[@]}"
  exit 0
fi
if [[ $mode == control ]]; then
  printf 'node writes syncs copied_bytes disk_ns evaluation_ns peer_send_ns send_attempts peer_opens\n' > "$scratch/raft-metrics.txt"
  java_exec KafkaControl run "$bootstrap" "$topic" 2>"$scratch/control.err" &
  workload=$!
  all_pids+=("$workload")
  if [[ ${KAFKA_CONTROL_SAMPLE:-0} == 1 ]]; then
    /usr/bin/sample "${raft_pids[old]}" 3 1 -file "$scratch/raft-cpu.txt" > "$scratch/raft-sample.log" 2>&1 &
    raft_sample=$!
    all_pids+=("$raft_sample")
    /usr/bin/sample "${gateway_pids[old]}" 3 1 -file "$scratch/gateway-cpu.txt" > "$scratch/gateway-sample.log" 2>&1 &
    gateway_sample=$!
    all_pids+=("$gateway_sample")
  fi
  wait "$workload" || fail 'benchmark client failed'
  for i in 0 1 2; do
    metrics=$("$ctl" request "${raft_ports[i]}" 12 -1 0 1 0 0 0 0)
    printf '%s %s\n' "$i" "$metrics" >> "$scratch/raft-metrics.txt"
  done
  if [[ ${KAFKA_CONTROL_SAMPLE:-0} == 1 ]]; then
    wait "$raft_sample" || echo "Raft sampling failed, see logs at $scratch" >&2
    wait "$gateway_sample" || echo "gateway sampling failed, see logs at $scratch" >&2
  fi
  printf '%s\n' "$scratch" >&2
  exit 0
fi
follower=$(((old+1)%3))
java KafkaWireCheck "${kafka_ports[old]}" "$topic" "${kafka_ports[follower]}"
wait_status "0 $term 2 $old 0 0 0" "$old"
mkfifo "$scratch/control"
exec 9<>"$scratch/control"
java_exec StockClient "$bootstrap" "$topic" "$old" <"$scratch/control" >"$scratch/stock.out" 2>"$scratch/stock.err" &
stock=$!
all_pids+=("$stock")
await_log '"phase":"before"' "$scratch/stock.out" "$stock"
kill -KILL "${raft_pids[old]}"
wait "${raft_pids[old]}" 2>/dev/null || true
read -r replacement next_term <<< "$(leader_above "$term")"
printf '%s\n' "$replacement" >&9
await_log '"phase":"after"' "$scratch/stock.out" "$stock"
wait "$stock" || fail "stock client failed"
cat "$scratch/stock.out"
echo "Raft leader $old killed at term $term and replaced by $replacement at term $next_term" >&2

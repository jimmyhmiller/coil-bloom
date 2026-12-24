#!/usr/bin/env bash
set -euo pipefail
out=$1
kafka=$2
work=$(mktemp -d "$out/kafka-partitions.XXXXXXXX")
raft=$out/bloom-election-node
broker=$out/bloom-kafka-release
wide=0
port_count=12
mode=${3:-}
wide_args=()
if [[ $mode == wide-producer-cache-* ]]; then
  mode=${mode#wide-}
  wide_args=(wide)
fi
if [[ $mode == wide-wal-refs* || $mode == wide-produce || ${#wide_args[@]} != 0 ]]; then wide=1; port_count=13; fi
extended=0
if [[ $mode == wide-wal-refs-extended ]]; then
  extended=1
  port_count=14
fi
base=$("${PYTHON:-python3}" "$(dirname "$0")/fixture-port-block.py" "$port_count")
peers=( "127.0.0.1:$base" "127.0.0.1:$((base+1))" "127.0.0.1:$((base+2))"
        "127.0.0.1:$((base+3))" "127.0.0.1:$((base+4))" "127.0.0.1:$((base+5))" )
ports=( "$((base+6))" "$((base+7))" "$((base+8))" )
bootstrap="127.0.0.1:${ports[0]},127.0.0.1:${ports[1]},127.0.0.1:${ports[2]}"
bridge_pid=
stock_pid=
raft_pids=("" "" "" "" "" "")
broker_pids=("" "" "")
clean() {
  if [[ -n $stock_pid ]]; then kill "$stock_pid" 2>/dev/null || true; wait "$stock_pid" 2>/dev/null || true; fi
  for pid in "$bridge_pid" "${raft_pids[@]}" "${broker_pids[@]}"; do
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
experimental_producer=0
cache_producer=0
group_lookup=0
group_membership=0
versions=live-versions
if [[ $wide == 1 ]]; then versions=wide-versions; fi
wal_refs=0
if [[ $mode == wide-wal-refs* || ${BLOOM_TEST_WAL_REFS:-0} == 1 ]]; then wal_refs=1; fi
profile=()
tracker=()
raft_trace=
if [[ $wal_refs == 1 && ( $mode == producer-cache-lost-ack || ${BLOOM_TEST_EXTENDED_COLD:-0} == 1 ) ]]; then
  raft_trace=sequence_match
fi
[[ ${3:-} != producer-cache-overlap ]] || raft_trace=cache_application
case $mode in
  group-lookup|group-membership)
    if [[ $3 == group-membership ]]; then group_membership=1; fi
    group_lookup=1
    versions=group-versions
    ;;
  producer-scope|producer-stock)
    experimental_producer=1
    versions=producer-versions
    ;;
  producer-cache-disabled)
    experimental_producer=1
    profile=(page-cache)
    ;;
  producer-cache|producer-cache-stock|producer-cache-overlap|producer-cache-lost-ack|producer-cache-queue-close|producer-cache-queue-election|wide-wal-refs-cache|wide-wal-refs-extended)
    cache_producer=1
    versions=producer-versions
    if [[ $wide == 1 ]]; then versions=wide-producer-versions; fi
    if [[ $extended == 1 ]]; then versions=extended-versions; fi
    profile=(page-cache)
    ;;
esac
if [[ ( $mode == producer-cache || ( $wide == 1 && $cache_producer == 1 ) ) && $(uname -m) == arm64 ]]; then
  mkdir "$work/sync"
  clang -dynamiclib -O2 -Wall -Wextra -o "$work/sync.dylib" bench/darwin-sync-count.c
  tracker=(BENCH_SYNC_DIR="$work/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$work/sync.dylib")
fi
start_raft() {
  local n=$1 group=$(( $1 / 3 )) log=$work/raft-$1.txt
  (cd "$work/$n" && exec /usr/bin/env -i PATH=/nonexistent \
    BLOOM_WIDE_SEND_GUARD="${BLOOM_WIDE_SEND_GUARD:-0}" BLOOM_STREAM_BUFFER_TRACE="$extended" BLOOM_WAL_REF_TRACE="${BLOOM_WAL_REF_TRACE:-0}" BLOOM_WAL_REF_STATS="$wal_refs" BLOOM_WAL_REFS="$wal_refs" BLOOM_EXTENDED_TRANSPORT="$extended" BLOOM_EXTENDED_BATCHES="$extended" BLOOM_WIDE_CHANNELS="$wide" BLOOM_EXPERIMENTAL_PRODUCER="$experimental_producer" BLOOM_EXPERIMENTAL_CACHE_PRODUCER="$cache_producer" BLOOM_SEQUENCE_WINDOW="${BLOOM_SEQUENCE_WINDOW:-0}" BLOOM_SEQUENCE_INDEX="${BLOOM_SEQUENCE_INDEX:-0}" BLOOM_GROUP_LOOKUP="$group_lookup" BLOOM_GROUP_MEMBERSHIP="$group_membership" BLOOM_TICK_TRACE="$raft_trace" \
    ${tracker[@]+"${tracker[@]}"} "$raft" "${peers[$n]}" "${peers[@]:$((3*group)):3}" ${profile[@]+"${profile[@]}"} ) > "$log" 2>&1 &
  raft_pids[$n]=$!
  ready "$log" "${raft_pids[$n]}" "${peers[$n]}"
}
for n in 0 1 2 3 4 5; do
  mkdir "$work/$n"
  (cd "$work/$n" && /usr/bin/env -i PATH=/nonexistent "$raft" init)
  start_raft "$n"
done
# Assign each group's elected leader to the same listener ID. The broker
# still discovers and routes both groups through its ordinary Bloom rules.
observer="127.0.0.1:$((base+9))"
leader_index() {
  local group=$1 id answer
  for _ in {1..25}; do
    for id in 0 1 2; do
      answer=$("$out/bloom-net" "$observer" "${peers[$((group*3+id))]}" \
        inspect_state state_reply 140 "s=$observer" i=17) || continue
      if [[ $answer == *" s=leader "* ]]; then echo "$id"; return; fi
    done
  done
  return 1
}
configure_leader_mapping() {
  local id
  second_routes=()
  for id in 0 1 2; do
    second_routes[$id]=$((3 + (id + second - first + 3) % 3))
  done
  echo "Configured both elected Raft leaders on Kafka listener $first"
}
first=$(leader_index 0)
second=$(leader_index 1)
configure_leader_mapping
trace=
if [[ ${3:-} == long-poll ]]; then
  trace=fetch_open,fetch_ready,fetch_fallback,fetch_snapshot,fetch_control,fetch_plan,fetch_wait,fetch_cursor,pending_io,multi_request,multi_result,disconnected,discovery
elif [[ $extended == 1 ]]; then
  trace=frame,reply_later
elif [[ ${3:-} == large-produce || ${3:-} == wide-produce ]]; then
  trace=frame
elif [[ ${3:-} == producer-cache-queue-* ]]; then
  trace=partition_offer,fair_offer,partition_credit,released_credit,guarded_wait,result,disconnected,retired,sequenced_ack
elif [[ ${3:-} == producer-cache-overlap && ${BLOOM_SEQUENCE_WINDOW:-0} == 1 ]]; then
  trace=pipeline_open,admission,append_dispatch,sequence_reserved,retired,pipeline_payload
fi
start_brokers() {
  local id
  for id in 0 1 2; do
    /usr/bin/env -i PATH=/nonexistent BLOOM_EXTENDED_TRANSPORT="$extended" BLOOM_EXTENDED_BATCHES="$extended" BLOOM_WIDE_CHANNELS="$wide" BLOOM_PEER_PORT="$((base+10+id))" BLOOM_EXPERIMENTAL_PRODUCER="$experimental_producer" BLOOM_EXPERIMENTAL_CACHE_PRODUCER="$cache_producer" BLOOM_GROUP_LOOKUP="$group_lookup" BLOOM_TICK_TRACE="$trace" BLOOM_FAST_PRODUCE="${BLOOM_FAST_PRODUCE:-0}" BLOOM_PRODUCER_CHECK_SHARE="${BLOOM_PRODUCER_CHECK_SHARE:-0}" BLOOM_PRODUCE_PIPELINE="${BLOOM_PRODUCE_PIPELINE:-0}" BLOOM_PARTITION_QUEUE="${BLOOM_PARTITION_QUEUE:-0}" BLOOM_SEQUENCE_WINDOW="${BLOOM_SEQUENCE_WINDOW:-0}" "$broker" "${ports[$id]}" \
      "${peers[0]}" "${ports[0]}" "${peers[1]}" "${ports[1]}" "${peers[2]}" "${ports[2]}" \
      "${peers[${second_routes[0]}]}" "${peers[${second_routes[1]}]}" "${peers[${second_routes[2]}]}" ${profile[@]+"${profile[@]}"} > "$work/broker-$id.txt" 2>&1 &
    broker_pids[$id]=$!
    ready "$work/broker-$id.txt" "${broker_pids[$id]}" "127.0.0.1:${ports[$id]}"
  done
}
start_brokers
stock() {
  local label=$1
  shift
  if "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
      -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaDataCheck "$bootstrap" "$@" 2>"$work/$label.txt"; then
    return
  fi
  tail -35 "$work/$label.txt" >&2
  return 1
}
"$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" \
  KafkaStreamCheck "${ports[0]}" "$versions"
if [[ ${3:-} == group-membership ]]; then
  membership() {
    local node=$1 op=$2 group=$3 member=$4 generation=$5 assignment=$6 expected_error=$7 expected_phase=$8
    local state term payload reply response_term expected_generation=$generation
    state=$("$out/bloom-net" "$observer" "${peers[$node]}" inspect_state state_reply 1000 "s=$observer" i=91)
    read -r _ _ term _ <<< "$state"
    printf -v payload '%04x%04x%08x%s%s%s' "$((${#group}/2))" "$((${#member}/2))" "$generation" "$group" "$member" "$assignment"
    for _ in {1..50}; do
      reply=$("$out/bloom-net" "$observer" "${peers[$node]}" group_member_command group_member_result 900 \
        "s=$observer" i=92 "$term" "i=$op" "x=$payload") || return 1
      [[ $reply == "group_member_result i=92 $term i=14 i=-1 i=0" ]] || break
      sleep .025
    done
    if [[ $expected_error != 0 ]]; then expected_generation=-1; fi
    if [[ $expected_error == 16 ]]; then
      # A newly rejoined follower can learn the leader's term between the
      # inspection and the command. It must reject in its current term.
      read -r _ _ response_term _ <<< "$reply"
      [[ ${response_term#i=} =~ ^[0-9]+$ && ${response_term#i=} -ge ${term#i=} ]]
      term=$response_term
    fi
    if [[ $reply != "group_member_result i=92 $term i=$expected_error i=$expected_generation i=$expected_phase" ]]; then
      echo "Unexpected membership reply for op=$op generation=$generation: $reply" >&2
      return 1
    fi
    printf 'Membership op=%s member=%s requested_generation=%s %s\n' "$op" "$member" "$generation" "$reply"
  }
  group=696e76656e746f7279
  owner=6d656d6265722d61
  other=6d656d6265722d62
  assignment=$(stock kafka-range-assignment group-assignment)
  [[ $assignment =~ ^[0-9a-f]+$ && ${#assignment} == 58 ]]
  echo "Stock Kafka RangeAssignor serialized both partitions as $assignment"
  membership "$first" 0 "$group" "$owner" 1 "" 0 7
  membership "$first" 2 "$group" "$owner" 1 "" 27 0
  # An invalid Sync cannot publish stable membership or replace the assignment.
  membership "$first" 1 "$group" "$owner" 1 "${assignment:0:42}0000000000000000" 42 0
  membership "$first" 1 "$group" "$other" 1 "$assignment" 25 0
  membership "$first" 1 "$group" "$owner" 1 "$assignment" 0 8
  membership "$first" 2 "$group" "$owner" 1 "" 0 9
  membership "$first" 0 "$group" "$other" 2 "" 25 0
  membership "$first" 2 "$group" "$owner" 2 "" 22 0
  # A different group starts its own generation at one.
  membership "$first" 0 6f746865722d67726f7570 "$other" 1 "" 0 7
  left=$(((first+1)%3))
  right=$(((first+2)%3))
  kill -STOP "${raft_pids[$left]}" "${raft_pids[$right]}"
  state=$("$out/bloom-net" "$observer" "${peers[$first]}" inspect_state state_reply 1000 "s=$observer" i=91)
  read -r _ _ term _ <<< "$state"
  printf -v fence '%04x%04x%08x%s%s' "$((${#group}/2))" "$((${#owner}/2))" 1 "$group" "$owner"
  fence_status=0
  "$out/bloom-net" "$observer" "${peers[$first]}" group_member_command group_member_result 500 \
    "s=$observer" i=93 "$term" i=2 "x=$fence" || fence_status=$?
  [[ $fence_status == 75 ]]
  echo 'An isolated coordinator did not acknowledge a heartbeat fence'
  kill -KILL "${raft_pids[$first]}"
  wait "${raft_pids[$first]}" 2>/dev/null || true
  raft_pids[$first]=
  kill -CONT "${raft_pids[$left]}" "${raft_pids[$right]}"
  successor=$(stock membership-successor leader 0 "$first")
  membership "$successor" 2 "$group" "$owner" 1 "" 0 9
  membership "$successor" 1 "$group" "$owner" 1 "$assignment" 0 8
  start_raft "$first"
  membership "$first" 2 "$group" "$owner" 1 "" 16 0
  for member in 0 1 2; do
    kill -KILL "${raft_pids[$member]}"
    wait "${raft_pids[$member]}" 2>/dev/null || true
    raft_pids[$member]=
  done
  for member in 0 1 2; do start_raft "$member"; done
  successor=$(leader_index 0)
  membership "$successor" 2 "$group" "$owner" 1 "" 0 9
  membership "$successor" 1 "$group" "$owner" 1 "$assignment" 0 8
  membership "$successor" 0 "$group" "$owner" 2 "" 0 7
  membership "$successor" 2 "$group" "$owner" 1 "" 22 0
  membership "$successor" 1 "$group" "$owner" 2 "$assignment" 0 8
  membership "$successor" 3 "$group" "$owner" 2 "" 0 10
  membership "$successor" 0 "$group" "$other" 3 "" 0 7
  membership "$successor" 1 "$group" "$other" 3 "$assignment" 0 8
  membership "$successor" 2 "$group" "$owner" 2 "" 25 0
  stock membership-produce-p0 produce 0 1 0
  stock membership-produce-p1 produce 0 1 1
  stock membership-fetch-p0 fetch 0 1 0
  stock membership-fetch-p1 fetch 0 1 1
  echo 'Internal membership recovered after leader replacement and full restart; stock data offsets remained independent'
  exit 0
fi
if [[ ${3:-} == group-lookup ]]; then
  check_coordinator() {
    local phase=$1 expected=$2 group
    for group in inventory-a inventory-b; do
      if [[ $group == inventory-a ]]; then
        stock "$phase-$group" group-offsets "$group" read 5 17
      else
        stock "$phase-$group" group-offsets "$group" read 23 -1
      fi
      rg "Sending OFFSET_FETCH request.*apiVersion=2" "$work/$phase-$group.txt"
      rg "Sending FIND_COORDINATOR request.*apiVersion=1" "$work/$phase-$group.txt"
      rg "Received FIND_COORDINATOR response.*errorCode=0.*nodeId=$expected,.*port=${ports[$expected]}" "$work/$phase-$group.txt"
    done
  }
  check_offset() {
    local member=$1 operation=$2 group=$3 topic=$4 partition=$5 offset=$6 expected=$7
    local state term reply payload generation=${8:--1} error=${9:-0}
    state=$("$out/bloom-net" "$observer" "${peers[$member]}" \
      inspect_state state_reply 1000 "s=$observer" i=81)
    read -r _ _ term _ <<< "$state"
    # This canonical payload is the internal replicated control record.
    printf -v payload '%04x%04x%08x%016x%s%s' \
      "$((${#group}/2))" "$((${#topic}/2))" "$partition" "$offset" "$group" "$topic"
    reply=$("$out/bloom-net" "$observer" "${peers[$member]}" group_offset_command group_offset_result 2800 \
      "s=$observer" i=82 "$term" "i=$operation" "i=$generation" x= "x=$payload")
    [[ $reply == "group_offset_result i=82 $term i=$error i=$expected" ]]
    printf 'Replicated group offset member=%s operation=%s group=%s topic=%s partition=%s error=%s offset=%s\n' \
      "$member" "$operation" "$group" "$topic" "$partition" "$error" "$expected"
  }
  group_a=696e76656e746f72792d61
  group_b=696e76656e746f72792d62
  topic=626c6f6f6d
  other_topic=6f74686572
  stock stock-commit-higher-a group-offsets inventory-a write 9 17
  stock stock-commit-a group-offsets inventory-a write 5 17
  echo "Stock commitSync rewound inventory-a partition 0 from 9 to 5"
  stock stock-commit-b group-offsets inventory-b write 23 -1
  rg "Sending OFFSET_COMMIT request.*apiVersion=2" "$work/stock-commit-a.txt"
  check_offset "$first" 0 "$group_a" "$topic" 0 99 -1 4 25
  check_offset "$first" 1 "$group_a" "$topic" 0 0 5
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaStreamCheck "${ports[$first]}" group-member-rejected
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaStreamCheck "${ports[$(((first+1)%3))]}" group-fetch-wrong-coordinator
  check_coordinator original "$first"
  follower_a=$(((first+1)%3))
  follower_b=$(((first+2)%3))
  kill -STOP "${raft_pids[$follower_a]}" "${raft_pids[$follower_b]}"
  state=$("$out/bloom-net" "$observer" "${peers[$first]}" inspect_state state_reply 1000 "s=$observer" i=81)
  read -r _ _ leader_term _ <<< "$state"
  printf -v fence '%04x%04x%08x%016x%s%s' "$((${#group_a}/2))" "$((${#topic}/2))" 0 0 "$group_a" "$topic"
  fence_status=0
  "$out/bloom-net" "$observer" "${peers[$first]}" group_offset_command group_offset_result 500 \
    "s=$observer" i=83 "$leader_term" i=1 i=-1 x= "x=$fence" || fence_status=$?
  [[ $fence_status == 75 ]]
  echo "The old coordinator gave no offset read result without a quorum"
  kill -STOP "${raft_pids[$first]}"
  sleep .35
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaStreamCheck "${ports[$first]}" group-unavailable
  kill -KILL "${raft_pids[$first]}"
  wait "${raft_pids[$first]}" 2>/dev/null || true
  raft_pids[$first]=
  kill -CONT "${raft_pids[$follower_a]}" "${raft_pids[$follower_b]}"
  successor=$(stock replacement leader 0 "$first")
  check_coordinator replacement "$successor"
  check_offset "$successor" 1 "$group_a" "$topic" 0 0 5
  check_offset "$successor" 1 "$group_a" "$topic" 1 0 17
  check_offset "$successor" 1 "$group_b" "$topic" 0 0 23
  check_offset "$successor" 1 "$group_b" "$topic" 1 0 -1
  check_offset "$successor" 1 "$group_a" "$other_topic" 0 0 -1
  stock offset-controls-p0 fetch 0 0 0
  stock offset-controls-p1 fetch 0 0 1
  start_raft "$first"
  check_coordinator rejoined "$successor"
  check_offset "$first" 1 "$group_a" "$topic" 0 0 -1 -1 16
  for member in 0 1 2; do
    kill -KILL "${raft_pids[$member]}"
    wait "${raft_pids[$member]}" 2>/dev/null || true
    raft_pids[$member]=
  done
  for member in 0 1 2; do start_raft "$member"; done
  restarted=$(leader_index 0)
  check_coordinator restarted "$restarted"
  check_offset "$restarted" 1 "$group_a" "$topic" 0 0 5
  check_offset "$restarted" 1 "$group_a" "$topic" 1 0 17
  check_offset "$restarted" 1 "$group_b" "$topic" 0 0 23
  stock offset-first-record-p0 produce 0 1 0
  stock offset-first-record-p1 produce 0 1 1
  stock offset-readback-p0 fetch 0 1 0
  stock offset-readback-p1 fetch 0 1 1
  exit 0
fi
sync_count() {
  local member
  for member in "${raft_pids[@]}"; do
    [[ -s $work/sync/$member.bin ]] || return 1
    od -An -v -tu8 -j 32 -N 16 "$work/sync/$member.bin"
  done | awk '{fsyncs+=$1; fullsyncs+=$2} END {print fsyncs+0, fullsyncs+0}'
}
reject_old_boot() {
  local member=$1 group=$(( $1 / 3 )) copy=$work/foreign-$1 status
  # Use a live sibling port so a broken fence fails quickly at bind.
  local occupied=$((3 * group + (member + 1) % 3))
  mkdir "$copy"
  test -s "$work/$member/bloom.cache-epoch"
  cp "$work/$member/bloom.snapshot" "$work/$member"/bloom.wal* "$copy/"
  printf '00000000-0000-0000-0000-000000000000\0' > "$copy/bloom.cache-epoch"
  local attempt
  local args=()
  for attempt in synced page-cache; do
    args=()
    if [[ $attempt == page-cache ]]; then args=(page-cache); fi
    status=0
    (cd "$copy" && /usr/bin/env -i PATH=/nonexistent BLOOM_WAL_REFS="$wal_refs" BLOOM_SEQUENCE_INDEX="$([[ $attempt == page-cache ]] && echo "${BLOOM_SEQUENCE_INDEX:-0}" || echo 0)" BLOOM_EXTENDED_TRANSPORT="$extended" BLOOM_EXTENDED_BATCHES="$extended" BLOOM_WIDE_CHANNELS="$wide" BLOOM_EXPERIMENTAL_CACHE_PRODUCER="$([[ $attempt == page-cache ]] && echo 1 || echo 0)" \
      "$raft" "${peers[$occupied]}" "${peers[@]:$((3*group)):3}" ${args[@]+"${args[@]}"}) \
      > "$copy/fenced-$attempt.log" 2>&1 || status=$?
    [[ $status == 74 ]]
    rg -Fx 'missing or invalid durable image' "$copy/fenced-$attempt.log"
  done
}
if [[ ${3:-} == producer-cache-disabled ]]; then exit 0; fi
if [[ $mode == producer-cache-lost-ack ]]; then
  stock lost-ack-metadata partitions
  fetch_mode=fetch
  if [[ $wide == 1 ]]; then fetch_mode=fetch-wide-lost-ack; fi
  if [[ $wide == 1 && -d $work/sync ]]; then sync_before=$(sync_count); fi
  retry_args=(${wide_args[@]+"${wide_args[@]}"})
  if [[ $wal_refs == 1 ]]; then retry_args=(cold); fi
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaLostAckCheck "$bootstrap" ${retry_args[@]+"${retry_args[@]}"} \
    2> "$work/lost-ack-client.err" || { tail -40 "$work/lost-ack-client.err" >&2; exit 1; }
  stock lost-ack-p0 "$fetch_mode" 0 0 0
  if [[ $wal_refs == 0 ]]; then
    stock lost-ack-p1 "$fetch_mode" 0 1 1
  elif [[ ${BLOOM_WAL_REF_TRACE:-0} == 1 ]]; then
    awk '
      /^walref-miss / {miss=$2 " " $3 " " $4}
      /^walref-full / {full=$2 " " $3 " " $4; size=$5}
      /visible sequence_match .* i=6 i=7 i=0$/ {
        if (full == miss && size == 65536) {print "Cold exact retry read WAL epoch/segment/frame " full; found=1}
      }
      END {exit !found}
    ' "$work/raft-$((second+3)).txt"
  fi
  if [[ $wide == 1 && -d $work/sync ]]; then
    [[ $(sync_count) == "$sync_before" ]]
    echo "No additional WAL fsync or F_FULLFSYNC during wide append and lost-reply retry (baseline $sync_before)"
  fi
  exit 0
fi
if [[ ${3:-} == producer-cache-queue-* ]]; then
  wait_queue_marker() {
    for _ in {1..500}; do
      [[ ! -f $work/$1 ]] || return 0
      kill -0 "$stock_pid" 2>/dev/null || break
      sleep .02
    done
    tail -20 "$work/queue-client.err" >&2
    return 1
  }
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaDataCheck "$bootstrap" cache-queue-close "$work" \
    >"$work/queue-client.out" 2>"$work/queue-client.err" &
  stock_pid=$!
  wait_queue_marker seeded
  follower=$((3+(second+1)%3))
  kill -STOP "${raft_pids[$follower]}"
  touch "$work/send-pending"
  log=$work/broker-$first.txt
  ticket=
  for _ in {1..120}; do
    ticket=$(awk '
      $1=="ticktrace" && $6=="visible" && $7=="fair_offer" && $9=="i=1" { sent[$8]=1; offers++ }
      $1=="ticktrace" && $6=="visible" && $7=="guarded_wait" && $13=="i=1" && offers>=4 && !sent[$8] { waiting=$8 }
      END { if (waiting && !sent[waiting]) print waiting }
    ' "$log")
    [[ -z $ticket ]] || break
    sleep .01
  done
  [[ -n $ticket ]]
  if [[ ${3:-} == producer-cache-queue-election ]]; then
    # Leave the old gateway alive to observe the disposition of its queued frame.
    echo "Killing partition-1 leader ${peers[$((second+3))]}, waiting ticket $ticket"
    kill -KILL "${raft_pids[$((second+3))]}"
    kill -CONT "${raft_pids[$follower]}"
    for _ in {1..120}; do
      if rg -q " visible result $ticket [^ ]+ [^ ]+ i=0 i=1 i=6 " "$log"; then break; fi
      sleep .01
    done
    rg " visible (result|retired|timeouts) $ticket " "$log"
    rg -q " visible result $ticket [^ ]+ [^ ]+ i=0 i=1 i=6 " "$log"
    if rg -q " visible fair_offer $ticket " "$log"; then exit 1; fi
    correlation=$(awk -v ticket="$ticket" '$7=="result" && $8==ticket { sub(/^i=/,"",$10); print $10; exit }' "$log")
    for _ in {1..140}; do
      if rg -q "Received PRODUCE response .*correlationId=$correlation,.*errorCode=6," "$work/queue-client.err"; then break; fi
      sleep .01
    done
    rg "Received PRODUCE response .*correlationId=$correlation,.*errorCode=6," "$work/queue-client.err"
    echo "A real election produced NOT_LEADER_OR_FOLLOWER for the unsent stock Produce ticket."
    exit 0
  fi
  kill -KILL "$stock_pid"
  wait "$stock_pid" 2>/dev/null || true
  stock_pid=
  for _ in {1..150}; do
    if rg -q " visible retired $ticket " "$log"; then break; fi
    sleep .01
  done
  rg -q " visible retired $ticket " "$log"
  connection=$(awk -v ticket="$ticket" '$7=="retired" && $8==ticket { print $10; exit }' "$log")
  awk -v connection="$connection" -v ticket="$ticket" '$7=="disconnected" && $8==connection && $9==ticket { found=1 } END { exit !found }' "$log"
  if rg -q " visible fair_offer $ticket " "$log"; then exit 1; fi
  kill -CONT "${raft_pids[$follower]}"
  stock read-closed-prefix fetch 0 4 1
  stock queue-replacement cache-queue-probe
  stock read-replacement fetch 0 5 1
  echo "Stock disconnect retired an unsent queued ticket. Exactly the three reserved batches committed, and a new connection used offset 4."
  exit 0
fi
if [[ ${3:-} == producer-cache-overlap ]]; then
  count=48
  wait_marker() {
    for _ in {1..800}; do
      [[ ! -f $work/$1 ]] || return 0
      kill -0 "$stock_pid" 2>/dev/null || break
      sleep .05
    done
    tail -45 "$work/overlap-client.err" >&2
    return 1
  }
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaDataCheck "$bootstrap" cache-overlap "$work" "$count" \
    > "$work/overlap-client.txt" 2> "$work/overlap-client.err" &
  stock_pid=$!
  wait_marker overlap-done
  cp "$work/overlap-client.err" "$work/healthy-wire.log"
  ./tools/check-kafka-produce-overlap.sh "$work/healthy-wire.log"
  if [[ ${BLOOM_SEQUENCE_WINDOW:-0} == 1 ]]; then
    ruby tools/check-bloom-produce-pipeline.rb --same-partition "$work"/broker-*.txt
  fi
  follower=$((3+(second+1)%3))
  kill -STOP "${raft_pids[$follower]}"
  touch "$work/minority"
  wait_marker minority-no-ack
  pending=$((count+2))
  applied=$((count+1))
  read_pending=$("$out/bloom-net" "$observer" "${peers[$((second+3))]}" client_read read_reply 500 \
    "s=$observer" i=61 "i=$pending")
  [[ $read_pending == "read_reply i=61 i=$pending i=$applied i=$applied i=$pending i=0 i=0" ]]
  echo "With one follower paused, p1 journal index $pending was local and commit/apply held at $applied"
  kill -CONT "${raft_pids[$follower]}"
  if ! wait "$stock_pid"; then
    tail -45 "$work/overlap-client.err" >&2
    exit 1
  fi
  stock_pid=
  cat "$work/overlap-client.txt"
  stock overlap-readback-0 fetch 0 "$count" 0
  stock overlap-readback-1 fetch 0 "$((count+1))" 1
  for member in 0 1 2 3 4 5; do
    index=$((count+2))
    applied_index=i=0
    for _ in {1..100}; do
      applied_reply=$("$out/bloom-net" "$observer" "${peers[$member]}" client_read read_reply 140 \
        "s=$observer" i=62 i=1) || continue
      read -r _ _ _ _ applied_index _ _ _ <<< "$applied_reply"
      if [[ ${applied_index#i=} -ge $index ]]; then break; fi
      sleep .025
    done
    [[ ${applied_index#i=} -ge $index ]]
  done
  awk -v count="$count" 'FNR == 1 { members++ }
    $1 == "ticktrace" && $6 == "effect" && $7 == "cache_application" {
      sub(/^i=/, "", $9)
      if ($9 != ++applied[FILENAME]) exit 1
      if ($11 == "i=-3") data[FILENAME]++
    }
    END {
      if (members != 6) exit 1
      for (member in applied) {
        checked++
        expected = count + (member ~ /raft-[345]\.txt$/)
        if (data[member] != expected) exit 1
        controls += applied[member] - data[member]
      }
      if (checked != 6) exit 1
      printf "All six Raft members applied contiguous journal indexes once, with %d p0 and %d p1 data entries per replica and %d control applies in total\n", count, count+1, controls
    }' "$work"/raft-*.txt
  awk '/Received PRODUCE response/ {
    line = $0
    while (match(line,/errorCode=[0-9]+/)) {
      code = substr(line,RSTART+10,RLENGTH-10)
      if (code != 0) errors[code]++
      line = substr(line,RSTART+RLENGTH)
    }
  }
  END { for (code in errors) printf "Run observed %d Produce partition responses with retry error %s\n", errors[code], code }' "$work/overlap-client.err"
  exit 0
fi
if [[ $mode == producer-stock || $mode == producer-cache-stock ]]; then
  fetch_mode=fetch
  if [[ $wide == 1 ]]; then fetch_mode=fetch-wide-failover; fi
  if [[ $wide == 1 && -d $work/sync ]]; then sync_before=$(sync_count); fi
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaDataCheck "$bootstrap" default-producer-failover "$work" ${wide_args[@]+"${wide_args[@]}"} \
    > "$work/stock-producer.txt" 2> "$work/stock-producer.err" &
  stock_pid=$!
  if [[ $wide == 1 ]]; then
    for _ in {1..400}; do
      [[ ! -f $work/wide-ready ]] || break
      kill -0 "$stock_pid" 2>/dev/null || break
      sleep .05
    done
    [[ -f $work/wide-ready ]] || { tail -35 "$work/stock-producer.err" >&2; exit 1; }
    hold=$(((first+1)%3))
    kill -STOP "${raft_pids[$hold]}"
    touch "$work/wide-send"
    appended=
    for _ in {1..45}; do
      appended=$("$out/bloom-net" "$observer" "${peers[$first]}" client_read read_reply 140 "s=$observer" i=19 i=4) || continue
      [[ $appended == 'read_reply i=19 i=4 i=3 i=3 i=4 i=0 i=0' ]] && break
      sleep .02
    done
    [[ $appended == 'read_reply i=19 i=4 i=3 i=3 i=4 i=0 i=0' && ! -f $work/wide-acked ]]
    kill -CONT "${raft_pids[$hold]}"
    echo 'With the third replica paused, the wide batch was in the leader log but commit, apply, and stock ACK waited'
  fi
  for _ in {1..400}; do
    [[ ! -f $work/before-death ]] || break
    kill -0 "$stock_pid" 2>/dev/null || break
    sleep .05
  done
  if [[ ! -f $work/before-death ]]; then
    tail -35 "$work/stock-producer.err" >&2
    exit 1
  fi
  if [[ $wide == 1 && -d $work/sync ]]; then
    [[ $(sync_count) == "$sync_before" ]]
    echo "No additional WAL fsync or F_FULLFSYNC during wide appends before failure (baseline $sync_before)"
  fi
  old_second=${second_routes[$first]}
  kill -KILL "${raft_pids[$first]}" "${raft_pids[$old_second]}" "${broker_pids[$first]}"
  for process in "${raft_pids[$first]}" "${raft_pids[$old_second]}" "${broker_pids[$first]}"; do
    wait "$process" 2>/dev/null || true
  done
  raft_pids[$first]=
  raft_pids[$old_second]=
  broker_pids[$first]=
  if [[ $cache_producer == 1 ]]; then
    cache_leader0=$(stock cache-replacement-0 leader 0 "$first")
    cache_leader1=$(stock cache-replacement-1 leader 1 "$first")
    echo "Page-cache leaders elected at p0=$cache_leader0 and p1=$cache_leader1 before same-boot rejoin"
    start_raft "$first"
    start_raft "$old_second"
  fi
  if [[ $wide == 1 && -d $work/sync ]]; then sync_before=$(sync_count); fi
  touch "$work/continue"
  if ! wait "$stock_pid"; then
    tail -45 "$work/stock-producer.err" >&2
    exit 1
  fi
  stock_pid=
  cat "$work/stock-producer.txt"
  successor0=$(stock stock-leader-0 leader 0 "$first")
  successor1=$(stock stock-leader-1 leader 1 "$first")
  [[ $successor0 =~ ^[012]$ && $successor1 =~ ^[012]$ ]]
  echo "Stock Metadata observed both leader replacements from broker $first to p0=$successor0 and p1=$successor1"
  stock stock-readback-0 "$fetch_mode" 0 6 0
  stock stock-readback-1 "$fetch_mode" 0 6 1
  if [[ $wide == 1 ]]; then
    for partition in 0 1; do
      [[ $(rg -c "Sending PRODUCE request.*partitionSizes=\[bloom-$partition=65536\]" "$work/stock-producer.err") -ge 2 ]]
    done
    if [[ -d $work/sync ]]; then
      [[ $(sync_count) == "$sync_before" ]]
      echo "No additional WAL fsync or F_FULLFSYNC during wide appends after recovery (baseline $sync_before)"
    fi
  fi
  if [[ $wide == 1 ]]; then
    reject_old_boot "$first"
    echo 'Foreign boot markers rejected copies of the wide journal in both startup profiles'
  fi
  rg -m1 'Sending INIT_PRODUCER_ID request.*apiVersion=0' "$work/stock-producer.err"
  init_reply='Received INIT_PRODUCER_ID response.*errorCode=0, producerId=[1-9][0-9]*, producerEpoch=0'
  [[ $(rg -c "$init_reply" "$work/stock-producer.err") == 1 ]]
  rg "$init_reply" "$work/stock-producer.err"
  echo 'The same stock producer continued after both partition leaders and their Kafka broker died'
  exit 0
fi
if [[ ${3:-} == producer-scope || ${3:-} == producer-cache ]]; then
  raw() {
    local id=$1
    shift
    "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaProducerScopeCheck "${ports[$id]}" "$@"
  }
  wait_barrier() {
    local member=$1 index=$2 result
    for _ in {1..100}; do
      result=$("$out/bloom-net" "$observer" "${peers[$member]}" client_read read_reply 140 \
        "s=$observer" i=40 "i=$index") || continue
      if [[ $result == 'read_reply i=40 '*" i=$index "*' i=-4' ]]; then return; fi
      sleep .025
    done
    echo "No applied election barrier on member $member at index $index" >&2
    return 1
  }
  kill_raft() {
    kill -KILL "${raft_pids[$1]}"
    wait "${raft_pids[$1]}" 2>/dev/null || true
    raft_pids[$1]=
  }
  recover_member() {
    local member=$1 partition=$2 index=$3 seed=0 expected actual
    if [[ $partition == 1 ]]; then seed=225; fi
    expected=$("$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" \
      KafkaRecordBatchCheck sequenced "$pid" 0 0 "$seed")
    start_raft "$member"
    actual=$("$out/bloom-net" "$observer" "${peers[$member]}" batch_read batch_data 500 \
      "s=$observer" i=45 i=0)
    [[ $actual == "batch_data i=45 i=$index "*" i=0 i=3 x=$expected" ]]
    echo "Same-boot member $member recovered partition $partition bytes at offsets [0,3)"
  }
  stock known-partitions partitions
  wait_barrier "$first" 1
  wait_barrier "${second_routes[$first]}" 1
  pid=$(raw "$(( (first+1)%3 ))" init)
  [[ $pid == 2 ]]
  [[ $(raw "$first" transaction) == -1 ]]
  if [[ -d $work/sync ]]; then sync_before=$(sync_count); fi
  raw "$first" produce 0 "$pid" 0 0 0 0 0
  raw "$first" produce 1 "$pid" 0 0 0 0 0
  if [[ $cache_producer == 1 ]]; then
    raw "$first" produce 1 "$pid" 0 0 0 0 0
    if [[ -d $work/sync ]]; then
      [[ $(sync_count) == "$sync_before" ]]
      echo "WAL fsync and F_FULLFSYNC counters stayed at [$sync_before] during healthy sequenced appends and exact retry"
    fi
  fi
  local_only=$("$out/bloom-net" "$observer" "${peers[${second_routes[$first]}]}" \
    allocate_producer producer_allocated 2500 "s=$observer" i=44)
  [[ $local_only == 'producer_allocated i=44 i=3 '*" i=1" ]]
  raw "$first" produce 1 3 0 0 0 59 -1
  raw "$first" produce 1 99 0 0 0 59 -1
  raw "$first" produce 1 "$pid" 1 0 0 47 -1
  stock before-p0 fetch 0 3 0
  stock before-p1 fetch 0 3 1
  kill_raft "$first"
  replacement0=$(stock replacement-0 leader 0 "$first")
  if [[ $cache_producer == 1 ]]; then
    raw "$replacement0" produce 0 "$pid" 0 0 0 -2 -1
    reject_old_boot "$first"
    recover_member "$first" 0 3
  fi
  wait_barrier "$replacement0" 4
  raw "$replacement0" produce 0 99 0 0 0 59 -1
  raw "$replacement0" produce 0 "$pid" 0 0 0 0 0
  raw "$first" produce 1 "$pid" 0 0 0 0 0
  new_pid=$(raw "$first" init)
  [[ $new_pid == 5 ]]
  kill_raft "${second_routes[$first]}"
  replacement1=$(stock replacement-1 leader 1 "$first")
  if [[ $cache_producer == 1 ]]; then
    raw "$replacement1" produce 1 "$pid" 0 0 0 -2 -1
    raw "$replacement1" produce 1 "$pid" 0 3 3 -2 -1
    reject_old_boot "${second_routes[$first]}"
    recover_member "${second_routes[$first]}" 1 2
  fi
  wait_barrier "${second_routes[$replacement1]}" 4
  raw "$replacement1" produce 1 "$pid" 0 0 0 0 0
  raw "$replacement1" produce 1 "$pid" 0 3 3 0 3
  raw "$replacement1" produce 1 "$new_pid" 0 0 6 0 6
  stock after-p0 fetch 0 3 0
  stock after-p1 fetch 0 9 1
  echo "One producer ID authorized by partition zero survived allocator and partition leader changes"
  exit 0
fi
if [[ ${3:-} == long-poll ]]; then
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaFetchWaitCheck "$bootstrap" "$work/broker-$first.txt" "${raft_pids[$first]}" \
    2>"$work/long-poll-client.txt" || { tail -40 "$work/long-poll-client.txt" >&2; exit 1; }
  rg -q 'Sending FETCH request.*maxWaitMs=700, minBytes=900' "$work/long-poll-client.txt"
  rg -q 'Sending FETCH request.*maxWaitMs=0, minBytes=900' "$work/long-poll-client.txt"
  exit 0
fi
budget_fetch() {
  local phase=$1 current_first current_second id
  current_first=$(leader_index 0)
  current_second=$(leader_index 1)
  if [[ ${second_routes[$current_first]} != "$((current_second+3))" ]]; then
    # Raft can elect between cases. Remap only the test gateways to the
    # current leaders and keep the seeded Raft replicas and logs running.
    for id in 0 1 2; do
      kill -KILL "${broker_pids[$id]}"
      wait "${broker_pids[$id]}" 2>/dev/null || true
      broker_pids[$id]=
      mv "$work/broker-$id.txt" "$work/broker-$id-before-$phase.txt"
    done
    first=$current_first
    second=$current_second
    configure_leader_mapping
    start_brokers
  fi
  stock "$@"
}
if [[ ${3:-} == large-fetch ]]; then
  stock seed produce-large
  budget_fetch cap fetch-large 0 200000 200000
  budget_fetch boundary fetch-large 0 65001 127999
  budget_fetch cap-wait fetch-large 0 200000 200000 140000 700
  rg -q 'Sending FETCH request.*maxWaitMs=700, minBytes=140000' "$work/cap-wait.txt"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaFetchBudgetCheck "$work" large
  exit 0
fi
large_stock() {
  local mode=$1
  shift
  "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties" \
    -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaLargeProduceCheck "$bootstrap" "$mode" "$@" \
    2>"$work/large-$mode.txt" || { tail -35 "$work/large-$mode.txt" >&2; exit 1; }
}
if [[ $extended == 1 ]]; then
  extended_stock() {
    "$JAVA_HOME/bin/java" "-Dlog4j2.configurationFile=file:$out/kafka-wire-log4j2.properties"       -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaLostAckCheck "$bootstrap" "$@"       2>"$work/$1.txt" || { tail -50 "$work/$1.txt" >&2; return 1; }
  }
  if [[ -d $work/sync ]]; then before=$(sync_count); fi
  if [[ ${BLOOM_TEST_EXTENDED_COLD:-0} == 1 ]]; then
    extended_stock extended-cold "$work/stock-batch.bin"
    if [[ -d $work/sync ]]; then
      [[ $(sync_count) == "$before" ]]
      echo "No additional WAL fsync or F_FULLFSYNC through extended cold retry"
    fi
    awk '
      /^walref-miss / {miss=$2 " " $3 " " $4}
      /^walref-full / {full=$2 " " $3 " " $4; size=$5}
      /visible sequence_match .* i=720 i=960 i=0$/ {
        if (full == miss && size == 248157) {print "Cold exact retry read WAL epoch/segment/frame " full; found=1}
      }
      END {exit !found}
    ' "$work/raft-$((second+3)).txt"
    exit 0
  fi
  if [[ ${BLOOM_WIDE_SEND_GUARD:-0} == 1 ]]; then
    held_follower=$((3 + (second + 1) % 3))
    BLOOM_TEST_HOLD_EXTENDED_FOLLOWER=1 extended_stock extended-produce "$work/stock-batch.bin" > "$work/extended-held.txt" &
    stock_pid=$!
    for _ in {1..200}; do
      [[ ! -f $work/extended-ready ]] || break
      kill -0 "$stock_pid" 2>/dev/null || break
      sleep .025
    done
    [[ -f $work/extended-ready ]]
    kill -STOP "${raft_pids[$held_follower]}"
    touch "$work/extended-send"
    waiting=
    for _ in {1..20}; do
      reply=$("$out/bloom-net" "$observer" "${peers[$((second+3))]}" client_read read_reply 40 "s=$observer" i=19 i=2) || continue
      if [[ $reply == 'read_reply i=19 i=2 i=1 i=1 '* ]]; then waiting=$reply; break; fi
      sleep .01
    done
    acked_while_held=0
    if rg -q 'Relay received successful' "$work/extended-held.txt"; then acked_while_held=1; fi
    kill -CONT "${raft_pids[$held_follower]}"
    [[ -n $waiting && $acked_while_held == 0 ]]
    echo "Extended append reached the leader log while the third replica was paused and commit/apply stayed at index 1"
    wait "$stock_pid"
    stock_pid=
    cat "$work/extended-held.txt"
  else
    extended_stock extended-produce "$work/stock-batch.bin"
  fi
  if [[ -d $work/sync ]]; then
    [[ $(sync_count) == "$before" ]]
    echo "No additional WAL fsync or F_FULLFSYNC through stock Produce and lost-reply retry (baseline $before)"
  fi
  rg -m1 'visible frame i=248212 n=248208$' "$work/broker-$first.txt"
  rg -m1 '^stream-buffer acquire 248[0-9]{3} [0-9]+$' "$work/raft-$((3+(second+1)%3)).txt"
  bridge="127.0.0.1:$((base+13))"
  BLOOM_EXTENDED_TRANSPORT=1 "$out/bloom-wide-channel" "$bridge" "${peers[3]}" "$work/stock-batch.bin" >"$work/bridge.txt" 2>&1 &
  bridge_pid=$!
  ready "$work/bridge.txt" "$bridge_pid" "$bridge"
  for node in 3 4 5; do
    answer=$("$out/bloom-net" "$observer" "$bridge" verify_batch transfer_status 2500 "s=$observer" "i=$node" "s=${peers[$node]}")
    [[ $answer == "transfer_status i=$node i=248157" ]]
  done
  echo "All three replicas returned the exact captured Kafka batch bytes at offsets [0,240)"
  extended_stock extended-fetch
  rg -m1 'Sending FETCH request.*maxBytes=65536.*partitionMaxBytes=65536' "$work/extended-fetch.txt"
  rg -m1 'effect reply_later .*n=248214 ' "$work"/broker-*.txt
  rg -q 'Sending FETCH request.*fetchOffset=240' "$work/extended-fetch.txt"
  cp "$work/extended-fetch.txt" "$work/fetch-before-restart.txt"
  for node in 3 4 5; do
    kill -KILL "${raft_pids[$node]}"
    wait "${raft_pids[$node]}" 2>/dev/null || true
    raft_pids[$node]=
  done
  for node in 3 4 5; do start_raft "$node"; done
  for node in 3 4 5; do
    rg -q '^walrefs .*ref_count=1 ' "$work/raft-$node.txt"
  done
  extended_stock extended-fetch
  echo "Same-boot recovery retained the file-backed batch and returned identical stock Fetch results"
  exit 0
fi
if [[ $mode == wide-wal-refs* ]]; then
  batches=${4:?history size required}
  follower=$(((first+1)%3))
  stop_member() {
    kill -KILL "${raft_pids[$1]}"
    wait "${raft_pids[$1]}" 2>/dev/null || true
    raft_pids[$1]=
  }
  stop_member "$follower"
  if [[ $cache_producer == 1 ]]; then
    # Save a legitimate early replica image, then restore it in the fixture
    # after healthy all-three writes to exercise long-prefix repair.
    cp -R "$work/$follower" "$work/lag-image"
    start_raft "$follower"
    if [[ -d $work/sync ]]; then sync_before=$(sync_count); fi
    large_stock history-produce "$batches" cache
    if [[ -d $work/sync ]]; then
      [[ $(sync_count) == "$sync_before" ]]
      echo "No additional WAL fsync or F_FULLFSYNC during $batches stock wide appends"
    fi
    stop_member "$follower"
    mv "$work/$follower" "$work/current-image"
    cp -R "$work/lag-image" "$work/$follower"
    stop_member "$first"
    start_raft "$follower"
    replacement=$(stock lag-successor leader 0 "$first")
    [[ $replacement == "$(((first+2)%3))" ]]
    start_raft "$first"
    last_data=$((batches+2))
  else
    large_stock history-produce "$batches"
    start_raft "$follower"
    last_data=$batches
  fi
  [[ $(rg -c 'Sending PRODUCE request.*partitionSizes=\[bloom-0=65140\]' "$work/large-history-produce.txt") -ge $batches ]]
  caught_up=0
  for _ in {1..200}; do
    answer=$("$out/bloom-net" "$observer" "${peers[$follower]}" client_read read_reply 200 "s=$observer" i=19 "i=$last_data") || continue
    read -r kind ticket tail commit applied idx term value <<< "$answer"
    if [[ $kind == read_reply && $ticket == i=19 && $idx == "i=$last_data" && ${applied#i=} -ge $last_data && ${term#i=} -gt 0 ]]; then
      caught_up=1
      break
    fi
    sleep .025
  done
  [[ $caught_up == 1 ]]
  echo "Restarted follower applied all $batches entries, beyond the two-frame cache"
  for node in 0 1 2; do stop_member "$node"; cp "$work/raft-$node.txt" "$work/raft-$node-before-restart.txt"; done
  for node in 0 1 2; do start_raft "$node"; done
  rg '^walrefs ' "$work"/raft-{0,1,2}.txt
  for node in 0 1 2; do
    rg -q "^walrefs owned_payload=[0-9]+ ref_count=$batches .*cache_reserved=655360 cache_live=0 arena_reserved=16777216 arena_peak=0 " "$work/raft-$node.txt"
  done
  large_stock history-fetch "$batches"
  rg -m1 'walrefs .*misses=[1-9][0-9]* wide_owned=0$' "$work"/raft-{0,1,2}.txt
  exit 0
fi
if [[ ${3:-} == wide-produce ]]; then
  large_stock produce wide
  rg 'Sending PRODUCE request.*(partitionSizes=\[bloom-0=65536,bloom-1=958\]|partitionSizes=\[bloom-1=958,bloom-0=65536\])' "$work/large-produce.txt"
  rg -q 'Received PRODUCE response.*partitionResponses=\[PartitionProduceResponse\(index=0, errorCode=10,' "$work/large-produce.txt"
  rg -m1 'visible frame i=66560 n=66556$' "$work/broker-$first.txt"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaRecordBatchCheck wide > "$work/wide-negative.bin"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaProduceNegativeCheck "${ports[$first]}" wide "$work/wide-negative.bin"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaRecordBatchCheck wide-many > "$work/wide-many-negative.bin"
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaProduceNegativeCheck "${ports[$first]}" wide-many "$work/wide-many-negative.bin"
  for i in 0 1 2; do
    applied=
    for _ in {1..50}; do
      applied=$("$out/bloom-net" "$observer" "${peers[$i]}" client_read read_reply 140 "s=$observer" i=18 i=1) || continue
      [[ $applied =~ ^read_reply\ i=18\ i=2\ i=2\ i=2\ i=1\ i=[1-9][0-9]*\ i=0$ ]] && break
      sleep .025
    done
    [[ $applied =~ ^read_reply\ i=18\ i=2\ i=2\ i=2\ i=1\ i=[1-9][0-9]*\ i=0$ ]]
  done
  echo 'All three partition-zero replicas applied the wide batch and the subsequent small batch'
  large_stock fetch wide
  kill -KILL "${raft_pids[$first]}"
  wait "${raft_pids[$first]}" 2>/dev/null || true
  raft_pids[$first]=
  replacement=$(stock wide-replacement leader 0 "$first")
  [[ $replacement =~ ^[012]$ && $replacement != "$first" ]]
  large_stock fetch wide
  echo "Stock Kafka consumer repeated exact readback after partition-zero leader moved to broker $replacement"
  exit 0
fi
if [[ ${3:-} == large-produce ]]; then
  large_stock produce
  rg 'Sending PRODUCE request.*(partitionSizes=\[bloom-0=7168,bloom-1=958\]|partitionSizes=\[bloom-1=958,bloom-0=7168\])' "$work/large-produce.txt"
  rg -q 'Received PRODUCE response.*partitionResponses=\[PartitionProduceResponse\(index=0, errorCode=10,' "$work/large-produce.txt"
  rg -m1 'visible frame i=8192 n=8188$' "$work/broker-$first.txt"
  read_large_batch() {
    local node=$1 answer batch=
    for _ in {1..80}; do
      answer=$("$out/bloom-net" "$observer" "${peers[$node]}" batch_read batch_data 140 "s=$observer" i=17 i=0) || continue
      if [[ $answer == 'batch_data i=17 i=1 '* && ${#answer} -gt 14336 ]]; then
        batch=${answer##* x=}
        break
      fi
      sleep .025
    done
    [[ ${#batch} -eq 14336 ]] || return 1
    printf '%s\n' "$batch"
  }
  for i in 0 1 2; do
    read_large_batch "$i" > "$work/p0-replica-$i.hex"
    cmp "$work/p0-replica-0.hex" "$work/p0-replica-$i.hex"
  done
  echo 'All three Raft replicas returned the same full 7,168-byte batch from the applied log'
  follower=$(((first + 1) % 3))
  other=$(((first + 2) % 3))
  kill -STOP "${raft_pids[$first]}" "${raft_pids[$other]}"
  kill -KILL "${raft_pids[$follower]}"
  wait "${raft_pids[$follower]}" 2>/dev/null || true
  (cd "$work/$follower" && exec /usr/bin/env -i PATH=/nonexistent "$raft" "${peers[$follower]}" "${peers[@]:0:3}") \
    > "$work/raft-$follower-restarted.txt" 2>&1 &
  raft_pids[$follower]=$!
  ready "$work/raft-$follower-restarted.txt" "${raft_pids[$follower]}" "${peers[$follower]}"
  read_large_batch "$follower" > "$work/p0-restarted.hex"
  cmp "$work/p0-replica-$follower.hex" "$work/p0-restarted.hex"
  echo 'Isolated restarted follower recovered the same 7,168-byte batch from disk'
  kill -CONT "${raft_pids[$first]}" "${raft_pids[$other]}"
  kill -KILL "${raft_pids[$first]}"
  wait "${raft_pids[$first]}" 2>/dev/null || true
  raft_pids[$first]=
  replacement=$(stock replacement-0 leader 0 "$first")
  [[ $replacement =~ ^[012]$ && $replacement != "$first" ]]
  echo "Stock Metadata found replacement p0 leader $replacement after killing $first"
  large_stock fetch
  exit 0
fi
if [[ ${3:-} == budgets ]]; then
  stock seed produce-budget
  budget_fetch small fetch-budget 0 200 200
  budget_fetch empty-first fetch-budget 4 200 200
  budget_fetch prefix fetch-budget 0 1000 4096
  budget_fetch medium fetch-budget 0 1200 1750
  budget_fetch large fetch-budget 0 4096 4096
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" KafkaFetchBudgetCheck "$work"
  exit 0
fi
stock metadata partitions
stock multi-produce produce-two
rg 'Sending PRODUCE request.*partitionSizes=\[([^]]*bloom-0=[^]]*bloom-1=|[^]]*bloom-1=[^]]*bloom-0=)' "$work/multi-produce.txt"
stock multi-fetch fetch-two 0
rg -m1 'Sending FETCH request.*FetchPartition\(partition=[01].*FetchPartition\(partition=[01]' "$work/multi-fetch.txt"
stock multi-fetch-empty fetch-two 2
empty_request=$(rg -m1 'Sending FETCH request.*(partition=0,.*fetchOffset=2,.*partition=1,.*fetchOffset=0,|partition=1,.*fetchOffset=0,.*partition=0,.*fetchOffset=2,)' "$work/multi-fetch-empty.txt")
echo "$empty_request"
[[ $empty_request =~ correlationId=([0-9]+), ]]
correlation=${BASH_REMATCH[1]}
rg -m1 "Received FETCH response.*correlationId=$correlation,.*(partitionIndex=0, errorCode=0, highWatermark=2,.*records=MemoryRecords\(size=0,.*partitionIndex=1, errorCode=0, highWatermark=3,.*records=MemoryRecords\(size=[1-9]|partitionIndex=1, errorCode=0, highWatermark=3,.*records=MemoryRecords\(size=[1-9].*partitionIndex=0, errorCode=0, highWatermark=2,.*records=MemoryRecords\(size=0,)" "$work/multi-fetch-empty.txt"
stock fetch-0 fetch 0 2 0
stock fetch-1 fetch 0 3 1
echo 'Both partitions started at zero and returned only their own records'
leader=$(stock leader-1 leader 1)
[[ $leader =~ ^[012]$ ]]
n=${second_routes[$leader]}
kill -KILL "${raft_pids[$n]}"
wait "${raft_pids[$n]}" 2>/dev/null || true
raft_pids[$n]=
replacement=$(stock replacement-1 leader 1 "$leader")
[[ $replacement =~ ^[012]$ && $replacement != "$leader" ]]
stock produce-after-failover produce 3 4 1
stock fetch-after-failover-1 fetch 0 4 1
stock fetch-after-failover-0 fetch 0 2 0
echo "Partition 1 moved from broker $leader to $replacement and continued at offset 3 while partition 0 remained at offset 2"
"$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes:$kafka/libs/*" KafkaProduceNegativeCheck \
  "${ports[$first]}" mixed "$out/kafka-record-batch.hex"
stock fetch-after-mixed-1 fetch 0 4 1

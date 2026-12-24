#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-election-node
client=$out/bloom-net
profile=${2:-}
sequence_window=0
if [[ $profile == producer-window ]]; then
  profile=page-cache
  sequence_window=1
fi
work=$(mktemp -d "$out/election-live.XXXXXXXX")
wal_refs=${BLOOM_TEST_WAL_REFS:-0}
wide=$wal_refs
bridge_pid=
base=$((40000 + RANDOM % 14000))
if [[ $profile == wide-batch ]]; then
  wide=1
  base=$("${PYTHON:-python3}" "$(dirname "$0")/fixture-port-block.py" 5)
fi
addresses=("127.0.0.1:$base" "127.0.0.1:$((base+1))" "127.0.0.1:$((base+2))")
observer=127.0.0.1:$((base+3))
pids=("" "" "")
logs=("" "" "")
stop() {
  local i=$1
  if [[ -n ${pids[$i]} ]]; then
    kill -KILL "${pids[$i]}" 2>/dev/null || true
    wait "${pids[$i]}" 2>/dev/null || true
    pids[$i]=
  fi
}
cleanup() {
  if [[ -n $bridge_pid ]]; then
    kill "$bridge_pid" 2>/dev/null || true
    wait "$bridge_pid" 2>/dev/null || true
  fi
  for i in 0 1 2; do stop "$i"; done
}
trap cleanup EXIT
run() { /usr/bin/env -i PATH=/nonexistent "$@"; }
start() {
  local i=$1 generation=$2
  logs[$i]=$work/node-$i-$generation.txt
  local node_args=("${addresses[$i]}" "${addresses[@]}")
  if [[ $profile == page-cache ]]; then node_args+=(page-cache); fi
  (cd "$work/$i" && exec /usr/bin/env -i PATH=/nonexistent \
    BLOOM_WAL_REFS="$wal_refs" BLOOM_TICK_TRACE="${BLOOM_TICK_TRACE:-}" BLOOM_WIDE_CHANNELS="$wide" BLOOM_SEQUENCE_WINDOW="$sequence_window" BLOOM_EXPERIMENTAL_CACHE_PRODUCER="$sequence_window" BLOOM_SEQUENCE_INDEX="${BLOOM_SEQUENCE_INDEX:-0}" \
    BLOOM_PIPELINE="$sequence_window" BLOOM_GROUP_APPEND="$sequence_window" BLOOM_REUSE_WAL="$sequence_window" \
    "$node" "${node_args[@]}") \
    > "${logs[$i]}" 2>&1 &
  pids[$i]=$!
  for _ in {1..200}; do
    if rg -qx "ready ${addresses[$i]}" "${logs[$i]}"; then return; fi
    if ! kill -0 "${pids[$i]}" 2>/dev/null; then break; fi
    sleep .01
  done
  cat "${logs[$i]}" >&2
  exit 1
}
query() {
  local i=$1 token=$RANDOM answer kind correlation term role leader
  answer=$(run "$client" "$observer" "${addresses[$i]}" inspect_state state_reply 140 "s=$observer" "i=$token") || return 1
  read -r kind correlation term role leader <<< "$answer"
  [[ $kind == state_reply && $correlation == "i=$token" ]] || return 1
  printf '%s %s %s\n' "${term#i=}" "${role#s=}" "${leader#s=}"
}
cluster() {
  local minimum=$1 require=$2
  shift 2
  local i line term role leader observed_term found count consistent
  for _ in {1..100}; do
    observed_term=-1
    found=
    count=0
    consistent=true
    local states=()
    for i in "$@"; do
      if ! kill -0 "${pids[$i]}" 2>/dev/null; then cat "${logs[$i]}" >&2; return 1; fi
      if ! line=$(query "$i"); then consistent=false; break; fi
      states[$i]=$line
      read -r term role leader <<< "$line"
      if [[ $observed_term == -1 ]]; then observed_term=$term; fi
      if [[ $term != "$observed_term" || $role == candidate ]]; then consistent=false; fi
      if [[ $role == leader ]]; then found=$i; count=$((count+1)); fi
    done
    if [[ $consistent == true && $count == 1 && $observed_term -gt $minimum &&
          ( $require == any || $found == "$require" ) ]]; then
      for i in "$@"; do
        read -r term role leader <<< "${states[$i]}"
        if [[ $leader != "${addresses[$found]}" ]]; then consistent=false; fi
        if [[ $i != "$found" && $role != follower ]]; then consistent=false; fi
      done
      if [[ $consistent == true ]]; then
        for i in "$@"; do printf 'node %s %s\n' "$i" "${states[$i]}" >&2; done
        printf '%s %s\n' "$found" "$observed_term"
        return
      fi
    fi
    sleep .04
  done
  echo "cluster did not converge above term $minimum" >&2
  for i in "$@"; do cat "${logs[$i]}" >&2; done
  return 1
}

append() {
  local i=$1 token=$2 value=$3 deadline=$4
  run "$client" "$observer" "${addresses[$i]}" client_append client_reply "$deadline" "s=$observer" "i=$token" "i=$value"
}
read_index() {
  local i=$1 index=$2 token=100
  run "$client" "$observer" "${addresses[$i]}" client_read read_reply 140 "s=$observer" "i=$token" "i=$index"
}
await_index() {
  local i=$1 index=$2 expected=$3 actual=
  for _ in {1..100}; do
    if actual=$(read_index "$i" "$index") && [[ $actual == "$expected" ]]; then
      printf 'node %s %s
' "$i" "$actual"
      return
    fi
    if ! kill -0 "${pids[$i]}" 2>/dev/null; then cat "${logs[$i]}" >&2; return 1; fi
    sleep .02
  done
  printf 'node %s index %s expected %s, got %s
' "$i" "$index" "$expected" "$actual" >&2
  cat "${logs[$i]}" >&2
  return 1
}
expect_no_ack() {
  local status=0
  append "$1" "$2" "$3" 120 || status=$?
  [[ $status == 75 ]]
}

batch_append() {
  local i=$1 token=$2 records=$3 payload=$4 deadline=$5
  run "$client" "$observer" "${addresses[$i]}" batch_append batch_ack "$deadline" \
    "s=$observer" "i=$token" "i=$records" "x=$payload"
}
batch_read() {
  local i=$1 offset=$2
  run "$client" "$observer" "${addresses[$i]}" batch_read batch_data 140 \
    "s=$observer" i=100 "i=$offset"
}
expect_batch() {
  local i=$1 offset=$2 index=$3 t=$4 from=$5 end=$6 payload=$7
  local expected="batch_data i=100 i=$index i=$t i=$from i=$end x=$payload" actual=
  for _ in {1..100}; do
    if actual=$(batch_read "$i" "$offset") && [[ $actual == "$expected" ]]; then return; fi
    if ! kill -0 "${pids[$i]}" 2>/dev/null; then cat "${logs[$i]}" >&2; return 1; fi
    sleep .02
  done
  printf 'node %s returned a different batch at offset %s\n' "$i" "$offset" >&2
  return 1
}
verify_batches() {
  local old=$1 term=$2 input_file=${3:-} output_file=${4:-}
  local one divergent extra replacement_payload bytes records=3 i
  if [[ -n $input_file ]]; then
    one=$(cat "$input_file")
  else
    one=$(perl -e 'for $i (0..4095) { printf "%02x", $i % 256 }')
  fi
  divergent=$(perl -e 'for $i (0..1127) { printf "%02x", 255 - ($i % 256) }')
  extra=0001ff0280
  replacement_payload=$(perl -e 'for $i (0..1199) { printf "%02x", ($i * 7) % 256 }')
  bytes=$(( ${#one} / 2 ))

  [[ $(batch_append "$old" 1 "$records" "$one" 2500) == "batch_ack i=1 i=1 i=$term i=0 i=3 i=1" ]]
  [[ $(batch_append "$old" 91 0 "$extra" 1000) == "batch_ack i=91 i=0 i=0 i=0 i=0 i=0" ]]
  for i in 0 1 2; do
    expect_batch "$i" 0 1 "$term" 0 3 "$one"
    expect_batch "$i" 2 1 "$term" 0 3 "$one"
    expect_batch "$i" 3 0 0 0 0 ""
  done
  echo "all three nodes applied identical $bytes bytes for the three-record range [0,3); invalid count rejected"

  local status=0
  local survivors=()
  for i in 0 1 2; do if [[ $i != "$old" ]]; then survivors+=("$i"); fi; done
  for i in "${survivors[@]}"; do stop "$i"; done
  batch_append "$old" 2 5 "$divergent" 140 || status=$?
  [[ $status == 75 ]]
  status=0
  batch_append "$old" 3 7 "$extra" 140 || status=$?
  [[ $status == 75 ]]
  await_index "$old" 2 'read_reply i=100 i=3 i=1 i=1 i=2 i=0 i=0'
  expect_batch "$old" 3 0 0 0 0 ""
  echo "old leader stored two divergent batches locally; client success and reads were withheld"
  stop "$old"

  for i in "${survivors[@]}"; do start "$i" survivors; done
  local replacement higher
  read -r replacement higher <<< "$(cluster "$term" any "${survivors[@]}")"
  [[ $(batch_append "$replacement" 4 2 "$replacement_payload" 2500) == "batch_ack i=4 i=2 i=$higher i=3 i=5 i=1" ]]
  start "$old" recovered
  cluster "$term" "$replacement" 0 1 2 >/dev/null
  for i in 0 1 2; do
    expect_batch "$i" 2 1 "$term" 0 3 "$one"
    expect_batch "$i" 4 2 "$higher" 3 5 "$replacement_payload"
    expect_batch "$i" 5 0 0 0 0 ""
    await_index "$i" 3 'read_reply i=100 i=2 i=2 i=2 i=3 i=0 i=0'
  done
  echo "after failover and suffix replacement, all nodes returned exact ranges [0,3) and [3,5), with no third batch"

  stop "$old"
  local original_size
  original_size=$(wc -c < "$work/$old/bloom.wal")
  printf '\000\000\001\037\377' >> "$work/$old/bloom.wal"
  start "$old" torn-tail-restart
  expect_batch "$old" 4 2 "$higher" 3 5 "$replacement_payload"
  [[ $(wc -c < "$work/$old/bloom.wal") -eq $original_size ]]
  echo "reopened a WAL with a torn header and recovered the exact replacement bytes"
  if [[ -n $output_file ]]; then
    expect_batch "$old" 2 1 "$term" 0 3 "$one"
    batch_read "$old" 2 | sed 's/^.* x=//' > "$output_file"
  fi

  # A full corrupt transaction must fail closed, not erase a synced prefix.
  mkdir "$work/corrupt"
  cp "$work/$old/bloom.snapshot" "$work/$old/bloom.wal" "$work/corrupt/"
  printf '\377' | dd of="$work/corrupt/bloom.wal" bs=1 seek=16 conv=notrunc 2>/dev/null
  status=0
  (cd "$work/corrupt" && run "$node" "${addresses[$old]}" "${addresses[@]}") \
    > "$work/corrupt.txt" 2>&1 || status=$?
  [[ $status == 74 ]]
  rg -Fx 'missing or invalid durable image' "$work/corrupt.txt"
  echo "full corrupt WAL record refused recovery"
}

verify_page_cache() {
  local leader=$1 term=$2
  local peer=$(( (leader + 1) % 3 )) result status=0 corrupt=$work/foreign i
  result=$(run "$client" "$observer" "${addresses[$leader]}" batch_append_cached batch_ack 2500 \
    "s=$observer" i=101 i=3 x=000aff00)
  [[ $result == "batch_ack i=101 i=1 i=$term i=0 i=3 i=1" ]]
  for i in 0 1 2; do
    expect_batch "$i" 2 1 "$term" 0 3 000aff00
    test -s "$work/$i/bloom.cache-epoch"
  done
  echo "page-cache profile replicated and applied an acknowledged batch on all three members"

  stop "$peer"
  start "$peer" warm
  expect_batch "$peer" 1 1 "$term" 0 3 000aff00
  mkdir "$corrupt"
  cp "$work/$peer/bloom.snapshot" "$work/$peer/bloom.wal" "$corrupt/"
  printf '00000000-0000-0000-0000-000000000000\0' > "$corrupt/bloom.cache-epoch"
  local attempted
  for attempted in synced page-cache; do
    local args=("${addresses[$peer]}" "${addresses[@]}")
    if [[ $attempted == page-cache ]]; then args+=(page-cache); fi
    status=0
    (cd "$corrupt" && run "$node" "${args[@]}") > "$work/cache-fenced-$attempted.txt" 2>&1 || status=$?
    [[ $status == 74 ]]
    rg -Fx 'missing or invalid durable image' "$work/cache-fenced-$attempted.txt"
  done
  echo "same-boot restart returned the exact bytes; the simulated previous boot was rejected in both page-cache and synced modes"

  kill -STOP "${pids[$peer]}"
  status=0
  run "$client" "$observer" "${addresses[$leader]}" batch_append_cached batch_ack 400 \
    "s=$observer" i=102 i=3 x=ffff01 || status=$?
  [[ $status == 75 ]]
  await_index "$leader" 2 'read_reply i=100 i=2 i=1 i=1 i=2 i=0 i=0'
  expect_batch "$leader" 3 0 0 0 0 ""
  echo "two live nodes were insufficient for a page-cache ACK; the leader kept the previous applied range"
}

allocate() {
  run "$client" "$observer" "${addresses[$1]}" allocate_producer producer_allocated "$3" \
    "s=$observer" "i=$2"
}
sequenced() {
  run "$client" "${5:-$observer}" "${addresses[$1]}" sequenced_append sequenced_ack "$4" \
    "s=${5:-$observer}" "i=$2" "x=$3"
}
verify_other_partition() (
  local payload=$1 base=$((40000 + RANDOM % 13000))
  local work addresses observer pids logs leader term
  work=$(mktemp -d "$out/producer-other-partition.XXXXXXXX")
  addresses=("127.0.0.1:$base" "127.0.0.1:$((base+1))" "127.0.0.1:$((base+2))")
  observer="127.0.0.1:$((base+3))"
  pids=("" "" "")
  logs=("" "" "")
  trap cleanup EXIT
  for i in 0 1 2; do mkdir "$work/$i"; (cd "$work/$i" && run "$node" init); done
  for i in 0 1 2; do start "$i" partition-1; done
  read -r leader term <<< "$(cluster 0 any 0 1 2)"
  [[ $(allocate "$leader" 901 3000) == "producer_allocated i=901 i=1 i=$term i=1" ]]
  [[ $(sequenced "$leader" 902 "$payload" 3000) == "sequenced_ack i=902 i=2 i=$term i=0 i=3 i=0" ]]
  [[ $(sequenced "$leader" 903 "$payload" 500) == "sequenced_ack i=903 i=2 i=$term i=0 i=3 i=0" ]]
  for i in 0 1 2; do expect_batch "$i" 0 2 "$term" 0 3 "$payload"; done
  expect_batch "$leader" 3 0 0 0 0 ""
  echo "Independent partition accepted producer 1 sequence 0 at [0,3) with different bytes"
)
verify_producer_sequences() {
  local old=$1 term=$2 fixtures=$3 first second third conflict unknown epoch latest
  local higher req_pid i
  local remaining=()
  first=$(cat "$fixtures/first.hex")
  second=$(cat "$fixtures/second.hex")
  third=$(cat "$fixtures/third.hex")
  conflict=$(cat "$fixtures/conflict.hex")
  unknown=$(cat "$fixtures/unknown.hex")
  epoch=$(cat "$fixtures/epoch.hex")
  [[ $(allocate "$old" 801 3000) == "producer_allocated i=801 i=1 i=$term i=1" ]]
  [[ $(sequenced "$old" 802 "$unknown" 500) == "sequenced_ack i=802 i=0 i=$term i=-1 i=-1 i=59" ]]
  [[ $(sequenced "$old" 803 "$epoch" 500) == "sequenced_ack i=803 i=0 i=0 i=-1 i=-1 i=47" ]]
  [[ $(sequenced "$old" 804 "$second" 500) == "sequenced_ack i=804 i=0 i=$term i=-1 i=-1 i=45" ]]
  for i in 0 1 2; do
    await_index "$i" 1 "read_reply i=100 i=1 i=1 i=1 i=1 i=$term i=-1"
    if [[ $i != "$old" ]]; then remaining+=("$i"); fi
  done

  for i in "${remaining[@]}"; do kill -STOP "${pids[$i]}"; done
  (sequenced "$old" 805 "$first" 5000 "127.0.0.1:$((base+4))" > "$work/pending-sequence") &
  req_pid=$!
  await_index "$old" 2 "read_reply i=100 i=2 i=1 i=1 i=2 i=0 i=0"
  [[ ! -s $work/pending-sequence ]]
  [[ $(sequenced "$old" 806 "$first" 500) == "sequenced_ack i=806 i=0 i=$term i=-1 i=-1 i=7" ]]
  [[ $(sequenced "$old" 807 "$second" 500) == "sequenced_ack i=807 i=0 i=$term i=-1 i=-1 i=7" ]]
  expect_batch "$old" 0 0 0 0 0 ""
  for i in "${remaining[@]}"; do kill -CONT "${pids[$i]}"; done
  wait "$req_pid"
  [[ $(cat "$work/pending-sequence") == "sequenced_ack i=805 i=2 i=$term i=0 i=3 i=0" ]]
  echo "While sequence 0 was unapplied, both its retry and sequence 3 returned retryable timeout"

  [[ $(sequenced "$old" 808 "$first" 500) == "sequenced_ack i=808 i=2 i=$term i=0 i=3 i=0" ]]
  [[ $(sequenced "$old" 809 "$conflict" 500) == "sequenced_ack i=809 i=0 i=$term i=-1 i=-1 i=45" ]]
  [[ $(sequenced "$old" 810 "$second" 3000) == "sequenced_ack i=810 i=3 i=$term i=3 i=6 i=0" ]]
  for i in 0 1 2; do
    await_index "$i" 3 "read_reply i=100 i=3 i=3 i=3 i=3 i=$term i=-2"
    expect_batch "$i" 0 2 "$term" 0 3 "$first"
    expect_batch "$i" 3 3 "$term" 3 6 "$second"
  done

  verify_other_partition "$conflict"
  [[ $(sequenced "$old" 811 "$conflict" 500) == "sequenced_ack i=811 i=0 i=$term i=-1 i=-1 i=45" ]]
  stop "$old"
  read -r latest higher <<< "$(cluster "$term" any "${remaining[@]}")"
  [[ $(sequenced "$latest" 812 "$first" 500) == "sequenced_ack i=812 i=0 i=$higher i=-1 i=-1 i=7" ]]
  [[ $(append "$latest" 813 900 3000) == "client_reply i=813 i=4 i=$higher i=900 i=1" ]]
  [[ $(sequenced "$latest" 814 "$first" 500) == "sequenced_ack i=814 i=2 i=$higher i=0 i=3 i=0" ]]
  [[ $(sequenced "$latest" 815 "$second" 500) == "sequenced_ack i=815 i=3 i=$higher i=3 i=6 i=0" ]]
  [[ $(sequenced "$latest" 816 "$third" 3000) == "sequenced_ack i=816 i=5 i=$higher i=6 i=9 i=0" ]]
  start "$old" recovered
  for i in 0 1 2; do
    await_index "$i" 5 "read_reply i=100 i=5 i=5 i=5 i=5 i=$higher i=-2"
    expect_batch "$i" 0 2 "$term" 0 3 "$first"
    expect_batch "$i" 3 3 "$term" 3 6 "$second"
    expect_batch "$i" 6 5 "$higher" 6 9 "$third"
    expect_batch "$i" 9 0 0 0 0 ""
  done
  echo "After leader replacement, exact retries returned prior ranges without new entries and the successor used [6,9)"
}

authorized_sequence() {
  run "$client" "${5:-$observer}" "${addresses[$1]}" authorized_append sequenced_ack "$4" \
    "s=${5:-$observer}" "i=$2" "x=$3"
}
verify_producer_window() {
  local old=$1 term=$2 fixtures=$3 i j replacement higher active paused
  local payloads=() suffix=() survivors=() status
  for i in 0 1 2 3 4 5; do payloads+=("$(cat "$fixtures/$i.hex")"); done
  await_index "$old" 1 "read_reply i=100 i=1 i=1 i=1 i=1 i=$term i=-4"
  [[ $(allocate "$old" 920 3000) == "producer_allocated i=920 i=2 i=$term i=1" ]]
  [[ $(authorized_sequence "$old" 921 "${payloads[0]}" 3000) == "sequenced_ack i=921 i=3 i=$term i=0 i=3 i=0" ]]
  for i in 0 1 2; do
    await_index "$i" 3 "read_reply i=100 i=3 i=3 i=3 i=3 i=$term i=-3"
    if [[ $i != "$old" ]]; then survivors+=("$i"); fi
  done
  for i in "${survivors[@]}"; do kill -STOP "${pids[$i]}"; done
  for i in 1 2 3; do
    (authorized_sequence "$old" "$((930+i))" "${payloads[$i]}" 2600 "127.0.0.1:$((base+3+i))" >"$work/pending-$i") &
    suffix+=("$!")
    await_index "$old" "$((3+i))" "read_reply i=100 i=$((3+i)) i=3 i=3 i=$((3+i)) i=0 i=0"
  done
  [[ $(authorized_sequence "$old" 940 "${payloads[1]}" 500) == "sequenced_ack i=940 i=0 i=$term i=-1 i=-1 i=7" ]]
  [[ $(authorized_sequence "$old" 941 "${payloads[4]}" 500) == "sequenced_ack i=941 i=0 i=$term i=-1 i=-1 i=7" ]]
  [[ $(authorized_sequence "$old" 942 "${payloads[0]}" 500) == "sequenced_ack i=942 i=3 i=$term i=0 i=3 i=0" ]]
  [[ $(read_index "$old" 6) == 'read_reply i=100 i=6 i=3 i=3 i=6 i=0 i=0' ]]
  expect_batch "$old" 3 0 0 0 0 ""
  for i in 1 2 3; do [[ ! -s $work/pending-$i ]]; done
  echo "Three consecutive batches reserved journal indexes 4–6 with commit and apply at 3. Pending duplicate and fourth reservation returned retryable timeout."

  stop "$old"
  # Stop the paused processes to discard queued datagrams from the dead leader.
  for i in "${survivors[@]}"; do stop "$i"; done
  for i in "${survivors[@]}"; do start "$i" survivor; done
  read -r replacement higher <<< "$(cluster "$term" any "${survivors[@]}")"
  expect_batch "$replacement" 0 3 "$term" 0 3 "${payloads[0]}"
  expect_batch "$replacement" 3 0 0 0 0 ""
  [[ $(authorized_sequence "$replacement" 943 "${payloads[1]}" 500) == "sequenced_ack i=943 i=0 i=$higher i=-1 i=-1 i=7" ]]
  start "$old" recovered
  for i in 0 1 2; do
    await_index "$i" 4 "read_reply i=100 i=4 i=4 i=4 i=4 i=$higher i=-4"
  done
  for i in "${suffix[@]}"; do
    status=0
    wait "$i" || status=$?
    [[ $status == 75 ]]
  done
  [[ $(authorized_sequence "$replacement" 944 "${payloads[2]}" 500) == "sequenced_ack i=944 i=0 i=$higher i=-1 i=-1 i=7" ]]
  for i in 1 2 3; do
    [[ $(authorized_sequence "$replacement" "$((950+i))" "${payloads[$i]}" 3000) == "sequenced_ack i=$((950+i)) i=$((4+i)) i=$higher i=$((3*i)) i=$((3*i+3)) i=0" ]]
  done
  [[ $(authorized_sequence "$replacement" 960 "${payloads[1]}" 500) == "sequenced_ack i=960 i=5 i=$higher i=3 i=6 i=0" ]]
  for i in 0 1 2; do
    await_index "$i" 7 "read_reply i=100 i=7 i=7 i=7 i=7 i=$higher i=-3"
    expect_batch "$i" 0 3 "$term" 0 3 "${payloads[0]}"
    for j in 1 2 3; do
      expect_batch "$i" "$((3*j))" "$((4+j))" "$higher" "$((3*j))" "$((3*j+3))" "${payloads[$j]}"
    done
    expect_batch "$i" 12 0 0 0 0 ""
  done
  echo "Replacement lost the unacknowledged suffix, fenced on the third replica, then retries restored exactly offsets [0,12) on all three nodes."

  paused=$(((replacement+1)%3))
  active=$(((replacement+2)%3))
  kill -STOP "${pids[$paused]}"
  suffix=()
  for i in 4 5; do
    (authorized_sequence "$replacement" "$((970+i))" "${payloads[$i]}" 5000 "127.0.0.1:$((base+3+i))" >"$work/replicated-$i") &
    suffix+=("$!")
    await_index "$active" "$((4+i))" "read_reply i=100 i=$((4+i)) i=7 i=7 i=$((4+i)) i=0 i=0"
  done
  [[ ! -s $work/replicated-4 && ! -s $work/replicated-5 ]]
  expect_batch "$replacement" 12 0 0 0 0 ""
  kill -CONT "${pids[$paused]}"
  for i in 4 5; do
    wait "${suffix[$((i-4))]}"
    [[ $(cat "$work/replicated-$i") == "sequenced_ack i=$((970+i)) i=$((4+i)) i=$higher i=$((3*i)) i=$((3*i+3)) i=0" ]]
  done
  for i in 0 1 2; do
    await_index "$i" 9 "read_reply i=100 i=9 i=9 i=9 i=9 i=$higher i=-3"
    for j in 4 5; do
      expect_batch "$i" "$((3*j))" "$((4+j))" "$higher" "$((3*j))" "$((3*j+3))" "${payloads[$j]}"
    done
    expect_batch "$i" 18 0 0 0 0 ""
  done
  echo "A follower stored two consecutive batches before either ACK. Both became visible in order after the third member resumed."
  if [[ -f $fixtures/deep.hex ]]; then
    verify_window_depth "$replacement" "$higher" "$fixtures" "${payloads[0]}"
  fi
}

verify_window_depth() {
  local leader=$1 term=$2 fixtures=$3 first=$4 payload last_payload i member replacement higher
  i=6
  while IFS= read -r payload; do
    [[ $(authorized_sequence "$leader" "$((1200+i))" "$payload" 3000) == "sequenced_ack i=$((1200+i)) i=$((4+i)) i=$term i=$((3*i)) i=$((3*i+3)) i=0" ]]
    if [[ $i == 15 || $i == 47 || $i == 95 ]]; then
      [[ $(authorized_sequence "$leader" 1400 "$first" 500) == "sequenced_ack i=1400 i=3 i=$term i=0 i=3 i=0" ]]
      [[ $(authorized_sequence "$leader" 1403 "$(cat "$fixtures/conflict.hex")" 500) == "sequenced_ack i=1403 i=0 i=$term i=-1 i=-1 i=45" ]]
      expect_batch "$leader" "$((3*i))" "$((4+i))" "$term" "$((3*i))" "$((3*i+3))" "$payload"
      echo "Depth $((i+1)): byte-exact old retry returned offset 0 and the newest applied range matched."
    fi
    last_payload=$payload
    i=$((i+1))
  done <"$fixtures/deep.hex"
  [[ $i == 96 ]]
  for member in 0 1 2; do
    await_index "$member" 99 "read_reply i=100 i=99 i=99 i=99 i=99 i=$term i=-3"
  done
  for member in 0 1 2; do stop "$member"; done
  for member in 0 1 2; do start "$member" deep-restart; done
  read -r replacement higher <<< "$(cluster "$term" any 0 1 2)"
  # Inspect the reloaded member directly, then check the elected leader's
  # exact retry after the cluster has caught up.
  expect_batch "$leader" 285 99 "$term" 285 288 "$last_payload"
  await_index "$replacement" 100 "read_reply i=100 i=100 i=100 i=100 i=100 i=$higher i=-4"
  [[ $(authorized_sequence "$replacement" 1401 "$first" 500) == "sequenced_ack i=1401 i=3 i=$higher i=0 i=3 i=0" ]]
  [[ $(authorized_sequence "$replacement" 1402 "$last_payload" 500) == "sequenced_ack i=1402 i=99 i=$higher i=285 i=288 i=0" ]]
  echo "Same-boot restart at 96 applied batches preserved both oldest and newest exact retry offsets."
}

for i in 0 1 2; do mkdir "$work/$i"; (cd "$work/$i" && run "$node" init); done
for i in 0 1 2; do start "$i" original; done
before=$(cluster 0 any 0 1 2)
read -r old term <<< "$before"
if [[ $profile == wide-batch ]]; then
  bridge=127.0.0.1:$((base+4))
  [[ $(wc -c < "$3") -eq 65536 ]]
  "$out/bloom-wide-channel" "$bridge" "${addresses[$old]}" "$3" >"$work/bridge.txt" 2>&1 &
  bridge_pid=$!
  for _ in {1..100}; do
    if rg -Fxq "ready $bridge" "$work/bridge.txt"; then break; fi
    if ! kill -0 "$bridge_pid" 2>/dev/null; then break; fi
    sleep .05
  done
  rg -Fx "ready $bridge" "$work/bridge.txt"
  [[ $(run "$client" "$observer" "$bridge" start_batch transfer_status 10000 "s=$observer" i=1) == "transfer_status i=1 i=1" ]]
  token=2
  expect_wide_batch() {
    local i=$1 actual
    for _ in {1..25}; do
      token=$((token+1))
      if actual=$(run "$client" "$observer" "$bridge" verify_batch transfer_status 650 \
          "s=$observer" "i=$token" "s=${addresses[$i]}") &&
          [[ $actual == "transfer_status i=$token i=65536" ]]; then
        return
      fi
    done
    echo "node $i did not return the exact 65536-byte batch" >&2
    return 1
  }
  for i in 0 1 2; do expect_wide_batch "$i"; done
  echo "All three native Raft nodes applied and returned the exact 65536-byte Kafka batch at [0,1)"
  stop "$old"
  survivors=()
  for i in 0 1 2; do if [[ $i != "$old" ]]; then survivors+=("$i"); fi; done
  read -r replacement higher <<< "$(cluster "$term" any "${survivors[@]}")"
  expect_wide_batch "$replacement"
  for i in "${survivors[@]}"; do stop "$i"; done
  start "$old" wide-replay
  expect_wide_batch "$old"
  echo "The replacement leader returned the same batch, and the old leader recovered it from disk while isolated"
  exit 0
fi
if [[ ${2:-} == producer-window ]]; then
  verify_producer_window "$old" "$term" "$3"
  exit 0
fi
if [[ ${2:-} == page-cache ]]; then
  verify_page_cache "$old" "$term"
  exit 0
fi
if [[ ${2:-} == batches ]]; then
  verify_batches "$old" "$term" "${3:-}" "${4:-}"
  exit 0
fi
if [[ ${2:-} == producer-sequences ]]; then
  verify_producer_sequences "$old" "$term" "$3"
  exit 0
fi
if [[ ${2:-} == producer-identity ]]; then
  follower=$(( (old+1)%3 ))
  [[ $(allocate "$follower" 201 500) == "producer_allocated i=201 i=-1 i=$term i=0" ]]
  [[ $(allocate "$old" 202 3000) == "producer_allocated i=202 i=1 i=$term i=1" ]]
  for i in 0 1 2; do
    await_index "$i" 1 "read_reply i=100 i=1 i=1 i=1 i=1 i=$term i=-1"
    expect_batch "$i" 0 0 0 0 0 ""
  done
  stop "$old"
  remaining=()
  for i in 0 1 2; do if [[ $i != "$old" ]]; then remaining+=("$i"); fi; done
  read -r replacement higher <<< "$(cluster "$term" any "${remaining[@]}")"
  [[ $(allocate "$replacement" 203 3000) == "producer_allocated i=203 i=2 i=$higher i=1" ]]
  [[ $(batch_append "$replacement" 204 1 010203 3000) == "batch_ack i=204 i=3 i=$higher i=0 i=1 i=1" ]]
  start "$old" recovered
  for i in 0 1 2; do
    await_index "$i" 2 "read_reply i=100 i=3 i=3 i=3 i=2 i=$higher i=-1"
    expect_batch "$i" 0 3 "$higher" 0 1 010203
  done
  echo "Replicated producer IDs 1 and 2 survived failover and consumed no Kafka offsets"
  exit 0
fi
echo "elected live leader $old in term $term; all three nodes report it"
sleep .60
maintained=$(cluster 0 "$old" 0 1 2)
[[ $maintained == "$before" ]]
echo "heartbeats kept all three nodes in term $term through a full election timeout"
first=$(append "$old" 11 101 2500)
[[ $first == "client_reply i=11 i=1 i=$term i=101 i=1" ]]
echo "$first"
for i in 0 1 2; do
  await_index "$i" 1 "read_reply i=100 i=1 i=1 i=1 i=1 i=$term i=101"
done

survivors=()
for i in 0 1 2; do if [[ $i != "$old" ]]; then survivors+=("$i"); fi; done
for i in "${survivors[@]}"; do stop "$i"; done
expect_no_ack "$old" 12 202
expect_no_ack "$old" 13 303
await_index "$old" 2 "read_reply i=100 i=3 i=1 i=1 i=2 i=0 i=0"
echo "isolated leader stored a divergent two-entry suffix without acknowledging either request"
stop "$old"
for i in "${survivors[@]}"; do start "$i" survivors; done
after=$(cluster "$term" any "${survivors[@]}")
read -r replacement higher <<< "$after"
echo "killed leader $old; elected $replacement in term $higher with two survivors"
second=$(append "$replacement" 21 909 2500)
[[ $second == "client_reply i=21 i=2 i=$higher i=909 i=1" ]]
echo "$second"
start "$old" recovered
joined=$(cluster "$term" "$replacement" 0 1 2)
read -r active recovered_term <<< "$joined"
[[ $active == "$replacement" && $recovered_term -ge $higher ]]
echo "restarted node $old rejoined as follower of $replacement in term $recovered_term"
for i in 0 1 2; do
  await_index "$i" 1 "read_reply i=100 i=2 i=2 i=2 i=1 i=$term i=101"
  await_index "$i" 2 "read_reply i=100 i=2 i=2 i=2 i=2 i=$higher i=909"
  await_index "$i" 3 "read_reply i=100 i=2 i=2 i=2 i=3 i=0 i=0"
done
echo "all three applied the same prefix; the rejoining node removed both conflicting rows"
stop "$old"
start "$old" repaired-restart
await_index "$old" 2 "read_reply i=100 i=2 i=2 i=2 i=2 i=$higher i=909"
echo "the second restart recovered the repaired log, commit index and applied rows"
# Fail over once more with a live majority, without restarting either survivor.
stop "$replacement"
remaining=()
for i in 0 1 2; do if [[ $i != "$replacement" ]]; then remaining+=("$i"); fi; done
read -r next_leader next_term <<< "$(cluster "$recovered_term" any "${remaining[@]}")"
third=$(append "$next_leader" 31 404 2500)
[[ $third == "client_reply i=31 i=3 i=$next_term i=404 i=1" ]]
echo "killed the replacement alone; $next_leader in term $next_term acknowledged $third"
for i in "${remaining[@]}"; do
  await_index "$i" 3 "read_reply i=100 i=3 i=3 i=3 i=3 i=$next_term i=404"
done

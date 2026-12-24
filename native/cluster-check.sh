#!/usr/bin/env bash
# Shell and the compiled Coil executables are sufficient for launch and replay.
set -euo pipefail
ulimit -c 0
mode=$1
node=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
ctl=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
out=$(cd "$4" && pwd)
cut=${5:-}
[[ -z $cut ]] || cut=$(cd "$(dirname "$cut")" && pwd)/$(basename "$cut")
bytes=${6:-}
[[ -z $bytes ]] || bytes=$(cd "$(dirname "$bytes")" && pwd)/$(basename "$bytes")
scratch=$(mktemp -d "$out/cluster-$mode.XXXXXXXX")
base=$((30000 + RANDOM % 20000))
ports=("$base" "$((base + 1))" "$((base + 2))")
pids=()

cleanup() {
  for i in 0 1 2; do
    if [[ -n ${pids[i]:-} ]]; then
      kill -KILL "${pids[i]}" 2>/dev/null || true
      wait "${pids[i]}" 2>/dev/null || true
    fi
  done
}
trap cleanup EXIT

fail() {
  printf 'cluster %s failed: %s. Logs: %s\n' "$mode" "$*" "$scratch" >&2
  exit 1
}

spawn() {
  local id=$1 binary=${2:-$node}
  (
    cd "$scratch/$id"
    exec /usr/bin/env -i PATH=/nonexistent "$binary" "$id" "${ports[@]}"
  ) >> "$scratch/node-$id.log" 2>&1 &
  pids[id]=$!
}

stop() {
  local id=$1
  kill -KILL "${pids[id]}"
  wait "${pids[id]}" 2>/dev/null || true
  pids[id]=''
}

rpc() {
  local id=$1 kind=$2 arg=${3:-0}
  "$ctl" request "${ports[id]}" "$kind" -1 0 "$arg" 0 0 0 0
}

status() { rpc "$1" 6 "${2:-0}"; }
read_at() { rpc "$1" 7 "$2"; }

wait_output() {
  local pattern=$1 value attempt
  shift
  for attempt in {1..140}; do
    if value=$("$@" 2>/dev/null) && [[ $value == $pattern ]]; then
      printf '%s\n' "$value"
      return 0
    fi
    sleep .025
  done
  fail "expected '$pattern' from $*, got '$value'"
}

leader_in() {
  local wanted=$1 result id term role ignored attempt
  shift
  for attempt in {1..140}; do
    for id in "$@"; do
      result=$(status "$id" 2>/dev/null || true)
      read -r ignored term role ignored <<< "$result"
      if [[ -n $role && $role == 2 && $term -gt $wanted ]]; then
        printf '%s %s\n' "$id" "$term"
        return 0
      fi
    done
    sleep .025
  done
  fail "no leader above term $wanted"
}

pulse() {
  local id=$1 clock=$2 rc=0
  "$ctl" request "${ports[id]}" 8 -1 0 "$clock" 0 0 0 0 || rc=$?
  # The replay clock advances over a one-way transport frame.
  [[ $rc == 75 ]] || fail "tick $clock at node $id returned $rc"
}
inspect() { (cd "$scratch/$1" && "$ctl" inspect); }

for id in 0 1 2; do
  mkdir "$scratch/$id"
  (cd "$scratch/$id" && /usr/bin/env -i PATH=/nonexistent "$ctl" init)
  spawn "$id"
done

if [[ $mode == bytes || $mode == bench ]]; then
  read -r old term <<< "$(leader_in 0 0 1 2)"
  printf 'native byte leader %s term %s\n' "$old" "$term"
  for id in 0 1 2; do wait_output "0 $term * $old 0 0 0" status "$id"; done
  exact() { "$bytes" check "${ports[$1]}" "$2" "$3" "$4"; }
  if [[ $mode == bench ]]; then
    for id in 0 1 2; do printf 'before %s ' "$id"; rpc "$id" 12; done
    batches=${BATCHES:-160}
    records=${RECORDS:-32}
    warmup=${WARMUP:-16}
    total=$((batches + warmup))
    sampler=''
    if [[ -n ${SAMPLE_OUT:-} ]]; then
      /usr/bin/sample "${pids[old]}" 2 1 -file "$SAMPLE_OUT" >&2 &
      sampler=$!
    fi
    "$bytes" bench "${ports[old]}" "$batches" "$records" "$warmup"
    if [[ -n $sampler ]]; then wait "$sampler"; fi
    for id in 0 1 2; do printf 'after %s ' "$id"; rpc "$id" 12; done
    for id in 0 1 2; do
      wait_output "0 $term * $old $total $total 0" status "$id"
      printf 'replica %s ' "$id"
      "$bytes" verify-load "${ports[id]}" "$total" "$records"
    done
    exit 0
  fi

  actual=$("$bytes" append "${ports[old]}" 3 0)
  [[ $actual == "20 $term 1 0 3" ]] || fail "first replicated batch acknowledgement: $actual"
  printf 'first ack %s\n' "$actual"
  for id in 0 1 2; do wait_output "24 $term 1 0 3" exact "$id" 1 3 0; done

  survivors=()
  for id in 0 1 2; do
    if [[ $id != "$old" ]]; then stop "$id"; survivors+=("$id"); fi
  done
  "$bytes" append "${ports[old]}" 4 900 > "$scratch/orphan.txt" &
  producer=$!
  wait_output "0 $term 2 $old 1 2 0" status "$old"
  rc=0
  actual=$(exact "$old" 2 4 900) || rc=$?
  [[ $rc == 75 && $actual == "25 $term 2 0 0" ]] || fail "uncommitted bytes visible: $actual"
  [[ ! -s "$scratch/orphan.txt" ]] || fail "append replied before quorum"
  rc=0
  wait "$producer" || rc=$?
  actual=$(cat "$scratch/orphan.txt")
  [[ $rc == 75 && $actual == "21 $term 2 3 4" ]] || fail "isolated append acknowledged: $actual"
  printf 'isolated outcome unknown %s\n' "$actual"
  stop "$old"
  for id in "${survivors[@]}"; do spawn "$id"; done
  read -r replacement new_term <<< "$(leader_in "$term" "${survivors[@]}")"
  actual=$("$bytes" append "${ports[replacement]}" 2 3)
  [[ $actual == "20 $new_term 2 3 2" ]] || fail "replacement ack: $actual"
  printf 'replacement ack %s\n' "$actual"
  spawn "$old" "$cut"
  for attempt in {1..140}; do
    if ! kill -0 "${pids[old]}" 2>/dev/null; then break; fi
    sleep .025
  done
  if kill -0 "${pids[old]}" 2>/dev/null; then fail "byte replacement did not reach cut"; fi
  rc=0
  wait "${pids[old]}" || rc=$?
  pids[old]=''
  [[ $rc == 86 ]] || fail "byte crash cut exited $rc"
  read -r code observed role leader applied matched next <<< "$(status "$replacement" "$((old + 1))")"
  [[ $code == 6 && $matched -lt 2 ]] || fail "cut follower sent a success for the replacement"
  printf 'repaired journal at sync-before-ack cut\n'
  inspect "$old"
  spawn "$old"
  for id in 0 1 2; do
    wait_output "24 $term 1 0 3" exact "$id" 1 3 0
    wait_output "24 $new_term 2 3 2" exact "$id" 2 2 3
  done

  for id in 0 1 2; do stop "$id"; done
  mkdir "$scratch/torn"
  cp "$scratch/0/"{hard-state,raft-journal}.bin "$scratch/torn/"
  printf '\000' >> "$scratch/torn/raft-journal.bin"
  rc=0
  (cd "$scratch/torn" && "$ctl" inspect) || rc=$?
  [[ $rc == 65 ]] || fail "torn edit did not fail recovery"
  for id in 0 1 2; do spawn "$id"; done
  read -r leader restarted_term <<< "$(leader_in "$new_term" 0 1 2)"
  actual=$("$bytes" append "${ports[leader]}" 1 5)
  [[ $actual == "20 $restarted_term 3 5 1" ]] || fail "restart ack: $actual"
  printf 'whole-cluster restart ack %s\n' "$actual"
  for id in 0 1 2; do
    wait_output "24 $term 1 0 3" exact "$id" 1 3 0
    wait_output "24 $new_term 2 3 2" exact "$id" 2 2 3
    wait_output "24 $restarted_term 3 5 1" exact "$id" 3 1 5
  done
  actual=$("$bytes" watermark "${ports[leader]}")
  [[ $actual == "26 $restarted_term 3 6 0" ]] || fail "byte watermark: $actual"
  actual=$("$bytes" offset "${ports[leader]}" 4 2 3)
  [[ $actual == "24 $new_term 2 3 2" ]] || fail "lookup at interior offset: $actual"
  rc=0
  actual=$("$bytes" offset "${ports[leader]}" 6 1 6) || rc=$?
  [[ $rc == 75 && $actual == "25 $restarted_term 0 0 0" ]] || fail "offset at high watermark visible"
  printf 'logical offset 4 through watermark 6 verified\n' 
  printf '\000first\377\r\nopaque\000' > "$scratch/value.bin"
  actual=$("$bytes" file "${ports[leader]}" "$scratch/value.bin")
  [[ $actual == "20 $restarted_term 4 6 1" ]] || fail "binary file ack: $actual"
  "$bytes" fetch "${ports[leader]}" 4 "$scratch/body.bin"
  dd if="$scratch/body.bin" of="$scratch/value-read.bin" bs=1 skip=4 2>/dev/null
  cmp "$scratch/value.bin" "$scratch/value-read.bin"
  [[ $(rpc "$leader" 5 517) == "1 $restarted_term 2 $leader 4 5 517" ]] || fail "mixed scalar append"
  wait_output "4 $restarted_term 2 $leader 5 5 517" read_at "$leader" 5
  [[ $("$bytes" watermark "${ports[leader]}") == "26 $restarted_term 5 7 0" ]] ||
    fail "scalar record advanced the byte watermark"
  [[ $("$bytes" append "${ports[leader]}" 2 7) == "20 $restarted_term 6 7 2" ]] ||
    fail "scalar record consumed byte offsets"
  for id in 0 1 2; do wait_output "24 $restarted_term 6 7 2" exact "$id" 6 2 7; done
  printf 'native byte commit, exact ranges, failover, torn-frame rejection and restart passed\n'
  exit 0
fi

if [[ $mode == byte-replay || $mode == byte-traced ]]; then
  for id in 0 1 2; do
    wait_output '0 0 0 -1 0 0 0' status "$id"
    pulse "$id" 0
  done
  pulse 0 300
  for id in 0 1 2; do wait_output '0 1 * 0 0 0 0' status "$id"; done
  stop 2
  "$bytes" append "${ports[0]}" 7 0 > "$scratch/waiter.txt" &
  producer=$!
  wait_output '0 1 2 0 0 1 0' status 0
  rc=0
  actual=$("$bytes" check "${ports[0]}" 1 7 0) || rc=$?
  [[ $rc == 75 && $actual == '25 1 1 0 0' && ! -s "$scratch/waiter.txt" ]] ||
    fail "local accept exposed the pending batch"
  pulse 0 341
  wait_output '0 1 0 0 0 1 0' status 1
  wait_output '6 1 2 0 0 1 2' status 0 2
  [[ ! -s "$scratch/waiter.txt" ]] || fail "reply preceded apply"
  pulse 0 342
  wait "$producer" || fail "parked client failed"
  [[ $(cat "$scratch/waiter.txt") == '20 1 1 0 7' ]] || fail "wrong committed range"
  cat "$scratch/waiter.txt"
  spawn 2
  wait_output '0 1 0 -1 0 0 0' status 2
  pulse 0 382
  exact() { "$bytes" check "${ports[$1]}" 1 7 0; }
  for id in 0 1 2; do wait_output '24 1 1 0 7' exact "$id"; done
  echo 'deterministic byte acknowledgement after apply passed'
  exit 0
fi

if [[ $mode == live ]]; then
  read -r old term <<< "$(leader_in 0 0 1 2)"
  printf 'live leader %s term %s\n' "$old" "$term"
  for id in 0 1 2; do
    wait_output "0 $term * $old 0 0 0" status "$id"
  done
  [[ $(rpc "$old" 5 101) == "1 $term 2 $old 0 1 101" ]] || fail "first durable accept"
  for id in 0 1 2; do
    wait_output "4 $term * $old 1 1 101" read_at "$id" 1
  done

  survivors=()
  for id in 0 1 2; do
    if [[ $id != "$old" ]]; then
      stop "$id"
      survivors+=("$id")
    fi
  done
  [[ $(rpc "$old" 5 999) == "1 $term 2 $old 1 2 999" ]] || fail "isolated durable accept"
  wait_output "5 $term 2 $old 1 2 0" read_at "$old" 2
  stop "$old"
  [[ $(inspect "$old") == *$'\n'"2 $term 999" ]] || fail "isolated accept missing after kill"
  for id in "${survivors[@]}"; do spawn "$id"; done
  read -r replacement new_term <<< "$(leader_in "$term" "${survivors[@]}")"
  printf 'replacement %s term %s\n' "$replacement" "$new_term"
  ack=$(rpc "$replacement" 5 -44)
  [[ $ack == "1 $new_term 2 $replacement "*' 2 -44' ]] || fail "replacement durable accept: $ack"
  for id in "${survivors[@]}"; do
    wait_output "4 $new_term * $replacement 2 2 -44" read_at "$id" 2
  done

  spawn "$old" "$cut"
  # The replaced suffix is fsynced before the test fixture can emit a completion.
  for attempt in {1..140}; do
    if ! kill -0 "${pids[old]}" 2>/dev/null; then break; fi
    sleep .025
  done
  if kill -0 "${pids[old]}" 2>/dev/null; then fail "replacement did not reach cut"; fi
  rc=0
  wait "${pids[old]}" || rc=$?
  pids[old]=''
  [[ $rc == 86 ]] || fail "suffix crash cut exited $rc"
  read -r code observed_term role observed_leader applied matched next <<< "$(status "$replacement" "$((old + 1))")"
  [[ $code == 6 && $observed_term == "$new_term" && $matched -lt 2 ]] || fail "an unsignalled write counted as matched"
  printf 'replacement saw no success reply for index 2 before follower restart (matched %s)\n' "$matched"
  disk=$(inspect "$old")
  [[ $disk == *$'\n'"1 $term 101"$'\n'"2 $new_term -44" ]] || fail "wrong durable suffix at cut: $disk"
  printf 'synced replacement before reply: %s\n' "$disk"

  spawn "$old"
  for id in 0 1 2; do
    wait_output "4 $new_term * $replacement 2 2 101" read_at "$id" 1
    wait_output "4 $new_term * $replacement 2 2 -44" read_at "$id" 2
  done
  printf 'live failover, uncommitted visibility, durable suffix replacement and restart passed\n'
  exit 0
fi

for id in 0 1 2; do
  wait_output '0 0 0 -1 0 0 0' status "$id"
  pulse "$id" 0
done
pulse 0 300
for id in 0 1 2; do wait_output '0 1 * 0 0 0 0' status "$id"; done
stop 2
[[ $(rpc 0 5 11) == '1 1 2 0 0 1 11' ]] || fail "term-1 accept"
pulse 0 341
wait_output '0 1 0 0 0 1 0' status 1
stop 0
spawn 2
wait_output '0 1 0 -1 0 0 0' status 2

pulse 1 600
wait_output '0 2 2 1 0 1 0' status 1
wait_output '0 2 0 1 0 0 0' status 2
wait_output '6 2 2 1 0 0 1' status 1 3
pulse 1 640
wait_output '6 2 2 1 0 1 2' status 1 3
pulse 1 641
if [[ $mode == mutation ]]; then
  for attempt in {1..140}; do
    if ! kill -0 "${pids[1]}" 2>/dev/null; then break; fi
    sleep .025
  done
  if kill -0 "${pids[1]}" 2>/dev/null; then fail "old-term commit mutation survived"; fi
  rc=0
  wait "${pids[1]}" 2>/dev/null || rc=$?
  pids[1]=''
  [[ $rc == 134 ]] || fail "old-term commit mutation exited $rc"
  rg -q 'violation effects' "$scratch/node-1.log" || fail "mutation did not fail the guest invariant"
  echo 'mutation rejected: guest current-term apply invariant'
  exit 0
fi
wait_output '5 2 2 1 0 1 0' read_at 1 1
# Deliver an old-term publication after the follower has accepted term 2.
rc=0
"$ctl" request "${ports[2]}" 3 0 1 1 1 1 0 0 || rc=$?
[[ $rc == 75 ]] || fail "unexpected stale peer response on original socket"
wait_output '5 2 0 1 0 1 0' read_at 2 1

[[ $(rpc 1 5 22) == '1 2 2 1 0 2 22' ]] || fail "term-2 accept"
pulse 1 681
wait_output '6 2 2 1 0 2 3' status 1 3
pulse 1 682
wait_output '4 2 2 1 2 2 11' read_at 1 1
wait_output '4 2 2 1 2 2 22' read_at 1 2
pulse 1 722
wait_output '4 2 0 1 2 2 11' read_at 2 1
wait_output '4 2 0 1 2 2 22' read_at 2 2

spawn 0
wait_output '0 1 0 -1 0 1 0' status 0
pulse 1 763
wait_output '4 2 0 1 2 2 11' read_at 0 1
wait_output '4 2 0 1 2 2 22' read_at 0 2
echo 'deterministic Raft §5.4.2 commit guard, apply and rejoin passed'

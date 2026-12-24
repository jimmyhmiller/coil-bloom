#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-vote-node
client=$out/bloom-net
data=$out/bloom-vote-image
mkdir "$data"
port=$((40000 + RANDOM % 14000))
remote=127.0.0.1:$port
local=127.0.0.1:$((port+1))
pid=
stop() {
  if [[ -n $pid ]]; then
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT
run() { /usr/bin/env -i PATH=/nonexistent "$@"; }
start() {
  local log=$out/bloom-vote-$1.txt
  (cd "$data" && exec /usr/bin/env -i PATH=/nonexistent "$node" "$remote") > "$log" 2>&1 &
  pid=$!
  for _ in {1..200}; do
    if rg -qx "ready $remote" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .01
  done
  cat "$log" >&2
  exit 1
}
send() {
  run "$client" "$local" "$remote" request_vote vote_answer "${6:-1000}"     "i=$1" "s=$local" "i=$2" "i=$3" "i=$4" "i=$5"
}
assert_vote() {
  local token=$1 expected_term=$2 granted=$3 actual
  shift 3
  actual=$(send "$token" "$@")
  [[ $actual == "vote_answer i=$token i=$expected_term i=$granted" ]]
  printf '%s\n' "$actual"
}
silence() {
  local status=0 answer
  answer=$("$@") || status=$?
  [[ $status == 75 && -z $answer ]]
}

(cd "$data" && run "$node" init)
start initial
silence send 1 999 9 8 99 120
silence run "$client" "$local" "$remote" request_vote vote_answer 120   i=2 "s=$local" i=101 s=not-an-integer i=2 i=5
assert_vote 3 2 0 101 1 1 5
assert_vote 4 3 0 101 3 1 100
stop

# The denied higher term was persisted. The older request is denied in term 3.
start recovered-term
assert_vote 5 3 0 101 2 2 5
assert_vote 6 3 0 101 3 2 4
mkdir "$data/.bloom-stage"
silence send 7 102 3 2 5 150
rmdir "$data/.bloom-stage"
assert_vote 8 3 1 102 3 2 5
stop

# A different requester with a fresh tail cannot take the same-term vote.
start recovered-vote
assert_vote 9 3 0 101 3 3 1
assert_vote 10 3 1 102 3 2 5
assert_vote 11 4 1 103 4 3 1
stop

start recovered-higher-vote
assert_vote 12 4 0 102 3 3 10
assert_vote 13 4 0 101 4 4 10
assert_vote 14 4 1 103 4 3 1
stop
echo 'compiled RequestVote preserved term and candidate across restarts and withheld a grant on storage failure'

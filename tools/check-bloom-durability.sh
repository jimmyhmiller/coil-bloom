#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-durable-node
client=$out/bloom-net
data=$out/bloom-image
mkdir "$data" "$out/bloom-bad-image"
port=$((40000 + RANDOM % 14000))
server=127.0.0.1:$port
local=127.0.0.1:$((port+1))
pid=
request_pid=
stop() {
  if [[ -n $pid ]]; then
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
cleanup() {
  stop
  if [[ -n $request_pid ]]; then kill "$request_pid" 2>/dev/null || true; wait "$request_pid" 2>/dev/null || true; fi
}
trap cleanup EXIT
run() { /usr/bin/env -i PATH=/nonexistent "$@"; }
expect_exit() {
  local expected=$1 status=0
  shift
  "$@" || status=$?
  [[ $status == "$expected" ]] || { echo "expected exit $expected, got $status: $*" >&2; exit 1; }
}
await() {
  local line=$1
  for _ in {1..200}; do
    if rg -qx "$line" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .01
  done
  cat "$log" >&2
  echo "did not reach $line" >&2
  exit 1
}
start() {
  local name=$1 mode=${2:-normal}
  log="$out/bloom-store-$name.txt"
  (cd "$data" && exec /usr/bin/env -i PATH=/nonexistent "$node" "$server" "$mode") > "$log" 2>&1 &
  pid=$!
  await "ready $server"
}
put() {
  run "$client" "$local" "$server" put answer "${4:-1500}" "i=$1" "s=$local" s=key "s=$2" "i=$3"
}
get() { run "$client" "$local" "$server" get answer 1500 "i=$1" "s=$local" s=key; }
expect() {
  local expected=$1 actual
  shift
  actual=$("$@")
  [[ $actual == "$expected" ]] || { echo "expected $expected; observed $actual" >&2; exit 1; }
  printf '%s\n' "$actual"
}

(cd "$data" && expect_exit 74 run "$node" "$server")
(cd "$data" && run "$node" init && expect_exit 74 run "$node" init)
start initial
(cd "$data" && expect_exit 74 run "$node" "127.0.0.1:$((port+2))")
expect 'answer i=1 i=1 s=original i=10' put 1 original 10
stop

start before before
put 2 unpublished 20 550 > "$out/bloom-unpublished-reply.txt" &
request_pid=$!
await stage-synced-before-rename
stop
expect_exit 75 wait "$request_pid"
request_pid=
test ! -s "$out/bloom-unpublished-reply.txt"
start recovered-old
expect 'answer i=3 i=2 s=original i=10' get 3
stop

start after after
put 4 published 40 550 > "$out/bloom-published-reply.txt" &
request_pid=$!
await image-synced-before-completion
stop
expect_exit 75 wait "$request_pid"
request_pid=
test ! -s "$out/bloom-published-reply.txt"
start recovered-new
expect 'answer i=5 i=2 s=published i=40' get 5
mkdir "$data/.bloom-stage"
expect 'answer i=6 i=0 s=refused i=60' put 6 refused 60
expect 'answer i=7 i=2 s=published i=40' get 7
rmdir "$data/.bloom-stage"
expect 'answer i=15 i=0 s=left i=90' run "$client" "$local" "$server" conflict answer 1500   i=15 i=16 "s=$local" s=key s=left s=right i=90
expect 'answer i=17 i=2 s=published i=40' get 17
expect 'answer i=8 i=1 s=retried i=80' put 8 retried 80
stop

if [[ -x $out/bloom-vote-node ]]; then
  (cd "$data" && expect_exit 74 run "$out/bloom-vote-node" "$server")
fi
cp "$data/bloom.snapshot" "$out/bloom-bad-image/bloom.snapshot"
printf 'X' >> "$out/bloom-bad-image/bloom.snapshot"
(cd "$out/bloom-bad-image" && expect_exit 74 run "$node" "$server")
echo 'both SIGKILL cuts withheld replies; the two durable relations reloaded atomically'

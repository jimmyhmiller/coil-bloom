#!/usr/bin/env bash
set -euo pipefail
out=$1
python=${PYTHON:-python3}
node=$out/bloom-wide-channel
probe=$out/bloom-net
work=$(mktemp -d "$out/wide-channel.XXXXXXXX")
base=$("$python" "$(dirname "$0")/fixture-port-block.py" 4)
sender=127.0.0.1:$base
receiver=127.0.0.1:$((base+1))
observer=127.0.0.1:$((base+2))
sender_pid=
receiver_pid=
cleanup() {
  for pid in "$sender_pid" "$receiver_pid"; do
    if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
}
trap cleanup EXIT
ready() {
  local pid=$1 endpoint=$2 log=$3
  for _ in {1..100}; do
    rg -Fxq "ready $endpoint" "$log" && return 0
    kill -0 "$pid" 2>/dev/null || break
    sleep .05
  done
  cat "$log" >&2
  return 1
}
start_receiver() {
  "$node" "$receiver" >"$work/receiver-$1.txt" 2>&1 &
  receiver_pid=$!
  ready "$receiver_pid" "$receiver" "$work/receiver-$1.txt"
}
transfer() {
  "$probe" "$observer" "$sender" start_transfer transfer_status "$2" "s=$observer" "i=$1"
}
for bytes in 65536 128000 262144; do
  if [[ $bytes == 262144 ]]; then
    export BLOOM_EXTENDED_TRANSPORT=1 BLOOM_STREAM_BUFFER_TRACE=1
  fi
  "$python" - "$bytes" >"$work/payload-$bytes.bin" <<'PYTHON'
import random
import sys

rng = random.Random(331)
sys.stdout.buffer.write(bytes(rng.randrange(256) for _ in range(int(sys.argv[1]))))
PYTHON
  start_receiver "$bytes"
  "$node" "$sender" "$receiver" "$work/payload-$bytes.bin" >"$work/sender-$bytes.txt" 2>&1 &
  sender_pid=$!
  ready "$sender_pid" "$sender" "$work/sender-$bytes.txt"
  if [[ $bytes == 262144 ]]; then sleep 1.6; fi
  reply=$(transfer 11 3500)
  [[ $reply == "transfer_status i=11 i=$bytes" ]]
  echo "Two native Bloom processes exchanged and compared exactly $bytes bytes"
  if [[ $bytes == 262144 ]]; then
    awk '/stream-buffer acquire/ && $3 > 262144 {
      printf "Peer frame occupied %d bytes including its four-byte prefix (%d bytes beyond the payload)\n", $3, $3-262144
      seen=1
      exit
    } END { if (!seen) exit 1 }' "$work/receiver-$bytes.txt"
  fi
  if [[ $bytes == 65536 ]]; then
    kill "$receiver_pid"
    wait "$receiver_pid" 2>/dev/null || true
    receiver_pid=
    stopped_status=0
    transfer 12 500 || stopped_status=$?
    [[ $stopped_status == 75 ]]
    start_receiver reconnected
    "$python" - "$((base+1))" <<'PYTHON'
import socket
import struct
import sys

address = ("127.0.0.1", int(sys.argv[1]))
for declared, body in ((100000, b"incomplete frame"), (131073, b"")):
    with socket.create_connection(address, timeout=2) as connection:
        connection.sendall(struct.pack("!I", declared) + body)
PYTHON
    reply=$(transfer 13 3500)
    [[ $reply == "transfer_status i=13 i=$bytes" ]]
    echo "A fresh guest transfer succeeded after the receiver restarted, despite incomplete and oversized frames"
  fi
  kill "$sender_pid" "$receiver_pid"
  wait "$sender_pid" 2>/dev/null || true
  wait "$receiver_pid" 2>/dev/null || true
  sender_pid=
  receiver_pid=
done

"$node" "$receiver" "127.0.0.1:$((base+3))" >"$work/shared.txt" 2>&1 &
receiver_pid=$!
ready "$receiver_pid" "127.0.0.1:$((base+3))" "$work/shared.txt"
"$python" "$(dirname "$0")/check-bloom-stream-buffers.py" "$((base+3))" "$((base+1))" "$work/shared.txt"

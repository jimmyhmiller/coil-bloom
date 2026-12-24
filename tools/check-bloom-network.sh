#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-node
server=$((40000 + RANDOM % 14999))
client=$((server + 1))
peer=127.0.0.1:$server
local=127.0.0.1:$client

/usr/bin/env -i PATH=/nonexistent "$node" "$peer" 1500 > "$out/bloom-echo-server.txt" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true' EXIT
ready=false
for _ in {1..150}; do
  if rg -q "^bound $peer$" "$out/bloom-echo-server.txt"; then ready=true; break; fi
  if ! kill -0 "$pid" 2>/dev/null; then break; fi
  sleep .01
done
if [[ $ready != true ]]; then cat "$out/bloom-echo-server.txt" >&2; exit 1; fi
/usr/bin/env -i PATH=/nonexistent "$node" "$local" 500 "$peer" > "$out/bloom-echo-client.txt" 2>&1
wait "$pid"
trap - EXIT
cat "$out/bloom-echo-server.txt" "$out/bloom-echo-client.txt"

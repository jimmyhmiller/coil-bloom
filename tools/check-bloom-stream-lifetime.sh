#!/usr/bin/env bash
set -euo pipefail
out=$1
coil=$2
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
"$coil" build src/bud-stream-check-node.coil --release -o "$out/bloom-stream-lifetime"
pid=
stop() {
  if [[ -n $pid ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT
exercise() {
  local program=$1 label=$2
  local port=$((40000 + RANDOM % 16000)) endpoint log=$out/$label-node.txt
  endpoint="127.0.0.1:$port"
  /usr/bin/env -i PATH=/nonexistent "$program" "$endpoint" > "$log" 2>&1 &
  pid=$!
  for _ in {1..100}; do
    if rg -Fxq "ready $endpoint" "$log"; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .02
  done
  rg -Fxq "ready $endpoint" "$log"
  local result=0
  "$JAVA_HOME/bin/java" -cp "$out/kafka-wire-classes" StreamLifetimeCheck "$port" || result=$?
  stop
  return "$result"
}
exercise "$out/bloom-stream-lifetime" bloom-stream-lifetime

# Confirm the stale completion assertion fails if the runtime matches only a
# pending slot instead of the connection identity and request ticket.
workspace=$out/stream-lifetime-mutation
mkdir "$workspace"
cp -R "$repo/src" "$repo/fixtures" "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" "$repo/Coil.toml" > "$workspace/Coil.toml"
target=$workspace/src/bud-stream.coil
sed -i '' -e 's/(= (.identity s) connection)/true/' -e 's/(= (.waiting s) ticket)/(> (.waiting s) 0)/' "$target"
if cmp -s "$repo/src/bud-stream.coil" "$target"; then echo "stream mutation did not change runtime" >&2; exit 1; fi
(cd "$workspace" && "$coil" build src/bud-stream-check-node.coil --release -o "$out/bloom-stream-without-identity")
status=0
exercise "$out/bloom-stream-without-identity" bloom-stream-without-identity \
  > "$out/bloom-stream-without-identity.txt" 2>&1 || status=$?
[[ $status != 0 ]]
rg -F 'unexpected byte 79' "$out/bloom-stream-without-identity.txt"

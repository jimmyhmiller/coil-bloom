#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
out=$1
coil=$2
cd "$repo"

entry=src/bud-lattice-channel-check.coil
guest=fixtures/bud/lattice-channel.bloom
"$coil" build "$entry" --debug-checks -o "$out/channel-debug"
"$coil" build "$entry" --release -o "$out/channel-release"

# The receiver must resolve wire names against its own class table.
workspace=$(mktemp -d "$out/channel-class-order.XXXXXXXX")
cp -R src fixtures "$workspace/"
sed "s|path = \"../lang-kit\"|path = \"$repo/../lang-kit\"|" Coil.toml > "$workspace/Coil.toml"
awk '
  /^class ChannelMax / { section = 1 }
  /^class ChannelMap / { section = 2 }
  /^class LatticeChannel$/ { printf "%s%s", map_body, max_body; section = 0 }
  section == 1 { max_body = max_body $0 ORS; next }
  section == 2 { map_body = map_body $0 ORS; next }
  { print }
' "$guest" > "$workspace/$guest"
(cd "$workspace" && "$coil" build "$entry" --release -o "$out/channel-swapped")

port=$((42000 + RANDOM % 12000))
target="127.0.0.1:$port"
source="127.0.0.1:$((port + 1))"
pid=
cleanup() {
  if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
}
trap cleanup EXIT
pair() {
  local sender=$1 receiver=$2 direction=$3 label=$4 reference=$5
  env -i PATH=/nonexistent BLOOM_REFERENCE="$reference" "$out/$receiver" receive "$target" \
    > "$out/$label.receiver.txt" 2>&1 &
  pid=$!
  for _ in {1..100}; do
    if rg -Fxq ready "$out/$label.receiver.txt"; then break; fi
    kill -0 "$pid" 2>/dev/null || break
    sleep .025
  done
  rg -Fxq ready "$out/$label.receiver.txt"
  env -i PATH=/nonexistent BLOOM_REFERENCE="$reference" "$out/$sender" send "$source" "$target" "$direction" > "$out/$label.sender.txt"
  wait "$pid"
  pid=
  sed '1d' "$out/$label.receiver.txt" > "$out/$label.txt"
  cmp "$out/$label.txt" fixtures/bud/lattice-channel.expected
  LC_ALL=C sort "$out/$label.sender.txt" > "$out/$label.packets.txt"
}
pair channel-debug channel-debug forward debug 0
pair channel-release channel-swapped reverse release 0
pair channel-release channel-swapped forward reference 1
cmp "$out/debug.packets.txt" "$out/release.packets.txt"
cmp "$out/reference.packets.txt" "$out/release.packets.txt"
cat "$out/release.txt"
echo 'Canonical datagrams identical across input orders; alternate class order received the exact values'
echo 'Truncated packets and known wrong classes rejected without queued rows or leaked lattice nodes'

if [[ -n ${BUD_CHECKOUT:-} ]]; then
  "${BUD_RUBY:-ruby}" tools/check-bud-lattice-channel.rb "$BUD_CHECKOUT" > "$out/bud.txt"
  cmp "$out/bud.txt" "$out/release.txt"
  echo 'Pinned Bud and native observations agree on the same Bloom source'
fi

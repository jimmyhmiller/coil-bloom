#!/usr/bin/env bash
set -euo pipefail
out=$1
source=$out/history/4100/optimized
target=$out/history/4100/live-recovery
mkdir "$target"
cp "$source"/bloom.snapshot "$source"/bloom.wal* "$target/"
latest=$(find "$target" -name 'bloom.wal.*' -exec basename {} \; | sort -t. -k3,3n | tail -1)
test -n "$latest"
original=$(wc -c < "$target/$latest")
printf '\001\000\042\377' >> "$target/$latest"

port=$((33000 + RANDOM % 2000))
node="127.0.0.1:$port"
peers=("$node" "127.0.0.1:$((port+1))" "127.0.0.1:$((port+2))")
client="127.0.0.1:$((port+3))"
pid=
stop() {
  if [[ -n $pid ]]; then
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT
boot() {
  local label=$1
  (cd "$target" && exec "$out/bloom-election-node" "$node" "${peers[@]}") > "$target/$label.txt" 2>&1 &
  pid=$!
  for _ in {1..400}; do
    if rg -Fq "ready $node" "$target/$label.txt"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .025
  done
  cat "$target/$label.txt" >&2
  return 1
}
check_bytes() {
  local index=$1 term=$2 phase=$3 base=$(( ($1-1)*3 )) expected reply
  expected=$(ruby -e 'puts Array.new(3160) { |i| "%02x" % ((i + ARGV[0].to_i) % 251) }.join' "$index")
  reply=$("$out/bloom-net" "$client" "$node" batch_read batch_data 700 "s=$client" i=82 "i=$((base+1))")
  [[ $reply == "batch_data i=82 i=$index i=$term i=$base i=$((base+3)) x=$expected" ]]
  printf '%s\n' "$reply" | shasum -a 256 | awk -v phase="$phase" -v i="$index" '{print phase " exact_batch=" i " reply_sha256=" $1}'
}

boot torn-tail
head -c "$original" "$target/$latest" | cmp "$source/$latest" -
check_bytes 1 1 torn-tail
check_bytes 4125 2 torn-tail
stop
boot process-crash
check_bytes 1 1 process-crash
check_bytes 4125 2 process-crash
echo 'Recovered valid prefix before torn tail and exact old and recent bytes after SIGKILL beyond the old cap'

#!/usr/bin/env bash
set -euo pipefail
out=$1
test_bin=$out/bloom-batch-cut
work=$(mktemp -d "$out/batch-cuts.XXXXXXXX")
pid=
stop() {
  if [[ -n $pid ]]; then
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT
run() {
  /usr/bin/env -i PATH=/nonexistent BLOOM_GROUP_APPEND="${BLOOM_GROUP_APPEND:-0}" \
    BLOOM_REUSE_WAL="${BLOOM_REUSE_WAL:-0}" "$test_bin" "$@"
}

for mode in cached synced; do
  mkdir -p "$work/$mode/a" "$work/$mode/b"
  log=$work/$mode/cut.txt
  /usr/bin/env -i PATH=/nonexistent BLOOM_GROUP_APPEND="${BLOOM_GROUP_APPEND:-0}" \
    BLOOM_REUSE_WAL="${BLOOM_REUSE_WAL:-0}" "$test_bin" "$work/$mode/a" "$work/$mode/b" "$mode" > "$log" 2>&1 &
  pid=$!
  pattern='batch reached .* before any receipt'
  for _ in {1..200}; do
    if rg -qx "$pattern" "$log"; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .01
  done
  rg -x "$pattern" "$log"
  stop
  if [[ ${BLOOM_GROUP_APPEND:-0} == 1 ]]; then
    cp -R "$work/$mode/a" "$work/$mode/torn"
    wal="$work/$mode/torn/bloom.wal"
    bytes=$(wc -c < "$wal")
    head -c "$((bytes-1))" "$wal" > "$wal.cut"
    mv "$wal.cut" "$wal"
    run "$work/$mode/torn" "$work/$mode/b" reopen-torn
  fi
  run "$work/$mode/a" "$work/$mode/b" reopen
done

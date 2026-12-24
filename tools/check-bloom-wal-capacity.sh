#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-wal-capacity
work=$(mktemp -d "$out/wal-capacity.XXXXXXXX")
python=${PYTHON:-python3}
tracker=()
if [[ $(uname -s) == Darwin && $(uname -m) == arm64 ]]; then
  mkdir "$work/sync"
  clang -dynamiclib -O2 -Wall -Wextra -o "$work/sync.dylib" bench/darwin-sync-count.c
  tracker=(BENCH_SYNC_DIR="$work/sync" BENCH_SYNC_PATH=bloom.wal DYLD_INSERT_LIBRARIES="$work/sync.dylib")
fi

for writer in 0 1; do
  data=$work/writer-$writer
  mkdir "$data"
  (cd "$data" && "$node" init)
  (cd "$data" && exec env BLOOM_REUSE_WAL="$writer" ${tracker[@]+"${tracker[@]}"} "$node" write) &
  pid=$!
  wait "$pid"
  if [[ ${#tracker[@]} != 0 ]]; then
    read -r fsync fullsync < <(od -An -v -tu8 -j32 -N16 "$work/sync/$pid.bin")
    # The write process first loads the empty segment, which syncs it once.
    # Neither cached append nor directory rollover sync adds a WAL file sync.
    [[ $fsync == 1 && $fullsync == 0 ]]
    echo "Writer $writer measured one WAL fsync on startup and zero additional WAL syncs across two cached appends"
  fi
  for segment in "$data/bloom.wal" "$data/bloom.wal.1"; do
    [[ $(wc -c <"$segment") -eq 262222 ]]
  done
  (cd "$data" && "$node" recover && BLOOM_REFERENCE=1 "$node" recover)
  cp -R "$data" "$data-torn"
  "$python" - "$data-torn/bloom.wal.1" <<'PYTHON'
from pathlib import Path
import sys

segment = Path(sys.argv[1])
with segment.open("r+b") as contents:
    contents.truncate(segment.stat().st_size - 8)
PYTHON
  (cd "$data-torn" && "$node" torn)
  [[ ! -s $data-torn/bloom.wal.1 ]]
  if [[ ${BLOOM_WAL_REFS:-0} == 1 ]]; then
    (cd "$data" && "$node" overwrite && "$node" recover-overwrite)
  fi
done

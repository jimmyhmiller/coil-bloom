#!/usr/bin/env bash
set -euo pipefail
out=$1
node=$out/bloom-wal-cache
work=$(mktemp -d "$out/wal-cache.XXXXXXXX")
python=${PYTHON:-python3}
for writer in 0 1; do
  for count in 8 96; do
    data=$work/writer-$writer-$count
    mkdir "$data"
    (cd "$data" && BLOOM_REUSE_WAL="$writer" "$node" write "$count" && "$node" read "$count")
    if [[ $count == 96 ]]; then
      last=$data/bloom.wal.11
      "$python" - "$last" <<'PYTHON'
from pathlib import Path
import sys

segment = Path(sys.argv[1])
with segment.open("r+b") as contents:
    contents.seek(-1, 2)
    last = contents.read(1)[0]
    contents.seek(-1, 2)
    contents.write(bytes([last ^ 1]))
PYTHON
      (cd "$data" && "$node" torn "$count")
      "$python" - "$last" <<'PYTHON'
from pathlib import Path
import sys

segment = Path(sys.argv[1])
with segment.open("r+b") as contents:
    contents.truncate(segment.stat().st_size - 8)
PYTHON
      (cd "$data" && "$node" torn "$count")
    fi
  done
done

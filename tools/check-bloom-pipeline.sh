#!/usr/bin/env bash
set -euo pipefail
out=$1
work=$(mktemp -d "$out/pipeline.XXXXXXXX")
for mode in optimized debug reference; do
  binary=$out/bloom-pipeline
  reference=0
  case "$mode" in
    debug) binary=$out/bloom-pipeline-debug ;;
    reference) reference=1 ;;
  esac
  mkdir -p "$work/$mode"/{a,b,c}
  /usr/bin/env -i PATH=/nonexistent BLOOM_REFERENCE="$reference" "$binary" \
    "$work/$mode/a" "$work/$mode/b" "$work/$mode/c" > "$work/$mode.txt"
done
for mode in debug reference; do
  cmp "$work/optimized.txt" "$work/$mode.txt"
  for node in a b c; do
    for file in bloom.snapshot bloom.wal; do
      cmp "$work/optimized/$node/$file" "$work/$mode/$node/$file"
    done
  done
done
cat "$work/optimized.txt"
echo 'debug, optimized and reference replay matched, including each member’s WAL and snapshot'

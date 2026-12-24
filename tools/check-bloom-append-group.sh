#!/usr/bin/env bash
set -euo pipefail
out=$1
work=$(mktemp -d "$out/append-group.XXXXXXXX")

replay() {
  local mode=$1 group=$2 reuse=$3 reference=$4 binary=$5
  local path=$work/$mode
  mkdir -p "$path"/{a,b,c}
  /usr/bin/env -i PATH=/nonexistent BLOOM_GROUP_APPEND="$group" BLOOM_REUSE_WAL="$reuse" \
    BLOOM_REFERENCE="$reference" "$out/$binary" "$path/a" "$path/b" "$path/c" > "$path.txt"
  rg '^(index|frontiers)=' "$path.txt" > "$path-state.txt"
}
replay serial 0 0 0 bloom-append-group
replay serial-retained 0 1 0 bloom-append-group
replay grouped 1 1 0 bloom-append-group
replay grouped-one-shot 1 0 0 bloom-append-group
replay grouped-reference 1 1 1 bloom-append-group
replay grouped-debug 1 1 0 bloom-append-group-debug
for mode in serial-retained grouped grouped-one-shot grouped-reference grouped-debug; do
  cmp "$work/serial-state.txt" "$work/$mode-state.txt"
done
for mode in serial-retained grouped-one-shot grouped-reference grouped-debug; do
  baseline=grouped
  if [[ $mode == serial-retained ]]; then baseline=serial; fi
  cmp "$work/$baseline.txt" "$work/$mode.txt"
  for member in a b c; do
    for file in bloom.snapshot bloom.wal; do
      cmp "$work/$baseline/$member/$file" "$work/$mode/$member/$file"
    done
  done
done
rg '^dropped_full_window=' "$work/serial.txt" "$work/grouped.txt"
cat "$work/grouped.txt"
echo 'all modes recovered identical tuples; handle reuse preserved the exact WAL and snapshot within each framing mode'

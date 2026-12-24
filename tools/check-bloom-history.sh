#!/usr/bin/env bash
set -euo pipefail
runner=$1
out=$2
shift 2
mkdir -p "$out"
for retained in "$@"; do
  pair=$out/$retained
  mkdir -p "$pair/optimized" "$pair/reference"
  BLOOM_REFERENCE=0 BLOOM_WORK_PROFILE=1 "$runner" "$pair/optimized" "$retained" > "$pair/optimized.txt"
  BLOOM_REFERENCE=1 BLOOM_WORK_PROFILE=1 "$runner" "$pair/reference" "$retained" > "$pair/reference.txt"
  rg '^retained=' "$pair/optimized.txt" > "$pair/optimized-behavior.txt"
  rg '^retained=' "$pair/reference.txt" > "$pair/reference-behavior.txt"
  cmp "$pair/optimized-behavior.txt" "$pair/reference-behavior.txt"
  (cd "$pair/optimized" && printf '%s\n' bloom.snapshot bloom.wal*) > "$pair/optimized-files.txt"
  (cd "$pair/reference" && printf '%s\n' bloom.snapshot bloom.wal*) > "$pair/reference-files.txt"
  cmp "$pair/optimized-files.txt" "$pair/reference-files.txt"
  for image in "$pair/optimized"/bloom.snapshot "$pair/optimized"/bloom.wal*; do
    cmp "$image" "$pair/reference/$(basename "$image")"
  done
  cat "$pair/optimized-behavior.txt"
done

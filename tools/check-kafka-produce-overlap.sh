#!/usr/bin/env bash
set -euo pipefail
awk '
/Sending PRODUCE request with header/ {
  id = $0
  sub(/^.*correlationId=/, "", id)
  sub(/,.*/, "", id)
  node = $0
  sub(/^.* to node /, "", node)
  sub(/:.*/, "", node)
  if (id in sent) exit 2
  sent[id] = node
  request_order[id] = ++last[node]
  if (++inflight[node] > peak) peak = inflight[node]
  requests++
  if ($0 ~ /partitionSizes=\[bloom-0=[^,]*,bloom-1=/ ||
      $0 ~ /partitionSizes=\[bloom-1=[^,]*,bloom-0=/) both++
}
/Received PRODUCE response from node/ {
  id = $0
  sub(/^.*correlationId=/, "", id)
  sub(/,.*/, "", id)
  if (id in sent) {
    node = sent[id]
    if (request_order[id] != ++first[node]) reordered++
    inflight[node]--
    delete sent[id]
    responses++
  }
  errors = $0
  while (match(errors, /errorCode=[0-9]+/)) {
    error = substr(errors,RSTART+10,RLENGTH-10)
    if (error != 0) failures[error]++
    errors = substr(errors,RSTART+RLENGTH)
  }
}
END {
  printf "Healthy wire window: %d Produce requests, %d responses, %d with both partitions, peak %d outstanding to one broker\n", requests, responses, both, peak
  failed = 0
  for (error in failures) {
    printf "Produce response error %s: %d partition results\n", error, failures[error]
    failed += failures[error]
  }
  printf "%d partition errors in the healthy window\n", failed
  printf "%d Produce responses overtook an earlier request on their connection\n", reordered
  if (reordered || peak != 5 || requests != responses || requests < 10 || !both) exit 1
}
' "$1"

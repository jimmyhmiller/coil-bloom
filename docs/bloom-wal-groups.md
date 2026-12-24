# Retained WAL handles and grouped payload appends

`BLOOM_REUSE_WAL=1` keeps one write descriptor and the current end for
the active WAL segment. An existing segment is positioned after
recovery. Rotation closes the old descriptor, opens the next segment
exclusively and syncs the directory before publishing its first
frame. The descriptor belongs to a store with one writer, and is
closed when the store is closed or reloaded. An uncertain frame
publication cannot install durable rows or complete effects. The
frame format, checksums and torn-tail recovery are shared with the
one-shot path. [Segment I/O](../src/bud-journal-file.coil),
[store and effect publication](../src/bud-durable.coil).

`BLOOM_GROUP_APPEND=1` lets the leader receive up to four already
queued datagrams on the same Produce append channel in one tick.
The guest declares the eligible channels and the bound. The
transport preserves queue order and leaves a different channel at
the front for the next tick. It adds no coalescing timer. In Bloom,
`each_with_index` appends a zero-based ordinal to each flat tuple
of a completed relation in execution order.
The rule dependency crosses a stratum, so the source is complete
before indexes are assigned. Bloom chooses the consecutive journal
indexes, base offsets and final frontier, and emits one entry effect
per request into the same WAL frame. Each request still gets its own
receipt, quorum check and Produce reply. Followers still publish
payloads one frame at a time; they use the retained handle when
enabled. [Bloom Raft program](../fixtures/bud/election.bloom),
[reader lowering](../src/bud-compiler.coil),
[generic datagram batching](../src/bud-live.coil).

Both flags are opt-in. The synced profile still forces the WAL
before emitting synced effect receipts. Term and vote still force
the WAL under either profile. The page-cache profile acknowledges
Produce after publication and commit under the existing all-three
replica rule. Loss of dirty pages across reboot can lose an
acknowledged cached suffix. The existing boot-identity fence still
applies.

## Full-window loss and crash cuts

The deterministic schedule fills follower C's one-entry window on
the default path and its four-entry window on the accelerated path.
It drops all corresponding datagrams to C. At that point B has
accepted all four writes, C has none, and the leader has neither
a committed result nor a successful response. The network resumes
and delivers heartbeat-driven sends and replies without further
client writes. Each success must come after C has published the
corresponding journal index. The four original, descending request
tickets return distinct offset ranges and all three stores reopen
with matching ordered journal and application rows. The check
compares default, retained, grouped, reference and debug runs.
Handle reuse produces byte-identical WAL and snapshot files for
the same choice of frame grouping. The comparison includes term,
vote, and all persisted frontiers. Removing heartbeat resends
in an isolated source copy stalls the full window and fails the
expected four-ACK assertion.
[Focused replay](../src/bud-append-group-replay.coil),
[replay transcript](evidence/bloom-wal-groups/replay/final-replay.txt),
[retry mutation](evidence/bloom-wal-groups/replay/no-heartbeat-retry.txt),
[durable hashes](evidence/bloom-wal-groups/replay/durable-sha256.txt).

The grouped crash fixture starts from an existing uncommitted
entry. It kills the strict writer at the page-cache and fsync
boundaries before any receipt. Reopening the complete file gives
both grouped entries and preserves their invisibility. Reopening
a separate copy with a deliberately torn final frame discards both
entries and preserves the previous frame. This tests filesystem
write/receipt ordering and the torn-frame reader under SIGKILL.
[Crash fixture](../src/bud-batch-cut.coil),
[crash results](evidence/bloom-wal-groups/replay/bloom-group-batch-cuts.txt),
[full regression transcript](evidence/bloom-wal-groups/verify.txt).

## Live stage trace

The 1-second warmup and 3-second diagnostic used four producers
and three 1 KiB records per request. The leader published 1,644
payload batches in 1,416 append frames. There were 1,205 one-row
frames, 194 two-row frames and 17 three-row frames. Each follower
published 1,644 one-row append frames. Peak replication window
depth was four at both followers. Leader append publication was
0.089 ms p50 and 0.725 ms p99. Admission through the gateway reply
was 5.957 ms p50 and 17.973 ms p99.

The diagnostic's measured window counted 21 WAL opens, 21 closes,
8,763 writes, and zero seeks across the cluster. The stock consumer
verified all 4,932 acknowledged records and 5,050,368 payload bytes,
including warmup. The trace itself adds work and is used here to
identify frame sizes and stages.
[Trace stages](evidence/bloom-wal-groups/trace/stages.txt),
[trace result](evidence/bloom-wal-groups/trace/run.txt).

An early live attempt hit a rejected tick, and a second exposed
that the grouped rule sometimes omitted the lookup for the current
tail. The guest now explicitly requests its predecessor, including
when the applied and replication frontiers are behind it. The
grouped crash fixture exercises a nonempty tail.
[First attempt](evidence/bloom-wal-groups/early-attempts/trace.txt),
[second attempt](evidence/bloom-wal-groups/early-attempts/trace-named.txt).

## Sustained comparison

Both 85-second Bloom arms ran four producers with exactly three
1 KiB records and 3,160 encoded bytes per request. The prior
validator and replication window were on in both arms. WAL syscall
counters sum calls across the three Raft processes during measurement.

| 85-second Bloom mode | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| One-shot handles, single payload frames | 95,823 | 1,127.184 | 1.1008 | 8.049 / 33.187 | 95.470 / 8.511 |
| Retained handles, grouped leader appends | 78,609 | 924.394 | 0.9027 | 6.804 / 53.942 | 69.940 / 6.297 |

| Measured WAL calls | Control | Accelerated |
| --- | ---: | ---: |
| Open | 262,598 | 513 |
| Close | 262,598 | 513 |
| Seek | 262,598 | 0 |
| Write | 261,973 | 215,420 |
| Data-log sync | 0 | 0 |
| Directory fsync | 625 | 513 |

The 85-second accelerated arm processed 18% fewer records per
second. Median latency and server CPU per acknowledged record
fell, while p99 rose. Server CPU per acknowledged record fell
from 1.00 ms to 0.89 ms. Producer queue means increased from
0.429–0.452 ms to 1.300–1.337 ms. WAL lifecycle calls fell from
8.22 opens, closes and seeks per acknowledged batch to 0.020 opens,
0.020 closes and zero seeks. Both arms measured about 8.2 WAL
writes per batch across the cluster. Two followers still publish
individual append frames, and the leader's batching in the diagnostic
did not translate into fewer writes per batch across this run.
Both features remain opt-in.
[Control measurements](evidence/bloom-wal-groups/primary-control/run.txt),
[accelerated measurements](evidence/bloom-wal-groups/primary-accelerated/run.txt).

Full stock Fetch verified 98,571 records and 100,936,704 payload
bytes in the control and 87,057 records and 89,146,368 bytes in
the accelerated arm, including warmup. Both checked every
acknowledged offset, all members' applied prefixes and the oldest
and newest batches after restarting a follower on the same boot.
[Control restart](evidence/bloom-wal-groups/primary-control/bloom/segment-restart.txt),
[accelerated restart](evidence/bloom-wal-groups/primary-accelerated/bloom/segment-restart.txt).

| Kafka 4.0.0 bracket, 85 s | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before the Bloom pair | 94,404 | 1,110.491 | 1.0845 | 3.716 / 52.314 | 37.560 / 8.288 |
| After the Bloom pair | 702,594 | 8,265.702 | 8.0720 | 0.541 / 19.259 | 75.200 / 16.379 |

The Kafka bracket changed by 7.4× on the same workload. All 18 ISR
samples per arm showed three of three replicas. Both arms recorded zero
data-log syncs, 63 fsyncs and 570 F_FULLFSYNC calls, including 63
directory F_FULLFSYNCs. Full stock Fetch verified 97,011 records
and 99,339,264 payload bytes before, and 716,841 records and
734,045,184 payload bytes after. The syscall improvement is directly
measured against the Bloom control. The large stock variance
prevents a stable estimate of the throughput gap.
[Kafka before](evidence/bloom-wal-groups/primary-apache-before/run.txt),
[Kafka after](evidence/bloom-wal-groups/primary-apache-after/run.txt).

### Larger request

The 35-second arms used exactly seven 512-byte records and 3,708
encoded bytes per request. The accelerated Bloom arm processed 28%
more records per second than the same-binary control, with lower
p50 and p99. Server CPU per acknowledged record fell from 0.45 ms
to 0.40 ms. The two Bloom workloads gave opposite throughput
results.

| 35-second mode | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kafka 4.0.0 before | 784,749 | 22,410.626 | 10.9427 | 0.553 / 14.779 | 38.210 / 10.519 |
| Bloom control | 99,820 | 2,850.258 | 1.3917 | 7.627 / 30.213 | 45.270 / 5.564 |
| Accelerated Bloom | 127,946 | 3,654.047 | 1.7842 | 5.510 / 24.921 | 51.160 / 5.991 |
| Kafka 4.0.0 after | 615,034 | 17,568.966 | 8.5786 | 0.519 / 19.026 | 35.480 / 8.041 |

| Measured Bloom WAL calls | Control | Accelerated |
| --- | ---: | ---: |
| Open | 120,416 | 417 |
| Close | 120,416 | 417 |
| Seek | 120,416 | 0 |
| Write | 120,092 | 153,714 |
| Data-log sync | 0 | 0 |
| Directory fsync | 324 | 417 |

The two arms both used about 8.4 WAL writes per acknowledged
batch. The accelerated arm wrote more frames in the window
because it served more requests. Queue means were
0.464–0.514 ms in the control and 0.438–0.479 ms accelerated.
[Larger Bloom control](evidence/bloom-wal-groups/larger-control/run.txt),
[larger accelerated Bloom](evidence/bloom-wal-groups/larger-accelerated/run.txt).

Full stock Fetch verified 107,464 records and 55,021,568 payload
bytes in the Bloom control and 133,434 records and 68,318,208
bytes in the accelerated arm. Both also checked the applied
position and exact old and new payloads after restarting a follower.
The Kafka data-log sync counters were zero and all eight ISR
samples per bracket showed three of three replicas. The brackets
recorded 27 fsyncs each and 234 and 237 F_FULLFSYNC calls,
respectively, with 27 directory F_FULLFSYNCs each. Stock Fetch
verified 871,500 records and 446,208,000 bytes before and 633,612
records and 324,409,344 bytes after, including warmup.
[Larger Kafka before](evidence/bloom-wal-groups/larger-apache-before/run.txt),
[larger Kafka after](evidence/bloom-wal-groups/larger-apache-after/run.txt).

## Reproduce

```sh
BLOOM_HISTORY_DEEP=1 KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

Use the same stock Kafka 4.0.0 producer, 4 lanes, one in-flight
request per lane and RF3 page-cache workload from the
[preceding measurements](bloom-pipeline.md). Use a fresh output
directory and the same compiled binaries for all arms. Each shape
runs Kafka, Bloom control, accelerated Bloom, and Kafka again.
Both Bloom arms enable the previous whole-record validator and
replication window. Only the second enables retained WAL and
grouped appends. Kafka has RF3 and requires three in-sync members.
Bloom waits for all three fixed members.

```sh
export BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BENCH_PRODUCERS=4 BENCH_VERIFY_SECONDS=240
base="$PWD/build/wal-group"
mkdir -p "$base"
for shape in primary larger; do
  if [ "$shape" = primary ]; then
    export BENCH_BATCH_RECORDS=3 BENCH_RECORD_BYTES=1024
    duration=85
  else
    export BENCH_BATCH_RECORDS=7 BENCH_RECORD_BYTES=512
    duration=35
  fi
  for arm in apache-before control accelerated apache-after; do
    target=bloom
    enabled=0
    case "$arm" in
      apache-*) target=apache ;;
      accelerated) enabled=1 ;;
    esac
    BLOOM_REUSE_WAL="$enabled" BLOOM_GROUP_APPEND="$enabled" BENCH_TARGET="$target" \
      ./bench/bloom-kafka-throughput.sh "$base/$shape-$arm" 5 "$duration" || exit
    export BENCH_BINARIES="$base/$shape-$arm"
  done
done
```

The benchmark interposer counts successful WAL `openat` calls and
attempted `close`, `write`, and `lseek` calls on those descriptors.
Those four counts apply to the Bloom WAL only. The existing sync
counters cover both systems.
[Interposer](../bench/darwin-sync-count.c).

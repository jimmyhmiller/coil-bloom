# Growable Bloom logs and sustained RF3

The process serving the compiled Bloom program has no fixture wall-clock
deadline. The executor still accepts an absolute deadline through
`serve-until!` for a timed driver. Process fixtures own their readiness
deadlines and cleanup. A service can run past 60 seconds with its
regular election, heartbeat, and request timers enabled.

Append-backed relations have growable row and key arrays. Dense key
indexes grow with the number of rows, using a density check to avoid
allocating for a sparse outlier. Negative and sufficiently sparse keys
still work through the reference scan. The old row count and 16,384
index-key ceilings are gone. The Raft guest checks signed index and
offset arithmetic at the representable ends. The old 4,096-entry and
262,144-offset checks no longer govern that guest. The existing 4 KiB byte-value and Kafka request limits still apply.

The reader lowers eligible conjunctive inequality filters on an indexed
right-hand durable relation. Contiguous integer primary keys give a
logical key order. The runtime maintains monotonicity evidence for
typed integer columns by updating adjacent-key pairs at publication.
The compiler combines binary-search bounds, then evaluates every
original match and filter on the selected candidates. A hole, a
nonmonotone column, a sparse index, a noninteger bound, or reference mode
uses the existing scan. If key order differs from physical row order,
the executor restores physical order before evaluating a multirow
probe. This preserves the sequence of emitted effect records.

Raft keeps the interval overlap and applied-watermark predicates for
Fetch and the bound on the conflicting suffix in its Bloom rules.
Normal Fetch combines the base and end-offset bounds. Empty scalar
entries can repeat an endpoint and do not appear inside either batch
interval. Suffix repair can enumerate just the candidate suffix. A
large repair still has to materialize the explicit deletion effects.

WAL segments keep their existing names and frame encoding. A fresh
file rolls every 512 KiB with no 64-segment limit. Startup enumerates
canonical filenames and rejects a gap before replay. Only a torn tail
in the final segment can be truncated. Retention or compaction is
outside this slice. Heap and disk capacity still limit the log, and a
single persistence frame is still bounded by 256 KiB. The latter
bounds a single divergent-suffix rewrite even on a very large
retained log. Durability, page-cache boot fencing, and the quorum
definitions remain those of the existing profiles.
[Reader](../src/bud-compiler.coil),
[relation and range indexes](../src/bud-runtime.coil),
[WAL segment discovery](../src/bud-journal-file.coil),
[Raft guest](../fixtures/bud/election.bloom).

## Reproduce

```sh
BLOOM_HISTORY_DEEP=1 KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
mkdir -p build/grow-rf3
BENCH_PRODUCERS=4 BENCH_VERIFY_SECONDS=240 \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/grow-rf3/sustained" 5 85
BENCH_PRODUCERS=4 BENCH_BATCH_RECORDS=7 BENCH_RECORD_BYTES=512 BENCH_VERIFY_SECONDS=240 \
  BENCH_BINARIES="$PWD/build/grow-rf3/sustained" \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/grow-rf3/larger" 5 35
```

Use fresh output directories. Both systems in each paired run use
the stock Kafka 4.0.0 Java client, four producers, one in-flight
request per producer, one precreated partition, and the same fixed
shape and producer settings. Compression and idempotence are off,
retries are zero, and `acks=all`. Bloom requires all three fixed
members. Kafka uses RF 3 and `min.insync.replicas=3`. Kafka ISR is
checked before and after load and every five seconds during the
measurement. The systems run sequentially on the same loopback
machine. Bloom runs three application and three Kafka-wire processes.
The stock control runs three combined Kafka brokers and KRaft controllers.
CPU is the sum of server processes in the respective deployment. Full stock Fetch checks every acknowledged offset and
payload, including warmup. The harness rejects a data-log sync
observed inside a measured window. The workload remains closed loop
and one partition wide. The two shapes differ in both record size
and records per batch, so the paired comparison is within each shape.
These trials compare healthy-cluster acknowledgements. The two systems
have different replication and reboot recovery contracts.

## Sustained result

Four producers, 5 seconds of warmup and 85 seconds of measured load.
Both copies of the client reported exactly three records and 3,160
encoded bytes per request. The record payload was 1 KiB.

| System | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s | Exact records fetched including warmup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloom | 79,455 | 934.490 | 0.9126 | 9.078 / 36.928 | 103.890 / 6.476 | 83,589 |
| Kafka 4.0.0 | 283,203 | 3,331.463 | 3.2534 | 0.778 / 24.071 | 46.350 / 11.096 | 287,937 |

The consumer compared 85,595,136 Bloom payload bytes and 294,847,488
Kafka payload bytes. Both measured data-log sync counters stayed at
zero. Bloom made 519 directory fsync calls during rollover. Kafka
recorded 63 fsync calls and 567 F_FULLFSYNC calls across its servers.
Of those, 63 F_FULLFSYNC calls were on directories. The sync
interposer measures the application calls and does not measure kernel
writeback. All 18 Kafka ISR samples reported three of three replicas.
The mean producer queue time per lane was 0.479–0.501 ms for Bloom
and 0.195–0.210 ms for Kafka. Raw results contain the queue maxima.

Counts in successive 17-second submission windows ranged from 571
to 1,248 records/s for Bloom and 1,763 to 4,391 for Kafka. The table
uses the completed 85-second windows across all lanes. These are
loopback results for one closed-loop workload.
[17-second windows](evidence/bloom-sustained/sustained-windows.csv),
[raw sustained results](evidence/bloom-sustained/sustained/run.txt).

Each Bloom member applied 27,863 batches over 183 segments. The
harness killed and reopened one follower on the same boot, checked
its applied prefix, then verified equal replies with exact interval
boundaries and bytes across all three members at offsets 0 and
83,586.
[Applied checks](evidence/bloom-sustained/sustained/bloom/applied.txt),
[restart check](evidence/bloom-sustained/sustained/bloom/segment-restart.txt),
[old offset hashes](evidence/bloom-sustained/sustained/bloom/offset-0.sha256),
[recent offset hashes](evidence/bloom-sustained/sustained/bloom/offset-83586.sha256).

The Bloom leader's two-second wall-stack sample recorded 185 of 503
samples in `poll`, 27 in `sendto`, 24 in `openat` and 14 in
`write`. Active samples also include fixed-point merging. This
leaves publication and message dispatch work per batch visible
even when retained rows are no longer scanned.
[Leader wall-stack sample](evidence/bloom-sustained/sustained/bloom/leader.sample.txt.gz).

## Larger regular batch

This pair used 7 × 512-byte records, exactly 3,708 encoded bytes per
batch, 5 seconds of warmup, and 35 seconds measured. The producer
changed its batch size to fit the shape and kept the same
`linger.ms`, concurrency and in-flight settings on both systems.

| System | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s | Exact records fetched including warmup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloom | 34,034 | 971.840 | 0.4745 | 25.379 / 86.712 | 25.090 / 3.772 | 37,338 |
| Kafka 4.0.0 | 718,991 | 20,523.378 | 10.0212 | 0.526 / 13.556 | 37.760 / 8.878 | 728,742 |

Full stock Fetch compared 19,117,056 Bloom payload bytes and 373,115,904
Kafka payload bytes. All observed Kafka ISR samples reported three.
There were zero measured data-log syncs for either system. Bloom logged
111 directory fsync calls. Kafka logged 27 fsync calls and 234
F_FULLFSYNC calls, with 27 of the latter on directories. Mean producer
queue time across individual lanes was 0.583–0.611 ms on Bloom and
0.066–0.068 ms on Kafka. The workload changed encoded bytes, record
count, record size, and duration, so this result does not isolate a
single cause for the difference between the two pairs.
[Raw larger-batch results and queue maxima](evidence/bloom-sustained/larger/run.txt),
[larger-batch ISR](evidence/bloom-sustained/larger/apache/isr-samples.csv).

## Deep replay and recovery

Optimized and reference execution agreed through 4,125 durable batches,
with matching transcripts, segment inventories, and WAL and snapshot
bytes. The trace created two uncommitted entries past the old cap,
replaced them with the newer leader's entry, and rejected stale
success. It then checked every durable batch after reopening and
checked every offset in three old and recent ranges.

The indexed suffix rule examined four candidates across fixed-point
evaluations, versus 8,252 in the reference scan. Fetch examined 36
candidates across nine offset requests after reopening, versus 148,500
in the reference scan. The generic index test also exercises holes,
repeated values, restored physical order, and fallback when a column
stops being monotone.
[Indexed replay work](evidence/bloom-sustained/deep-replay/optimized.txt),
[reference replay work](evidence/bloom-sustained/deep-replay/reference.txt),
[durable hashes](evidence/bloom-sustained/deep-replay/durable-sha256.txt).

The live deep fixture appends a torn header to a copy of the final WAL
segment at that depth. It verifies the valid prefix and exact bytes
in the first and last ranges, SIGKILLs the node, and checks both
ranges again after startup. A separate check removes a middle segment
from a copied inventory and confirms startup exits 74.
[Deep live recovery](evidence/bloom-sustained/deep-replay/crash-recovery.txt),
[missing-segment check](evidence/bloom-sustained/missing-middle.txt).

The deep no-Python gate with Kafka verification exited 0.
[Full regression transcript](evidence/bloom-sustained/verify.txt).

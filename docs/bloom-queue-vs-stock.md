# Queue-enabled Bloom versus stock Kafka 4.0

Run three alternating pairs with the same stock Kafka 4.0.0 clients
and the existing indexed bulk fixture. Each arm gets a fresh cluster,
five seconds of warmup, twenty seconds of offered load, drain, and full
stock consumer readback. The producer uses default idempotence, three
connections, five configured outstanding requests per connection,
`acks=all`, and uncompressed six-record groups of 1 KiB values across
two partitions. Both systems have RF3 and co-located partition leaders.
Bloom uses the opted-in indexed page-cache sequence window and gateway
queue. Kafka uses `min.insync.replicas=3`, and the harness checks ISR3
before and after the workload.

```sh
BLOOM_PARTITION_QUEUE=1 BENCH_BINARIES="$release" \
  ./bench/bloom-kafka-indexed-bulk.sh "$output" 5 20 3
```

The sync interposer checks data-log sync calls during warmup and the
timed interval, separately from metadata syncs. Bloom's fixed
three-member acknowledgement and Kafka's ISR3 are comparable in this
healthy run. Their reboot guarantees differ. Callback latency spans
submission through successful acknowledgement, including client
queueing and retries. Stock NetworkClient logs supply actual wire
depths and partition error counts. Bloom product tracing and profiling
are disabled.

The WAL rotates at 512 KiB and bounds each persistence frame at 256 KiB
and 256 rows. The retired fixed total-entry and WAL byte ceilings do
not apply to this segmented build. The bulk fixture allocates room
for 72,000 records per partition. Retained journal and index state,
disk space, and readback time also bound longer trials.

## Alternating pairs

| Pair | Backend | Records/s | Payload MiB/s | Callback p50 / p99 / p99.9 (ms) | Timed Produce requests | Partition errors |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Bloom | 1,560.18 | 1.524 | 84.587 / 189.469 / 234.522 | 5,220 | 0 |
| 1 | Kafka | 1,100.88 | 1.075 | 144.942 / 246.663 / 273.571 | 3,709 | 0 |
| 2 | Kafka | 1,337.40 | 1.306 | 121.636 / 230.671 / 285.686 | 4,479 | 0 |
| 2 | Bloom | 1,473.42 | 1.439 | 90.391 / 213.962 / 259.299 | 4,929 | 0 |
| 3 | Bloom | 1,525.21 | 1.489 | 84.381 / 170.335 / 193.140 | 5,107 | 0 |
| 3 | Kafka | 1,055.90 | 1.031 | 146.852 / 232.371 / 254.890 | 3,541 | 0 |

Every arm reached five wire requests in flight on each of three
connections and 15 aggregate. Every measured request matched a
response. No response overtook an earlier request on its connection,
and no producer reopened a data connection in the timed window. The
consumer verified all **198,090 records**, including warmup, across
both partitions. All six arms measured zero timed data-log syncs
and zero stock record retries.

Bloom's observed throughput was about 10–44% higher in these three
pairs, and all three callback percentiles were lower in each pair.
The one-minute load averages sampled before and after the arms ranged
from 83.79 to 110.24 on the 12-core Apple M2 Max. The order alternated,
but shared-host load varied materially. These are local loopback
results for one page-cache workload.

The modal encoded RecordBatch was 6,259 bytes on both systems.
Maximum client-reported request sizes were 7,412 bytes for Bloom and
6,305 bytes for Kafka. Bloom negotiated Produce v4 and Kafka v12.

## Sustained Bloom arm

A separate fresh Bloom cluster ran five seconds of warmup and 40
seconds of offered load with the same producer settings. The timed
phase completed 57,012 records in 40.074 seconds including drain,
delivering **1.389 payload MiB/s** (1,422.68 records/s). Callback
p50/p99/p99.9 were 97.480/174.154/208.235 ms. All 9,502 wire
requests matched responses, reaching 15 in flight, with zero
partition errors, retries, or timed data-log syncs. The stock
consumer verified 65,274 records, exactly offsets `[0,32637)`
on each partition, including warmup. One-minute load was 88.80
before the arm and 95.65 in a post-run sample.

After readback, every replica reported tail, commit and applied
indexes of 5,452 on partition 0 and 5,444 on partition 1. Each
replica used 68 WAL segments and at most 35,469,438 WAL bytes.
The largest individual segment was 524,254 bytes. The arm ran
without a reset, rolling past the former 4,096-entry and 32 MiB
total-journal limits. The highest observed offset used about 45%
of the fixture's per-partition capacity. At the sustained measured
rate and partition balance, that capacity corresponds to roughly
100 seconds of total offering including warmup. The fixture also
has a 90-second wait for timed producer lanes and a 240-second
readback deadline. Durations beyond this run remain unmeasured.

For a repeat, use the environment exported by
`bench/bloom-kafka-indexed-bulk.sh` and set
`BLOOM_PARTITION_QUEUE=1 BENCH_TARGET=bloom BENCH_JOURNAL_DEPTH=1`.
Run `./bench/bloom-kafka-throughput.sh "$output" 5 40` with a
fresh output directory. The read-only journal probes run after
the timed interval and exact readback.

[Per-arm benchmark, host, wire, ISR and journal evidence](evidence/bloom-queue-vs-stock/)

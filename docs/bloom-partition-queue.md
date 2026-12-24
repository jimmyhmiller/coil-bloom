# Shared gateway admission budget

The reproduced load used the indexed page-cache benchmark with three
stock Kafka 4.0 producers, 1 KiB values and six records per full batch,
RF3, default idempotence, `acks=all`, and both partitions. The baseline
had the existing Produce pipeline, index, and sequence window enabled.

In a separate traced pass, Raft emitted 743 retryable sequenced
results across warmup and measurement. The branch counters were
283 `sequence_saturated` and 460 `sequence_scoped_gap`. The trace
recorded zero pending duplicate, readiness, missing authority, or
gateway timeout events in these branches. The client logged 594
timed error-7 partition responses and read back all 30,312 records.
The two trace branches distinguish a full partition admission
window from an offered sequence ahead of the currently retained
frontier. The trace does not identify the exact rejected predecessor
for every gap.

The prior gateway counted reservations per connection and partition.
Under several connections that allowed more work towards one
partition than Raft's global three-entry window admitted. A
rejected predecessor can then leave later sends with a forward
gap. Both cases remain explicit in Raft.

## Opt-in prototype

Set `BLOOM_PARTITION_QUEUE=1` on the serving Kafka gateways with
`BLOOM_PRODUCE_PIPELINE=1` and `BLOOM_SEQUENCE_WINDOW=1` in the
existing indexed page-cache configuration. No Raft or wire changes
are required. A Bloom relation charges a partition credit when a
sequenced request is dispatched, and keeps it through reservation
until final Raft ACK, observed higher term, or the existing request
deadline. The three credits are shared across every connection on
the serving gateway. The original per-connection reservation
dependency remains. Among ready offers, the oldest stream parent
per partition wins. Framed work stays bounded by the existing five
continuations per connection and the connection limit.

Disconnect retires queued unsent work. A sent request retains its
credit until the normal release conditions, since a closed stream
does not cancel a Raft reservation. A higher observed term returns
`NOT_LEADER_OR_FOLLOWER` for an unsent request on the superseded
route. Missing routing information still has the existing deadline.
A real timeout or Raft rejection remains visible to the client.
The all-three ACK rule and reply FIFO remain on the existing Bloom
paths. Unsequenced writes and raw internal clients retain their
original dispatch and may still compete for Raft slots.

## Measurement procedure

Toggle only `BLOOM_PARTITION_QUEUE`, in order off, on, on, off.
Use the same release binaries and settings from the
[indexed bulk benchmark](bloom-indexed-bulk-benchmark.md), with both
arms targeting Bloom. Each arm has a five-second warmup and twenty
seconds offered, followed by drain and exact stock consumer readback.
Bloom traces are disabled for rates and tails. Stock NetworkClient
debug logs remain on in all arms to confirm actual request sizes,
depth, errors, and responses.

| Run | Queue | Records/s | MiB/s | Callback p50 (ms) | Callback p99 (ms) | Callback p99.9 (ms) | Timed error-7 partition results | Exact records read back |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Off | 1,232.13 | 1.203 | 60.762 | 358.829 | 514.780 | 544 | 31,404 |
| 2 | On | 1,472.55 | 1.438 | 92.567 | 165.244 | 191.271 | 0 | 37,548 |
| 3 | On | 1,496.01 | 1.461 | 91.180 | 169.182 | 214.671 | 0 | 37,878 |
| 4 | Off | 1,188.16 | 1.160 | 64.881 | 355.182 | 569.584 | 562 | 30,642 |

All runs reached five wire requests per connection and 15 total on three
connections, with no overtaking. The modal encoded batch was 6,259 bytes
the largest observed request was 7,412 bytes, and the stock client's
request cap was 8,192 bytes. Timed data-log sync
counts were zero in all arms. Callback latency includes broker wait and
stock client retries. The wire median rose from 37–39 ms to 58–60 ms
while callback p99 fell, consistent with moving some waiting into the
gateway and removing retry backoff from the tail. In the separately
traced queue-on pilot, 2,243 of 2,958 dispatched offers waited at least
one evaluation. Across offers that waited, first ready offer to dispatch
took 3.593 ms at p50 and 39.873 ms at p99. The stock client recorded
4,151 and 4,205 retried records across all phases of the two off runs
and zero in each on run. Timed per-producer
records ranged from 9,660 to 10,230 with the queue on. The Mac's
one-minute load average was 104.81–108.47 on 12 logical cores. These
four short runs measure the observed local difference under heavy load.

To reproduce using the existing harness, provide release
`bloom-kafka`, `bloom-raft`, and `bloom-net` in `BENCH_BINARIES`.
Use a fresh output directory per run.

```sh
export BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT=5 BENCH_IDEMP_BULK_PRODUCERS=3
export BENCH_IDEMP_REQUEST_BYTES=8192 BENCH_ENABLE_IDEMPOTENCE=1
export BENCH_PROFILE=0 BENCH_WAL_IO=0 BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1
export BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1 BLOOM_PRODUCE_PIPELINE=1
export BLOOM_SEQUENCE_INDEX=1 BLOOM_SEQUENCE_WINDOW=1
unset BLOOM_TICK_TRACE BLOOM_TCP_QUEUE_TRACE BLOOM_STAGE_CPU BLOOM_WORK_PROFILE
BLOOM_PARTITION_QUEUE=1 ./bench/bloom-kafka-throughput.sh "$output" 5 20
ruby tools/kafka-bench-inflight.rb "$output/bloom/producer.log"
```

## Fault checks

With the queue enabled, an abrupt stock client disconnect retired
buffered unsent work while the third replica was paused. After it
resumed, the consumer read exactly the seed and three reserved batches
at offsets 0–3. A new connection appended at offset 4 and exact readback
covered offsets 0–4.

The stock failover check replaced both partition leaders and their
gateway, restored all three same-boot members, and continued using the
same producer with exact offsets 0–5 on both partitions. The
lost-reply test dropped a successful response and saw a wire-identical
stock retry get the original offset 0 with one record in the log.
The paused-third-replica overlap check observed no acknowledgements
while the replica was paused and verified exact readback after resuming.

A separate `producer-cache-queue-election` fault killed the partition-1
Raft leader with a stock request still buffered and its original
gateway alive. Gateway discovery saw the new term before the
1.5-second deadline. The gateway retired the queued ticket with
error 6 and the trace shows it was never dispatched. The stock producer
received error 6 on the matching correlation. The stock failover check
covers successful writes after same-boot rejoin. If discovery has not
confirmed a newer leader at expiry, the deadline path returns the
existing timeout.

[Benchmark summaries, branch counts, and fault outputs](evidence/bloom-partition-queue/)

The full `KAFKA_VERIFY=1 ./dev verify` gate passed, including the
queue-enabled disconnect, leader replacement, and lost-reply regressions.

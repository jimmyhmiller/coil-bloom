# Coil segment and native Kafka RF1 measurements

Run from the repository root.

```sh
./dev bench coil
KAFKA_BROKER_PORT=19093 KAFKA_CONTROLLER_PORT=19293 ./dev bench all build/final-benchmark
./dev bench kafka build/repeated-kafka
```

The runner prints its evidence directory. An explicit directory must be new. Without
one the runner creates it under `TMPDIR`. The Kafka control uses native Java 21 and
an extracted Kafka 4.0.0 distribution. Set `KAFKA_HOME` if it is outside the sibling
Blossom tool cache. The optional port overrides keep both listeners on loopback.
The runner uses new temporary storage and shuts down the broker on exit. In `all`
mode a failed Kafka control preserves whatever Coil evidence completed.

## Coil local segment

The [buffered transfer module](../../src/segment.coil) is shared by the append and
fetch adapters. It works on a normal named file during each trial and handles
short transfers and EINTR. The benchmark supplies monotonically increasing
offsets and one worker. It opens a fresh file in the temporary APFS volume,
fetches the same file in offset order, byte-verifies all batches in a separate
pass, then closes and removes it. It requests no explicit data barrier,
cache drop, or direct I/O. Kernel writeback and cache residency were unmeasured.

Each phase warms up with 512 batches (32 MiB), then measures 4,096 × 64 KiB
(256 MiB of 262,144 1 KiB records). Each record has a sequence and fixed filler.
Append stamps every record into a reused source buffer. During timed fetch the
program checks the first sequence in each batch. Each batch's latency covers the
transfer loop. The phase window also includes stamping or the fetch sequence
check, timing and sample bookkeeping. MiB/s is payload divided by phase wall time.
The p50 and p99 use nearest ranks and include clock overhead. CPU is process user
plus system time, reported without CPU affinity.

Measured on an Apple M2 Max with 8 performance and 4 efficiency cores, 64 GB
RAM, macOS 27.2.1 and Coil `826ced8fc5b7`, optimized with `-O3`.

| Trial | Phase | CPU ms | Payload MiB/s | Batch p50 µs | Batch p99 µs |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Append | 66.45 | 3,306.51 | 10 | 119 |
| 2 | Append | 57.85 | 3,064.44 | 9 | 105 |
| 3 | Append | 75.32 | 3,024.36 | 11 | 97 |
| 1 | Fetch | 18.22 | 13,733.91 | 4 | 8 |
| 2 | Fetch | 17.42 | 14,110.90 | 4 | 11 |
| 3 | Fetch | 17.43 | 13,675.21 | 4 | 11 |

Each measured phase used 4,096 data I/O calls. The calls moved 256 MiB across
the user/kernel boundary. The phase used zero explicit user-space payload copy
calls, heap allocations or sync calls. The buffers and sample arrays were
preallocated on the stack. These are program-level counts. OS-internal copies,
filesystem metadata I/O and writeback were uninstrumented.

Earlier smoke runs of the unlinked-file prototype include an append outlier at
142.91 MiB/s and a longest batch of 1,207.74 ms. Its raw timing is retained.
The evidence cannot attribute the stall to scheduling, filesystem or writeback.
[Current raw Coil timings and host](benchmark-raw/final/)
[Earlier smoke trials](benchmark-raw/coil-summary.csv)

## Kafka RF1 loopback control

The control uses one combined Kafka broker/controller, RF1, min ISR 1,
idempotent `acks=all`, no compression, 16 KiB producer batch capacity,
5 ms linger, and no forced data-log flush interval. On the same Mac and
temporary volume, four producers and four consumers run concurrently across
10 topics × 12 partitions. Each producer owns a disjoint partition set with
a matching manually assigned consumer. The same JVM clients first exercise
32,768 warmup records, then 262,144 measured records of 1 KiB payload. The client
checks payload, record identity, and the acknowledged offset against the
consumed record. Both final runs verified all 294,912 records.

The concurrent phase window extends from worker dispatch to producer acknowledgement
and consumer drain. The record-level latencies run from send to acknowledgement
and from send to delivery at the client. Kafka's client CPU was measurable;
the JVM did not supply broker CPU and no Kafka syscall instrumentation was used.
Ack and delivery rows within a trial share one throughput and CPU denominator.

| Trial | Payload MiB/s | Client CPU s | Ack p50 / p99 ms | Delivery p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Combined | 269.83 | 2.332 | 318.53 / 462.00 | 355.08 / 526.27 |
| Repeat | 229.43 | 2.624 | 369.21 / 594.70 | 393.51 / 647.79 |

The local Coil results isolate file transfers. Kafka includes clients, network,
batch construction, broker protocol and concurrent consumer delivery. The
comparisons match payload size and host/storage. Producer count, batching,
partition count, timing endpoints, and acknowledgement behavior differ.
No RF3 Coil data-plane throughput is available. The historical RF3 run with
pinned cores, four clients of each type, 120 partitions, idempotent
`acks=all`, and Kafka `flush.interval.messages=1` measured Blossom at
18.69 MiB/s versus Kafka at 41.91 MiB/s. Its operating system, media and flush
regime differ from this Mac control. [Historical baseline and profile](../research.md)
[Combined RF1 evidence](benchmark-raw/final/)
[Repeated RF1 evidence](benchmark-raw/repeat/)

## Aborted controls retained for diagnosis

- The local Codex workspace sandbox denied the broker's loopback controller
  bind with `Operation not permitted`. Kafka formatting and the client build
  had succeeded. The unrestricted Mac execution later bound the same loopback
  endpoint. [Sandboxed broker startup](benchmark-raw/kafka-broker.log)
- An early unrestricted run verified data at 182.16 MiB/s, but overlapped a
  harness edit and reported a shell parse error after emitting the results.
  [Initial raw samples and config](benchmark-raw/initial-native/)
- A run that began producing immediately after topic creation hit
  `NOT_LEADER_OR_FOLLOWER` and then repeated out-of-order producer sequence
  errors. The control now waits until the broker can serve ListOffsets for all
  assigned partitions and caps the producer delivery time.
  [Client and broker logs](benchmark-raw/failed-idempotent-run/)
- An intermediate Admin timeout change violated Kafka's configuration constraints.
  The Admin request timeout is now below the API timeout.
  [Client configuration error](benchmark-raw/failed-admin-config/)
- A segment extraction initially disagreed with Coil's errno width, fixed before the
  named-file measurements. [Build diagnostic](benchmark-raw/failed-segment-build/)

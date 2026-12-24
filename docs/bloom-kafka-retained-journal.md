# Extended Kafka retained-journal verification

The earlier 248-batch runner limit was a benchmark setting. The
256-row check in the durable implementation limits snapshot images.
Append-backed publication and journal recovery already bypass it.
The segmented path retains its 327,680-byte transaction frame limit,
262,144-byte value limit and 512 KiB segment size. No broker capacity
or timeout was raised.

The benchmark now accepts a separate `BENCH_EXTENDED_DEPTH=1000`
option for up to 1,000 logical batches per partition. A 1,000-batch
arm budgets about 1.4 GiB for payload replicas across RF3 and two
partitions, plus metadata. The recovery option restarts the existing
six Raft processes after the write and first stock readback.

```sh
BENCH_TARGET=bloom BENCH_EXTENDED_PENDING_BATCHES=1 BENCH_EXTENDED_DEPTH=1000 \
BENCH_EXTENDED_RECOVERY=1 BENCH_WIDE_SHAPE=extended BENCH_PROFILE=0 \
BENCH_IDEMP_INFLIGHT=5 BLOOM_FAST_PRODUCE=1 BLOOM_SEQUENCE_INDEX=1 \
BENCH_JOURNAL_DEPTH=1 ./bench/bloom-kafka-throughput.sh build/retained-400 8 392
```

This arm used two stock Kafka 4.0 connections, one per partition,
default idempotence, acks=all and the file-backed RF3 page-cache
profile. It completed 400 batches per partition, including eight
warmup batches. Each batch held 240 distinct 1 KiB values and
encoded to 248,157 bytes. Both intervals measured zero data-log
fsync and F_FULLFSYNC calls, and both producers reported zero retries.
All replicas reached tail, commit and apply 403 on p0 and 401 on p1.
Stock Fetch compared every byte at offsets [0,96000) on each partition
before and after a same-boot recovery of all six existing journals.
The arm used 574 MiB of disk and had no mid-write reset.

After replay and sequence-index rebuild, representative per-replica
samples retained 400 WAL references, 38,400 bytes of reference headers,
8,256 bytes of dense index, 33,024 bytes of keyed index and 541,728
bytes of durable row capacity. Total owned byte storage was
12,835–12,857 bytes, with zero owned wide payload. The WAL frame cache
reserved 655,360 bytes, with 496,560 bytes resident. The evaluation
arena reserved 16,777,216 bytes. Its sampled peak during Fetch was
248,157 bytes and wide payload ownership returned to zero.

## Incomplete 1,000-batch attempts

The five-pending-batch run timed out with 623 and 626 file-backed batch
references per partition. The one-pending-batch attempt also stalled,
with recurring Produce request timeouts. These attempts did not finish
stock exact readback or the full timed sync interval. Their directories
used 897 and 839 MiB. The evidence does not establish a fixed row cap
at those depths or identify the reason for the deep acknowledgement
stall. The requested matched ten-second throughput comparison was
held back pending a complete deeper write run.

The optional `BLOOM_TCP_DEADLINE_TRACE=1` records the connection,
monotonic timestamp, retirement reason and unread bytes at a deadline.
It confirmed the earlier periodic disconnects were expanded-input
deadline retirements. Example retirements 5.336 seconds apart showed
30,316–278,528 unread bytes. The serial attempt also stalled without
those retirements, so the confirmed disconnect reason does not explain
the entire deeper-write failure.

# Earlier 248-batch stock-client comparison

The 248-batch ceiling belonged to this benchmark runner. The durable
256-row limit applies to snapshot images. Append-backed journal commits
and replay already bypass that check. See the [retained-journal proof](bloom-kafka-retained-journal.md).

Use the opt-in benchmark depth, with the same extended broker binaries
and no per-request debug logging.

```sh
BENCH_EXTENDED_DEPTH=1 ./bench/bloom-kafka-extended-paired.sh build/depth-run 8 240
```

The arm order was Bloom, Kafka, Kafka, Bloom. Each arm created a fresh
cluster and kept it throughout warmup, measurement, and readback. Two
stock Kafka 4.0 producers shared one broker leader endpoint, with one
producer per partition. Both used default idempotence, acks=all, RF3
and a 1,200-record client budget per producer. Kafka required ISR3.
The timer covered sending and acknowledging 240 batches per partition
after a separate eight-batch warmup per partition. Offline inspection
found exactly 248 batches per partition in every arm, each with 240
distinct 1,024-byte records and 248,157 encoded bytes. Every arm verified
stock Fetch byte for byte at offsets [0,59520) on each partition.
The measured payload was 112.5 MiB per arm. The harness recorded zero
data-log fsync/F_FULLFSYNC calls during warmup and measurement.

| Arm | Seconds | Records/s | Payload MiB/s | ACK p50 ms | ACK p99 ms | Record retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloom 1 | 10.875 | 10,593 | 10.345 | 208.478 | 401.707 | 3,600 |
| Kafka 1 | 3.507 | 32,846 | 32.076 | 52.845 | 287.400 | 0 |
| Kafka 2 | 3.378 | 34,102 | 33.303 | 64.113 | 130.217 | 0 |
| Bloom 2 | 11.169 | 10,314 | 10.073 | 201.657 | 590.893 | 3,840 |

The one-minute host load average ranged from 123.54 to 157.36. The four
arm directories occupied 1.7 GiB. Both partitions made progress in every
complete one-second measurement bucket. The last fractional bucket in
Bloom 2 contained the final 960 acknowledgements from p1 after p0 had
already finished. Bloom's later buckets were slower than its earlier
ones, so the table reports bounded whole-window averages.

## Capacity limit and connection behavior

Both runs ended at journal depth 251 on p0 and 249 on p1, with
tail, commit and apply equal on all six members. This runner originally
limited warmup plus measurement to 248 batches per partition. At the
observed stock rate, ten seconds would require about 685–711 measured
batches per partition. The 512 KiB WAL segments rolled over normally
throughout these runs.

A separate instrumented Bloom arm replayed the same offered work with
buffer accounting enabled. It reached 1,114,120 of 1,114,128 shared bytes
at the active gateway and 835,596 bytes at the active Raft leaders.
It recorded zero budget denials, zero data-log sync calls, and exact
readback. It still saw stock network disconnects in two clusters about
5.2 seconds apart. The same pattern appears in both trace-off Bloom
arms. That timing and the expanded-input logic are consistent with the
five-second absolute deadline remaining set across consumed frames when
the leftover prefix never shrinks to the base buffer. The trace does not
label the retirement reason, so the deadline attribution is an inference.
The stock client recovered the retried records at their original offsets.

This comparison is capacity-bounded and is separate from the prior
108.6 MiB/s stock saturation-oriented result. The broker's limits and
default behavior were kept as measured.

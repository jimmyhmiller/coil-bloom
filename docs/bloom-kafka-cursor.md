# Kafka Produce validation in one Bloom evaluation

The fast Produce path advances the record cursor to a fixed point in the
tick after admission. The admission tick still retains the input and
defers a seed so the next tick sees pending I/O and any disconnect. Each
valid record produces at most one successor. A terminal row requires
exactly the admitted count and consumption of the entire batch. The
append effect reads only that terminal row. After closure, an active seed
without a terminal row emits corrupt-message error 2. No Kafka validation
or publication policy moved out of the guest. [Bloom validation rules](../fixtures/bud/kafka-wire.bloom#L404)

The admission bound remains 1–64 records. The compiler's separate
`bounded_scratch` round limit protects the evaluator if a guest does not
reach a fixed point. [Compiler semantics](bloom-compiler.md)

## Deterministic replay

The same native Coil replay drives the pre-change and current guest
through the real reader. It delivers complete Produce v4 frames and
observes the append and reply effects across logical ticks.

| Records | Previous ticks after admission | Current ticks after admission |
|---:|---:|---:|
| 3 | 3 | 1 |
| 6 | 6 | 1 |
| 64 | 64 | 1 |

Valid batches emit exactly one append with the original bytes. A bad
final record and a batch with trailing bytes have valid CRCs and get
error 2 with no append. A validly framed 65-record batch is rejected on
admission. A disconnect before the validation tick produces neither
append nor reply. Debug, release, and reference execution must agree.
The generic runaway fixture also verifies that exceeding the fixed-point
limit fails the tick. [Replay](../src/bud-kafka-cursor-check.coil)

## Paired stock-client measurement

The runner alternates old and new binaries and reverses batch-size ordering
in the repeat. It uses the same stock Kafka 4.0.0 producer and workloads
as the [stage diagnosis](bloom-kafka-latency.md), with the stage diagnostics
off. Each arm uses one producer, acks=all, RF3, page-cache durability,
one partition, 1,024-byte values, five warmup seconds and twelve measured
seconds. The three-record batch and Produce frame are 3,160 and 3,216
bytes. The six-record shapes are 6,259 and 6,315 bytes. Raft and network
client binaries are held fixed.

For reproduction, build the gateway before and after the change and put
each version in its own directory as `bloom-kafka`, alongside identical
`bloom-raft` and `bloom-net` binaries. From the project root, run:

```sh
./bench/bloom-kafka-cursor.sh build/cursor-repro build/old-bin build/new-bin
```

| Arm | Records/s | MiB/s | ACK p50 (ms) | ACK p99 (ms) | Exact records read back |
|---|---:|---:|---:|---:|---:|
| A3 old | 658.7 | 0.6433 | 3.992 | 10.190 | 11,286 |
| A3 new | 771.6 | 0.7535 | 3.085 | 11.896 | 12,138 |
| A6 new | 1,198.9 | 1.1708 | 3.931 | 19.490 | 20,082 |
| A6 old | 746.6 | 0.7291 | 5.754 | 26.747 | 13,926 |
| B6 old | 1,020.6 | 0.9967 | 5.128 | 13.433 | 16,278 |
| B6 new | 663.4 | 0.6479 | 6.210 | 24.977 | 10,404 |
| B3 new | 746.8 | 0.7293 | 3.119 | 17.677 | 10,827 |
| B3 old | 317.6 | 0.3101 | 6.337 | 27.882 | 5,256 |

The three-record p50 fell in both pairs by 0.91 and 3.22 ms. The
six-record p50 fell by 1.82 ms in A and rose by 1.08 ms in B. P99
also varied across the pairs. The one-minute load average at arm
boundaries ranged from 97.31 to 110.47 on the 12-core Mac. These two
pairs establish observed latency variation and the faster three-record
p50s on this host. They are inconclusive on a six-record wall-clock
benefit. The scheduler-tick result is independent of that variation.

A stock manually assigned consumer checked every value and offset in all
eight arms, including warmup. The total was 100,197 records and
102,601,728 payload bytes. The sync interposer recorded zero measured
data-log syncs. [Client and replay output](evidence/bloom-kafka-cursor)

Raw local results, latency CSVs, and the baseline binaries are under
`build/cursor-optimization`.

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local gate log](../build/cursor-optimization/verification.log)

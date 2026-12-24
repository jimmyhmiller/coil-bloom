# Bloom Produce latency by batch size

The largest repeatable increase was in gateway record validation. Each record advances the Bloom cursor through a separate scheduler tick. A three-record batch needed three cursor ticks and a six-record batch needed six. The extra validation wall time was 2.42 ms in pair A and 1.80 ms in pair B. Only about 0.20 ms of the increase showed up as CPU time inside the validation rule evaluation. The largest component was the interval between cursor ticks. [Bloom validation rules](../fixtures/bud/kafka-wire.bloom#L403)

The [previous paired benchmark](bloom-kafka-paired.md) measured across-run median ACK p50s of 4.59 to 6.49 ms for Bloom and 2.64 to 2.65 ms for Kafka. The follow-up identifies a stage in Bloom and uses that Kafka comparison as historical context. The six-record Kafka p50 ranged from 2.38 to 9.05 ms in the previous runs, and this follow-up collected no Kafka stage timings.

## Setup

Same two workload shapes and stock Kafka 4.0 Java producer as the paired benchmark. One producer, one partition, RF3, acks=all, uncompressed 1,024-byte values, 6,400-byte producer batch buffer, and 8,192-byte request limit, one in-flight request, 1,000 ms linger, no retries, and idempotence disabled. Batch bytes were 3,160 and 6,259. Produce frames were 3,216 and 6,315 bytes. The data logs used the page cache. The interposer observed zero data-log syncs and 24–72 directory fsyncs per measured arm. Runs used five seconds of warmup and twelve measured seconds. Trace state and batch size were interleaved, with the ordering reversed in pair B. All four instrumented runs and their controls used the same binaries.

| Arm in run order | Records/s | ACK p50 (ms) | ACK p99 (ms) | Exact records read back |
|---|---:|---:|---:|---:|
| A3 off | 352.1 | 4.780 | 30.645 | 6,624 |
| A3 on | 511.4 | 5.192 | 12.915 | 8,514 |
| A6 on | 432.0 | 9.270 | 39.542 | 6,822 |
| A6 off | 980.4 | 5.474 | 12.826 | 16,296 |
| B6 off | 943.0 | 5.329 | 22.300 | 16,200 |
| B6 on | 726.6 | 7.707 | 16.099 | 12,726 |
| B3 on | 454.2 | 5.257 | 26.487 | 7,944 |
| B3 off | 311.7 | 6.602 | 28.777 | 5,328 |

The stock consumer verified 80,454 records and 82,384,896 payload bytes across the eight arms, including warmup. Each fresh partition was checked from offset zero through its exact end, comparing every byte.

## Stage timing

Median milliseconds over correlated measured batches. Each stage has its own distribution. Nested rows overlap and their medians cannot be added to reconstruct an ACK median. Trace correlation covered all 2,046, 864, 1,820 and 1,454 measured batches in A3, A6, B3 and B6, respectively.

| Stage | A3 | A6 | B3 | B6 |
|---|---:|---:|---:|---:|
| Gateway ingress and admission evaluation, CPU | 0.238 | 0.399 | 0.238 | 0.391 |
| Record validation, elapsed | 1.029 | 3.447 | 1.130 | 2.930 |
| Between validation ticks, elapsed | 0.836 | 2.990 | 0.943 | 2.518 |
| Record validation evaluation, CPU | 0.183 | 0.389 | 0.185 | 0.382 |
| Cursor dispatch and local flush, CPU | 0.006 | 0.012 | 0.006 | 0.012 |
| Leader append evaluation, CPU | 0.090 | 0.094 | 0.090 | 0.093 |
| Leader append publication including WAL, CPU | 0.128 | 0.174 | 0.130 | 0.171 |
| Leader append to send, elapsed | 0.230 | 0.241 | 0.233 | 0.234 |
| First follower send to last successful reply, elapsed | 1.062 | 1.333 | 1.078 | 1.172 |
| Slower follower evaluation, CPU | 0.084 | 0.087 | 0.083 | 0.084 |
| Slower follower publication including WAL, CPU | 0.129 | 0.170 | 0.128 | 0.166 |
| Leader commit to apply, elapsed | 0.299 | 0.308 | 0.298 | 0.302 |
| Leader apply evaluation, CPU | 0.115 | 0.118 | 0.116 | 0.117 |
| Leader apply publication, CPU | 0.075 | 0.076 | 0.075 | 0.075 |
| Gateway response evaluation, CPU | 0.070 | 0.077 | 0.070 | 0.072 |
| Gateway response queueing and flush, CPU | 0.003 | 0.003 | 0.003 | 0.003 |

Thread CPU clocks bracket rule evaluation, durable publication, and outbound queueing and flush. Guest framing and admission are included in the gateway evaluation window. TCP reads, input delivery, and stream buffer compaction outside that window are included only in the client-facing residual or elapsed gaps. CRC and buffer copying are grouped with the enclosing windows. The response queueing measurement ends before the later TCP write, which remains in the client-facing residual. The follower detail uses the larger elapsed RTT for each batch, measured from that peer's own send.

The time between validation ticks includes the runtime event loop, trace logging, and OS scheduling. Those components were not independently measured. The Mac's one-minute load averages at arm boundaries ranged from 96.42 to 117.97. Tracing wrote 14–31 MB of stage output per traced arm. For six records, traced ACK p50 was higher by 3.80 and 2.38 ms relative to the corresponding trace-off controls. The three-record comparisons moved by +0.41 and −1.35 ms, and the trace-off size effect reversed between pairs. These comparisons show the combined perturbation and host variability. They cannot calibrate the tracing cost or apportion the historical 1.90 ms precisely.

The next optimization to test is to advance the bounded record cursor within the current gateway evaluation, so each validated record can feed the next without another scheduler turn. Keep the existing checks in Bloom, including per-record bounds and headers, exact final byte consumption, and rejection before publication. Re-run both stock shapes without tracing for ACK latency and with tracing to confirm the intermediate turns disappeared.

## Reproduce

Use the local Kafka 4.0 distribution and JDK recognized by the paired benchmark. Run from the repository with Ruby 3 and a fresh destination.

```sh
mkdir -p build
RUBY=/path/to/ruby ./bench/bloom-kafka-stages.sh "$PWD/build/latency-repro"
```

The local measurement artifacts are in `build/produce-latency`. See `run.log` for the controls and readback results. Each traced arm contains `stages.txt` for stage p50/p99 and `bloom/stages-ns.csv` for per-batch observations correlated by offset.

[Archived client results, stage summaries, and host load](evidence/bloom-kafka-latency) are also available in the repository.

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/produce-latency/verification.log)

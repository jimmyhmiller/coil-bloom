# Page-cache idempotent Produce with one and five in-flight requests

This benchmark uses one stock Kafka 4.0.0 Java producer, with
idempotence and retries at their defaults. The in-flight limit is
explicitly one or left at the default of five. Each backend runs two
active partitions whose leaders are co-located on one gateway/broker.
Each record contains 1,024 value bytes, and `batch.size=1100` produces
one uncompressed record per batch. The 32-record application backlog
is bounded and identical in every arm. A request normally contains a
batch from each partition.

The paired runner reverses backend and in-flight order in the second
repeat. Each cluster is fresh and uses RF3 and `acks=all`. Kafka
uses `min.insync.replicas=3`, explicit replica assignment, and disabled
per-batch flush scheduling. Bloom uses the all-three page-cache opt-in,
including its same-boot fence. Kafka's ISR contains all three members
before and after each run. Bloom and Kafka negotiate Produce v4 and v12,
respectively.

Each arm establishes an ID and writes one record per partition, then
runs a three-second offered warmup and an eight-second offered timed
window. Throughput includes draining the outstanding records. Callback
latency includes time spent in the application's submitted backlog and
the Kafka producer queue. NetworkClient debug logs are enabled for both
backends to match measured Produce request and response correlations.
File sync interposition counts actual calls, with data-file filters
covering both Kafka partition logs and the Bloom WAL. A stock consumer
compares every byte and exact offset from zero, including warmup.

## Paired results

| Pair | Backend | Configured in flight | Peak Produce outstanding | Records/s | MiB/s | Callback p50 / p99 (ms) | Wire p50 / p99 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | apache | 1 | 1 | 112.51 | 0.110 | 286.894 / 451.981 | 17 / 47 |
| 1 | bloom | 1 | 1 | 55.16 | 0.054 | 560.019 / 834.631 | 37 / 83 |
| 1 | apache | 5 | 5 | 131.31 | 0.128 | 268.511 / 442.326 | 83 / 153 |
| 1 | bloom | 5 | 5 | 54.59 | 0.053 | 547.352 / 801.895 | 178 / 286 |
| 2 | apache | 1 | 1 | 76.91 | 0.075 | 417.975 / 577.781 | 25 / 57 |
| 2 | bloom | 1 | 1 | 54.13 | 0.053 | 560.567 / 819.957 | 35 / 75 |
| 2 | apache | 5 | 5 | 113.96 | 0.111 | 311.378 / 485.897 | 97 / 171 |
| 2 | bloom | 5 | 5 | 57.21 | 0.056 | 522.018 / 812.110 | 167 / 283 |

Across all eight arms, stock consumers verified 7,714 records byte for
byte and at the exact offsets. No arm observed a data-log `fsync` or
`F_FULLFSYNC` or a producer record retry. Kafka recorded other sync calls.
The producer's observed batch size was 1,094 bytes for both backends.
Maximum request sizes were 2,251 bytes on Bloom and 2,244 bytes on Kafka.

Bloom throughput was 54.1–55.2 records/s at one and 54.6–57.2 at five.
Kafka throughput was 76.9–112.5 at one and 114.0–131.3 at five.
The two Kafka repeats vary substantially on the loaded 12-core M2 Max.
The one-minute load average was 91.45–99.10 around the arms. The
throughput bands describe these runs and do not establish a general
speed ratio. At five, the two Bloom arms had 237/238 and 246/247
sends overlap an outstanding request. Kafka had 543/544 and 470/471.

## Reproduction

```sh
mkdir -p build
BENCH_PAIRED_IDEMP=1 ./bench/bloom-kafka-paired.sh "$PWD/build/idempotent-paired" 3 8 2
```

The opt-in stage replay uses the same workload with
`BLOOM_TCP_QUEUE_TRACE=1` and
`BLOOM_TICK_TRACE=admission,reply_later,check_producer,producer_checked,authorized_append,sequence_new,sequenced_ack`.
Run the single-backend harness with the same optimizations and a fresh
directory for each setting.

```sh
for inflight in 1 5; do
  BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT="$inflight" BENCH_PROFILE=0 \
    BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1 \
    BLOOM_TCP_QUEUE_TRACE=1 \
    BLOOM_TICK_TRACE=admission,reply_later,check_producer,producer_checked,authorized_append,sequence_new,sequenced_ack \
    ./bench/bloom-kafka-throughput.sh "$PWD/build/idempotent-trace-$inflight" 3 8
  ruby tools/bloom-idempotent-stages.rb "$PWD/build/idempotent-trace-$inflight/bloom"
done
```

The stage analyzer matches wire
correlations to the gateway's request ticket, then follows the last
partition result. Buffer FIFO is the time between the final socket
read of a request's bytes and admission. It omits time spent waiting
in the kernel or sender before that read. The trace is opt-in and has
logging overhead. The paired throughput arms use no Bloom trace.

## Where the extra latency went

Separate traced runs used the same workload. Times are p50 / p99 in ms.

| Stage | One in flight (223 requests) | Five in flight (236 requests) |
| --- | ---: | ---: |
| Client wire round trip | 37 / 93 | 189 / 320 |
| Complete frame waiting in gateway buffer | 0.033 / 0.185 | 107.315 / 217.663 |
| Gateway admission to reply effect | 31.181 / 84.362 | 36.086 / 86.643 |
| Producer identity check round trip | 2.611 / 22.946 | 3.860 / 22.041 |
| Append dispatch to sequence admission | 11.127 / 51.583 | 15.274 / 62.793 |
| Sequence admission to replicated append ACK | 7.151 / 37.105 | 7.926 / 26.635 |

The stage timings follow the last partition result. Each is summarized
independently, so the quantiles cannot be added. Dispatch to sequence
admission includes delivery and tick scheduling. The following interval
includes replication and apply through the Raft ACK effect.

The traced runs sustained 50.72 and 53.48 records/s, about 7% and 4%
below the corresponding two-repeat means. This difference combines
instrumentation and host variability. Both runs passed byte-exact readback
at every offset and observed zero record retries.

Five configured requests achieved five outstanding Produce requests but
left Bloom's throughput effectively flat across the paired repeats. In
the traced run, waiting for gateway admission dominated the median
round trip at five. Per-connection admission is therefore the best next
throughput target for this workload. The stage trace cannot establish
how much independent partition work a less serial gateway could overlap.

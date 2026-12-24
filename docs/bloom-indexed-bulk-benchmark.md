# Indexed Bloom and Kafka 4.0 bulk Produce

Run `BENCH_BINARIES=<release-directory> ./bench/bloom-kafka-indexed-bulk.sh
<fresh-output-directory> 5 20 3`. It uses one new cluster per arm,
alternates backend order across three pairs, and keeps each cluster
for initialization, warmup, the timed interval, drain, and exact
readback. There are no resets inside an arm. The paired run uses
the verified indexed release binaries. Bloom enables the experimental
page-cache producer, Produce pipeline, sequence index and sequence
window. The benchmark changes no broker code or defaults.

Each of three stock Kafka 4.0 producers offers alternating groups of
six 1,024-byte values, with 48 records pending per producer,
`batch.size=6400`, 5 ms linger, no compression, default idempotence,
five configured outstanding requests per connection, an 8,192-byte
request limit, and `acks=all`. Both partitions have RF3 and their
leaders are co-located. A full batch fits the 7,168-byte value and
8,192-byte frame limits. Two full batches do not fit one Produce
request, so both partitions are active across requests. Bloom
negotiates Produce v4 and Kafka negotiates v12. Bloom requires all
three fixed members and leader apply. Kafka uses `min.insync.replicas=3`
and reports ISR3 before and after the workload.

The client records each ACK's partition and offset with its unique
payload ID. A stock manually assigned consumer checks every byte and
contiguous offset including warmup and seeds. The sync interposer
checks the matched data-log counters during warmup and measurement.
Other metadata and directory sync calls are recorded separately.
This is a page-cache throughput comparison under healthy replica
membership. The systems have different reboot and recovery contracts.

The client reports ACK latency from submission to successful callback,
including queueing and retries. Wire depths and response latencies
come from stock NetworkClient logs, keyed by client ID and broker
connection. The measured interval includes draining submissions.
An error response can contribute to all-response wire latency, while
callback latency includes the eventual successful retry. Each
measured request's partition sizes are captured from the stock log.

The fixture rejects offsets beyond 72,000 records per partition.
That bounds fixture memory and data volume. The old 4,096 total-entry
and 32 MiB total WAL caps belong to the retired release. Current Bloom
rolls WAL segments at 512 KiB and limits each persistence frame to
256 KiB and 256 rows. Disk and heap capacity still bound retained
history. The fixture records each member's actual segment count and
size after the arm.

The short Bloom pilots used identical clients and verified exact
readback. In one pilot per mode, disabling the sequence window
delivered 851.93 records/s and a 1,809 ms callback p99. Enabling it
delivered 1,233.98 records/s and a 430 ms callback p99.
These pilots informed profile selection and sit outside the
alternating comparison.

## Three alternating pairs

| Pair | Backend | Records/s | Payload MiB/s | Callback p50 / p99 / p99.9 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Bloom | 1,215.63 | 1.187 | 60.1 / 381.5 / 540.7 |
| 1 | Kafka | 1,113.80 | 1.088 | 137.7 / 240.5 / 266.5 |
| 2 | Kafka | 1,090.72 | 1.065 | 145.2 / 248.0 / 267.6 |
| 2 | Bloom | 1,209.82 | 1.181 | 48.9 / 431.1 / 708.1 |
| 3 | Bloom | 1,270.47 | 1.241 | 57.9 / 344.0 / 468.4 |
| 3 | Kafka | 960.94 | 0.938 | 158.4 / 248.3 / 269.5 |

Each arm reached five outstanding wire requests on each of three
Produce connections and 15 aggregate outstanding. No producer
reopened a data connection during measurement. Both partitions
received records in every arm. Kafka sent 10,609 batches of exactly
6,259 bytes. Bloom sent 14,307 batch attempts including retries,
of which 14,276 were 6,259 bytes. Its largest encoded batch was
6,262 bytes. Bloom had eight measured requests carrying two partition
batches, with at least one partial batch in each. The largest request sizes reported by the client
were 7,412 bytes for Bloom and 6,305 bytes for Kafka.

The consumer verified 168,018 records, or 172,050,432 payload bytes,
across all arms including warmup and seeds. Every measured request
matched a response, with no responses overtaking earlier requests on
their connection. Both warmup and timed data-log sync counters stayed
at zero in every arm. Kafka observed zero Produce errors or record
retries. Bloom observed 561–747 timed partition error-7 responses per
arm, and its clients retried successfully. Its successful wire-reply
p99 was 75–118 ms, compared with Kafka's 162–175 ms. Bloom nevertheless
had longer callback tails, which include client queueing and eventual
success after retries.

The largest per-partition readback was 15,753 records, below the
72,000-record fixture bound. Bloom members used at most 33 WAL segments
and 17,119,717 WAL bytes each. The largest individual segment was
524,269 bytes, below 524,288. All offered windows completed and no
journal cap terminated a run or triggered a reset.

Bloom had higher payload throughput in these three pairs. One-minute
host load around the arms varied from 63.79 to 99.60 on the 12-core
Mac. The range of Kafka throughput and the changing load limit this
conclusion to the measured loopback workload. The callback tails
describe a different tradeoff from median throughput.

## Historical single-producer workload

The earlier indexed Bloom single-producer workload ran at
134.6–134.9 records/s and 0.131–0.132 MiB/s. The earlier stock Kafka
single-producer control at five in flight ran at 114.0–131.3 records/s
and 0.111–0.128 MiB/s. Each of those workloads typically put one
1,094-byte batch from each partition in a single request on one
Produce connection. The bulk workload uses larger partition batches,
three connections, and a different host-load sample. Indexed Bloom
also uses the sequence window here. The historical figures describe
the previous operating point. Throughput comparisons between products
use only the matched pairs within each workload.

[Indexed single-producer results](bloom-sequence-index.md) · [Kafka single-producer control](bloom-idempotent-paired.md) · [Bulk per-arm and host evidence](evidence/bloom-indexed-bulk-benchmark)

The benchmark and wire analysis completed all six arms. The full
`KAFKA_VERIFY=1 ./dev verify` regression gate passed afterward.

# Gateway dispatch through the Raft sequence window

Enable `BLOOM_SEQUENCE_WINDOW=1` on the Kafka gateways and Raft members
alongside the existing experimental page-cache producer profile and
`BLOOM_PRODUCE_PIPELINE=1` on the gateways. Turning the sequence window
off retains the serial per-partition dispatch path and the existing
cross-partition pipeline.

A Raft leader emits a reservation receipt when the exact authorized
append reaches its local journal. Bloom matches the receipt against
the outstanding request's partition route, peer and term. A receipt
releases dispatch order for that request. A later sequenced append can
leave the gateway only when it is the earliest unresolved request
still awaiting a reservation and its own route remains current.
An older request without a current receipt holds the dispatch lane.
The gateway permits three outstanding appends per connection and
partition, and the Raft window independently enforces its partition
journal bound. Unsequenced writes use the original dispatch rule.

A reservation carries no Kafka success or visible offset. Applicable
records and the original duplicate offset still come from Raft's
applied journal, and success requires all three replica journal copies
and leader apply. Gateway response assembly continues to wait for all
partition results and return responses by parent stream order.
A lost reservation receipt leaves the gateway waiting for the final
result. A stale receipt cannot release a changed route. Under the
window, an authorized forward sequence gap after loss or truncation
returns retryable error 7. A conflicting earlier sequence retains
its existing error. The gateway and Raft policy are in Bloom.

## Correctness evidence

The stock Kafka 4.0 gate drives 48 Produce requests with two partitions
per request and five requests outstanding. The gateway trace correlates
each overlapping dispatch with earlier reservation receipts and checks
dispatch order, a maximum depth of three, and original response order.
The test verifies exact bytes and offsets, once-only application on
all six Raft processes, and withheld success while a third replica is
paused. A separate stock test drops a successful response and verifies
a byte-identical retry with the original offset and one stored record.

The raw fault test holds three pending reservations without publishing
their offsets. It checks retryable saturation and a pending exact
duplicate, then elects a replacement from a prefix without the
outstanding suffix. It verifies a retryable successor gap, exact
retries after the barrier, and contiguous byte readback on every
replica. This deliberately controlled suffix-loss cut exercises the
Raft path used by the gateway.

## Performance procedure

The benchmark keeps the existing Produce pipeline enabled and toggles
only `BLOOM_SEQUENCE_WINDOW` using identical release binaries. The
ordering is off, on, on, off. Each arm uses the same stock Kafka 4.0
producer, default idempotence and five in-flight requests, RF3,
`acks=all`, two active partitions, 1,024-byte payloads, and an
8,192-byte client request limit. Each arm warms up for three seconds
and offers eight seconds of measured load, including drain time in
the reported throughput. Bloom stage tracing is disabled for the
timed runs. Use `bench/bloom-kafka-throughput.sh` with
`BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT=5 BENCH_IDEMP_REQUEST_BYTES=8192
BENCH_PROFILE=0 BLOOM_PRODUCE_PIPELINE=1 BLOOM_PIPELINE=1
BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1`.

| Order | Dispatch | Records/s | Payload MiB/s | Wire p50 / p99 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Serial | 62.94 | 0.061 | 159 / 256 |
| 2 | Windowed | 60.23 | 0.059 | 159 / 283 |
| 3 | Windowed | 58.96 | 0.058 | 169 / 294 |
| 4 | Serial | 68.64 | 0.067 | 151 / 255 |

All 1,088 timed Produce requests contained both partitions and peak
wire depth was five in each arm. Stock consumers verified all 4,092
records, including warmup, at their exact offsets. There were no
observed retries, misordered responses, partition errors, or matched
data-log sync calls. Some arms recorded metadata syncs. One-minute
host load averages ranged from 64.55 to 87.08 on the 12-core Mac.
Windowed dispatch was slower in these two pairs. The short, heavily
loaded runs do not isolate the cost of reservation messages.

The separately traced stock regression observed 86 same-partition
dispatch overlaps among 96 appends, with peak depth three and 48
ordered two-partition responses. A longer traced pilot observed
767 such overlaps among 810 appends. Those traces establish stock
append overlap independently of the throughput runs.

[Per-arm results, host load, binary hashes, and separate fault logs](evidence/bloom-gateway-sequence-window)

`KAFKA_VERIFY=1 ./dev verify` passed. Its independent stock run
observed 84 same-partition overlaps among 96 appends, again with a
peak of three, and passed the pending duplicate, suffix loss, and
lost-response regressions.

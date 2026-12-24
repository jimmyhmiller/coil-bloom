# Bounded Produce continuations

Set `BLOOM_PRODUCE_PIPELINE=1` on the Bloom Kafka gateways in the
experimental page-cache producer profile. The default gateway continues
to use exclusive awaits. This mode keeps the existing three-replica
page-cache acknowledgement and the existing public API versions.

The Bloom gateway registers one parent ticket per accepted Produce frame,
with separate work tickets for the partitions in a two-partition frame.
Validation and producer identity checks can run ahead. The earliest
unresolved parent per connection and partition owns append dispatch.
A different partition can dispatch independently. The Raft rules still
own epoch, sequence, duplicate offsets, and replica apply. The gateway
retains completed response bodies and publishes only the oldest
registered parent for each connection. Non-Produce input and immediate
errors wait behind outstanding Produce responses. A disconnect retires
the connection's registered work and retained replies.

The generic stream runtime accepts up to five continuations per socket
(80 per gateway across 16 sessions),
keeps the existing 8,192-byte input buffer, and stops admitting input
while socket output is queued. It copies reply bytes on delivery, with a
maximum of five existing 128 KiB reply limits in a queued write. Produce
replies for the two configured partitions are far smaller. Each
continuation has a 4.2-second connection watchdog. The existing 1.5-second
per-partition deadline starts at frame admission. Expiry can return a
partition timeout while Raft still resolves an earlier dispatch. Stock
retry and Raft duplicate handling retain responsibility for that case.

## Reproducing the comparison

Use the same release binaries for the two settings. Run the
single-backend harness at `BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT=5`
with `BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1
BLOOM_REUSE_WAL=1 BENCH_PROFILE=0`. Alternate
`BLOOM_PRODUCE_PIPELINE=0` and `1` with a fresh output directory,
three seconds of warmup and eight seconds of measurement.
`BENCH_IDEMP_REQUEST_BYTES=8192` allows both partitions in the same
wire request. A 1,600-byte limit keeps the same record and batch size and
makes the stock accumulator send one partition per wire request.
`ruby tools/kafka-bench-inflight.rb <arm>/bloom/producer.log` checks
observed request shape, wire overlap and reply order.

For an additional disjoint diagnostic run, set
`BLOOM_TICK_TRACE=pipeline_open,admission,pipeline_dispatch,retired,pipeline_payload`
and run `ruby tools/check-bloom-produce-pipeline.rb <arm>/bloom/broker-*.log`.
The trace checker follows the parent ticket and verifies that different
requests overlap on different partitions, and checks dispatch and reply
order.

## Paired measurements

Both settings reached five outstanding wire Produce requests in each
arm. At steady load, the 8,192-byte client setting sent two partition
batches in every measured request. The 1,600-byte setting sent one.
Each batch was 1,094 bytes. The largest observed frames were 2,251 and
1,149 bytes respectively. Throughput includes drain time.

| Request shape | Pipeline | Records/s | Payload MiB/s | Wire p50 (ms) | Wire p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Both partitions | Off | 54.07–55.40 | 0.053–0.054 | 184–185 | 294–315 |
| Both partitions | On | 57.01–57.91 | 0.056–0.057 | 168–175 | 275–283 |
| One partition | Off | 40.40–42.49 | 0.039–0.041 | 114–126 | 186–200 |
| One partition | On | 54.75–57.89 | 0.053–0.057 | 87–88 | 160–163 |

The tests used one stock Kafka 4.0 producer at default idempotence and
default in-flight depth, RF3, and `acks=all`. A stock consumer verified
all 6,378 records from the eight arms at their exact partition offsets,
including warmup. There were zero observed retries, out-of-order
responses, partition errors, or matched data-log sync calls. Some arms
observed metadata syncs. Per-arm callback latency, measured host load,
exact offsets, and binary hashes are in
[evidence/bloom-produce-pipeline](evidence/bloom-produce-pipeline).

The larger gain came from separate one-partition requests (29% and 43%
in the two pairs). Requests touching both partitions shared both append
lanes and had a smaller gain (3% and 7%). Validation and identity
checks can overlap with older appends. A later two-partition request
can also use an append lane as soon as its predecessor on that
partition retires. Appends remain serialized within each partition
lane on the connection. These are short repeats on the same loaded
host (one-minute load averages 54.82–65.23 across the arms), so the
measured ranges apply to these runs.

In a separate traced run with one partition per request, 623 of 712
appends dispatched while another request's append was active on the
other partition. The trace found 200 completions ahead of an earlier
request completing. All 712 responses still left the guest in admission
order, and no same-partition appends overlapped on the connection.

## Verification

`KAFKA_VERIFY=1 ./dev verify` passed. With the pipeline enabled, the
stock overlap regression sent 48 two-partition requests at peak depth
five and received all responses in order. It withheld the next ACK
while the third replica was paused and acknowledged offset 48 after
that replica resumed. Exact readback and once-only application on all
six Raft members passed. In the separate lost-ACK regression the relay
dropped a successful response for partition 1 offset 0. The stock
producer retried the same bytes, received offset 0, and the stock
consumer read one record on partition 1 and zero on partition 0.

The [gateway sequence window](bloom-gateway-sequence-window.md) is a
separate opt-in extension that allows multiple reserved appends per
partition while preserving this pipeline's response ordering.

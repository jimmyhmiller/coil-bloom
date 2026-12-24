# Page-cache Produce coordination profile

The comparison runs one stock Kafka 4.0 producer against the same Bloom
release binaries with two co-located partition leaders, RF3, and
`acks=all`. All modes use the Produce connection pipeline, fast
validation, ordinary append grouping, Raft replication pipelining, and
WAL reuse. The client offers the same alternating 1,024-byte payloads
and uses default five in-flight requests, 1,100-byte batch configuration,
5 ms linger, no compression, and an 8,192-byte request limit.
Only client idempotence and the sequence window flags vary. The
gateway and Raft default settings are unchanged.

The six trace-free arms run non-idempotent, serial idempotent, windowed
idempotent, then the reverse order. Each warms up for three seconds and
offers eight seconds of measured load including a subsequent drain.
Separate traced runs use the same workload. The Java client checks
every ACK's partition and offset. A stock consumer checks the whole log
byte-for-byte from offset zero, including warmup. The Darwin interposer
checks that measured data-log sync counters stay at zero.

## Reproduction and attribution

Run `bench/bloom-kafka-throughput.sh <fresh-directory> 3 8` with
`BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT=5 BENCH_PROFILE=0
BENCH_IDEMP_REQUEST_BYTES=8192 BLOOM_PRODUCE_PIPELINE=1
BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1`.
Set `BENCH_ENABLE_IDEMPOTENCE=0 BLOOM_SEQUENCE_WINDOW=0` for plain,
`BENCH_ENABLE_IDEMPOTENCE=1 BLOOM_SEQUENCE_WINDOW=0` for serial, and
both to `1` for windowed. Use the same `BENCH_BINARIES` for all arms.
The bench default still uses stock idempotence. Measure outstanding
requests with `ruby tools/kafka-bench-inflight.rb <arm>/bloom/producer.log`.

For the separate attribution arms set
`BLOOM_TCP_QUEUE_TRACE=1 BLOOM_STAGE_CPU=1` and use
`BLOOM_TICK_TRACE=admission,pipeline_open,record_start,publishable,check_producer,producer_lookup,producer_checked,authorized_append,batch_append_cached,append_dispatch,sequence_new,client_intent,cache_entry,entry_receipt,sequence_reserved,append_entries,append_result,cache_matches,commit_intent,commit_receipt,application_cached,sequenced_ack,batch_ack,retired,pipeline_payload,reply_later`.
Run `ruby tools/bloom-produce-profile.rb <arm>/bloom`. It joins the client
measurement window to the parent gateway request, follows the partition
whose ACK arrived last, and matches Raft events by leader and journal
index. Follower wait uses the first two distinct page-cache responses
covering that index. Trace stage values use independent quantiles and
sample counts. Stage tick counts measure distinct instrumented process
evaluations, which can include multiple effects and are separate from
kernel wakeups. CPU totals for stage rows can overlap when several
stages share a tick.

## Trace-free comparison

| Mode | Records/s | Payload MiB/s | Wire p50 (ms) | Wire p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Non-idempotent | 149.00–157.41 | 0.146–0.154 | 66–69 | 125–132 |
| Serial idempotent | 60.48–60.97 | 0.059–0.060 | 158–164 | 274–277 |
| Windowed idempotent | 60.18–62.31 | 0.059–0.061 | 157–159 | 270–285 |

All six arms reached five outstanding wire requests. All 2,324
measured requests carried both partitions. Across warmup and timing,
7,482 records passed exact stock readback. No arm observed a producer
retry, reordered response, partition error, or data-log sync.
One-minute load at trace-free arm starts ranged from 98.10 to 112.51
on the 12-core Mac. Windowed and serial throughputs overlap across
the two pairs.

## Separate traced comparison

Traced runs achieved 131.02, 62.24, and 63.15 records/s respectively.
The plain traced run was 12–17% slower than its trace-free runs.
The traced idempotent rates were slightly higher and host load was
lower. These runs cannot isolate the cost of instrumentation.
All traced arms reached wire depth five and verified 3,458 exact
records including warmup. The stage analysis matched all 544 plain,
275 serial, and 273 windowed timed requests.

Median wall time along the last partition result, in milliseconds:

| Stage | Non-idempotent | Serial idempotent | Windowed idempotent |
| --- | ---: | ---: | ---: |
| Complete input frame waits for admission | 0.05 | 0.05 | 0.05 |
| Record validation | 0.64 | 0.63 | 0.67 |
| Producer identity round trip | — | 7.15 | 12.49 |
| Ready to append dispatch | 51.88 | 99.63 | 74.40 |
| Gateway append send to Raft ingress | 1.38 | 1.23 | 2.65 |
| Raft admission evaluation | 0.11 | 13.28 | 20.72 |
| Admission to local journal receipt | 0.37 | 0.21 | 0.20 |
| Local journal receipt to first forward | 0.01 | 0.01 | 0.01 |
| First forward to acknowledgements from both followers | 5.62 | 5.24 | 13.03 |
| Both followers to leader commit intent | 0.23 | 0.33 | 0.14 |
| Commit intent to leader apply ACK | 0.50 | 0.71 | 0.34 |
| Raft ACK delivery to gateway | 1.40 | 1.83 | 2.17 |
| Last ACK to reply enqueue, including FIFO | 3.63 | 2.54 | 1.80 |
| Gateway admission to reply enqueue | 72.11 | 143.10 | 146.46 |

The last-ACK stage ends at the guest reply effect and excludes TCP
write and client scheduling. Reply-effect ticks used about 0.13–0.14 ms
of evaluation CPU per reply in all three modes. Follower wait covers forwarding,
replica work, and acknowledgement delivery. It is neither a pure
network RTT nor isolated follower CPU. Independent medians do not add.

Each idempotent partition batch sent one producer-ID lookup to the
partition-zero leader and got one result, including both batches in
a two-partition request for the same producer. The authority joins
the allocation entry to its applied receipt under its current-term
readiness rule. There is no new replication or durable write for
the lookup. Its median rule evaluation was 0.034 ms in both modes.
The larger round-trip stage mostly reflects delivery and scheduling.
The lookup incurred one authority evaluation and one gateway result
evaluation per batch. Its gateway send shared validation with both
partitions in one tick.

Windowing added one reservation datagram per partition batch. The
window trace recorded 546 Raft emission ticks and 546 gateway
receipt ticks for 546 batches. Data-bearing leader AppendEntries
messages per measured batch were 2.41 plain, 2.48 serial, and 3.02
windowed, including retransmission or re-probe traffic for the same
index. Their distinct leader evaluation ticks per batch were 1.24,
1.27, and 1.30. These counts cover the traced workload and do not
attribute additional traffic exclusively to any one trigger.

In the separate window trace, 1,014 of 1,054 total appends (including
warmup) overlapped a prior outstanding append on the same partition.
Peak append depth was three and all 528 responses retained FIFO order.
This rules out a dormant window as the reason for the paired
throughput result.

## Largest removable cost

Admission evaluation CPU, averaged over the traced ticks issuing
journal intents, was 0.079 ms per plain batch, 9.65 ms per serial
idempotent batch, and 13.90 ms per windowed batch. The window run
started its measured window with more history. Comparing the same
262 admission ticks at indexes 300–430, median CPU was 0.051 ms
plain, 12.22 ms serial, and 11.61 ms windowed. In the earlier and
later quartiles the serial median rose from 3.61 to 15.54 ms, and
windowed from 7.07 to 20.70 ms. The traced plain path also issued one measured journal intent per
admission tick, even with ordinary grouping enabled. Whole admission
ticks are measured, so this does not assign all their CPU to one rule.

The source expands the eligible sequenced request against the
retained journal in `sequence_entries`, filtering producer identity
and scope after the journal is joined. Those rows feed exact
retry lookup, applied history and the maximum-sequence calculation.
That repeated expansion is the strongest candidate for eliminating
work. Actual append overlap reduced ready-to-dispatch wait in the
window trace. Both arms still paid the admission cost at the same
depth, while the window trace observed additional reservation and
forwarding traffic and a longer follower stage. Those timing changes
do not establish a causal cost for the extra messages.

A derived index could look up an exact retry by producer ID, epoch,
authorization scope, and sequence, and maintain the next sequence
incrementally. A producer-ID index alone still returns the full history
in this one-producer workload. Index entries must refer to exact journal rows.
The pending frontier must advance only after successful local
append and must discard overwritten suffix entries on leader change.
Recovery must rebuild the index from the journal. The applied marker
must continue to gate visibility and success, and retries must check
exact payload bytes and return the original offset range. This
preserves all-three acknowledgement and the current-term barrier.
The current history contract includes older exact retries, so replacing
the lookup with a last-sequence value would lose behavior.

Coalescing producer-ID checks is a secondary opportunity. A positive
result can only be reused within the allocation's authority, scope,
and producer epoch. Any longer-lived reuse needs a documented
authority term and boot-fencing policy, and cannot authorize an
unknown identity. The measurements give more reason to remove
history expansion before optimizing the authority lookup.

[Per-arm results, complete stage reports, overlap trace, and host load](evidence/bloom-produce-profile)

`KAFKA_VERIFY=1 ./dev verify` passed. Changes are limited to the
benchmark client switch, trace analysis, and the report.

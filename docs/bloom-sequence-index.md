# Indexed idempotent sequence admission

Set `BLOOM_SEQUENCE_INDEX=1` on the Bloom Raft processes to select indexed
admission. The default admission path remains available. The index is
independent of the experimental three-entry dispatch window and changes
neither the gateway nor the wire protocol.

Bloom derives two volatile relations from the applied journal. The
exact-retry relation maps producer ID, epoch, authorization scope, and
base sequence to the original journal index and term. The frontier
relation maintains the maximum applied next sequence per producer,
epoch, and scope. Byte equality and original offsets still come from
the journal entry, and the existing applied relation gates duplicate
success. The projection stores no copy of each record payload.

At startup, the guest reads the recovered applied journal once and
builds both projections. Subsequent changes are driven by successful
apply receipts. Admission on the apply tick can also see that tick's
new rows before their deferred insertion becomes visible. Uncommitted
entries are probed directly at the next three journal indexes. They
never enter the historical index, so a Raft suffix replacement removes
their sequence reservations along with the journal rows. A larger
unapplied suffix falls back to the full reference classifier. The
existing term barrier, commit and all-three ACK rules remain in force.
The projection grows with applied sequences and is rebuilt at startup.
Startup cost at production log sizes was outside this measurement.

The compiler adds opt-in `keyed_table` declarations for a single typed
bytes key. Existing binary equality joins can probe their shared
runtime hash index. `integer_key` encodes one to four signed integers
as fixed-width owned bytes for collision-free composite identities.
The mapping is an ordinary Bloom table, with value and key equality,
deferred mutation, and reference scans available. The runtime
maintains bucket positions for inserts and swap-removals and roots
the stored bytes without scanning the table during optimized
collection. The change adds no durable schema or Kafka-specific Coil
logic.

## Semantic verification

The raw differential runs the same fixture with the index disabled
and enabled. It checks pending exact duplicates and window saturation,
a retryable successor gap, leader replacement with an unacknowledged
suffix, and all-three acknowledgement. It then checks the oldest
exact retry and a conflicting payload at depths 16, 48, and 96,
comparing bytes and offsets. At 96 batches it restarts every replica
on the same boot, waits for a new leader and applied current-term
barrier, then checks the oldest and newest exact retry offsets. A
separate stock Kafka relay test drops a successful response with
the index and sequence window enabled, then checks exact retry and
one-record readback.

## Measurement

Runs use the same release binaries and stock Kafka 4.0 producer with
default idempotence, RF3, `acks=all`, five configured requests
outstanding, two co-located partition leaders, 1,024-byte payloads,
no compression and an 8,192-byte request limit. The gateway Produce
connection pipeline is enabled. The Raft sequence window is disabled
for this comparison to isolate the index. Trace-free arms run off,
on, on, off with three seconds of warmup and eight seconds offered.
Separate traced arms use two seconds of warmup and fourteen seconds
offered to obtain a shared journal depth range. The client checks
exact ACK offsets, full consumer readback, and the no-data-sync counters.

| Order | Admission | Records/s | Payload MiB/s | Wire p50 / p99 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Scan | 65.64 | 0.064 | 148 / 263 |
| 2 | Indexed | 134.63 | 0.131 | 73 / 167 |
| 3 | Indexed | 134.85 | 0.132 | 73 / 148 |
| 4 | Scan | 60.26 | 0.059 | 165 / 284 |

Every traced and trace-free arm reached five outstanding wire requests
and carried both partitions in each measured Produce request. The four
trace-free arms verified 5,154 exact records, including warmup. No run
observed retries, reordered responses, partition errors, or matched
data-log sync calls. Some arms performed metadata syncs. The trace-free
rates improved by 2.05× and 2.24× in the two pairs. One-minute load
at trace-free arm starts ranged from 56.70 to 64.86 on the 12-core Mac.

The trace ran separately. At the same journal index range, 300–430,
each mode contributed 262 admission ticks. Median rule-evaluation CPU
fell from 12.119 ms with the scan to 0.134 ms with the index. The scan
median rose from 3.456 ms at an early-quartile median index of 187 to
20.042 ms at a late-quartile median index of 484. The indexed median
was 0.121 ms near index 290 and 0.128 ms near index 965. Those are
whole admission evaluation ticks. The trace-free throughput comparison
uses no Bloom trace instrumentation. Stock client network logging
records the wire depth in every arm. The traced arms verified another
3,212 exact records and sustained 53.11 and 125.71 records/s respectively.
The longer trace runs and differing host conditions prevent using that
rate gap to isolate trace overhead.

Use `bench/bloom-kafka-throughput.sh <directory> 3 8` with
`BENCH_TARGET=bloom BENCH_IDEMP_INFLIGHT=5 BENCH_PROFILE=0
BENCH_IDEMP_REQUEST_BYTES=8192 BENCH_ENABLE_IDEMPOTENCE=1
BLOOM_PRODUCE_PIPELINE=1 BLOOM_SEQUENCE_WINDOW=0 BLOOM_PIPELINE=1
BLOOM_FAST_PRODUCE=1 BLOOM_GROUP_APPEND=1 BLOOM_REUSE_WAL=1`, toggle
`BLOOM_SEQUENCE_INDEX`, and use identical `BENCH_BINARIES`.
For the trace, use the same settings with `2 14`,
`BLOOM_TCP_QUEUE_TRACE=1 BLOOM_STAGE_CPU=1`, and
`BLOOM_TICK_TRACE=admission,record_start,publishable,check_producer,producer_lookup,producer_checked,authorized_append,client_intent,entry_receipt,append_entries,append_result,commit_intent,sequenced_ack,retired,reply_later`.
Analyze each trace using `ruby tools/bloom-produce-profile.rb <directory>/bloom`.

[Paired results, exact offsets, traces, and fault logs](evidence/bloom-sequence-index)

`KAFKA_VERIFY=1 ./dev verify` passed with both admission classifiers
in the deep fault test and the indexed stock lost-ACK regression.

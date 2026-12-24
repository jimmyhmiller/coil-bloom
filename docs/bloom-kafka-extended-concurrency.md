# Concurrent 256 KiB stock Kafka validation

The first two-producer run exposed request timeouts under memory pressure.
Two expanded client prefixes and the peer encoder's scratch reservation
could occupy 835,584 bytes. Copying the encoded message into a separate
outbound reservation could exceed the 1 MiB limit before either client
prefix was released. The extended encoder now transfers ownership of its
buffer to the send queue. The extended budget covers four maximum framed
reservations, or 1,114,128 bytes. The standard budget remains 1 MiB.

A separate stock wire trace using the corrected build matched all 48
measured Produce requests. Each request carried exactly one 248,157-byte
batch with 240 records. There were 24 requests per partition, ten at peak
across the two TCP connections, and five per connection. Kafka reported
zero Produce errors, retries, or reordered replies during the measured
interval. The active gateway peaked at 1,114,120 allocated bytes, and no
budget denies were recorded during this workload. All three Raft members
per partition agreed on applied depth, with 31 entries on p0 and 29 on p1,
including control entries. A separate pressure fixture fills the budget
with four partial connections, verifies that further growth is refused
while small frames can proceed, and checks reclamation after disconnects
and deadlines.

The stock lost-reply fixture committed a 248,157-byte batch at offset
720, delayed forwarding the retry, and used a stock consumer to fetch
from three older frames. The retry logged a WAL miss and a full byte
read of the same segment and frame within one evaluation. Kafka returned
offset 720 for the identical retry. Stock Fetch verified every value and
offset through 959, with no duplicate and no data-log sync during the
Produce/retry interval.

## Short paired run

Run `./bench/bloom-kafka-extended-paired.sh build/run-256 4 24`.
Each arm starts a fresh cluster. Both clients use default idempotence,
acks=all, two TCP producer connections assigned one partition each,
RF3, and five batches' worth of outstanding records per client. Apache
Kafka's topic required ISR3 and both leaders were co-located on the same
stock broker. Each arm warmed four batches per partition and timed
24 more per partition with per-request tracing disabled. Both profiles
used 240 uncompressed, distinguishable 1 KiB values per 248,157-byte
encoded batch. Offline journal/data-log inspection found exactly 28
batches of that shape on each partition in every arm. Producer metrics
reported maximum request sizes of 248,212 bytes on Bloom and 248,207 on
Kafka. All arms verified exact stock Fetch at offsets [0,6720) on each
partition and measured zero data-log fsync/F_FULLFSYNC calls in both phases.
The Kafka tracker matches topic segment .log files. An earlier broad
topic-directory filter also counted non-segment files and its partial run
was discarded.

| Run order | Records/s | Payload MiB/s | ACK p50 ms | ACK p99 ms | ACK p99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bloom 1 | 14,066 | 13.736 | 163.100 | 183.610 | 183.715 |
| Kafka 1 | 36,471 | 35.616 | 45.732 | 109.640 | 109.643 |
| Kafka 2 | 15,636 | 15.270 | 158.175 | 213.947 | 213.978 |
| Bloom 2 | 9,362 | 9.142 | 223.983 | 311.763 | 311.842 |

The 11.25 MiB measurement windows lasted 0.316–1.231 seconds, and
the Mac's one-minute load average ranged from 137.68 to 147.81.
These are scope-bound shared-host observations. The separate stock
108.6 MiB/s measurement used larger batches and a saturation-oriented
workload. This run establishes neither platform's saturation throughput.

The profile remains opt-in, with 250 records, 262,144 encoded batch
bytes, and 278,528 framed client bytes as its caps. The paired runs stayed
well below the journal row cap, and do not establish behavior with
more than two simultaneous large producers.

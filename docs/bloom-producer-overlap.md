# Kafka producer overlap and lost-ack verification

These tests use the fixed two-partition Darwin page-cache deployment
with the producer opt-in enabled. The Kafka 4.0.0 Java producer keeps
the default idempotence, retry count, and
`max.in.flight.requests.per.connection=5`. The harness co-locates both
partition leaders on one listener and enqueues 48 records per
partition before waiting on the futures. Values are 400 bytes,
uncompressed, and `batch.size=600` makes each a separate batch.

## Healthy overlap

The client sent 48 Produce requests, each containing one batch from
both partitions. It received all 48 responses with a peak of five
outstanding Produce correlations to one broker and no partition errors.
The parser matches request and response IDs within the healthy window.
In the pinned client, `InFlightRequests.canSendMore` requires the
previous socket send to have completed before another request is
submitted. The peak counts requests outstanding to the client. It
measures transport overlap, while the broker services the head of
each connection and serializes sequenced apply within each partition.

## All-three acknowledgement and application order

After the healthy window, the harness pauses a non-leader replica of
partition one. A fresh stock send reaches local journal index 50,
while commit and apply stay at 49 and the client has no successful
offset. The client receives retryable Produce error 7. When the
replica resumes, the stock client receives offset 48. Stock reads
verify exact values and contiguous offsets at [0,48) on partition
zero and [0,49) on partition one.

The test checks the durable-application effect traces from all six
Raft members. Each member applies contiguous journal indexes once and
in order, with 48 data entries per partition-zero replica and 49 per
partition-one replica. The assertions allow extra zero-record barriers
if resuming a replica triggers an election. Both offset ranges are
checked independently of the number of control entries.

## Separate lost-ack test

A test-only TCP relay routes the stock producer through local sockets
and rewrites Metadata v4 broker ports to keep that connection path.
It receives the first complete successful Produce response for
partition one at offset zero and closes the socket before forwarding
any bytes of that response. The stock client reconnects and resends
the byte-identical record batch. The second successful response
returns the original offset zero. A stock consumer reads exactly one
record on partition one and an empty partition zero.

The healthy overlap result, the paused-follower retry, and the lost
ack are separate observations. The tests do not measure throughput,
exercise an epoch change, or claim behavior for compressed or
transactional batches. The lost-ack case interrupts the connection
without changing leaders. Product rules are unchanged.

Both new scenarios run under `KAFKA_VERIFY=1 ./dev verify`.

[Overlap and application transcript](evidence/bloom-producer-overlap/overlap.log) ·
[Lost-ack transcript](evidence/bloom-producer-overlap/lost-ack.log)

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local gate log](../build/producer-overlap/verification.log) · [Compressed stock Produce trace](evidence/bloom-producer-overlap/healthy-produce-trace.log.gz)

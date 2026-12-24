# Kafka Produce and Fetch over Bloom Raft

[Kafka's wire program](../fixtures/bud/kafka-wire.bloom) is AOT compiled
through the lang-kit reader. It parses Kafka frames, discovers and
routes to the current partition leader, validates records, and encodes
responses. It uses [the existing Bloom Raft byte log](bloom-batch-log.md)
for allocation of offsets, replication, commit, and reads of the
applied prefix. A deployment has three Kafka listeners, one per broker
ID. Each configured partition owns a separate three-member Raft group.
Each Raft process owns its own working directory and durable journal.
Bloom maps partition IDs to groups, tracks leader terms per partition,
and joins Produce and Fetch admissions against that partition's local
leader route. A listener without peer configuration still exposes the
original negotiation and offline-catalog fixture.

## Supported wire slice

| API | Advertised live versions | Supported behavior |
| --- | --- | --- |
| ApiVersions | 0–0 | Kafka 4.0.0's initial v4 request receives `UNSUPPORTED_VERSION` in v0 format, then retries v0. |
| Metadata | 4–4 | Broker-only query, all topics, or one named topic. The catalog is `bloom` with partition 0, plus partition 1 when a second replica group is configured. Each leader is a fresh highest-term self-report from that partition’s Raft group. Broker entries identify all three listeners. Replica IDs are configured, and the response has no ISR telemetry or controller. |
| Produce | 4–4 | One nontransactional, non-idempotent, uncompressed magic-2 batch per requested partition, using the configured ACK profile. Each successful partition result carries its Raft-assigned base offset. |
| Fetch | 4–4 | `read_uncommitted` reads at a separate offset per requested partition. Each result returns an ordered prefix of intact applied batches, with their assigned base offsets patched outside the CRC. Each high watermark is the end of that partition’s applied prefix. Long polls wait for the selected record bytes to reach `min_bytes` or for the bounded `max_wait_ms` to expire. |

Produce checks envelope lengths, batch length, CRC32C, attributes,
producer identity, record count, and last offset delta. A Bloom
loopback cursor checks every record's length, consecutive offset
delta, timestamp varlong encoding, and key/value bounds. The cursor
requires zero record headers and checks complete consumption of the
batch. Requests with a forged valid CRC and bad record length or count
are rejected before Raft admission. The Kafka record payload is stored
as one byte batch. Fetched records retain the batch boundary and their
original bytes, apart from the eight-byte Kafka base offset.

The default synced profile accepts `acks=1` and waits for a **synced Raft majority and local
durable application**. Page-cache writes alone cannot acknowledge a
request. Batch data, commit watermark, and application metadata use
explicit persistence transactions without per-record `fsync`.
An isolated leader returns `REQUEST_TIMED_OUT` if the request outruns
the gateway deadline. A timeout or disconnect can leave an
unacknowledged entry that later commits. Retry deduplication is outside
this slice. In synced mode `acks=all` receives `INVALID_REQUIRED_ACKS`.
The optional [page-cache profile](bloom-kafka-throughput.md)
accepts `acks=all` and requires both followers. Requests
with `acks=0` or a transactional ID close the connection.
[ApiVersions fallback](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java),
[Produce request](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/ProduceRequest.json),
[Produce response](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/ProduceResponse.json),
[Fetch request](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/FetchRequest.json),
[Fetch response](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/FetchResponse.json),
[record batch format](https://kafka.apache.org/40/implementation/message-format/).

## TCP lifetime

The [generic stream executor](../src/bud-stream.coil) assigns connection
identities and head-request tickets independent of Kafka correlation IDs.
`stream_await` consumes an input prefix and holds the response position.
`stream_reply` accepts a completion only when both identity and ticket
match the current waiter. While waiting or writing, subsequent requests
stay buffered. At the input buffer limit the kernel supplies backpressure.
A close or expiry retires the waiter and emits a `stream_end` fact.
The Kafka guest removes the matching pending request on that fact.
For a two-partition request the Bloom guest validates the complete
envelope before admission. It assigns separate work IDs to the two
entries under the same stream ticket. The completion rules retain
one encoded result for each entry, including immediate errors and
timeouts. Once both are available, Bloom emits one reply in request
partition order. The stream executor then releases the connection for
the next pipelined request. Disconnects retire outstanding work and
any saved results. Coil handles byte movement, generic channel I/O,
and timers.

The lifecycle test drives two real TCP sockets with a pipelined suffix,
retires one connection, reuses its slot, and sends the old completion
while the replacement awaits its own. A temporary mutation omits identity
and ticket matching. It fails by delivering the old response byte to the
replacement. The existing descending-correlation and same-ID isolation
fixtures still run.
[Lifecycle test](../fixtures/bud-wire/StreamLifetimeCheck.java),
[transcript](evidence/bloom-kafka-data/bloom-stream-lifetime.txt).

## Reproduce

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The gate uses Kafka 4.0.0 and Java 21 from local installations. Set
`KAFKA_HOME` and `JAVA_HOME` to override the local fixture paths.
In three independent Raft processes, the stock producer writes offsets
0–2 in one uncompressed 1,288-byte batch. An unmodified, manually
assigned consumer seeks to offset 0 and verifies the 400-byte payloads.
The verifier SIGKILLs the leader and its Kafka listener, discovers the
replacement using stock Metadata, reads the original batch, and writes
offsets 3–5 in a second batch. It restarts the old member from its disk
and confirms that all three have two applied entries. A seek into the
first batch at offset 1 returns the exact committed records through
offset 5. Separately, a paused majority makes a subsequent Produce time
out. Fetch at offset 6 returns no records and watermark 6 even though
the isolated leader's local log reached index 3.
[Data test](../tools/check-bloom-kafka-data.sh),
[gate transcript](evidence/bloom-kafka-data/verify.txt),
[stock client transcript](evidence/bloom-kafka-data/bloom-kafka-data.txt).

The producer sets `enable.idempotence=false`, `compression.type=none`,
`acks=1`, `retries=0`, one in-flight request, `batch.size=3072`, and
`linger.ms=200`. The consumer uses `assign` and explicit `seek` with
auto commit disabled and no group. The gate uses fresh client instances
on either side of the leader kill.

The two-partition test starts six Raft processes and three Kafka
listeners. Each listener takes the usual three endpoint/port pairs,
followed by three optional Raft endpoints for the second group in
broker-ID order. The test maps both elected Raft leaders to the same
Kafka listener. The stock producer sends both explicit partition
choices in one Produce v4 request and receives offsets `[0,2)` and
`[0,3)`. The stock consumer assigns both partitions and verifies
each payload and offset. The client request log confirms both
partitions were in one Fetch v4 request, including a fetch with
partition 0 at its end offset and partition 1 ready with data.

A raw Produce v4 regression sends a corrupt batch for partition 1
and a valid batch for partition 0 on the same connection, followed
by ApiVersions. The partition results arrive together in the
submitted order and the ApiVersions reply comes next. The gate also
kills partition 1’s leader, writes at offset 3 on its replacement,
and verifies both partitions again. A raw ApiVersions assertion
checks the exact live advertisement.
[Two-partition test](../tools/check-bloom-kafka-partitions.sh).

## Produce size limits

Produce v4 accepts up to 8,188 frame bytes plus the four-byte prefix
in the existing 8 KiB TCP input buffer. Other APIs retain the
4,096-byte frame limit. The guest validates one whole batch per
partition, up to 7,168 bytes and 64 records. A larger in-frame batch
receives `MESSAGE_TOO_LARGE`. A prefix beyond the frame ceiling closes
the connection. The accepted batch limit applies in both ACK profiles.

The typed codec carries up to 7,168 bytes per byte value in the same
8,192-byte datagrams. An AppendEntries envelope accounts for at most
242 bytes, including two 64-byte addresses, nine tagged integers, a
tagged byte length, and the channel header. The resulting maximum is
7,410 bytes. With the 15-byte loopback endpoints in the stock fixture,
the packet is 7,312 bytes. The batch ingress and partition read reply
envelopes are smaller. The append-backed store uses 256 KiB for a
persistence transaction and rolls its WAL at 512 KiB per segment.

The stock producer fills an 8,188-byte Produce v4 frame with a
7,168-byte batch on partition 0 and a 958-byte batch on partition 1.
The verifier compares the applied bytes across all three replicas,
reads them back from an isolated restarted follower, and fetches
the exact record payloads after leader failover. It also rejects a
7,169-byte batch and confirms the following small write gets offset 1.
[Large Produce test](../fixtures/bud-wire/KafkaLargeProduceCheck.java).

## Fetch byte limits

The broker guest walks each Raft group’s applied log in offset order.
It pins that partition’s high watermark on the first reply and advances
by the acknowledged batch’s end offset. Each group sends one intact
batch per internal read. The guest assembles the wire response with
whole batches, stopping at the first batch that would exceed the
partition or remaining request budget. It processes partitions in
request order and spends the oversized-first-batch exception only on
the first partition with available records.

The stock-client budget gate writes four separate batches of varying
sizes on each partition. The consumer verifies every offset and payload.
Its request and response traces also check the exact byte counts,
including an oversized first batch, an empty first partition, a prefix
that stops before a larger batch, and a reply containing all eight
batches. A separate stock-client run writes 34 batches of 2,000 record
bytes to each partition. The broker cap returns 128,000 record bytes
in the first two-partition reply. With a client request limit of
127,999 and a per-partition limit of 65,001, the first reply contains
64,000 and 62,000 record bytes in request order. The client verifies
both partitions’ offsets and payloads through the end of the log.
A Fetch with a 140,000-byte minimum also returns the 128,000-byte
selection on expiry.
[Budget trace verifier](../fixtures/bud-wire/KafkaFetchBudgetCheck.java).

## Fetch long polling

The guest stores the original offsets, byte limits, monotonic deadline,
and latest complete selection for each waiting stream ticket. The
existing 40 ms discovery tick resamples below-threshold requests.
Raft read replies echo the sample generation and offset so old replies
cannot advance a newer cursor. The guest uses the same ordered batch
selection on each sample and responds as soon as selected record bytes
reach `min_bytes`. A zero wait performs only the initial selection.
At expiry the guest samples once more, with a 100 ms grace window to
fall back to the last complete response if a refresh is slow. Client
waits are capped at 5,000 ms. A backend read failure can return before
the client deadline.

Disconnects retire the request and discard its saved response, plan,
cursor, and per-partition results. The stock Java test measures the
broker’s monotonic time from admission to response for arrival,
partial-data expiry, and zero wait. It also checks state retirement
after clients close live one- and two-partition requests. It pauses a
fixture Raft leader during a refresh to verify the saved partial reply.
[Long-poll test](../fixtures/bud-wire/KafkaFetchWaitCheck.java).

## Limits

This is a fixed loopback deployment with one topic, up to two configured
partitions, and three replicas per partition. Produce and Fetch accept up
to two distinct partition entries for one topic per request. The guest
caps Fetch record bytes at 128,000 per response. Produce still accepts
one batch per partition, and internal reads return one batch per Raft
datagram. Each of the 16 TCP slots per listener holds
one awaited request and has 8 KiB for input. Queued output is allocated
on demand, up to 128 KiB per slot, and freed on write completion or
disconnect. The listener shares one 4 MiB tick-local workspace. Fetch omits group, session,
and offset-reset support. It serves the
applied prefix and does not perform a linearizable read barrier.
Metadata may be stale during a partition. Topic administration,
transactions, exactly-once, authenticated transport, and physical power-loss
testing remain open. The [single-lane RF3 benchmark](bloom-kafka-throughput.md)
records the measured throughput gap and the remaining workload limits.

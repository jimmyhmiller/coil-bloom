# Kafka ApiVersions and Metadata in Bloom

This page records the standalone negotiation and catalog fixture.
The [live Produce and Fetch milestone](bloom-kafka-data.md) configures
the same listener with Raft peers and uses deferred stream replies.

[The .bloom program](../fixtures/bud/kafka-wire.bloom) derives a complete
request from an unread TCP prefix, decodes the request header and body,
dispatches by API key and version, and builds the complete response
including its length and correlation ID. Coil's reader compiles those
rules ahead of time. The native launcher provisions its listener port
as a fact. Coil supplies generic stream polling, bounded per-connection
buffers, and byte operations. The generated listener contains no reader
or parser implementation.

| API | Advertised inclusive range | Observed wire behavior |
| --- | --- | --- |
| ApiVersions (18) | 0–0 | Header v1 and an empty v0 request body. Kafka 4.0.0 first sends v4 with header v2. The guest reads the shared legacy header prefix and returns `UNSUPPORTED_VERSION` (35) encoded as v0 with only the ApiVersions range. The client retries v0 and learns both ranges. |
| Metadata (3) | 4–4 | Request header v1, response header v0. A null array returns all topics, an empty array returns brokers only, and exactly one name requests a single topic. Known topic `bloom` returns its configured offline partition. An unknown name returns `UNKNOWN_TOPIC_OR_PARTITION` (3). Topic creation is disabled. |

The catalog advertises the actual loopback listener as broker 0. There is
one configured topic with one unassigned partition, no active controller,
and empty replica and ISR lists. That partition reports
`LEADER_NOT_AVAILABLE` (5). This listener exposes a bootstrap catalog
independent of the existing Raft log. Produce, Fetch, groups, topic
administration, TLS/SASL, and all other API versions are outside the
advertised surface. Metadata requests for multiple named topics close
the connection on this bounded slice.
[ApiVersions request](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/ApiVersionsRequest.json),
[ApiVersions response](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/ApiVersionsResponse.json),
[Java fallback](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java),
[request headers](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/RequestHeader.json),
[Metadata request](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/MetadataRequest.json),
[Metadata response](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/MetadataResponse.json).

## Reproduce

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The gate uses Java 21 and the Kafka 4.0.0 distribution already cached in
the sibling Blossom checkout. Set `JAVA_HOME` or `KAFKA_HOME` to use other
local installations of those versions. The script runs the listener
with an empty environment and an unusable PATH, compares debug and
release wire observations, and invokes the unmodified stock
`kafka-topics.sh --list` and `kafka-broker-api-versions.sh`. Kafka's own
client debug log records both ApiVersions attempts and the Metadata v4
request and response. The list result is `bloom`, and the broker
version command reports ApiVersions 0 and Metadata 4 as usable. A
separate test uses the unmodified Java Admin client to describe one named
topic and checks that partition 0 has no leader, replicas, or ISR. The
stock `kafka-topics.sh --describe` tool additionally calls
`ListPartitionReassignments`, which this listener does not advertise.
[Named request transcript](evidence/bloom-kafka-wire/bloom-kafka-stock-named.txt),
[CLI describe probe](evidence/bloom-kafka-wire/stock-describe-limit.txt).
[Verifier](../tools/check-bloom-kafka-wire.sh),
[gate output](evidence/bloom-kafka-wire/verify.txt),
[client transcript](evidence/bloom-kafka-wire/bloom-kafka-stock-topics-trace.txt).

An independent Java wire fixture splits the length and body and requires
silence before completion. It sends five requests in one TCP write and
checks exact response layouts and descending correlation IDs, including
a negative ID. A separate case holds a partial frame open and uses the
same correlation ID on a second connection, with distinct responses. It tests negative, zero, below-minimum and
oversized lengths, a truncated header, an invalid boolean, an unsupported
Metadata version and an out-of-scope multi-name query. The original
connection remains usable through each rejection.
[Wire regression](../fixtures/bud-wire/KafkaStreamCheck.java),
[wire transcript](evidence/bloom-kafka-wire/bloom-kafka-release-wire.txt).

## Stream and byte extension

The reusable `stream_input :name` declaration supplies a read-only
`[data]` row containing the unconsumed prefix of one connection.
A program can derive at most one `stream_output` action per tick with
`<~`, in the form `[consumed, data, close]`. No action asks for
more input. The executor preserves a partial prefix, copies output
before reusing tick memory, and offers the suffix after the queued
write completes. It holds one pending write per connection, up to 16
connections, with an 8 KiB input buffer per slot. A queued response
gets an exact-size allocation, up to 128 KiB, freed on write completion
or disconnect. One 4 MiB arena per listener serves tick-local byte
operations. There is no idle timeout.
The guest accepts 8,188 bytes for Produce v4 and 4,096 bytes for other
requests, excluding the four-byte length prefix.

The generic expression primitives `bytes_size`, `bytes_slice`,
`concat_bytes`, and big-endian unsigned 8-, 16-, and 32-bit reads and
writes implement byte manipulation. Reads have zero-based offsets and
return `-1` for an out-of-bounds span. Slices of invalid spans return
empty bytes. Writes preserve the low bits of their integer argument.
Byte values compare by contents for equality and remain local to
one tick, including its write effect. Borrowed bytes must be promoted
with `retain_bytes` before they can cross ticks. Typed byte datagrams
are retained on admission. [Durable byte batches](bloom-batch-log.md).
These are language extensions, with no Kafka instructions in the
reader or byte executor. This gate establishes bounded stream
behavior and stock client interoperability for the two APIs above.
It measures no throughput.
[Stream executor](../src/bud-stream.coil), [byte primitives](../src/bud-bytes.coil).

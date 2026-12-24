# Replicated byte batches in Bloom

The [Kafka data milestone](bloom-kafka-data.md) now uses this same log.
This page records the earlier direct batch interface and its evidence.

The [same Bloom Raft program](../fixtures/bud/election.bloom) accepts opaque
byte batches through `batch_append` and returns `batch_ack` through the native
typed channel. Each batch is one log entry. The caller supplies a **record
count**, and the leader assigns the half-open offset range
`[previous_end, previous_end + count)`. The follower checks predecessor
index and term, verifies that the proposed range starts at the verified
predecessor's end, and includes the range and exact payload in the entry
identity. Existing scalar fixture entries consume no record offsets.

`batch_read` returns the whole applied batch containing the requested
offset, with its base, exclusive end, entry index, term and payload. An
unapplied or out-of-range offset returns term zero and empty bytes.
The application adds a durable metadata row that indexes the existing
payload. It does not write the batch bytes again. A client success
requires a distinct-member durable majority, the existing current-term
commit rule, and a matching local durable application. An isolated
leader can receive and store a batch while returning neither success nor
readable bytes. The read operation is a local applied-prefix diagnostic
without a current-leader barrier.
[Raft Figure 2 and §5.4.2](https://raft.github.io/raft.pdf).

## Page cache and durability

A durable schema containing `:bytes` uses a sequential, checksummed
transaction log. Its base image pins the ordered durable schemas. Each
transaction appends only changed rows in one contiguous write buffer,
with exact delete operations written as keys after matching the old
tuple. An append returning from the write is a **page-cache completion**.
The generic writer calls `fsync` separately and returns a **synced
completion** only on success. The Bloom program requests the existing
`persist` effect and gates replica confirmation and client success on its
synced completion facts. The optional [page-cache profile](bloom-kafka-throughput.md)
uses a separate cached completion contract and requires all three members.

Append, commit watermark advancement and application use separate
durable guest transactions. The barriers are per **batch or changed
metadata transaction**, independent of the number of encoded records.
Election term and vote changes use the same synced contract. Scalar-only
programs still use the atomic snapshot backend. The append-only file is
created and its directory synced during initialization. Transactions append
until the active segment fills, then create and sync the directory for a new segment.

Recovery validates checksums and replays complete frames. It trims an
incomplete EOF header or body at the last valid frame boundary. A full
corrupt frame fails startup. Recovery syncs the resulting prefix before
serving, including any complete frames a process kill left in the OS
cache. The append backend fails closed on an uncertain write or sync.
The tests exercise process kills and corruption in a test directory.
They do not establish physical power-loss behavior.
[Kafka's storage and page-cache design](https://kafka.apache.org/40/design/design/).

## Reproduce

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The native live fixture exercises a 4,096-byte opaque batch, requires
all three nodes to return exact bytes and identical ranges, then
isolates the leader. It stores two conflicting undisclosed batches,
kills the leader, and writes a replacement at the same starting offset
under the new leader. The old node rejoins and removes both divergent
entries. The test restarts it with a torn WAL header and verifies
the repaired result. A separate copy with a fully present corrupt
transaction must fail startup. The deterministic crash fixture
SIGKILLs the same compiled guest path after the page-cache write and
after `fsync`, both before the local receipt. Neither reconstituted
batch is visible as committed after restart.
[Live transcript](evidence/bloom-batch-log/bloom-batches-live.txt),
[crash-cut transcript](evidence/bloom-batch-log/bloom-batch-cuts.txt).

With the local Kafka 4.0.0 jar, a Java fixture uses the stock
`MemoryRecords` library to create one uncompressed magic-2 batch of
three 400-byte records. After native replication, leader loss, suffix
repair, and restart, it reads bytes through the Bloom batch interface.
Kafka's decoder verifies the batch CRC and offsets 0, 1 and 2, and the
fixture compares each record value and the entire original batch.
[Record batch format](https://kafka.apache.org/40/implementation/message-format/),
[batch verification](evidence/bloom-batch-log/bloom-kafka-batch-decoded.txt).

The same command verifies Kafka 4.0.0 ApiVersions v0 and Metadata v4
against the separate native wire listener. Raw wire tests require
descending correlation IDs on one pipelined connection and the same
correlation ID on two concurrent connections with different responses.
[Wire transcript](evidence/bloom-batch-log/bloom-kafka-release-wire.txt),
[complete gate](evidence/bloom-batch-log/verify.txt).

The current [Kafka data path](bloom-kafka-data.md#produce-size-limits)
extends the batch limit to 7,168 bytes without changing the datagram
size. The scope below describes the original byte-log gate.

## Scope

Exactly three fixed members on trusted loopback UDP, an 8 KiB native
datagram buffer, at most 4,096 bytes and 64 stated records per entry,
256 entries, a 256 KiB transaction cap, and a 32 MiB append-only
file cap. There is no compaction, schema migration, deduplication,
remote authentication, or throughput claim. The revised journal
schema requires fresh initialized directories.

The stock Kafka library generated and decoded record bytes through the
native Raft interface. The stock Kafka wire client still exercises only negotiation and metadata.
The current TCP stream executor derives its output from the input tick,
while a Produce request needs to survive across ticks until Raft confirms
its range. That runtime boundary, Produce/Fetch schemas, record-level
admission in Bloom, leader-aware metadata and manually assigned consumer
interoperability remain open.

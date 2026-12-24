# Classic consumer group foundation

This records the original lookup and internal store milestone. The
manual commit and fetch wire APIs landed in the subsequent
[manual consumer offsets milestone](bloom-manual-consumer-offsets.md).

The opted-in synced two-partition broker advertises FindCoordinator v1
for classic group keys. Set `BLOOM_GROUP_LOOKUP=1` on the gateways and
on the Raft members. The fixed topology has one coordinator shard:
every group key maps to the Raft group backing partition zero. The
listener ID and port come from that Raft group's current leader report.
If discovery cannot confirm a leader, v1 returns
`COORDINATOR_NOT_AVAILABLE`. Group IDs remain distinct within the shard.
The option leaves the default ApiVersions response unchanged.

The pinned Kafka 4.0.0 client accepts FindCoordinator v1 with the
legacy group string and key type 0. The v1 reply contains throttle
time, error, nullable error message, broker ID, host, and port. For the
next wire slice, OffsetCommit v5 is a non-flexible candidate without
the v2–v4 retention field or the v6 leader-epoch field. OffsetFetch v2
has a top-level coordinator error and supports explicit partition
requests. Handle each requested partition, encode real coordinator
and membership errors, correlate asynchronous completions with the
TCP request, and cover metadata and the null-topic all-offsets shape
before advertising the corresponding API. The pinned client's strict
stable-offset request path requires OffsetFetch v7 or newer.

The internal storage slice runs through ordinary synced Raft. Keys are
the full group bytes, topic bytes, and partition. A commit accepts
generation -1 and an empty member ID. A request naming a member or
generation returns `UNKNOWN_MEMBER_ID`. Each accepted write records
a zero-record control entry with its offset value. Its result waits for
a successful apply receipt in the request term. A read appends a
zero-record fence in its current term and only sees applied offset
entries before that fence. It returns the highest journal index matching
the complete key, including a deliberate rewind, or -1 for a missing
key. The fresh quorum fence prevents an isolated former leader from
serving a stale result. The synced journal and applied prefix are the
source of truth after restart. Control entries leave the data log's
user offsets unchanged.

The internal payload is a big-endian group length, topic length,
partition and offset, followed by the group and topic bytes. Group
length is 1–255, topic length is 1–249, and the payload is at most
520 bytes. Reads use the same key envelope and put zero in its offset
field. Each read grows the journal and scans the applied prefix for
the key. Compaction, indexed lookup, and a read-only quorum fence
are outside this slice.

OffsetCommit and OffsetFetch remain unadvertised. Stock clients
exercise the actual coordinator lookup. The internal fixture injects
and reads the synced offset records separately to test restart,
leadership, group/topic/partition isolation, and data-offset separation.

A full classic subscribe path also needs JoinGroup, SyncGroup,
Heartbeat and LeaveGroup. Membership must track member IDs,
generations, supported assignment protocols, deadlines and the
current assignment. A generation change must fence old heartbeats and
commits. Those semantics and the consumer-group protocol APIs remain
future work.

To run the targeted fixture after building the native binaries and
compiling the stock client fixture:

```sh
./tools/check-bloom-kafka-partitions.sh "$verification_output" "$kafka_home" group-lookup
```

The targeted run recovered the updated offset 5 for group inventory-a,
topic bloom, partition 0, and offsets 17 and 23 on the other committed
keys. A member-style write returned error 25 and the old coordinator
returned error 16 after rejoin. A minority leader could not complete
a fence. Both data partitions still accepted their first stock Produce
at offset zero and returned the exact records.

[Targeted coordinator and replicated storage evidence](evidence/bloom-consumer-group-foundation/targeted.txt)

The initial full verification ran the new fixture successfully and
then stopped on a localhost UDP bind failure in the cache-producer
checks. Those remaining checks and the rest of the verification
script passed when run separately. Full reruns stopped in the
unchanged native Kafka fixture on a stock-client timeout or an
overlap assertion. The full command did not complete in a single run.

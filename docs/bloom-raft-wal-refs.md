# WAL-backed values in synced Bloom Raft

Set `BLOOM_WAL_REFS=1` on the Raft processes for the plain synced
profile. Wide Produce additionally uses the existing wide channel flags.
The Kafka gateway needs no journal locator support. The original synced opt-in still requires the plain producer profile.
The wide indexed page-cache opt-in is documented separately in
[Cold idempotent retries](bloom-wal-ref-idempotence.md). Broker policy and the existing protocol limits stay in Bloom.

On a successful WAL append, the durability layer installs the same
validated transaction using its published segment and frame offset. Typed
byte cells of at least 8,192 bytes get a generic immutable byte reference
to their position in the frame body. Recovery constructs the same
references from CRC-checked frames, after the existing store boot fence.
Failed writes install nothing. Logical replacement selects the new frame
location and unpins the old value. Existing reply routing and Raft
acknowledgement rules are unchanged. The frame format is unchanged, and
the same store can be reopened with references disabled.

A reference memoizes its materialized view through the current evaluation
and effect flush. It copies into a fixed 16 MiB process-owned arena from
the two-slot, CRC-checked frame cache. The next epoch reuses that arena.
This keeps borrowed slices valid even when the cache evicts a frame in
the same tick. Read failure or arena exhaustion fails closed with exit 74.
The opt-in has no incremental spill path if one evaluation needs more than
the arena budget. Smaller fields and transient inbound or outgoing values
can still occupy ordinary owned bytes. Dense indexes and row allocations
continue to grow with history.

## Evidence

The stock Kafka 4.0 fixture wrote 63 distinguishable 1,024-byte records
per batch, with **65,140 encoded bytes per batch**, using the plain synced
gateway and RF3. The fixture stopped a follower before the writes,
restarted it, and checked its journal tail, commit and applied indexes
against the full history. It then restarted all three replicas and used
a stock consumer to compare every value and offset from the oldest to
the newest.

| Partition-zero history | Exact stock offsets | Owned payload bytes at restart | Ref headers | Reserved dense index | Reserved durable rows | Reserved frame cache |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 batches | [0,504) | 0 | 768 | 320 | 9,504 | 655,360 |
| 96 batches | [0,6048) | 0 | 9,216 | 2,112 | 136,224 | 655,360 |

Counters are bytes per replica. Dense index and durable row values use
array capacity. They exclude allocator overhead, process RSS, and OS page
cache. The arena reservation was 16,777,216 bytes for both histories.
Diagnostic samples during the long run showed 11 owned bytes at steady
points and 130,526 live cached frame bytes after both slots filled.
The largest sampled materialized slice set was 130,280 bytes during
replication. Set `BLOOM_WAL_REF_STATS=1` for periodic counters as well
as the startup sample.

The native opt-in WAL fixture also rejected oversized transactions,
discarded a torn payload and its frontier together, and verified an exact
replacement before and after reopening each WAL writer mode. The full
Kafka gate still exercises same-boot idempotent and no-data-fsync paths
with the existing resident representation.

The page-cache profile uses this same reference machinery with bounded
scalar reads for sequence metadata and exact full-payload reads for
duplicate comparison.

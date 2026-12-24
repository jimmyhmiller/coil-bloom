# Cold idempotent retries in Bloom

The opt-in wide page-cache broker can use WAL references for 64 KiB
idempotent Produce. On Raft replicas set `BLOOM_WAL_REFS=1`,
`BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1`, `BLOOM_SEQUENCE_INDEX=1` and
`BLOOM_WIDE_CHANNELS=1`, with the existing page-cache arguments. The
gateway uses its existing wide page-cache configuration.

The generic byte accessor reads fixed-width scalar fields directly from a
CRC-checked cache frame into caller scratch, even when the full value has
been evicted from the tick arena. A rebuild can read the sequence metadata
of every applied entry without pinning every payload. When Bloom selects
a retry candidate, the existing comparison reads and compares the full
bytes. The sequence key and frame CRC alone grant no duplicate success.
The WAL format, fence, acknowledgement and offset rules are unchanged.

## Stock validation

A stock Kafka 4.0 default-idempotent producer sent a 65,536-byte batch at
partition 1 offset 6. The relay dropped the successful reply and held
the retry while a stock consumer fetched three older wide batches.
The retry used exactly the original bytes. The Raft trace tied Bloom's
successful sequence match to a cache miss followed by materialization
of the same frame in the same epoch. Kafka returned offset 6. Stock
Fetch read exact payloads at offsets [0,7), with one record at offset 6.

Separate fixtures wrote 8 and 96 batches of 63 distinct 1,024-byte
records. Each encoded batch was 65,140 bytes. After the all-three write
interval, the fixture restored a follower's earlier same-boot disk image
and elected a replica with the complete prefix. The lagged replica
caught up beyond the two-frame cache. After all three replicas restarted,
stock Fetch compared every value at [0,504) and [0,6048), respectively.
The simulation restores a replica image only in the test fixture.

The stock failover fixture also held the third replica and verified that
a wide append reached the leader journal before commit, application, or
stock acknowledgement could advance. The same producer resumed at the
next offsets after same-boot leader changes. Both startup profiles
rejected the foreign boot marker. The native indexed window fixture
tested unacknowledged suffix replacement using smaller sequence batches
with WAL references enabled. The healthy stock write and lost-reply
intervals recorded zero added WAL `fsync` or `F_FULLFSYNC` calls.

## Accounting

Startup and periodic counters report total owned byte allocations and
owned wide bytes separately from references, dense indexes, keyed map
capacity, visible row storage, frame cache, and the materialization arena.
Small control values and byte keys are included in total owned bytes.
The keyed map counter covers reserved hash slots; key backing bytes are
already in the owned byte count. The counters exclude allocator overhead.

The 8- and 96-batch runs reserved 655,360 bytes for the frame cache and
16,777,216 bytes for the tick arena in each process. Both runs sampled zero owned wide bytes and a zero
materialization peak after rebuilding the sequence index and before Fetch.

| Bytes per Raft process | 8 batches | 96 batches |
| --- | ---: | ---: |
| Total owned bytes | 302 | 3,118 |
| Reference headers | 768 | 9,216 |
| Dense index | 320 | 2,112 |
| Keyed index | 768 | 8,448 |
| Durable row storage | 17,952 | 136,224 |
| Live cached frames | 130,526 | 130,526 |

Large uncommitted input and outbound
wire copies may remain transient. The steady cold history does not keep
one owned frame per batch. The arena fails closed if a workload needs
more than its capacity in one evaluation.

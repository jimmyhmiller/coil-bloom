# Opt-in Kafka batches up to 256 KiB

The fixed two-partition, RF3 topology can enable the extended tier with
`BLOOM_EXTENDED_BATCHES=1`. Gateways and all Raft members need
`BLOOM_WIDE_CHANNELS=1`, `BLOOM_EXTENDED_TRANSPORT=1`,
`BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1` and the existing page-cache
arguments. The gateways require `BLOOM_FAST_PRODUCE=1` and their distinct
`BLOOM_PEER_PORT`. Raft members require `BLOOM_SEQUENCE_INDEX=1` and
`BLOOM_WAL_REFS=1`. Set the tier consistently across the fixed topology.
Live startup checks the required local options. The default broker
profile and advertised Kafka API versions are unchanged.

Bloom admits up to 262,144 encoded bytes and 250 records in one
uncompressed magic-2 batch for the existing epoch-zero, nontransactional
idempotent producer with acks=all. Standard producer limits apply to
plain writes in this page-cache profile. Followers use the same record
limit to validate replicated offset ranges. Journal publication, boot
fencing, sequence checks and all-three acknowledgement follow the
existing page-cache rules.

A request body may occupy 278,524 bytes plus its four-byte TCP prefix.
Peer messages have up to 278,528 encoded bytes plus a four-byte prefix
and a 262,144-byte individual value cap. WAL transactions have a
327,680-byte frame cap. The gateway caps the requested Fetch record
budget at 262,144 bytes while honoring smaller client budgets and
allowing the first available batch to exceed them. The generic stream
executor's output cap is 278,528 framed bytes in extended mode, leaving
room for response headers. Wide transport ingress and peer buffers use
a shared 1,114,128-byte budget in extended mode.

The stock Kafka 4.0 fixture sent 240 distinguishable 1,024-byte records
as one 248,157-byte batch on partition 1, using default idempotence
and acks=all. The Produce request took 248,212 bytes including its
prefix, and a follower received a 248,305-byte peer frame. The fixture
rejected a 278,525-byte request-body declaration. The separate
native validator exercises the exact 262,144-byte batch boundary,
the next byte, and the adjacent record-count boundary.

The fixture dropped the successful Produce response and verified a
byte-identical stock retry at the original offset. All three partition
replicas returned the captured batch byte for byte over offsets
[0,240). With both Fetch limits set to 65,536 bytes, the stock consumer
received the whole batch (248,214 framed response bytes), compared every
value, requested offset 240 next, and saw no duplicate. After restarting
all members for the tested partition on the same boot, the fixture
confirmed a recovered journal reference on each member and repeated
the stock Fetch. The WAL counters recorded zero additional fsync or
F_FULLFSYNC calls across Produce and the lost-reply retry.

This original run validates one extended batch and its retry on one partition.
It does not measure throughput, exercise a cold retry after eviction,
or test a mixed-version cluster. The 64 KiB stock regressions continue
to cover additional failure and concurrency cases.

[Concurrent stock validation and paired timings](bloom-kafka-extended-concurrency.md)
cover both partitions and retry after cache eviction.

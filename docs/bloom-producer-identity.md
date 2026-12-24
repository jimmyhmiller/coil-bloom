# Bloom producer identity

This document records an intermediate milestone. The [opt-in stock producer slice](bloom-producer-auto.md) adds automatic term barriers and InitProducerId v0 negotiation.

Bloom Raft has a replicated producer-ID allocator. The Kafka listener
still advertises Produce v4, Fetch v4, Metadata v4, and ApiVersions v0.
The [internal sequenced append path](bloom-producer-sequences.md)
now checks per-partition sequences for synced, group-local IDs. The [opt-in wire slice](bloom-producer-scope.md)
routes allocation and authorization through a single group. Stock
default producer support remains pending.

## Pinned Kafka 4.0.0 wire contract

The pinned client JAR's `ApiKeys` and generated request schemas show that
InitProducerId is key 22, with versions 0–5 in the client. The initial
nontransactional acquisition can use v0. The matching request has
header v1, nullable transactional ID, and signed int32 timeout. The
response has header v0, int32 throttle, int16 error, int64 producer ID,
and int16 epoch. The stock client supports Produce v4 with magic-2
batches. ApiVersions v0 can advertise just InitProducerId v0 alongside
the existing ranges once the entire path is ready. The pinned client's
epoch-aware InitProducerId path needs fields beyond the v0 body.

With the experimental gateway flag off, a direct v0 request with null
transaction ID and positive timeout gets
`UNSUPPORTED_VERSION` and ID and epoch both -1. Malformed bodies and
requests with a transaction ID receive `INVALID_REQUEST`. The default listener does not route
these requests to the allocator. The stock client's default
configuration keeps idempotence enabled and fails negotiation for the
unadvertised API.

## Durable allocation

An internal `allocate_producer` on a synced Bloom Raft leader uses the
existing append, replication, commit and apply rules. The allocation
entry has the ordinary replicated journal format and a zero-width
offset interval. The positive committed journal index is the producer
ID within that Raft group. Followers accept the reserved control entry
shape and apply it normally. A scalar write of -1 retains its existing
meaning because its payload is empty. Batch writes retain their
existing positive record count and zero scalar value. Neither Fetch
selection nor its high watermark treats an allocation as a data batch.

The allocator replies only from the applying leader in the append
term. A follower rejects the request, and the page-cache profile does
not allocate producer IDs. A lost allocation reply can leave an unused
ID. The synced log retains allocated IDs across failover. The intended
cluster-wide allocator would use one designated Raft group. Independent
groups currently have independent index spaces, so their IDs cannot be
combined as a global namespace.

The regression allocates ID 1, kills the leader, allocates ID 2 from the
replacement, and verifies both apply positions and the next data batch
at offset zero. It uses the ordinary native Bloom reader and network.
The Bloom allocator does not share implementation with the historical
native idempotent fixture.

## Remaining end-to-end work

The opt-in wire path uses group zero as the designated allocator and
checks its applied log before a sequenced append. The public gateway
still needs automatic leadership barriers and stock lost-response and
same-sequence retry verification before advertising InitProducerId.
There is no producer-epoch rollover, sequence wrap, or transaction
support in the Bloom path.

## Verification

[Allocation and failover](evidence/bloom-producer-identity/allocation-failover.txt)
and [stock negotiation and exact readback](evidence/bloom-producer-identity/stock.txt)
were exercised against the native Bloom reader builds. The stock positive
readback used the established non-idempotent configuration. It continued
across leader replacement with exact values and offsets 0 through 5.

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/producer-identity/verification.log)

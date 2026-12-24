# One producer-ID namespace across Bloom partitions

This document records an intermediate milestone. The [opt-in stock producer slice](bloom-producer-auto.md) adds automatic term barriers and InitProducerId v0 negotiation.

The synced two-partition gateway has an opt-in wire path under
`BLOOM_EXPERIMENTAL_PRODUCER=1`. Partition zero's Raft group is the
sole producer-ID allocator for this gateway. A raw InitProducerId v0
request at any configured broker routes to that group's current leader.
The wire reply waits for the allocator's durable application receipt
and issues the committed journal index with epoch 0. The flag has no
effect on standalone or page-cache listeners. ApiVersions still omits
InitProducerId even when the flag is set.

After full record validation, an idempotent Produce v4 request with
acks=all asks partition zero's leader to check the producer ID against
its applied allocation log. The gateway matches the reply to the request,
ID, authority address, and term before forwarding an authorized batch to
the target partition. No gateway cache or independent partition allocator
can authorize the ID. The same global ID has independent sequence history
and offsets in each partition. A separate journal tag keeps this history
distinct from the earlier group-local, internal sequence endpoint.

The authorized channel follows the existing trusted private UDP model.
The experimental path requires epoch 0 and uncompressed, nontransactional
batches. InitProducerId requests with a transactional ID receive error 42.
Produce rejects unsupported epochs with error 47 and unrecognized IDs
with error 59. Existing Produce framing and batch validation continue to
reject transactional requests and transactional batches.

## Failover and scope

The allocator's journal survives Raft leader replacement and issues new
IDs from the same index space. Positive recognition requires a
current-term applied entry. Sequenced appends on either partition also
require a current-term applied entry and a settled local prefix. The
test establishes these barriers using the existing zero-record
scalar append. The gateway has no automatic barrier or retry loop yet.
This remains a raw-wire integration slice. Stock default producers
cannot negotiate InitProducerId.

The verification fixture runs two live RF3 groups. It calls raw
InitProducerId on a broker other than the allocator leader, submits
Kafka 4.0.0-generated batches with the same ID on both partitions,
rejects a partition-local allocation and a foreign epoch, then replaces
the allocator and partition-one leaders. Exact retries return their
original offsets. A new ID from the replacement allocator can start
its own sequence at zero on partition one. A stock Kafka 4.0 consumer
verifies exact payloads at offsets [0,3) on partition zero and [0,9) on
partition one.

[Fast validator transcript](evidence/bloom-producer-scope/scoped-fast.log) ·
[Original validator transcript](evidence/bloom-producer-scope/scoped-legacy.log)

The full gate runs the fast-validator scenario. To repeat it with either
validator, use the absolute output directory printed by the gate and
the pinned Kafka distribution:

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
BLOOM_FAST_PRODUCE=1 ./tools/check-bloom-kafka-partitions.sh "$out" "$kafka" producer-scope
```

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/producer-scope/verification.log)

# Local Kafka wire interoperability

This page documents the reference implementation. See the
[native declarative architecture](native-architecture.md) for the production migration.

One configured topic and partition 0 are served through three Kafka-facing loopback
listeners. Each listener identifies the corresponding Raft node. The gateway uses
the existing [batched partition adapter](../raft/partition.py), the real fixed-membership
nodes, and the strict-sync journal and guest commit rule. The tested client is the
unmodified Apache Kafka **4.0.0** Java producer and consumer on JDK 21. Other
clients and releases require separate interoperability runs.

## Protocol contract

| API (key) | Versions served | Scope |
| --- | --- | --- |
| ApiVersions (18) | 0–4 | Advertises only these five APIs. The stock client requests v4. The bootstrap fallback for an unknown version uses the v0 error response. |
| Metadata (3) | 7 | Static topic, partition 0, observed leader and Raft term as leader epoch, member endpoints, observed caught-up replicas, and offline replicas. No controller or topic creation. |
| Produce (0) | 3 | One partition, acks=all, uncompressed magic-2 CreateTime data, and at most 64 records. Each record has a nonempty value of up to 1,024 bytes, no key and no headers. |
| Fetch (1) | 4 | Stateless one-partition client fetch, read_uncommitted mode, bounded long poll, and at most 64 records with the normal first-batch size exception. Fetch exposes a committed prefix. |
| ListOffsets (2) | 1 | Earliest and latest on the current leader. Earliest is zero because there is no retention. Latest is the advertised high watermark. |

Produce validates the batch and CRC32C before changing the log. Timestamp and
value bytes are stored together in one Raft frame, with a type discriminator.
Fetch returns a magic-2 batch with real base offset, timestamps, values and a new
CRC. The codec uses the Castagnoli test vector and ARM CRC instructions on this
Mac, with a portable C implementation for builds without the instruction.
[Apache Kafka 4.0 protocol](https://kafka.apache.org/40/design/protocol/)
[Apache Kafka 4.0 message format](https://kafka.apache.org/40/implementation/message-format/)
[Kafka 4.0.0 versioned schemas](https://github.com/apache/kafka/tree/4.0.0/clients/src/main/resources/common/message)

Configure the producer with `enable.idempotence=false`, `acks=all`,
`compression.type=none`, and a batch size that fits the record limit. The tests
use `retries=0` so a lost response cannot cause the harness to repeat a write.
Consumers use manual partition assignment and `enable.auto.commit=false`.
Transactions, compression, group coordination, offset commits, SASL/TLS, ACLs,
multiple partitions, dynamic topics, and broker APIs outside the table are
unsupported. Recognized request errors return applicable Kafka codes, including
invalid acknowledgements, corrupt records, wrong leader and out-of-range offsets.
Unsupported API versions other than ApiVersions close the connection. An
`acks=0` request is rejected by closing without writing because that client
mode expects no response.

## Leader, acknowledgement, and watermark

The gateway derives leadership from reachable node states at the highest observed
term. It samples leader-confirmed stable matching endpoints and the peers' role
knowledge to advertise a caught-up replica set, cached for 50 ms. This is a
fixed-member Raft approximation to the Kafka ISR controller. Produce takes a
snapshot of that set, requires at least two members, and waits for local apply
and the exact stable endpoint on **every member in the snapshot**. A peer falling
behind or failing during the request can cause a timeout. The acknowledgement
set does not shrink during that request. A timeout may leave a stable local
write that later commits. The gateway never resubmits it.

Fetch checks the chosen leader term inside the Raft handler. It caps the high
watermark at the leader's committed offset and the stable matches of the observed
set, then slices the log at that cap. Local durable acceptance alone cannot
become visible. The route has no linearizable read barrier, and does not reconstruct
a lost volatile commit frontier after whole-cluster restart. Successful OS
sync is the storage boundary. Process loss is exercised. Power loss and other
storage crash cuts remain outside the tests. [Raft storage and replay scope](raft.md)

## Verification

The same stock producer and consumer first verify all offsets 0 through 72,
values and timestamps. The harness kills the actual Raft leader, waits for a
replacement, and lets the **same client objects** refresh metadata. They append
at offset 73, resume the existing fetch cursor through offset 140, and then
rewind to verify the entire sequence. After the old
process restarts on its original storage and port, the harness verifies exact
envelope bytes, timestamps and offsets on all three Raft nodes. The trace
identifies the former and replacement leader and observed API versions.

Independent wire probes cover CRC rejection, unsupported and zero acknowledgements,
unknown topic, wrong leader, offset range and an unadvertised API. A locally
synced but uncommitted byte remains hidden over Fetch. A majority alone fails the
captured all-three acknowledgement check. A real Kafka Produce sent without
replication returns a timeout, and the locally stored byte remains hidden.

```sh
KAFKA_VERIFY=1 ./dev verify
```

The opt-in runs the stock client and negative probes in addition to the existing
Bloom-native and Raft checks. Set `KAFKA_HOME` to the Kafka 4.0.0 distribution
if the sibling tool cache is unavailable. The verifier prints the directory with
the compiled artifacts and traces. The base verifier retains its dependencies.
The first live attempt fetched from a stale leader and used error 5. The stock
client rejected that Fetch code. The gateway now returns error 6 for misplaced
data requests so the client refreshes metadata. [Initial client error](evidence/kafka-gateway/initial-fetch-error.stderr)

[Verification log](evidence/kafka-gateway/verify.txt)
[Stock client failover trace](evidence/kafka-gateway/stock.json)
[Negative wire trace](evidence/kafka-gateway/negative.json)

## Actual gateway path benchmark

The same stock Java Kafka 4.0.0 producer/consumer workload drives the gateway
and a local three-broker Apache Kafka 4.0.0 control. Both use one partition, 1 KiB
exact uncompressed values, 64-record application groups, one group outstanding,
one Kafka request in flight per connection, a 66,600-byte batch capacity, 1 ms
linger, 64 warmup records, and two seconds of submissions plus drain. Both use
`acks=all`, idempotence disabled and retries disabled. The observed replica
sets contained all three members before and after each run. Fetch verification
runs after timing and checks every offset and payload.

Kafka uses OS page cache with no configured per-message flush. Coil waits for
stable matching endpoints and leader apply. Those are different durability
contracts. These are short single-host loopback runs for this feature slice.
Broker and gateway CPU numbers use macOS `ps` deltas within the timed window.
Counts of Coil fsyncs and peer connects include warmup, measurements, and
fetch/catch-up. Kafka sync syscalls were not sampled.

| Run | Records/s | MiB/s | p50 ms | p99 ms | Client CPU s | Server CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Gateway one-shot | 7,388 | 7.21 | 7.61 | 21.02 | 0.75 | 1.73 |
| Gateway one-shot repeat | 7,641 | 7.46 | 7.62 | 16.89 | 0.75 | 1.75 |
| Gateway persistent | 10,098 | 9.86 | 5.27 | 19.23 | 0.81 | 0.79 |
| Gateway persistent repeat | 13,105 | 12.80 | 3.77 | 13.72 | 0.87 | 1.00 |
| Native Kafka RF3 | 10,619 | 10.37 | 5.64 | 13.73 | 0.86 | 2.69 |
| Native Kafka RF3 repeat | 11,257 | 10.99 | 5.04 | 13.95 | 0.88 | 2.78 |

The gateway reuses one backend connection per active operation lane (metadata,
submit, await, fetch). Raft also reuses its per-peer streams, with one in-flight
call per peer. A lost or cancelled connection is discarded. Submission is not
silently retried after a transport failure. The A/B switches both layers between
reusable streams and one-shot connections. The Kafka client retains its existing
connections in both cases.

In the two one-shot runs the gateway opened 929 and 967 backend connections.
The two persistent runs opened six each. The Raft nodes recorded 1,091 and
1,134 peer connect attempts after the metric start for one-shot. With reusable
streams the elected leader's two peer connections were already open and no new
ones were needed during the measured work and drain.

A separately instrumented run sampled 379 Produce requests. Measured medians
inside the gateway were 0.005 ms for metadata routing, 0.92 ms for validation
and frame decoding, and 2.08 ms for Raft submit plus stable acknowledgement.
Stage p99s were 0.94, 1.12 and 4.57 ms respectively. The overall profiled Java
client p50 was 5.26 ms and includes batching, queueing, socket handling and
reply observation. Individual stage percentiles do not add to the total.
Raft acknowledgement wait is the largest measured internal stage. Decoding
is the next largest, even with native CRC. No claim of general Kafka parity
follows from the two short controls.

The next narrow performance experiment is bounded, ordered requests in flight on
a Kafka connection. Continue enforcing the endpoint checks and FIFO responses so
the stock client can match correlation IDs. The immediate protocol gap for
stock default producer settings is durable producer identity, sequencing and a
real InitProducerId implementation.

Use the `out` directory printed by the verifier.

```sh
python3 -m kafka_gateway.benchmark "$out/vote" "$out/raft-core" build/gateway-once --one-shot
python3 -m kafka_gateway.benchmark "$out/vote" "$out/raft-core" build/gateway-reuse
python3 -m kafka_gateway.benchmark "$out/vote" "$out/raft-core" build/gateway-profile --profile
KAFKA_WINDOW=1 KAFKA_COMPARISON=native-matched bench/raft_kafka.sh build/gateway-kafka-control 2
```

[Raw benchmark, profile, and configuration](evidence/kafka-gateway/)

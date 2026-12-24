# Manual consumer offsets over Kafka wire

With `BLOOM_GROUP_LOOKUP=1` on the gateways and Raft replicas, the
synced two-partition topology advertises FindCoordinator v1,
OffsetCommit v2 and OffsetFetch v2. The pinned Kafka 4.0.0 classic
client negotiates those exact versions with its ordinary manually
assigned consumer. OffsetCommit v2 is the client's minimum accepted
version. OffsetFetch v2 provides a top-level coordinator error, which
v1 lacks. The default client accepts that version without requiring
stable transactional offset fetch.

Both offset requests accept an explicit topic and one or two
partition entries. Bloom validates the full frame before issuing
commands, folds results back into request order, and sends one
correlated reply. The two partition commands are applied separately
in request order. A failure may leave an earlier partition's
successful commit intact. Missing offsets return -1 on the wire and
the Java client exposes them as absent values. The coordinator
partition is fixed at Raft group 0. Raft applies control records
without advancing data offsets, and fetches fence through a current
term quorum. Gateway continuations expire or retire on disconnect.

This slice accepts generation -1 and an empty member ID. Other
identities return UNKNOWN_MEMBER_ID for each partition. It stores
offsets indefinitely, accepts empty or null commit metadata and
returns OFFSET_METADATA_TOO_LARGE for nonempty metadata. Fetching all
topics, stable transactional offset fetch, membership, subscribe and
rebalance remain outside the advertised manual-assignment scope.

## Test isolation

The previous failed local UDP bind was loopback port 51259. During
this pass `lsof -nP -iUDP:51259` reported `homed` bound to
`*:51259`. The Mac's ordinary and high ephemeral ranges start at
49152. The Bloom partition and legacy native Kafka fixtures now
probe blocks below that range, testing both TCP and UDP before
starting their processes. Probing narrows the race with external
processes between selection and bind. Native test Java subprocesses
use exec so the fixture's exit cleanup can reap them directly by PID.
No unrelated processes were stopped.

## Stock verification

The stock fixture committed 9 and 17 for inventory-a, then rewound
partition 0 to 5 with a later stock commitSync. Inventory-b committed
23 on partition 0. Its partition 1 stayed unset.
The offsets survived coordinator replacement, rejoin, and a cold
restart of all three coordinator replicas. The fixture also checks
member/generation rejection and a top-level NOT_COORDINATOR reply
on a non-coordinator listener. First stock Produce and exact Fetch
on each data partition still used offset zero.

The first full run passed the legacy native Kafka checks and passed
the prior UDP bind location. The separate Fetch budget fixture saw
partition leaders on distinct brokers during the medium case and
therefore issued single-partition Fetches. Record payloads and
offsets were exact. The assertion requiring a two-partition request
failed. The captured Metadata and request headers are in the evidence.
The fixture now checks both current Raft leaders before each budget
case and remaps its own gateways if they have split. The stock
consumer verifies co-location from Metadata, and the trace checker
confirms the first captured request carries both distinct partitions
before checking the combined byte cap. Split-leader requests continue
to use independent budgets.

[Stock wire results, fault checks, and gate evidence](evidence/bloom-manual-consumer-offsets/)

The final clean `KAFKA_VERIFY=1 ./dev verify` run exited 0 with
the stock rewind and verified shared-leader Fetch fixtures.

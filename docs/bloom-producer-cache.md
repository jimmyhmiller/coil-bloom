# Kafka 4.0 idempotent Produce in Bloom's page-cache profile

For the fixed two-partition topology, start every Raft member and Kafka
gateway with the trailing `page-cache` profile argument and set
`BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1` on all of them. This separate opt-in
adds InitProducerId v0 to the ordinary Kafka API ranges. Ordinary
page-cache listeners still omit it. Use the same profile across all
members. The tested deployment uses loopback on one Darwin boot.

## Durability and sequence contract

Term and vote still use synced persistence. Before any cached WAL
transaction, each cache-profile store durably records its Darwin boot
session, including the directory entry. Same-boot recovery verifies
the marker and restores and syncs the valid WAL before serving. The
store refuses a foreign marker in either startup profile.

The authoritative allocator remains partition zero. Allocations,
zero-record current-term barriers, and sequenced data use the replicated
page-cache log. Each fresh success follows both configured follower
confirmations plus the leader's local write, commit, and application.
Allocation and sequence state carry the same same-boot durability
contract as the data. Allocation and barrier entries consume no user
offsets. Producer sequence state derives from the immutable applied
batch, so same-boot recovery needs no separate sequence checkpoint.

A replacement leader can win with two members, but its current-term
barrier and fresh writes require all three. A sequenced request on the
replacement returns a retryable error until that barrier has applied.
An exact retry of an already applied batch returns the original
offset. The broker does not write another batch or require a second
commit of a historical record for that reply.

The healthy timed append path does not issue a per-batch data-log sync.
Synced election metadata, first marker creation, recovery, and filesystem
writeback are outside that claim. A physical reboot or loss of the
kernel's pages has no acknowledged-data recovery guarantee. A fenced
member cannot rejoin or vote and the remaining two cannot issue a new
all-three success. Keep the marker with its store.

## Verification

The raw Kafka fixture compares complete Kafka 4.0.0-generated batches
and original offsets. It runs both partitions, measures WAL sync
counters around healthy appends and an exact retry, replaces each
leader, checks that the replacement with an absent third member
returns no successful offset, and rejects a foreign-boot copy under
both profiles. After each former leader restarts in the same boot, the
fixture reads its recovered bytes directly. Exact retries then return
offset zero, and the next sequence and a new ID advance partition one's
offsets to 3 and 6. Stock Fetch reads the precise final ranges [0,3) and
[0,9).

A separate stock KafkaProducer run uses default idempotence and one
producer ID at epoch zero. It writes offsets [0,3) on each partition,
then continues at [3,6) after leader and broker replacement and same-boot
Raft rejoin. Stock consumers compare every value at [0,6) on each
partition. No steady-state performance comparison was measured.

Epoch changes, transactions, compression, sequence wrap, producer
expiration, and cross-boot recovery remain outside this slice. See the
[synced stock producer slice](bloom-producer-auto.md) for the protocol
scope and in-flight workload limits.

[Raw, recovery, reboot-fence, and sync transcript](evidence/bloom-producer-cache/raw.log) ·
[Stock producer transcript](evidence/bloom-producer-cache/stock.log)

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/producer-cache/verification.log)

[Default in-flight and lost-ack checks](bloom-producer-overlap.md) cover the page-cache opt-in.

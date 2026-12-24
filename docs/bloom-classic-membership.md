# Replicated classic group membership prerequisite

The synced Raft coordinator has an internal, opt-in membership path.
Start the coordinator replicas with both `BLOOM_GROUP_LOOKUP=1` and
`BLOOM_GROUP_MEMBERSHIP=1`. The existing fixed shard maps all group
keys to Raft group 0. The replica judges proposals against that group's
latest applied membership entry. It requires a current-term barrier
and an applied tail before admitting a new command.

Each group has at most one active member. The first Join transition
starts generation 1 and identifies that member as the assignment
leader. A rejoin by the owner advances the generation and returns to
the joined phase. Sync in that generation validates and records the
assignment submitted by the owner. The supported assignment is the
ConsumerProtocol encoding versions 0 through 3 for topic `bloom`,
partitions 0 and 1 in that order, with empty or null user data. The
stock Kafka 4.0 RangeAssignor and serializer generate the fixture's
version-3 assignment bytes. A synced generation accepts a
repeat of the same assignment. It rejects a heartbeat before Sync,
a different owner, and a stale generation. Explicit Leave makes the
group vacant while preserving its generation so the next Join advances
it. Separate group keys have independent generations.

Join, Sync and Leave are ordinary zero-record synced Raft entries.
A heartbeat writes a current-term quorum fence with zero records. It
does not replace the saved membership row. Success is emitted after
application in the admitting term. An isolated former leader therefore
cannot acknowledge a heartbeat. These operations consume journal indexes
without advancing Kafka data offsets. The internal implementation probes
the journal on demand and writes a journal entry for each successful
heartbeat. It has no session expiry timer.

The internal request key contains big-endian 16-bit group and member
lengths, a 32-bit positive generation, and the group and member bytes.
Sync appends the assignment bytes. The test fixture uses the actual Raft
datagram path, and the stock Java client checks the independent Kafka
data plane. It exercises a competing member, stale generations,
generation advancement, explicit leave, isolation between group keys,
an isolated leader, leader replacement, and a cold coordinator restart.

## Wire boundary

The pinned Kafka 4.0 client supports classic JoinGroup from v2, SyncGroup
from v0, and Heartbeat from v0. JoinGroup v2 carries session and rebalance
timeouts and an ordered list of protocol names with subscription metadata.
Its reply carries the chosen protocol, generation, member ID, leader ID,
and membership metadata for the leader. SyncGroup v0 carries that
generation and member ID along with the leader's assignment array.
Heartbeat v0 carries the group, member and generation.

These wire APIs remain unadvertised. The internal fixture supplies
candidate member IDs and generations. A stock subscription still needs
gateway handling for protocol selection and subscription metadata, member
ID issuance, session timeouts, client assignment transport, and heartbeat
routing. Member OffsetCommit remains unsupported. The current
OffsetCommit and OffsetFetch path still supports manual assignment.
Stock subscribe and poll with a group assignment, member commit, lease
recovery, and multi-member rebalance have not been verified.

```sh
./tools/check-bloom-kafka-partitions.sh "$verification_output" "$kafka_home" group-membership
```

## Debug replay

The enlarged generated election evaluation exposed an ARM64
conditional-branch displacement failure. Instruction stepping showed
a `cbz` in the generated tick jumping outside the executable image.
The Bloom reader now emits groups of rules as ordinary Coil helpers
in large fixed-point loops. Each round retains the same rule order,
merge point, and termination check. Debug and release election replay
outputs match each other and the earlier pre-membership debug replay
byte for byte. No performance comparison was run for the code-generation
change.

[Membership, recovery, and replay evidence](evidence/bloom-classic-membership/)

The final `KAFKA_VERIFY=1 ./dev verify` run exited 0 with the
stock-generated assignment and membership recovery fixture.

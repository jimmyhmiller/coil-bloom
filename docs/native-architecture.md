# Native declarative protocol architecture

[AGENTS.md](../AGENTS.md) records the production boundary. The first native
slice was inbound Raft RequestVote. The [three-process native path](native-raft.md)
now covers autonomous elections, AppendEntries, application and failover for a
bounded log of integer entries and byte batches. The Python cluster and Kafka gateway remain runnable
reference implementations.

## Where decisions live today

| Surface | Current owner and scope |
| --- | --- |
| Custom lattice declarations and finite laws | [Bloom reader](../src/reader.coil) AOT-compiles finite tables and validates their laws. |
| Existing bounded fault search | [Ground reader](../rules/reader.coil) lowers positive grounded programs; [rules/search.py](../rules/search.py) searches and replays their lineage in the bounded test domain. |
| Native three-process Raft | [cluster.flow](../native/cluster.flow) owns elections, voting, deadlines, replication, conflict handling, commit and visibility. [The Coil executor](../native/cluster-runtime.coil) runs effects. |
| Standalone native RequestVote fixture | [vote.flow](../native/vote.flow) owns fixed-member validation, terms, log freshness, vote eligibility, demotion, state installation, when to request disk persistence, when to reply, and the violation rules. [runtime.coil](../native/runtime.coil) runs the socket and effects. |
| Native Kafka listener | [kafka.flow](../native/kafka.flow) owns API negotiation, request admission, leader and ISR observation, committed reads, and reply policy. [Coil](../native/kafka-runtime.coil) handles socket workers and typed RPCs. |
| Reference election | [election/vote.coil](../election/vote.coil) computes the vote and term in imperative Coil. [raft/node.py](../raft/node.py) owns role, persisted self-votes, vote sets, quorum recognition, and stepdown on higher terms. |
| Reference time and network | [raft/runtime.py](../raft/runtime.py) owns deadlines, heartbeat and peer scheduling, request correlation, retry timing, and the handling of obsolete completions. |
| Reference AppendEntries and application | [raft/core.coil](../raft/core.coil) computes prefix matching, conflict handling, and the follower commit cap. [raft/commit.rules](../raft/commit.rules) defines majority and current-term eligibility. Coil searches for the highest eligible index. [raft/node.py](../raft/node.py) manages replication positions, advancement and application, and the acknowledgement fence. [raft/storage.py](../raft/storage.py) owns frame validation, stable storage and recovery. |
| Reference partition | [raft/partition.py](../raft/partition.py) maps Raft indexes to client offsets, confirms an applied token and supplies the read fence. [raft/node.py](../raft/node.py) caps visibility using commit and stable replica matches. |
| Reference Kafka gateway | [server.py](../kafka_gateway/server.py) owns leader and ISR selection, request capability checks, required replica capture, Kafka error mapping and retry responses. [codec.py](../kafka_gateway/codec.py) handles record/wire encoding and current batch restrictions. The [stock Java fixture](../kafka_gateway/StockClient.java) configures a real Kafka 4.0.0 producer with idempotence disabled, retries 0, acks all, in-flight 1, no compression, 1 ms linger, and a 66,600-byte batch setting. |

## Guest declarations and effects

[`native.reader`](../native/reader.coil) registers `.flow` via lang-kit.
The reader resolves relation and column names and emits ordinary Coil
structs, relational joins and set insertion. A `state` declaration names
one or more key columns and the generated caller checks uniqueness at a tick.
Inputs, effects, and violations each have named, statically typed row structs.
The first scalar domain is signed 64-bit integers. Variables bind by joining
positive relation rows and repeated variables constrain equality. A negated
relation must have all its variables bound, and is read only after its
producers finish. Numeric comparisons are built in. Distinct rules union
their results. The reader checks arity, binding, dependency cycles and key
declarations with guest spans. This is an acyclic per-tick fragment with
stratified absence. Recursive fixed points, lattice-valued columns, indexed
evaluation and shared scheduling across protocol modules remain future work.

In the earlier standalone RequestVote fixture, one listener serializes requests. The first tick sees the resident node
snapshot, request ticket, target node, configured members and no disk
completion. Join keys ensure that state and request belong to the same node.
The guest can emit `save`, `install`, `reply` or `reject`. If hard state changes,
the runtime can only proceed by executing the `save` intent and evaluating the
same tick inputs alongside a `synced(ticket,id,term,vote)` completion. A wrong
ticket, node or proposed vote does not unlock the reply. A higher term
demotes the node to follower even if the new candidate is denied for a stale
log. The production binary starts in follower role on every boot. A test
entry point can seed another role to exercise demotion over the wire.

[`disk.coil`](../native/disk.coil) uses a per-directory writer lock, writes a
replacement hard-state file, syncs the file, renames it, and syncs the parent
directory before reporting success. A failed storage operation emits no
completion and stops the process. The guest stages term/vote and role together
at the transition boundary. The actor checks effect cardinality and identity,
updates its resident row, and sends the guest reply. The storage completion,
serialized execution, and validity of the supplied local log tail are trusted.
The standalone fixture takes an immutable log tail from startup. The live native cluster derives its tail from the recovered and updated log. Request validation implements the
fixed-membership RequestVote and log freshness rules of Raft §§5.1–5.2 and
§5.4.1. [Raft paper](https://raft.github.io/raft.pdf)

## Running and verification

```sh
KAFKA_VERIFY=1 ./dev verify
python3 native/check.py BUILD/native-node BUILD/native-seeded BUILD/native-crash \
  --benchmark BUILD/native-vote-benchmark.json
```

The verifier prints the actual `BUILD` path. Its release pipeline checks that
the native listener's emitted IR contains no traced evaluator or provenance
format strings. The compiled diagnostics evaluator lists all generated
grounded derivations, including alternative rules that derive the same row.
[The comparison fixture](../native/inspect.coil) checks all typed effects
against the plain evaluator across two node keys and wrong and correct
completion facts. The malformed guest test checks a source span.

[The deterministic TCP schedule](../native/schedule.json) checks stale terms,
denial for a different candidate, demotion even when a newer candidate's log is
stale, retry, invalid input, and hard-state contents. A separate binary exits
after both syncs and before delivering the completion to the guest. On restart
the normal binary reads the persisted vote, rejects a conflicting candidate,
and grants the retry from the original candidate. The test also makes the
staging path unavailable and requires no response with the earlier hard state
intact. A test-only guest mutation drops the disk-completion premise. The guest
violation rule catches the early reply and the native adapter stops before
either sending it or changing disk.

The local transport accepts four signed big-endian 64-bit words (request term,
candidate ID, last log term, last log index) and responds with three (resident
term, granted flag, installed role). Invalid guest requests close the connection.
Each loopback connection carries one request. The hard-state file
`hard-state.bin` holds two big-endian words (term, vote; -1 means no vote) in a
pre-provisioned working directory. This wire and file format stage the native
slice. The legacy cluster continues to use its own protocol and journal.

The checks establish specific effects and replies under the exercised facts and
process/disk faults. They do not establish a general refinement theorem,
reachable-state election safety, survival of a host reboot or power loss, or
Molly-style bounded fault search for this new reader. Provenance here is
grounded rule-instance evidence. The separate ground fault campaign still runs.
See the primary descriptions of [Datalog provenance](https://souffle-lang.github.io/provenance)
and [Molly's bounded search](https://people.ucsc.edu/~palvaro/molly.pdf).

## Native RequestVote timing

A serial localhost run on the M2 Max opened one TCP connection per request.
The client checked every response. Each mode had 100 warmup requests. The
latencies include connection setup and the full reply.

| RequestVote workload | Samples | Requests/s | p50 | p99 | Server CPU with warmup |
| --- | ---: | ---: | ---: | ---: | ---: |
| Unchanged hard state | 1,500 | 11,334 | 61 µs | 255 µs | 0.028 s |
| Changed hard state, file and directory sync | 500 | 2,749 | 321 µs | 794 µs | 0.146 s |

The changed-state path completed two sync calls per timed request by its
execution contract. The unchanged-state path completed zero. This measures
the synchronous RequestVote control path on one node. [Raw timings](evidence/native-vote/benchmark.json.gz),
[environment](evidence/native-vote/environment.txt),
[verification log](evidence/native-vote/verify.txt),
[TCP replay](evidence/native-vote/replay.json),
[grounded lineage](evidence/native-vote/lineage.txt),
[Kafka reference run](evidence/native-vote/kafka-reference.json).

## Next native boundaries

The [native Kafka listener](native-kafka.md) serves one preconfigured
partition. [Native idempotence](native-idempotence.md) allocates producer IDs
and matches exact retained sequence ranges in the committed Raft log. A
current-term fence precedes duplicate decisions after failover and restart.
Producer expiry, epoch changes, transactions, and multi-partition guarantees
remain open.
[Raft §8](https://raft.github.io/raft.pdf),
[Kafka InitProducerId 4.0.0](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/InitProducerIdRequest.json).

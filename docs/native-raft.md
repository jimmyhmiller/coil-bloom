# Native declarative Raft

Three local Coil executables elect a leader, exchange heartbeats and replicate a
bounded log. The [native byte path](native-bytes.md) now uses this cluster and
replaces the first integer fixture's whole-image journal. [cluster.flow](../native/cluster.flow) owns the live transitions.
It selects election deadlines and retries, determines vote and leader
eligibility, validates predecessor and entry identities, advances replication
positions, and chooses committed prefixes and client responses. It also restores
a follower from durable facts. The earlier standalone native voter remains a
fixture. The Python cluster remains a reference.

## Run on loopback

```sh
PYTHON=/no-python ./dev native
KAFKA_VERIFY=1 ./dev verify
```

The first command builds and tests the native cluster with shell, Coil, and
ripgrep. The second also checks the earlier language and Python reference
workflows, including the optional stock Kafka fixture. Both print the output
directory. Native tests launch each node with an empty environment and
`PATH=/nonexistent`.

For a manual launch, set `build` to the absolute output directory printed
by the verifier and run in a shell.

```sh
disks=$(mktemp -d)
ports=(42810 42811 42812)
for id in 0 1 2; do
  mkdir "$disks/$id"
  (cd "$disks/$id" && "$build/native-raftctl" init &&
    exec "$build/native-raft" "$id" "${ports[@]}") > "$disks/$id.log" 2>&1 &
done
"$build/native-raftctl" request 42810 6 -1 0 0 0 0 0 0
```

Use unused ports and the same peer list on each node. Shell jobs can be stopped
from the launching shell. Stop a node before running `native-raftctl inspect`
in its disk directory. `init` refuses an existing image.

## Runtime, effects, and acknowledgements

The [reader](../native/reader.coil) adds scalar bindings such as
`next := predecessor + 1` and `jitter := sample % 180`. Operands must already
be bound or literals. Bindings introduce a fresh variable, use signed i64 Coil
arithmetic, and record their grounded inputs in the traced build. The same
reader supplies typed relations, key checks, joins, and acyclic stratified
absence. There is no protocol-specific lowering.

The [executor](../native/cluster-runtime.coil) serializes one event per process.
It injects monotonic time, entropy, membership and decoded frames as facts.
Guest rules select randomized deadlines of 240–419 ms and a 40 ms heartbeat
interval. The real loop polls its listener and offers ticks. The replay adapter
substitutes a caller-controlled clock and entropy. Both use the same effect
executor and guest module.

- A `persist` intent names the retained prefix, optional next entry, resulting
  term and vote, and the current event ticket. The [storage adapter](../native/cluster-store.coil)
  writes a sequential checksummed log edit. The [hard-state mechanism](../native/disk.coil)
  writes and syncs staging, renames it, then syncs the directory. Only
  afterwards does the executor supply a `synced(ticket)` fact to the guest.
  A failed operation exits without supplying a completion. Restart recovers
  the durable image and the guest resets volatile role and commit knowledge.
- A vote request is sent after the candidate has durably voted for itself.
  Vote replies and AppendEntries replies that require a write follow that
  write's completion. A leader advances commit by counting its own durable
  prefix and a distinct follower's matching prefix. The guest picks the
  highest eligible index in its current term. A follower caps received
  commit at the endpoint matched by that RPC. The identity state machine
  makes the applied integer prefix readable by advancing one local frontier.
  [Raft §§5.2–5.4](https://raft.github.io/raft.pdf)
- Client append returns a local durable acceptance token. Replication or
  commitment may still be pending. The local read returns a value only
  through the applied frontier. A follower can be behind. A replacement
  leader advances its old-term prefix after a current-term entry reaches
  quorum. The slice does not add a leader no-op or a read barrier.

## Framing

The [mechanism](../native/cluster-net.coil) uses one loopback TCP connection
per frame and a bounded frame read. Peer replies travel as independent
messages. The frame consists of eight big-endian signed i64 words
`kind from term a b c d e`. Peer IDs are trusted cluster configuration.
Client requests supply `from=-1` and `term=0`.

| Kind | Client request | Response code |
| --- | --- | --- |
| 5 | Append the integer in `a` | 1 durable local acceptance, 2 not leader, 3 capacity reached |
| 6 | Status with `a=0`, or leader's replication position for peer `a-1` | 0 status, 6 progress |
| 7 | Read the one-based applied index in `a` | 4 visible, 5 unavailable |

Responses contain `code term role leader commit last value`. For code 6,
the last two fields report the peer's matched and next indexes. Role values
are follower 0, candidate 1, leader 2. A leader ID of -1 is unknown. The
serial actor owns its files and uses a fixed set of three voters. The
sequential journal holds up to 4,096 retained integer entries or byte batches.
Recovery assumes the filesystem preserves the bytes confirmed by sync.

## Evidence and limits

The [live test](../native/cluster-check.sh) elects a leader and commits an
entry, then shuts down both followers. The isolated leader durably accepts
another value while the read stays unavailable. After the old leader is
killed, the other two elect a replacement and commit a different value at
that index. Rejoining the old node replaces its suffix. The crash fixture
exits after sync and before reply, and the replacement's progress shows it
has received no matching success for that write. The normal node restarts,
catches up, and all three return the same applied values.

The same native actor runs a controlled three-process replay of Raft
§5.4.2. The new leader backs up after a predecessor mismatch, gets an older
entry onto a majority, and keeps it invisible. A stale term-1 commit message
does not advance the follower. When a term-2 entry reaches a majority, both
entries become visible. Plain and traced builds produce identical client
observations in this schedule. The normal emitted IR contains no lineage
evaluator. Removing the current-term premise in a temporary copy trips the
guest apply invariant. These are bounded observations over real process I/O.
They leave general election safety, linearizability, liveness, and filesystem
power-loss behavior unproven.
[Verify log](evidence/native-raft/verify.txt),
[live run](evidence/native-raft/live.txt),
[replay](evidence/native-raft/replay.txt),
[lineage](evidence/native-raft/lineage.txt.gz),
[mutation](evidence/native-raft/mutation.txt).

The [native Kafka listener](native-kafka.md) runs Produce and Fetch for one
static partition. The [producer idempotence slice](native-idempotence.md)
adds durable producer allocation and committed sequence history.

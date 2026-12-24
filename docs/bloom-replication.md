# Three-node Raft log replication in Bloom

The [byte-batch milestone](bloom-batch-log.md) extends the same program
with byte payloads and offset ranges and moves its persistence to a sequential
transaction log. This page preserves the original scalar milestone and evidence.

[The Bloom program](../fixtures/bud/election.bloom) includes the
`ReplicatedLog` module in its election class. The same AOT-compiled program
runs on all three nodes and in deterministic replay. The Coil launcher
seeds the three member addresses and supplies the existing filesystem,
UDP tuple codec, clock, and completion ticks. AppendEntries, log repair,
commit, application, and client response policy are Bloom rules.
[Raft Figure 2 and §§5.3–5.4](https://raft.github.io/raft.pdf).

- RequestVote uses the last index and term from the durable journal. A
  newly elected leader starts each remote `next_idx` at the local tail
  plus one, and `matched` at zero. It sends an empty AppendEntries on
  election. On each eligible 25 ms pulse it sends one entry or an empty
  probe per follower. A negative result can back up one position only if
  it describes the current predecessor and does not pass the confirmed
  prefix. Positive results raise `matched` monotonically. Results from old
  terms cannot update the routes. New leader terms reinitialize routes.
- A follower rejects older terms or an absent or wrong-term predecessor.
  It persists a higher term before responding, even if the prefix fails
  validation. An exact repeated entry needs no new log write. An entry
  with a different term replaces the conflicting suffix in one filesystem
  transaction, using the generic `persist_delete` effect, and replies
  after the successful `entry_stored` receipt. A rewrite cannot remove an
  index at or below the follower's durable commit index.
- The leader finds the highest current-term index confirmed by two
  distinct members, counting its own durable row. It may then commit
  that index and its preceding prefix. A follower raises its commit
  index at most to the last index verified by that AppendEntries.
  Application persists a copy of each committed integer row, one per
  eligible pulse, in ascending index order. The next index is derived
  from the durable applied relation, including after restart.
- `client_append(addr, reply_to, request, value)` returns
  `client_reply(reply_to, request, idx, entry_term, value, ok)`. Success
  requires an application receipt matching the pending client request
  and an active leader in that entry's term. Local append, remote
  replication, and commit before apply do not produce success. A
  nonleader, a full journal, or a known local write failure can return
  `ok=0`. A request can time out with an unknown result. The
  `client_read` diagnostic reports local tail, commit, and applied indices
  and the term/value of a specified applied index. Entry term zero
  denotes an absent application.

Durable term, vote, journal, commit index, and applied rows share a
checksummed image. Each transaction writes and syncs a staging file,
renames it into place, and syncs the directory before reporting success.
A known pre-publication failure preserves the old image. An uncertain
publication stops the daemon. A client success covers two synced
journal copies, plus a synced commit index and application on the
responding leader, under the local filesystem sync contract. The
tests cover process kills and explicitly injected filesystem failures
in the generic durability fixtures. Physical power loss is untested.
[Durability contract](bloom-durability.md).

## Run the checks

```sh
PYTHON=/no-python ./dev bloom
```

The gate prints its output directory. The live test can also use the
binaries in that directory directly.

```sh
tools/check-bloom-election.sh "$checked"
```

The live script commits and applies index 1 on all three processes,
stops both followers to isolate the leader, and verifies that two
locally stored writes time out without success. It kills the isolated
leader and restarts both followers on their existing stores. They
elect a replacement and apply a different value at index 2. The old
leader rejoins, loses its divergent indices 2 and 3, and applies the
replacement prefix. The script restarts it a second time to check the
repaired disk image. It then kills only the replacement and tests a
new append with the two remaining processes. Children run with an empty
environment and an unusable PATH.
[Live script](../tools/check-bloom-election.sh),
[live transcript](evidence/bloom-replication/bloom-election-live.txt).

The deterministic replay uses the same clock scheduler, typed packet
decoder, three synced directories, and compiled guest. Term 1 puts
index 1 on A and B, withholds the success from A, then elects B in
term 2. B obtains a term-2 replica result for the term-1 entry from C,
which gives it a majority at index 1 without deciding commit.
A real result for a new term-2 entry at index 2 lets B commit both.
Replay checks duplicate success, a late negative result, a stale
AppendEntries, an injected old-term success, application order,
client success timing, and restart. Debug, release and a repeated
release must produce the same transcript. The terminal guard
mutation removes the current-term condition from the guest rule and
must fail at the older-term-majority observation with exit 67.
[Replay schedule](../src/bud-replication-replay.coil),
[replay transcript](evidence/bloom-replication/bloom-replication-replay.txt),
[mutation transcript](evidence/bloom-replication/bloom-replication-without-term-guard.txt),
[complete gate output](evidence/bloom-replication/verify.txt).

## Limits

Exactly three fixed, correctly configured members, trusted loopback
UDP, one integer per entry, 256 positive log indices, a 256 KiB complete
image, and a 30-second daemon fixture lifetime. Election deadlines
are 160–319 ms. Packet and completion ticks can take precedence over
coincident pulses, so progress needs quiet pulses and timely
communication and storage on a majority. Term arithmetic is finite.
This change extends the durable schema and expects initialized
directories for the new schema. There is no image migration.

Client request IDs correlate replies. There is no retry deduplication,
exactly-once API, linearizable read protocol, membership change,
compaction/snapshot installation, or leader no-op. An older-term prefix
can wait for a current-term client write. This work provides executable
trace evidence over the schedules above. General Raft safety and
liveness, language-level provenance for these rules, and performance
remain unmeasured by this gate.

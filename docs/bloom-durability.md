# Durable relation effects in Bloom

This page describes the snapshot backend for scalar-only guest schemas.
Durable schemas containing bytes use the [synced sequential backend](bloom-batch-log.md)
with the same guest `persist` and receipt semantics.

The regular `state`, `bloom`, joins, and staged operators follow the pinned
Bud reference. Bud documents a storage-backed `sync` collection. The
`durable`, `persist` and `persist_delete` declarations here are a generic extension
for typed upserts, exact deletion, atomic batches and explicit completion facts. They use the
same `.bloom` reader and AOT compiler as the channel and lattice fixtures.
[Bud reference, pinned revision](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/docs/cheat.md#sync),
[BloomL](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/EECS-2012-167.html).

```ruby
state do
  durable :items, [:name => :text] => [:value => :text]
  persist :save, :items => :saved
  persist_delete :remove_item, :items => :removed_item
end
```

- `items` is a keyed read-only collection from the guest's perspective.
  `save <~ ...` emits tuples in the order `token, name, value`. The
  token is an `i64`, unique within the effect collection for that tick.
  The target's remaining fields are checked against its declared
  `i64`, `text`, and `time` types.
- `saved` is an ordinary read-only scratch input with
  `token, name, value, ok`. A success `ok == 1` means the whole tick's
  write batch committed. A known pre-publication failure `ok == 0`
  identifies that attempt and its proposed tuple. The values in a failure
  completion are the proposal. Guest rules can join the token and tuple
  fields and inspect `ok` before deriving a reply.
- `remove_item <~ ...` emits the token and full existing tuple. Exact
  deletes operate as set difference, so a missing tuple has no effect.
  The token and target key identify each removal and receipt, allowing
  several rows to be removed atomically under one token.
- The optional typed `channel` form uses the same column declarations,
  with exactly one `@location` column of type `text`. The generic packet
  decoder checks types before it admits a row. A wire message cannot
  inject a persistence completion. The compiler rejects direct durable
  writes, scripted completion writes and effects aimed at ordinary tables.
- Projection and binary-join guards accept `&&`, `||`, and grouping.
  Conjunction binds tighter. The compiler emits short-circuit Coil
  expressions. This supports conjunctive matching and lexicographic
  comparisons in guest rules without moving decisions into the runtime.

## Persistence and execution contract

A launcher explicitly initializes a new directory, creating a synced
empty image with the compiled durable schemas. The normal launcher
requires a valid existing image. Its lock excludes a second writer.
Opening a missing, corrupt, or incompatible image fails before network
service starts. The runtime validates version, table schema and order,
types, row bounds, key uniqueness, trailing bytes, and a CRC32C checksum.
Initialization and recovery are separate operations. The working
directory is private to this process and has been provisioned beforehand.

After a successful guest tick, the launcher groups every effect in
that tick into one transaction. On a separate copy it removes exact
tuples before replacing records by key. Conflicting replacements for the
same key reject the full batch.
The driver writes and syncs a staging file, atomically renames it over
the live image, and syncs the directory. Only then does it install the
new relations and queue success facts for the next guest tick. For an
error before rename it queues failure facts and leaves the old state
visible. An error during rename or the subsequent directory sync is uncertain.
The process stops without publishing either outcome. Restart reads and
validates whichever committed image the filesystem supplies.

The durable launcher services one incoming datagram per event tick
and processes its completion ticks before reading another. A single
event may still emit a batch spanning many tables. A guest that sends
during the effect tick can bypass its own response fence. The example
rules encode and test the fence explicitly. Tokens and completion
queues are volatile. A process can crash after publication and before
its caller sees a reply. Guest retry policy must handle that ambiguity.

This implementation uses complete snapshots and a single writer. It
bounds each relation to 256 rows, the encoded image to 256 KiB, and
durable tuples to 30 fields. Schema migration and incremental log
storage remain open. The durability claim uses the OS file and directory `fsync`
contract on a local filesystem supporting atomic rename. The tests
exercise abrupt process kills and actual filesystem errors. They do
not exercise disk power loss.

## Executable evidence

```sh
PYTHON=/no-python ./dev bloom
# Set checked to the check directory the verifier prints.
checked="$PWD/build/check.EXAMPLE"
rerun=$(mktemp -d "$PWD/build/durable-rerun.XXXXXXXX")
cp "$checked"/bloom-net "$checked"/bloom-durable-node "$checked"/bloom-vote-node "$rerun/"
tools/check-bloom-durability.sh "$rerun"
tools/check-bloom-vote.sh "$rerun"
```

The scripts expect a fresh work area for their generated image and log
directories. The integrated gate builds everything, runs the children
without a usable PATH, and prints the actual build directory. The two
cut points are hooks in the generic file publisher. The fixture installs
the hook that prints a phase marker and waits for the test's SIGKILL.

[DurablePairs](../fixtures/bud/durable.bloom) matches two receipts for
one logical update in guest rules. [The receipt check](../src/bud-receipts-check.coil)
injects a wrong token, wrong value, and missing partner with the same
compiled program. Each withholds a success reply. The live harness
verifies the old pair after a kill before rename and the new pair
after a kill after directory sync. Both clients time out without
receiving a false success. A staging-directory collision gives a
failure completion, and both tables retain their prior values.
A conflicting replacement batch also leaves both tables intact.
An actual retry succeeds. Startup tests cover missing, malformed and
wrong-schema images and the single-writer lock.
[Durability transcript](evidence/bloom-durable/bloom-durability.txt).

[RequestVote](../fixtures/bud/request-vote.bloom) runs in a native
process with a fixed membership and local log tail. Its rules check
term, eligibility, and lexicographic log freshness. Every grant waits
for a matching successful storage completion. A higher-term denial
also persists the new term and clears the vote before answering. The
test drives real typed UDP requests, rejects malformed datagrams and
unknown candidates, withholds a grant on I/O failure and restarts across
a stored denial, a stored vote, and a higher-term grant. The host
only instantiates the compiled program and runs generic storage,
clock, and network mechanisms. [Vote transcript](evidence/bloom-durable/bloom-votes.txt),
[Raft Figure 2 and §5.4.1](https://raft.github.io/raft.pdf).

This RequestVote slice uses a fixture-provisioned tail and trusted
loopback. The [three-node election milestone](bloom-election.md) adds timers,
candidate and leader transitions and failover. The [replication milestone](bloom-replication.md)
uses a recovered journal, AppendEntries and quorum commit. Full BloomL custom lattices, compiled
rule provenance and fault-search integration remain compiler
requirements. [Full compiler checklist](bloom-compiler.md).

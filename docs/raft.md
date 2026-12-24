# Three-process Raft replication

This page documents the reference implementation. See the
[native declarative architecture](native-architecture.md) for the production migration.

Three fixed members run as separate processes, each with a loopback TCP socket and
its own disk directory. The default mode elects a leader, sends idle heartbeats,
replicates pending log entries and publishes the commit frontier. A replacement
can win after the leader dies, accept a new command and catch up the old process
when it restarts. The [client](../raft/client.py) submits once and observes when
its accepted index/term token has been applied.

## Guest rules and runtime boundary

For one candidate index, [commit.rules](../raft/commit.rules) derives majority from all
three two-member combinations. Eligibility also requires evidence that the index is
from the leader's current term. The lang-kit reader compiles those rules to ordinary
Coil. For each candidate, the [Coil kernel](../raft/core.coil) binds three facts to the
leader's exact matching endpoints and binds the term fact to the entry's original term.
It selects the highest eligible index. The prefix through that index becomes committed.

The same Coil kernel checks AppendEntries terms and predecessor index/term, compares
overlapping entries, and returns a suffix replacement plan without mutating storage.
A heartbeat can confirm only through its predecessor. The follower caps newly learned
commit at the endpoint of that request. Conflicting uncommitted entries can be replaced.
An attempt to overwrite a committed entry, or to change a command at the same index
and term, is rejected. A leader retries a missing predecessor with a smaller next index
and counts only successes for the corresponding request endpoint. It steps down after
a higher-term request or reply. Votes use the existing compiled Coil decision kernel.

The [node adapter](../raft/node.py) owns the live role, serializes state transitions,
interprets the storage plan, and applies integer or byte commands. On receipt of a newer
term it persists the change before responding. The [scheduler and transport](../raft/runtime.py)
use asynchronous TCP so inbound votes and heartbeats can proceed while outbound RPCs
wait. There is one current request per peer. Ticket and term checks prevent a late or
duplicate completion from contributing an obsolete vote or log match. A higher
term learned from a response still causes stepdown. Peer identity relies on the
trusted local address configuration, without cryptographic authentication.

Live mode draws election timeouts from 220–380 ms, sends idle heartbeats every 40 ms,
and gives each outbound RPC up to 150 ms. A 4 ms event-loop pump services due work.
An accepted client command or a newer commit frontier makes replication due immediately
at the next pump. Journal and hard-state syncs block the node's event loop. The
correctness-stage path caps the log at 131,072 entries and batches at 64 entries per RPC.
The in-memory log is copied into the native call representation.

## Persistence and client observations

- The term and vote are persisted together using the existing temporary file, file
  sync, atomic rename and directory sync. A newly observed term is saved before
  the node replies to a valid higher-term AppendEntries RPC, even if the prefix mismatches.
- The [journal](../raft/storage.py) writes checksummed integer and bounded byte frames through the
  same buffered Coil transfer module as the segment benchmark. It syncs the file
  after writing or replacing a suffix and before acknowledging that write. Recovery
  refuses missing, partial, or invalid frames. A suffix replacement can fail partway.
  The node stops without reporting success if a disk operation fails.
- Client `submit` returns an **accepted** index/term token after one node's file sync.
  It can still be pending or replaced. An AppendEntries success reports storage and
  exact matching through its acknowledged endpoint. A leader counts that evidence
  to commit once the current-term guest rule holds. `status` reports **applied** only
  after local application, and `fetch` reports the local applied prefix. Reads can
  be stale. A newly elected leader without a current-term commit may need a new client
  command to re-establish its committed frontier. The client polls the original address
  and returns the accepted token if it cannot confirm application. If the submission
  reply is lost, the outcome is unknown. Neither case triggers a resubmit. The interface
  has no linearizable read barrier or client deduplication.
- The local applied list and known commit frontier are in memory. A restart reads the
  log and hard state, then waits for commit publication before exposing any values.
  Reapplying this deterministic, in-memory list after restart has no external side effects.

The tests kill and restart processes with their files in place. The file operations rely
on the operating system and storage contract. Restart evidence covers process failure
with the same kernel and storage, with no test of host reboot, corrupted storage, or
power loss. [Storage contract](storage.md)

## Verification and replay

`./dev verify` runs the same native library and server with and without tracing
for the deterministic schedules. It also runs a wall-clock cluster. The normal path allocates no trace queue and executes no event
construction or output. In trace mode, events distinguish persisted acceptance,
leader-observed replica matches, commit-frontier advances, and application. At each
scheduled action the driver collects events from the three nodes. It checks per-boot
commit and application order, requires each application to have the matching commit,
and fails if any two applications disagree on the term/command identity at an index.
It also compares all client replies from both runs.

- [Raft §5.4.2 schedule](../raft/schedules/section-5.4.2.json) has 24 steps. A term-1 entry
  survives the leader's process crash. The elected term-2 leader stores it on a majority
  and still returns `pending`, with an empty applied prefix. Replicating the next
  term-2 entry to a majority commits and applies both. A heartbeat publishes commit
  to the up-to-date follower. A third process catches up in a batch, and a killed
  follower recovers the same entries and reapplies them after commit publication.
- [Conflicting suffix schedule](../raft/schedules/conflict.json) has 14 steps. A newer
  leader replaces a former leader's uncommitted value. The client sees only the
  winning value. The schedule also checks stale AppendEntries and rejection of an
  impossible same-term collision at an applied index.
- The verifier builds a temporary mutation of the guest rule only, deleting
  `current(index)` from eligibility. The ordinary client check then sees the
  term-1 value applied immediately after its majority. The regression rejects it.
  An independent audit test also injects conflicting applications and checks rejection.

The 27-step [autonomous replay](../raft/schedules/autonomous.json) supplies logical
ticks to the same driver used in live mode. It relays each surviving peer RPC over
TCP and injects completion at the sender. The schedule drops both directions to
the isolated leader and delays a term-1 reply until after healing. The old leader
locally accepts value 99 while isolated. The replacement advances the term, applies
23, and repairs the old node's suffix. All three return `[17, 23]` and the isolated
token returns `replaced`. Plain and traced runs produce identical wire observations.

The wall-clock run allows an idle period longer than the maximum election timeout,
appends 101, kills the elected leader, waits for the peers to elect a replacement,
and appends 202. The old process restarts on the same address and storage and learns
the winning prefix from the new leader. The client observes `[101, 202]` on all
three nodes. Outside of selecting the process to kill and starting it again, the
test does not issue manual election or replication commands.

Run the verifier or replay an individual schedule using the libraries in its output
directory. A live client can submit to a known local leader port.

```sh
./dev verify
python3 -m raft.autonomous "$out/vote" "$out/raft-core"
python3 -m raft.check "$out/vote" "$out/raft-core" --schedule raft/schedules/section-5.4.2.json
python3 -m raft.client "$leader_port" 42
```

[Autonomous verification log](evidence/raft-autonomous-verify.txt)
[Autonomous timed and live traces](evidence/raft-autonomous-replay.json)
[Previous AppendEntries trace](evidence/raft-replay.json)
[Raft paper, §§5.2–5.4](https://raft.github.io/raft.pdf)

## Strict-sync baseline

On the Apple M2 Max, use the live mode with tracing disabled. The workload uses
one client, one command in flight and three TCP processes on the same Mac. Each
8-byte command is measured from before submission to observing its application,
including TCP handling, log file sync and 1 ms status polling. Each trial warms
up with 16 commands, then times 256. The driver checks the final prefix on all
three nodes after the measured window. Throughput counts applied commands on the
leader. Payload MiB/s counts only the eight user bytes. The experiment does not
sample system calls or isolate physical disk latency.

```sh
for trial in 1 2 3; do
  python3 -m raft.autonomous "$out/vote" "$out/raft-core" --baseline 256 > "trial-$trial.json"
done
```

| Trial | Applied commands/s | Client p50 ms | Client p99 ms | Payload MiB/s |
| --- | ---: | ---: | ---: | ---: |
| trial-1 | 236.80 | 4.35 | 6.02 | 0.001807 |
| trial-2 | 235.04 | 4.36 | 6.42 | 0.001793 |
| trial-3 | 235.67 | 4.30 | 6.07 | 0.001798 |

This is a small serial workload for the strict-sync adapter and timer path. The
existing byte-transfer and Kafka baselines use different workloads.
[Raw latency samples and machine details](evidence/raft-strict-sync/)

These tests cover fixed membership and the recorded TCP schedules with honest
nodes. They exercise leader loss and recovery on the same kernel, with no claim
of power-loss recovery or an all-history consensus proof. Storage crash cuts,
linearizable reads, retry deduplication, membership changes, and quantified
safety and liveness remain open.

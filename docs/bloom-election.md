# Raft election slice in Bloom

This page records the election milestone. The current program derives its log
tail and sends AppendEntries as described in the [replication milestone](bloom-replication.md).

All three nodes run the same [compiled election program](../fixtures/bud/election.bloom).
Each has its own initialized durable directory and a provisioned list of
three distinct member addresses including itself. Bloom rules own term
and vote changes, RequestVote and heartbeat traffic, deadline selection,
candidate and leader transitions, and replies. The Coil launcher builds
the compiled program, supplies membership facts, and runs generic tick,
filesystem, clock, entropy, and UDP operations. It uses the existing
`.bloom` lang-kit reader and the durable effects implemented for the
single-follower milestone. [Durability contract](bloom-durability.md),
[Raft Figure 2 and §§5.1–5.2](https://raft.github.io/raft.pdf).

## Behavior

- A 25 ms `periodic` input evaluates timeout and heartbeat rules. The
  guest picks a fresh election delay of 160–319 ms on startup, a campaign,
  a grant, or an accepted heartbeat. The guest calculates the deadline
  from `monotonic_ms` and `tick_entropy`. The timer host samples the
  monotonic clock and OS entropy as generic inputs. Replay supplies both
  readings explicitly. `budtime` is the per-instance logical tick used as
  the token for a durability request.
- An expired follower or candidate proposes an atomic update of the term
  and its vote for itself. A matching successful completion starts
  candidacy, records the local vote and sends RequestVote with the guest's
  local log tail. A candidate accepts positive grants in its current term
  from other members only. Votes are keyed by term and voter. The quorum
  rule requires two distinct voters in the same term for this fixed group
  of three. Refusals, stale grants, and duplicate witnesses provide no
  additional votes.
- On a winning tick the leader sends a heartbeat and continues on future
  idle pulses. Followers recognize a current or newer leader and reset
  their deadlines. A heartbeat with an older term receives a rejection
  carrying the receiver's current term. A higher term in any admitted
  request or response triggers a persisted term transition and step-down.
  Grants and term-changing replies are gated by the matched durable
  completion. Restart begins as a follower and reloads the synced term
  and candidate.
- One external datagram is admitted before each evaluation. An admitted
  protocol event or a completion takes precedence over a coincident
  timer in the guest. The test observation request also suppresses
  a coincident pulse so it returns a consistent snapshot. The launcher
  processes completion ticks before accepting another datagram. The
  proof obligation for a more concurrent executor remains open.

The independent [single-follower fixture](../fixtures/bud/request-vote.bloom)
still checks non-empty log-tail freshness and storage failures. This
cluster uses an empty local log, and its heartbeat requests carry no
AppendEntries predecessor or entries.

## Reproduce and inspect

```sh
PYTHON=/no-python ./dev bloom
# Set checked to the absolute directory printed by the gate.
checked="$PWD/build/check.EXAMPLE"
tools/check-bloom-election.sh "$checked"
```

`./dev bloom` builds the live executable and debug/release replay binaries.
The live check launches three native processes with empty environments
and an unusable PATH, reads each node's reply from the compiled Bloom
observation relation, and checks that heartbeats maintain the same term
longer than the maximum election timeout. It SIGKILLs the leader, waits
for the two surviving nodes to agree on a higher-term leader, and
restarts the old node from its own store. The old node must report
follower and recognize the replacement. [Live transcript](evidence/bloom-election/bloom-election-live.txt).

The election replay links the compiled program, packet codec, clock
scheduler, and durable publication code. It uses three actual synced
directories while supplying timestamps and frame deliveries directly.
It creates two simultaneous candidates, denies their cross-requests,
holds the third member, and lets a term-2 request overtake term 1.
Duplicate self-identities and refusals and delayed term-1 grants leave a
candidate below quorum. A durable term-2 grant from the third node makes
quorum. Copies of that positive grant contribute no extra vote. The
replay closes and reopens the third node's store and checks rejection
of a different candidate in the same term. A real higher-term request
makes the old leader step down. A later rejected heartbeat carrying a
higher term exercises response-driven step-down. The replay deliberately
injects several typed frames to exercise stale, duplicate and newer
observations. Debug and release transcripts compare byte-for-byte.
[Replay schedule](../src/bud-election-replay.coil),
[replay transcript](evidence/bloom-election/bloom-election-replay.txt).

The gate compiles two deliberately changed guest programs in temporary
copies of the checkout. Removing the distinct-voter condition lets one
row satisfy both sides of the quorum join and fails the split-vote
check. Emitting vote requests from the pending plan instead of the
matched completion fails the durability-fence check. The mutation
tests require the specific diagnostics and status codes.
[Duplicate witness](evidence/bloom-election/bloom-election-duplicate.txt),
[Unsynced self-vote](evidence/bloom-election/bloom-election-unsynced.txt),
[complete verification](evidence/bloom-election/verify.txt).

## Remaining scope

These are bounded election checks for trusted local UDP and three fixed
members. Leader failover demonstrates eventual progress on the exercised
schedules. The runtime still needs quiet pulses to schedule deadlines.
Adversarial or sustained admitted traffic, arbitrary packet loss,
remote authentication, configuration changes, and storage power loss
have separate obligations. The terms and votes use the existing atomic
snapshot, with finite signed integer terms and checked arithmetic.

Log matching, entry replication, current-term commit, and durable application
are covered by the [replication milestone](bloom-replication.md). The compiler's custom BloomL lattices and
provenance requirements remain tracked separately. [Compiler checklist](bloom-compiler.md).

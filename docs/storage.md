# Log storage, acknowledgement, and recovery

The present benchmark times sequential appends accepted by the OS and reads of those
bytes. It has a single owner, no logical commit, no waiter suppression across a crash,
no stable-tail certificate, and no recovery guarantees. The Raft node reuses the segment
I/O primitive for checksummed log frames and explicitly syncs before responding. Its
term and vote have a separate persistent hard-state file. [Raft persistence and replay](raft.md)

## Planned acknowledgement modes

| Client outcome | Completion condition | Process failure and reboot | Correlated loss of power |
| --- | --- | --- | --- |
| Local cached acceptance | One host accepts all bytes into its filesystem path | An application-only crash with the same kernel can leave completed writes in cache. Recovery must validate frame integrity before reuse. Reboot can lose the unforced suffix. New leader selection carries no retention promise for this outcome. | The cached suffix may be lost with no surviving copy. |
| Quorum cached acceptance | The appropriate fixed quorum accepted the current-term range into OS cache and the replication protocol can certify the stated cached frontier | Useful only under the failure model spelled out for the advertised outcome. If surviving accepted copies keep their prefixes and participate correctly, process failures can preserve them. A reboot can lose a suffix on any affected member. If a node may have lost accepted data, it cannot resume normal elections or replication before safe recovery establishes the required prefix. | A power loss across the accepting replicas may erase the whole suffix. Cached acceptance must not authorize a durable client response or durable read visibility. |
| Quorum durable commit | A current-term entry is on a majority beyond their stable barriers, matching the leader's exact committed prefix. The leader has advanced the commit frontier and the response respects application and retry semantics. | On a same-generation reboot, stable votes and terms must load without rollback and election safety still depends on intact stable logs. Under fixed membership, a permitted failure can reduce availability but cannot make another history authoritative. | The guarantee is conditional on successful barriers making the quorum writes survive on the promised storage and on the admitted member/storage loss bound. If a persistent majority is destroyed or storage rolls back despite the contract, recovery must stop until authorized rather than guess history. |

Standard Raft models its log, current term, and voted-for as persistent. A page-cache
quorum is a different acknowledgement contract whenever the fault model includes
rollback of accepted writes. Keep volatile and stable matching indices distinct.
Never use a volatile frontier to make an irreversible durable claim even if batching
terminates cheaply. Keep Kafka's ISR threshold, producer acknowledgement, and log
flush settings explicit in the comparison. With the configured ISR all present,
`acks=all` waits for the actual ISR, which can be larger than a Raft majority.
[Raft extended paper, §5](https://raft.github.io/raft.pdf)
[Apache Kafka 4.0 replication and persistence](https://kafka.apache.org/40/design/design/)

## Hard state and resuming membership

Persist a term bump and any newly granted vote before a reply and before claiming the
same durable identity after restart. The localhost prototype requires an explicit
state file, holds a process lifetime lock, syncs a temporary file, atomically renames
it, then syncs the parent directory before replying. The tested failure is a process
kill or an injected exit after persistence and before sending. The prototype trusts
the filesystem's replace and sync operations and has no platform-specific device
write-cache qualification or host power-loss test. The supplied log tail is a
test input, not derived from recovered append segments. Missing state fails closed.

For production segments, stage a frame with bounded length, checksum, term and
offset range. Recover only a validated contiguous prefix at the last established
stable frontier, or a longer suffix if the protocol authorizes it through its
matching rules. Publish manifest/index references only after they can be recovered
with the same bytes. Group physical barriers by bytes/time or applied request
frontiers. A successful syscall that writes OS-cache bytes is distinct from a
durability barrier. Account for both.

A new local storage generation cannot authorize itself. Same-generation recovery
requires durable hard state and validated log continuity. Missing/rollback data
requires quarantine and an authorized state transfer through a surviving trusted
configuration. Before a replacement can vote, a durable authoritative transition
must prevent the old incarnation from voting or acknowledging and bind the replacement
to a compatible committed prefix, term and configuration. How the cluster gives
that authority, how it handles stale messages, and how it keeps quorum intersection
are proof obligations. No replacement/rotation shortcut belongs in the first
fixed-membership experiment.

# Experimental sequenced append window

Set `BLOOM_SEQUENCE_WINDOW=1` on each Raft process in the
experimental page-cache producer profile. This switch leaves the
Kafka gateway's per-partition dispatch and response FIFO as they were.

The Bloom leader admits one sequenced datagram per evaluation. A
current-term applied prefix is required, and a new reservation is
allowed while the distance from the durable journal tip to the applied
tip is below three. The journal is the reservation ledger. Sequence
admission uses both applied and pending entries for the same producer,
epoch, and existing authorization scope. Offset assignment stays on
the ordinary journal append path. The replication driver already
delivers these channels separately, including when ordinary batch
grouping is enabled.

Applied exact duplicates return their original ranges. Pending exact
duplicates and a full window return retryable error 7 without a new
entry. A different payload at an already reserved sequence still
conflicts. Only applied batches are visible to consumers. Success
continues to depend on both follower journal confirmations and the
leader's apply receipt. An election discards reservations that are
absent from the winning prefix. The new leader's applied current-term
barrier fences requests until the retained prefix is safe to use.

## Checks

The native stock-Kafka verification gate generates real Kafka record
batches and invokes
`tools/check-bloom-election.sh <output> producer-window <batch-directory>`.
The cut test sends the gateway’s authorized append messages through
the existing replication pipeline. It enables grouped ordinary
append and WAL reuse. It verifies three simultaneous reservations with
neither follower running, a fourth request refused, a pending duplicate refused,
and an applied duplicate returning its original offset while the window
is full. It kills the old leader and restarts the paused followers
from their existing WALs to discard queued datagrams, then verifies
the replacement's barrier and byte-exact readback after retry.

A second phase verifies that a running follower stores two consecutive
batches while the third member is paused, without either client
receiving success or the offsets becoming visible. Both requests
receive their assigned offset ranges once the third member resumes.
The final contiguous range is [0,18) on all three replicas.

The stock lost-reply check enables the Raft window and the existing
gateway Produce pipeline. A relay drops a successful reply and the
stock producer retries the same batch. The gateway still dispatches one
append per partition until it receives a result, so this test covers
stock retry compatibility with the opt-in setting.

Wider gateway dispatch was deferred in this Raft-only milestone. It needed a way to
preserve sequence order through reordered identity completions, UDP
delivery, and partial success, without turning a temporarily missing
predecessor into a terminal sequence error. Kafka response FIFO alone
does not provide that guarantee. The both-partitions throughput
comparison was deferred until stock requests could exercise overlapping
same-partition appends.

`KAFKA_VERIFY=1 ./dev verify` passed, including the cut test and the
stock Kafka 4.0 lost-reply test with the new window enabled.

The [gateway integration](bloom-gateway-sequence-window.md) now uses
this reservation path for opt-in stock Kafka requests and records the
subsequent both-partitions comparison.

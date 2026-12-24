# Bloom replicated producer sequences

This document records an intermediate milestone. The [opt-in stock producer slice](bloom-producer-auto.md) adds automatic term barriers and InitProducerId v0 negotiation.

The internal synced Raft endpoint `sequenced_append` accepts a whole
uncompressed nontransactional magic-2 batch from a trusted caller.
The caller is responsible for whole-record validation. Bloom checks the
batch envelope, CRC, count and sequence bounds, reads the producer ID,
epoch and base sequence from the batch, and admits epoch 0 only. The
producer ID must name a committed and applied allocation in the same
Raft group. One group serves one partition, with its own offset space
and sequence history.

## Admission and retry

- The leader checks that its applied frontier includes an entry in the
  current term. A replacement leader needs a zero-record append through
  the existing scalar path to establish that barrier. Until it applies,
  sequence requests return retryable error 7.
- New appends and retry classification require a settled local prefix.
  While a journal entry is awaiting application, the request returns
  retryable error 7. The datagram scheduler takes one sequenced request
  per tick, including when grouping is enabled for ordinary writes.
  A later sequence can be retried after the earlier one applies.
- The next sequence is zero for a newly allocated producer. Otherwise
  it is the largest applied batch's ending sequence. An exact repeat of
  any retained applied batch for that producer and epoch returns the
  original index and offset range. Exactness includes the complete
  encoded batch. A gap, overlap, or same-sequence byte change returns
  error 45. Unknown IDs and unsupported epochs return 59 and 47.
- The immutable replicated journal entry carries the original Kafka
  bytes and its assigned offset range. Sequence state joins that entry
  to the durable application row at the same index and entry term.
  The batch and its sequence become visible at the same application
  boundary. There is no second persistence transaction for a sequence
  table. Fresh success follows application in the leader's term.

The retained history is read on demand. This slice covers the synced
profile, group-local allocation, no sequence wrap, and serialized
admission. A numeric ID can be allocated independently in two groups.
Those groups have no shared ID authorization, so this is not yet a
producer identity that a Kafka client can use across partitions.

## Verification

The live regression builds batches with the pinned Kafka 4.0.0 client
library and sends them to the internal Raft channel. It pauses two
replicas to exercise in-flight retries, checks gaps, conflicts, unknown
IDs and epochs, and verifies exact bytes and offsets. A second live RF3
group independently accepts sequence 0 and places different bytes at
offset zero. After the first group's leader is replaced, two exact
retries return their existing ranges after the term barrier. The next
sequence uses offsets [6,9), and the returning replica reads all three
original batches. The final applied index includes the allocation and
term barrier and shows that retries inserted no entries.

The Kafka gateway continues to advertise the existing versions.
This test uses stock-generated batch bytes through an internal Raft
channel. The [opt-in wire slice](bloom-producer-scope.md) adds gateway
routing and cross-partition ID authorization. Stock idempotent producer
negotiation and automatic leadership fencing remain pending.

[Serial live run](evidence/bloom-producer-sequences/serial.log) ·
[Grouped and pipelined live run](evidence/bloom-producer-sequences/grouped.log)

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/producer-sequences/verification.log)

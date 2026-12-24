# Native Kafka backend connection reuse

Kafka workers now reuse their loopback Raft connections by default. Each
worker owns up to three channels, one per configured endpoint, with one
outstanding framed request per channel. The existing 24-worker cap bounds
each gateway to 72 outbound backend descriptors. The Raft actor polls its
listener and idle channels, processes a ready frame, and only returns a
parked channel to the idle queue after sending its guest-selected reply.
Each Raft process bounds the combined idle and parked channels to 96 and
can evict its oldest idle channel under pressure. Frames keep the existing
receive deadlines. Both modes set TCP_NODELAY and a socket send timeout.

The reserved wire sender -2 opts into reuse and decodes to the same external
sender -1 for guest evaluation. Fresh mode uses -1 and closes after the reply.
Raft peer messages and native command-line clients still use one-shot
connections. No routing, term, election, commit, producer sequence, or
acknowledgement rule changed. On a failed exchange the gateway closes the
channel and publishes a failed completion. Only a subsequent call may
redial. An idle socket with unexpected readable data is discarded before
sending a request. The transport assumes at most one response per dispatched
request and performs no implicit retransmission.

The reconnect regression captures a real old-leader status frame, lets the
Coil backend time out and reconnect, kills that Raft process, waits for a
replacement, and attempts the buffered old reply on the superseded socket
before forwarding the replacement's status. The native client checks the
new term and leader, verifies the replacement socket is reused, and counts
two opens for four requests. The separate stock-client regression still
withholds a committed Produce response during real failover and verifies
that automatic retry returns the original offsets. [Reconnect replay](evidence/native-reuse/reconnect.txt),
[idempotent stock replay](evidence/native-reuse/stock-idempotent.txt).

## Reproduce

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev native
KAFKA_VERIFY=1 LEAN=/no-lean-installed ./dev verify
KAFKA_CONTROL_SAMPLES=640 native/kafka-perf.sh build/check.XXXXXXXX build/native-transport-ab
```

Use the check directory printed by the native gate. The harness builds each
scenario on new journals and runs fresh, reuse, reuse, fresh, Apache, then a
separate sampled reuse run. The same Kafka 4.0.0 Java client writes 32 warmup
and 640 measured groups to one partition. Each group sends 32 distinct 1 KiB
values and flushes the producer accumulator, waiting for all acknowledgements
and checking every logical offset before issuing the next group. Settings
include one producer, one in-flight request, idempotence enabled, no
compression, `acks=all`, 66,600-byte client batch limit and 1,000 ms linger.
Actual wire batches are 32 records and 33,117 RecordBatch bytes on both
implementations, excluding the Produce envelope. The Kafka client batch
metrics and Native gateway's counted RecordBatch bytes agree. Both drivers
require all three replicas in service before and after, and fetch all 21,504
records outside the timed interval to verify offsets, timestamps, bytes and
high watermark. All five measured runs report zero failed or retried records.

| Backend | Timed seconds | Payload MiB/s | p50 / p99 batch ms | Client accepts | Gateway-to-Raft opens | Raft-peer opens |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Coil fresh 1 | 9.674 | 2.067 | 9.82 / 46.73 | 8 | 9,943 | 2,928 |
| Coil reuse 1 | 13.332 | 1.500 | 23.25 / 53.67 | 8 | 18 | 2,896 |
| Coil reuse 2 | 9.354 | 2.138 | 9.64 / 44.62 | 8 | 18 | 2,892 |
| Coil fresh 2 | 9.753 | 2.051 | 10.33 / 47.41 | 7 | 9,963 | 2,964 |
| Apache Kafka 4.0.0 | 3.886 | 5.147 | 4.97 / 19.83 | — | — | — |

Open counts span all observed connections in each dedicated native run,
including startup, metadata, warmup and verification reads. They count three
independent directions and exclude shell and Java helper calls that connect
directly to Raft. The Kafka client separately measures producer socket opens
in its result JSON. Both native modes perform the same five status/progress
probes plus the guest-selected fence and submit on the healthy Produce path.
The 99.8% decrease in backend opens did not yield a repeatable overall
throughput gain. The raw files keep both native repetitions, including the
slow reuse run. [Results, configurations and counters](evidence/native-reuse/).

Coil and Apache ran on the same Apple M2 Max, macOS and internal APFS SSD.
Both used replication factor 3 and minimum ISR 2. Coil waits for majority
commit and for the replica set captured at admission to sync through that
entry. Kafka's ISR is maintained by its own replication protocol. Its
`acks=all` waits for the current ISR under its rules. The Apache control
sets the message and time flush intervals to `9223372036854775807` and
uses page-cache acknowledgements. Each native replica performed 676
measured OS sync calls, including the hard-state writes and two control
entries. Native `fsync` and Kafka page-cache acknowledgements carry different
durability guarantees. The comparison does not establish parity or test
power-loss safety. [Kafka broker settings](https://kafka.apache.org/40/configuration/broker-configs/),
[Kafka replication design](https://kafka.apache.org/40/design/design/).

## Limiting work

The profiled leader spent 8.218 s in guest evaluation, 0.121 s in journal
writes and syncs, and 0.428 s in peer sends from startup through readback.
The leader stack sample contains 757 samples in `native.cluster.evaluate`,
including 745 at two heavily hit evaluation sites, and 25 in `fsync`.
The gateway accumulated 9.129 s in Produce submissions and 0.530 s
in Produce probes, including warmup. These are cumulative wall timings from
different layers and overlap. The Raft actor's idle poll dominates waiting
samples. [Raft sample](evidence/native-reuse/reuse-profile/raft-cpu.txt),
[gateway sample](evidence/native-reuse/reuse-profile/gateway-cpu.txt).

In the faster reuse run, the first 320 timed batches took 1.469 s and the
last 320 took 7.886 s with the same wire batch. Fresh runs slowed similarly.
The profile locates the work in the compiled evaluator. The producer
sequence frontier currently compares the retained `sequence_end` relation
to itself to determine the maximum, giving a quadratic join with retained
batches for one producer. Generic keyed lookup or a declarative maximum
over that relation are candidates for the next measured change.

The timed window is exactly 20 MiB on fresh logs and ends after 674 physical
entries per node including warmup and the two controls. These runs do not
reach a steady throughput plateau. The guest rejects new entries at the
4,096-entry cap. It retains producer dedup history, and the native log has
no snapshot, compaction, or bounded-window producer evidence model. Raising
the counter alone would extend the working history and the evaluator's
growing cost. The physical cap remains in effect.

# Readiness-driven Bloom ticks

The native UDP and TCP executors run a logical tick when a valid input is
ready, a local effect completion is queued, a deferred update can change
state, or a periodic timer reaches its monotonic deadline. The same compiled
`tick!` still owns the fixed point and increments logical time. Only the
clock enqueues periodic facts. An implicit tick can run without a timer
fact. Replays still choose their logical inputs, monotonic time, and timer
delivery explicitly.

The executor uses the Coil POSIX `poll` binding. UDP gives local completions
and deferred changes up to eight consecutive ticks before servicing ready
socket work. Each UDP daemon socket dispatch receives at most one datagram.
A due timer is delivered before a new datagram at the same poll boundary.
TCP watches the listener, UDP socket, and at most 16 stream sessions in
one poll. Per pass it services one event and at most one resumed offer per
session, admits at most one connection, and receives at most one UDP
datagram. It waits only until the nearest periodic or stream expiry deadline.
Stream expirations happen before any session work from that poll can send a
completion to a retired request. The runtime also checks the deadline when
matching a late reply. A partial read without work waits for more readiness.
An idempotent deferred replacement leaves a quiescent table asleep.
[Runtime readiness](../src/bud-runtime.coil),
[UDP and clocks](../src/bud-live.coil),
[daemon budget](../src/bud-daemon.coil),
[TCP readiness and expiry](../src/bud-stream.coil).

In the Bloom Raft program a successful local append completion sends
AppendEntries. A changed replica frontier requests a next-tick reprobe
and commit check. A successful commit completion sends the updated
watermark and starts ordered application. Each successful application
completion can advance the prefix again. The 25 ms periodic rule still
drives heartbeats, election timeouts, and retries of replication and unapplied
committed entries. Replication, current-term commit, all-three page-cache acknowledgement, and
response policy stay in the guest.
[Raft rules](../fixtures/bud/election.bloom).

## Paired RF3 result

Two fresh deployments per build ran sequentially on the same Apple M2 Max.
Both used the same Kafka 4.0.0 producer and 4+35 second windows from the
[RF3 page-cache benchmark](bloom-kafka-throughput.md). Each producer sent
three 1 KiB records per request, one request in flight, compression off,
idempotence off, `acks=all`, and no retries. Both builds and both Kafka
controls reported 3,160 bytes per record batch. All completed offsets were
checked, and stock Fetch verified the first and last batch in each trial.

| Window | Records/s | MiB/s | p50 ms | p99 ms | Server CPU s | Producer CPU s | Producer queue avg/max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloom before | 39.906 | 0.0390 | 74.761 | 80.913 | 10.560 | 1.093 | 0.146 / 12 |
| Bloom after | 137.104 | 0.1339 | 18.019 | 55.733 | 32.440 | 2.213 | 0.487 / 12 |
| Kafka control before | 544.401 | 0.5316 | 3.915 | 20.997 | 24.450 | 5.212 | 0.293 / 13 |
| Kafka control after | 519.710 | 0.5075 | 3.744 | 24.412 | 24.200 | 5.129 | 0.318 / 10 |

Bloom gained 3.44× in throughput and cut median latency by 76%.
Kafka remained 3.79× faster in the after window. Kafka reported three ISR
members before and after both controls. All paired windows reported zero
data-log sync calls. Bloom made 9 directory fsync calls before and 33 after
as more segments rolled. Kafka reported 27 fsync and 237 F_FULLFSYNC calls
in each window, with 27 F_FULLFSYNC calls on directories. Queue metrics are
the stock producer's rolling gauges at the end of load, including any
warmup observations still in their sampling interval.
[Before raw run](evidence/bloom-scheduler/before/run.txt),
[after raw run](evidence/bloom-scheduler/after/run.txt).

The leader's short wall-stack sample dropped from 491 of 541 samples in
`poll` to 331 of 540. Active samples now include full visible-row scans
for retained byte ownership in `collect!`, fixpoint merges, and tuple
copies. The after run applied 1,855 batches on all three replicas. A follower
recovered that prefix across the rolled segments after a same-boot SIGKILL.
The 4,096-entry bound, 32 MiB WAL, and 60-second Raft fixture lifetime still
limit long runs. The comparison covers healthy-cluster Produce and sampled
Fetch on loopback. Kafka ISR, Bloom's fixed members, and their cold recovery
semantics differ.
[After leader profile](evidence/bloom-scheduler/after/bloom/leader.sample.txt.gz),
[segmented restart](evidence/bloom-scheduler/after/bloom/segment-restart.txt).

## Reproduce

Use the unchanged pre-scheduler release binaries from the original RF3
benchmark to rerun the paired baseline. The harness records binary hashes
and copies the prebuilt source manifest when available. The after command
builds the current AOT Bloom programs.

```sh
mkdir -p build/scheduler-rf3
BENCH_BINARIES="$PWD/build/throughput/rf3-final" \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/scheduler-rf3/before" 4 35
./bench/bloom-kafka-throughput.sh "$PWD/build/scheduler-rf3/after" 4 35
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

## Concurrency sweep

The sweep used one second of warmup and six seconds of measured load per
setting. Each independent stock producer retained one in-flight request and
the same batch, ACK, compression, and retry settings. Every producer reported
3,160 bytes per batch and three records per request. A stock manually assigned
consumer checked the exact bytes and offsets of every acknowledged record,
including warmup. Kafka ISR was three before and after each control.

| Producers | Implementation | Records/s | MiB/s | p50/p99 ms | Measured successes | Exact records fetched |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Bloom | 109.826 | 0.1073 | 25.833 / 50.682 | 660 | 768 |
| 1 | Kafka | 286.417 | 0.2797 | 7.672 / 35.741 | 1,719 | 1,863 |
| 2 | Bloom | 164.447 | 0.1606 | 33.152 / 75.829 | 993 | 1,200 |
| 2 | Kafka | 355.155 | 0.3468 | 14.903 / 38.690 | 2,133 | 2,454 |
| 4 | Bloom | 425.520 | 0.4155 | 26.859 / 57.695 | 2,571 | 3,027 |
| 4 | Kafka | 757.512 | 0.7398 | 13.290 / 45.115 | 4,560 | 5,067 |

The stock producers reported average queue delays below 1.3 ms across
all lanes. The four-producer Bloom run used 9.49 server CPU seconds and
0.918 producer CPU seconds. Kafka used 6.35 and 1.407 CPU seconds.
There were zero counted data-log sync calls. Bloom counted 3, 6, and 18
directory fsync calls in the three load windows. Each Kafka window
counted 3 fsync and 39 F_FULLFSYNC calls, with three of the latter on
directories. These are bounded observations of a single partition and
one closed-loop request per producer. They leave the saturation point
and performance after log compaction unmeasured.
[One producer](evidence/bloom-scheduler/sweep/lanes-1/run.txt),
[two producers](evidence/bloom-scheduler/sweep/lanes-2/run.txt),
[four producers](evidence/bloom-scheduler/sweep/lanes-4/run.txt).

```sh
mkdir -p build/scheduler-sweep
for producers in 1 2 4; do
  BENCH_PRODUCERS=$producers BENCH_BINARIES="$PWD/build/scheduler-rf3/after" \
    ./bench/bloom-kafka-throughput.sh "$PWD/build/scheduler-sweep/lanes-$producers" 1 6
done
```

## Verification

The generic runtime test checks that staged changes become runnable on the
following tick and an identical replacement leaves the table idle. The
replication replay checks stale replies, the current-term majority guard,
commit after frontier advancement, and ordered apply without injecting a
periodic fact. Debug and release replay produce identical transcripts, and
the guard-removal mutation still fails. The TCP lifecycle fixture checks
FIFO, reused-slot identity fencing, and expiry with no new socket input or periodic collection. A same-boot Raft restart returns the exact
cached bytes. The same cache-marked store with a simulated previous-boot ID
refuses both the strict and page-cache launch modes.
The complete no-Python Bloom gate exited 0 with the Kafka 4.0.0 tests enabled.
[Verification transcript](evidence/bloom-scheduler/verify.txt).

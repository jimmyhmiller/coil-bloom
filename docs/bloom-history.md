# Selective retained-history lowering

The [sustained RF3 milestone](bloom-sustained.md) later added ordered range
lookups and removed the old entry and process lifetime ceilings. This page
records the earlier optimization and measurements.

Bloom still evaluates the same stratified fixed point. The reader emits a
list of heads that can receive deductions in each stratum, in declaration
order. The optimized executor merges those targets and skips empty
rounds. Deferred updates and scratch reset still happen at the existing
tick boundary. Positive joins and anti-joins may probe the right relation
by key when a declared equality binds its only key, the key is typed
`i64`, and the durable relation has a usable dense index. Remaining
predicates run on the candidate. Other joins use the original scans.

An append-backed durable transaction can validate and stage its changed
rows and exact deletes. Every touched relation must have a dense
single-integer-key index, and every affected key must be in the supported
range. The runtime checks conflicting writes and final row counts before
publication. It writes the same WAL bytes and changes visible relations
only after the requested publication succeeds. Row slots and indexes
then change together. Scalar snapshots and ineligible schemas or keys
use the private-copy path. Replay uses the same delta only for frames it
can fully validate with the supported shape and original operation
order. Other WAL frames fall back to the sequential decoder.

A published durable byte cell pins its immutable buffer. Joins pass a
reference to the same buffer, and tick-boundary collection visits
transient roots and unpinned candidates. A replacement or exact delete
releases its durable pin. A surviving transient row can keep the buffer
alive across that boundary. Borrowed socket and WAL input still becomes
owned before retention. WAL and network encoding still copy bytes into
their output buffers.

Set `BLOOM_REFERENCE=1` before process startup to use complete scan joins
and anti-joins, full stratum merging, full staging and mark/sweep. The
WAL format and guest program are shared between modes. The Raft guest
now requests suffix deletes only when AppendEntries would actually
replace an existing suffix. That guard uses the atomically maintained
tail fact. Cold offset Fetch still scans interval rows on demand, and
actual divergent suffix repair still enumerates the retained journal.
Ordinary replication no longer scans the retained journal or applied
prefix in this workload. The optimization does not implement general
incremental evaluation or new retention policy.
[Reader lowering](../src/bud-compiler.coil),
[executor and ownership](../src/bud-runtime.coil),
[durable updates and recovery](../src/bud-durable.coil),
[guest rules](../fixtures/bud/election.bloom).

## Verification and reproduction

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
coil build src/bud-history-check.coil --release -o build/history-check
./tools/check-bloom-history.sh "$PWD/build/history-check" "$PWD/build/history-profile" 64 512 2048
```

The verifier compares optimized and reference outputs for the existing
join, recursive, negation, scratch, and deferred update fixtures. The
deterministic three-member Raft replay compares the complete transcript
and byte-for-byte snapshots and WALs, including a rejected stale reply
and replacement of an uncommitted byte suffix. The history driver
checks each append/commit/apply receipt, then reopens the store and
checks every byte and offset, including offset zero. It injects a
deterministic peer response on the leader, so its work counters isolate
compiler/runtime scaling. Live stock Kafka clients supply the separate
three-node benchmark evidence.

`BLOOM_WORK_PROFILE=1` records collector row visits and staging copies
by relation and join candidate visits by rule source byte position and
relation. The history driver enables it for 24 appends after initial
fill. Its timings include instrumentation and synchronous publication
on the local volume. Live throughput timings use profiling disabled
inside the runtime and collect the usual external wall-stack sample.

## Retained-history work

Counts cover 24 additional append/commit/apply cycles. The journal and
applied relations had zero collector row visits and zero full staging
copies at all three history sizes on the optimized path.

| Initial batches | Reference journal GC visits | Reference journal rows copied | `log_rows` candidate visits, reference / optimized | Elapsed ms, reference / optimized |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 10,992 | 5,484 | 82,548 / 840 | 41 / 15 |
| 512 | 75,504 | 37,740 | 566,388 / 840 | 35 / 11 |
| 2,048 | 296,688 | 148,332 | 2,225,268 / 840 | 93 / 12 |

At 2,048 retained batches, `leader_candidate` examined 741,684 rows in
reference mode and 360 in optimized mode. `apply_row` examined 445,068
and 144. The reference path also visited 296,592 applied rows during
collection and copied 148,284 during staging. Both modes produced
identical WALs for all three histories and reloaded the exact batches.
These profile counts describe the exercised normal append path.
[Reference rule and relation counters](evidence/bloom-history/scaling/2048/reference.txt),
[optimized counters](evidence/bloom-history/scaling/2048/optimized.txt),
[WAL and snapshot hashes](evidence/bloom-history/scaling/2048/durable-sha256.txt),
[complete regression gate](evidence/bloom-history/verify.txt).

## Live RF3 reruns

On the same Mac, the stock Kafka 4.0.0 client again used one partition,
three 1 KiB records and 3,160 encoded bytes per batch, one in-flight
request per producer, no retries, no compression, and all-three ACKs.
Kafka reported three ISR members before and after each control. All
runs measured zero data-log sync calls. In the 35-second run Bloom
recorded 48 directory fsync calls as segments rolled. Kafka recorded
27 fsync and 234 F_FULLFSYNC calls in total, with 27 of the latter
classified as directory calls. Short-trial sync counts, per-lane rolling
producer queue metrics, and batch accounting are in the raw logs.

| 4 s warmup + 35 s load | Records/s | MiB/s | p50 / p99 ms | Server CPU s | Producer CPU s | Queue avg / max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous Bloom scheduler run | 137.104 | 0.1339 | 18.019 / 55.733 | 32.440 | 2.213 | 0.487 / 12 |
| Optimized Bloom | 210.845 | 0.2059 | 13.131 / 31.441 | 14.950 | 3.294 | 0.452 / 18 |
| New Kafka control | 460.425 | 0.4496 | 5.457 / 21.096 | 21.060 | 5.170 | 0.322 / 30 |

The optimized long run acknowledged 7,380 measured 1 KiB records
(7,557,120 payload bytes), and all three Bloom nodes applied 2,633
batches including warmup. The stock consumer verified the first and last
batches in this long run. A follower recovered the full applied prefix
after same-boot SIGKILL across 18 WAL segments. The earlier long run
and this rerun used the same settings on separate trials. Rate within the
older run fell from 176 to 129 records/s from the 256–767 to the
1,024–1,535 batch window. In the new run the same windows measured
180 and 218, and batches 2,048–2,559 measured 321. These closed-loop
observations include warmup and scheduling effects. The deterministic
rule and relation counts above isolate how retained depth affects work.
[Previous long run](evidence/bloom-scheduler/after/run.txt),
[new long run](evidence/bloom-history/rf3/after-long/run.txt),
[derived retained-depth windows](evidence/bloom-history/rf3/live-history-windows.csv),
[recovered prefix](evidence/bloom-history/rf3/after-long/bloom/segment-restart.txt).

The identical short settings used 1 second of warmup and 6 seconds
of load. Stock Fetch verified every acknowledged payload in these
runs, including warmup. Separate short baseline trials used the
previous release binaries.

| Producers | Build | Records/s | p50 / p99 ms | Server CPU s | Exact records fetched |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Previous Bloom | 190.882 | 14.218 / 32.068 | 4.680 | 1,335 |
| 1 | Optimized Bloom | 99.268 | 28.619 / 58.681 | 1.560 | 669 |
| 1 | Optimized repeat | 157.820 | 17.855 / 36.398 | 2.170 | 1,086 |
| 1 | Kafka control | 212.375 | 12.477 / 29.610 | 3.780 | 1,407 |
| 4 | Previous Bloom | 348.746 | 33.517 / 54.124 | 6.800 | 2,376 |
| 4 | Optimized Bloom | 383.911 | 29.645 / 47.681 | 4.000 | 2,628 |
| 4 | Optimized repeat | 597.818 | 18.853 / 40.790 | 5.310 | 4,002 |
| 4 | Kafka control | 631.004 | 15.026 / 56.900 | 5.260 | 4,248 |

The short one-producer launches varied materially. They show lower
server CPU work per acknowledged record and do not establish a
one-producer throughput improvement at low retained depth. The
four-producer optimized trials were faster than the short baseline
with less server CPU. The repeat's 4,002 exact records represent
4,098,048 payload bytes. The one-in-flight configuration and
loopback deployment bound the comparison.
[Single optimized and control](evidence/bloom-history/rf3/after-1/run.txt),
[four optimized and control](evidence/bloom-history/rf3/after-4/run.txt),
[four-producer repeat](evidence/bloom-history/rf3/repeat-4/run.txt).

The four-producer leader sample still spent 400 of 532 wall samples
in `poll`. Activity included UDP sends, opening and writing the WAL
for each effect transaction, and fixed-point merging. That profile
no longer shows the large collector and staging stacks from the
previous four-producer release. The 4,096-entry cap, 32 MiB WAL,
and 60-second fixture lifetime remain in effect.
[Previous leader sample](evidence/bloom-history/rf3/before-4/bloom/leader.sample.txt.gz),
[optimized leader sample](evidence/bloom-history/rf3/after-4/bloom/leader.sample.txt.gz).

```sh
mkdir -p build/history-rf3
for producers in 1 4; do
  BENCH_PRODUCERS=$producers \
    ./bench/bloom-kafka-throughput.sh "$PWD/build/history-rf3/after-$producers" 1 6
done
BENCH_BINARIES="$PWD/build/history-rf3/after-1" \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/history-rf3/after-long" 4 35
```

Use fresh output directories. For the previous-release short comparisons,
set `BENCH_TARGET=bloom` and `BENCH_BINARIES` to the three executables
from the prior scheduler benchmark. The reruns here preserved those
executables in `build/history-baseline`.

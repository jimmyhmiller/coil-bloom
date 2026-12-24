# Produce stages and a bounded Raft replication window

Four unmodified Kafka 4.0.0 producers used the existing RF3 page-cache
workload. Each producer kept one request outstanding. All three Bloom
members had to accept a batch before the leader could commit it. The
baseline sent one distinct outstanding batch per follower and published
each append, commit and apply in a separate WAL frame. Its largest
measured Produce stage was gateway record validation.

## Changes in the native path

- `BLOOM_FAST_PRODUCE=1` selects a cursor that advances one record per
  tick, replacing the previous per-field, per-byte cursor. The reader
  exposes generic bounded, canonical unsigned LEB128 primitives. Bloom
  retains record structure, zigzag field interpretations, size and
  offset checks, and rejection behavior.
  [Kafka guest](../fixtures/bud/kafka-wire.bloom),
  [generic byte primitives](../src/bud-bytes.coil).
- `BLOOM_PIPELINE=1` gives each follower with a confirmed prefix a
  four-index window. A follower with an unknown predecessor gets a
  single probe. The leader records the highest position it has sent in
  the term, skips already-sent positions on ordinary new work, and
  retries unacknowledged entries at a heartbeat. The existing
  single-entry AppendEntries format and follower prefix checks apply
  to every entry. A higher successful reply confirms its contiguous
  prefix. Stale or lower replies cannot roll back match progress.
- Application materializes up to four consecutive committed entries
  and advances one durable apply frontier in the same WAL transaction.
  The entries remain ordered and replies wait for matching application
  receipts. Appends on ingress still publish one payload per WAL frame.
  The live Raft loop accepts one external datagram per socket turn.
  [Raft guest](../fixtures/bud/election.bloom),
  [generic daemon](../src/bud-daemon.coil).

Both flags default to zero. The page-cache profile still requires the
leader and both distinct followers. The synced profile still uses a
synced majority. Term and vote still sync under both profiles. The
current-term commit guard, committed visibility rules and cache-epoch
startup fence remain in effect. Losing unflushed pages across reboot
can lose page-cache ACKed entries. The replay is bounded test evidence.

## Stage measurements

The diagnostic uses one second of warmup and two measured seconds with
four producers and three 1 KiB records per batch. Timestamps use the
same machine's monotonic clock. Guest evaluation and WAL publication
are timed separately. Interprocess times include dispatch, queue and
socket time. The analysis counts distinct sent indexes still awaiting
a cumulative success from each follower, and correlates Produce
ticket, journal index and application receipt. Each diagnostic captured
one stable leader and verified every stock Fetch payload. These short
traced runs include tracing and startup costs.
[Analyzer](../tools/bloom-produce-stages.rb),
[trace implementation](../src/bud-trace.coil).

| Diagnostic mode | Validated batches | Gateway validation p50 / p99 ms | Follower RTT p50 ms | Admission to reply p50 / p99 ms | Peak in flight per follower | Measured records/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | 804 | 6.753 / 22.629 | 1.305 / 1.280 | 10.677 / 31.524 | 1 / 1 | 759.412 |
| Validator only | 724 | 0.741 / 5.675 | 2.605 / 2.672 | 10.884 / 29.042 | 1 / 1 | 710.513 |
| Pipeline only | 516 | 11.862 / 25.598 | 2.062 / 2.255 | 17.799 / 35.218 | 3 / 3 | 520.092 |
| Both | 894 | 0.617 / 6.504 | 2.577 / 2.698 | 8.068 / 21.939 | 4 / 4 | 791.326 |

The combined run had two or more batches outstanding for about 6.7%
of observed time per follower. Retransmitted or redundant sends fell
from 499 and 503 to 123 and 122. Follower B published 659 singleton,
98 two-row and 13 three-row application groups. Follower C published
669 singleton, 87 two-row and 17 three-row groups. All 894 leader
applications and all three nodes' 894 payload appends were single-row.
Leader append WAL p50 moved from 0.172 ms to 0.149 ms and follower
append WAL p50 remained below 0.2 ms in the combined trace. The
validator reduced its own stage substantially. The short runs showed
no isolated throughput gain and the per-follower round trip grew.
[Baseline](evidence/bloom-pipeline/trace/baseline/stages.txt),
[validator only](evidence/bloom-pipeline/trace/new-fast-only/stages.txt),
[pipeline only](evidence/bloom-pipeline/trace/new-pipeline-only/stages.txt),
[both](evidence/bloom-pipeline/trace/new-combined/stages.txt).

A pre-fix combined run hit a duplicate application effect token when
two entries shared a tick. The grouped rule now uses each immutable
application index as the token. The deterministic replay forces a
two-entry application transaction, checks its receipts and ACK
offsets, and verifies the next index stays invisible.
[Pre-fix failed run](evidence/bloom-pipeline/pre-fix-group-rejection.txt),
[replay](../src/bud-pipeline-replay.coil).

## Sustained paired measurements

Both flags were enabled on Bloom, with tracing off. Each pair ran the
same stock Kafka 4.0.0 client sequentially against the two systems
on the same host, on one partition, with four producers and one
in-flight request per producer. Each used `acks=all`, no compression,
idempotence off and the existing queue and retry parameters. Bloom's
fixed all-three ACK and Kafka RF3 with three required ISR members
cover the same number of replicas in these runs. Replication and
recovery semantics are those of each implementation.

| Batch | System | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s | Exact Fetch records incl. warmup |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 × 1 KiB, 85 s | Bloom | 78,468 | 922.643 | 0.9010 | 11.356 / 29.030 | 89.620 / 7.902 | 82,491 |
| 3 × 1 KiB, 85 s | Kafka 4.0.0 | 103,140 | 1,213.225 | 1.1848 | 8.171 / 33.086 | 36.920 / 8.764 | 106,008 |
| 7 × 512 B, 35 s | Bloom | 69,573 | 1,987.542 | 0.9705 | 12.535 / 28.132 | 38.320 / 5.135 | 77,630 |
| 7 × 512 B, 35 s | Kafka 4.0.0 | 200,816 | 5,735.859 | 2.8007 | 1.435 / 27.605 | 26.330 / 6.051 | 208,579 |

The 85-second pair encoded exactly 3,160 bytes per request. Bloom
verified 84,470,784 payload bytes and Kafka verified 108,552,192,
including warmup. Kafka had all three ISR members in all 18 samples.
Both recorded zero data-log syncs during measurement. Bloom made 513
directory fsyncs. Kafka recorded 63 fsyncs and 570 F_FULLFSYNCs,
including 63 directory F_FULLFSYNCs. These are application calls.
The kernel can still flush dirty data. Mean per-lane producer queue
time was 0.830–0.858 ms on Bloom and 0.509–0.549 ms on Kafka.
[Paired raw results](evidence/bloom-pipeline/sustained/run.txt),
[ISR samples](evidence/bloom-pipeline/sustained/apache/isr-samples.csv).

The 35-second pair encoded exactly 3,708 bytes per request. Bloom
verified 39,746,560 payload bytes and Kafka verified 106,792,448,
including warmup. Kafka had all three ISR members in all eight samples.
Both recorded zero data-log syncs during measurement. Bloom made 228
directory fsyncs. Kafka recorded 27 fsyncs and 237 F_FULLFSYNCs,
including 27 directory F_FULLFSYNCs. Mean per-lane producer queue
time was 0.855–0.899 ms on Bloom and 0.309–0.330 ms on Kafka.
[Paired raw results](evidence/bloom-pipeline/larger/run.txt),
[ISR samples](evidence/bloom-pipeline/larger/apache/isr-samples.csv).

The prior pair measured 934.490 records/s on Bloom and 3,331.463 on
Kafka. Bloom's new result stays near its prior rate and uses fewer
server CPU seconds in this run. Kafka's rate varied substantially
between runs. Within the new run it rose from 729 to 1,836 records/s
across five 17-second windows. On the larger batch, Bloom reached
2.05 times its prior 971.840 records/s. The stock control for that
shape also varied, measuring 5,735.859 records/s here versus
20,523.378 previously. These are single paired trials on loopback.
[Prior larger-batch run](evidence/bloom-sustained/larger/run.txt).
[Prior paired run](evidence/bloom-sustained/sustained/run.txt),
[17-second windows](evidence/bloom-pipeline/sustained-windows.csv).

Two additional Bloom-only controls repeated the 85-second workload
with the same release binary and changed only the feature flags.

| Bloom mode | Measured ACKs | Records/s | MiB/s | p50 / p99 ms | Server / client CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Both off | 56,304 | 662.288 | 0.6468 | 16.249 / 48.204 | 89.010 / 6.563 |
| Validator only | 75,870 | 892.488 | 0.8716 | 11.922 / 27.800 | 104.960 / 8.242 |
| Both on | 78,468 | 922.643 | 0.9010 | 11.356 / 29.030 | 89.620 / 7.902 |

The validator-only trial ran 35% faster than the trial with both
flags off. Adding the pipeline had a smaller throughput difference
and used 15 fewer server CPU seconds, with a slightly higher p99.
The archive includes a prior serial run at 934 records/s. Given
the variation between trials, the drop in the measured validation
stage is firmer evidence than the difference between the two fastest
throughput results. The flags remain opt-in.
[Both off](evidence/bloom-pipeline/serial-control/run.txt),
[validator only](evidence/bloom-pipeline/fast-only-control/run.txt).

Both pairs also checked exact applied prefixes on all three Bloom
members, restarted one follower across WAL segment boundaries on the
same OS boot, and compared old and recent byte-range replies from
all three members. [85-second restart evidence](evidence/bloom-pipeline/sustained/bloom/segment-restart.txt),
[35-second restart evidence](evidence/bloom-pipeline/larger/bloom/segment-restart.txt).

The two-second Bloom leader sample recorded 108 leaf samples in
`poll`, 93 in `memmove`, 45 in `close`, 36 in `openat`, 33 in
`sendto` and 23 in `write`. Leaf samples are wall time. Together
with the per-Produce trace, they show an active path with one
payload publication per frame, per-frame WAL descriptor operations
and separate datagrams. Fewer redundant replication sends reduced
traffic, while grouped publication benefited mainly the followers
in this workload. The next experiment is to reduce per-frame
descriptor work and coalesce payload publications without changing
the quorum or effect completion boundary.
[Leader wall sample](evidence/bloom-pipeline/sustained/bloom/leader.sample.txt.gz).

## Verification

The deep no-Python gate compares debug, optimized and reference
execution of the same pipelined guest. The replay exercises a
reordered append with a missing predecessor, a duplicate cumulative
reply from one peer, an ACK beyond the sent window, a partial
all-three prefix, a late lower ACK and a stale term-one success after a
term-two election. It compares each member's WAL and snapshot
byte-for-byte. The pipelined history test also replaces a two-entry
divergent suffix and reads old and recent bytes after reopening.
[Replay transcript](evidence/bloom-pipeline/replay/bloom-pipeline.txt),
[durable hashes](evidence/bloom-pipeline/replay/durable-sha256.txt),
[divergent-suffix replay](evidence/bloom-pipeline/replay/pipelined-suffix-optimized.txt).

The stock Kafka Produce v4 and Fetch v4 tests passed with both flags
off and both flags on. They cover leader kill and replacement, exact
bytes and offsets before and after restart, a rejected noncanonical
record length with a valid CRC, and a minority append whose bytes
never enter the visible range. The prior term-guard mutation and
same-boot and simulated previous-boot recovery tests remain in the
gate. [Full regression transcript](evidence/bloom-pipeline/verify.txt).

## Reproduce

The benchmark needs Java 21, Kafka 4.0.0 and the local Coil toolchain
used by the prior [sustained comparison](bloom-sustained.md). Paths for
benchmark output must be fresh.

```sh
BLOOM_HISTORY_DEEP=1 KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom

mkdir -p build/pipeline
BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BENCH_PRODUCERS=4 BENCH_VERIFY_SECONDS=240 \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/pipeline/sustained" 5 85
BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 BENCH_PRODUCERS=4 BENCH_VERIFY_SECONDS=240 \
  BENCH_BATCH_RECORDS=7 BENCH_RECORD_BYTES=512 \
  BENCH_BINARIES="$PWD/build/pipeline/sustained" \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/pipeline/larger" 5 35

trace=admission,publishable,client_intent,cache_entry,entry_cached,append_entries,append_result,cache_commit,commit_cached,cache_application,application_cached,batch_ack,reply_later
BLOOM_TICK_TRACE="$trace" BLOOM_PIPELINE=1 BLOOM_FAST_PRODUCE=1 \
  BENCH_TARGET=bloom BENCH_PRODUCERS=4 BENCH_BINARIES="$PWD/build/pipeline/sustained" \
  ./bench/bloom-kafka-throughput.sh "$PWD/build/pipeline/traced" 1 2
ruby tools/bloom-produce-stages.rb build/pipeline/traced/bloom

for fast in 0 1; do
  BLOOM_PIPELINE=0 BLOOM_FAST_PRODUCE="$fast" BENCH_TARGET=bloom \
    BENCH_PRODUCERS=4 BENCH_VERIFY_SECONDS=240 \
    BENCH_BINARIES="$PWD/build/pipeline/sustained" \
    ./bench/bloom-kafka-throughput.sh "$PWD/build/pipeline/control-$fast" 5 85
done
```

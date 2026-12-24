# RF3 page-cache Produce in Bloom

The [idempotent producer page-cache opt-in](bloom-producer-cache.md) is a separate compatibility check. Its results are outside the measurements below.

The [readiness-driven scheduler comparison](bloom-scheduler.md) reruns this
workload after removing periodic waits from the common replication path.
The measurements on this page record the earlier baseline. The
[current paired comparison](bloom-kafka-paired.md) includes the larger
Produce batch shape.

The Kafka wire program and Raft rules share an explicitly selected profile.
Launch all six native processes in the same profile. Append `page-cache` to
the three member serve commands and the three configured Kafka broker serve
commands. Omit it for the default synced profile. The `init` command is
independent of this choice.

| Profile | Accepted Produce ACK | Data required before a successful reply |
| --- | --- | --- |
| `synced` (default) | `acks=1` | A synced Raft majority and the leader's synced commit and application |
| `page-cache` (Darwin) | `acks=all` | The leader and both configured followers have accepted the same prefix into the filesystem. The leader has committed and applied the entry in that profile. |

The commit rule checks the leader term in both cases. A cached follower
confirmation cannot certify a synced leader's commit. A cached reply follows
the leader's application completion and proves neither follower application nor
disk durability. Fetch exposes only the local applied prefix. Metadata in this
wire slice does not advertise live ISR. All three fixed replicas are required
for cached ACK, including during a follower outage. The producer can time out
with an unacknowledged entry still present. This client is non-idempotent.
[Raft and storage rules](../fixtures/bud/election.bloom),
[Kafka ACK admission](../fixtures/bud/kafka-wire.bloom).

## Failure contract

Term and vote always use synced effects. `persist_cached` and
`persist_delete_cached` are generic extensions to the typed durable
declarations. In the byte WAL backend, a cached transaction produces its
completion after writing the entire checksummed frame. The scalar snapshot
backend still syncs its replacement image. If the same frame includes any synced effect it
still executes `fsync` before any of its completions. Hard-state changes can
also flush cached data already in the same segment. Segment creation syncs
the directory. There is no application-scheduled data flush on every batch.
The filesystem controls background writeback.
[Effect implementation](../src/bud-durable.coil),
[segment writer](../src/bud-journal-file.coil).

If an entire quorum loses unflushed pages on reboot or power loss, its copies
of acknowledged data can be lost. A surviving replica may still have a copy.
An acknowledgement provides no recovery guarantee when no replica retains
that data. A completed write can survive a process kill when the kernel still
holds those pages. Before the first cached write, the store
syncs a marker containing the Darwin boot-session ID and syncs its directory.
Same-boot recovery checks and syncs its valid WAL before serving. A store with
a foreign boot marker fails closed even if started in synced mode, so a node
that might have forgotten a vote-relevant log suffix cannot automatically
rejoin or vote. This also fences ordinary reboots even if all data reached
disk. With one fenced member, the other two can still elect but cannot issue
an all-three Produce ACK. With two fenced members, the remaining member cannot
elect even if it retained all the bytes. Cold rejoin, rebuilding a lost quorum,
and testing physical power loss remain open. Retain the marker with the store. A foreign-marker
fixture tests the fence without rebooting the machine.

The byte WAL now rotates among 512 KiB segments with a 32 MiB total allocation
bound. A frame is kept whole within one segment. Recovery replays contiguous
segments and accepts a torn tail only in the final segment. The benchmark uses
fresh state. The added durable frontier tables change the persisted schema, so
existing images need an explicit migration before reuse. No migration or online
compaction is available. The example Raft daemon exits after 60 seconds. Its guest accepts up to
4,096 batches and 262,144 record offsets. Each batch allows at most 4,096 encoded bytes and 64 records.
The join compiler lowers eligible single-integer-key durable lookups to an index.
The two frontiers move atomically with their associated append or application.
The executor still stages rows and rebuilds indexes on durable publication.

## Reproduce

Run on Apple Silicon macOS with Coil, the local lang-kit reader, Kafka 4.0.0
and JDK 21. Set `KAFKA_HOME`, `JAVA_HOME`, or `COIL` to override local defaults.
Supply a new output directory.

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
mkdir -p build/throughput
./bench/bloom-kafka-throughput.sh "$PWD/build/throughput/rf3" 4 35
```

The harness starts fresh clusters sequentially on the same machine and storage.
Both runs use the stock Kafka 4.0.0 Java producer, one producer, one in-flight
request, one topic and partition, replication factor three, uncompressed
non-idempotent Produce, and no retries. It sends three 1,024-byte values and
drains each group before sending the next. The common client checks every
offset and reports actual record batch size and records per request. Stock
Fetch verifies the first and last batch outside the timed window. The load is
closed-loop and single-lane, which makes latency visible and leaves concurrent
saturation and maximum throughput unmeasured.

Kafka creates the topic with `min.insync.replicas=3`, disallows unclean leader
election, and sets its forced data flush thresholds to `Long.MAX_VALUE`.
The stock Admin client checks all three ISR members immediately before and
after load. Kafka uses ISR and follower Fetch. Bloom uses fixed all-three
replication through Raft. The comparison matches the healthy-cluster ACK
requirement and client workload. The wire framing versions and post-reboot
recovery contracts differ. Bloom spreads its six processes over three Raft
members and three Bloom Kafka listeners. Apache Kafka uses three combined
broker/controller JVMs.
[Kafka 4.0 design](https://kafka.apache.org/40/design/design/),
[producer configuration](https://kafka.apache.org/40/configuration/producer-configs/),
[topic ACK and flush settings](https://kafka.apache.org/40/generated/topic_config.html#min.insync.replicas).

The harness captures process CPU time, per-record client callback latency,
and a two-second wall-stack sample of the partition leader. Its
[benchmark-only interposer](../bench/darwin-sync-count.c) counts calls to
`fsync` and `fcntl(F_FULLFSYNC)`, including a separate path
classification for the data journal. It records JDK file-force disassembly.
The counters exclude OS writeback and other kernel or library sync entry
points. Neither the instrumented warm run nor the live process-kill tests
measure power-loss recovery.

## Results

Apple M2 Max, macOS 27.2.1, JDK 21.0.1, one loopback producer. Four seconds
of warmup and 35 seconds of measured load per implementation. Both reported
exactly 3,160 bytes per record batch and three records per request.

| Implementation | Measured records | Records/s | Payload MiB/s | p50 ms | p99 ms | Server CPU s | Producer CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloom, page-cache | 1,308 | 37.355 | 0.0365 | 74.970 | 167.864 | 9.400 | 0.995 |
| Apache Kafka 4.0.0 | 12,189 | 348.229 | 0.3401 | 7.638 | 22.811 | 17.910 | 4.166 |

The completed earlier timed run measured 39.992 records/s for Bloom and
896.526 for Kafka, with p50 of 74.628 and 1.542 ms respectively. Kafka was
9–22× faster in these windows. The large run-to-run variation in the Kafka
control limits precision. Both windows use identical loopback workload
settings but cannot establish maximum throughput or comparable recovery
behavior. No producer calls failed in either completed measured run.
[Final raw run](evidence/bloom-kafka-throughput/run.txt),
[earlier raw run](evidence/bloom-kafka-throughput/first-full/run.txt),
[run history](evidence/bloom-kafka-throughput/attempts.txt).

The final timed Bloom window issued nine `fsync` calls, all on directories
during segment rolls. Kafka issued 28 `fsync` and 235 `F_FULLFSYNC` calls
across its three JVMs, including 28 of the latter on directories. No counted
sync call targeted the Bloom data WAL or Kafka topic partition files in either
timed run. The stock consumer checked six exact 1,024-byte values per run at
the beginning and end. All three Bloom replicas reached the same 490-entry
applied prefix. The harness killed and restarted a follower after load and
verified recovery through all four WAL segments.
[Bloom counters and results](evidence/bloom-kafka-throughput/bloom/result.txt),
[Kafka counters and results](evidence/bloom-kafka-throughput/apache/result.txt),
[segmented restart](evidence/bloom-kafka-throughput/bloom/segment-restart.txt),
[full no-Python verification](evidence/bloom-kafka-throughput/verify.txt).

In the final Bloom leader profile, 456 of 488 main-thread samples were
in `poll`. The guest rules wait for successive 25 ms pulses to send the
append to peers, advance the commit index, and apply it. The nearly
75 ms median in both runs is consistent with that scheduling path. Active
samples include fixpoint merges and tuple copies. Triggering forward
progress from append and replica completion facts is the next performance
target while retaining periodic heartbeats and retransmission.
[Leader profile](evidence/bloom-kafka-throughput/bloom/leader.sample.txt),
[Bloom replication and apply rules](../fixtures/bud/election.bloom).

# Paired RF3 Kafka measurement

Run the suite on Apple Silicon macOS with Coil, JDK 21, and the local
Kafka 4.0.0 distribution. Set `KAFKA_HOME`, `JAVA_HOME`, or `COIL` if the
local defaults differ. Supply a new output directory.

```sh
mkdir -p build
./bench/bloom-kafka-paired.sh "$PWD/build/kafka-paired" 5 12 3
```

The runner starts a fresh cluster for each arm, runs the two backends
sequentially, and reverses the order for each batch shape on alternating
pairs. It reuses the first build of the Bloom binaries. Each arm
warms the client and cluster for five seconds, submits batches for
twelve seconds, and drains the final acknowledgements. The exact
elapsed time includes that drain. Readback and cluster setup are
outside the measurement. The runner writes the order, ambient load
snapshots, source and binary hashes, host and JDK versions, and each
arm's raw result and latency CSV.

Both arms run the same stock Kafka 4.0.0 Java producer against a single
topic partition on loopback. The producer uses one lane, one in-flight
request, `acks=all`, no idempotence, no retries, no compression,
`batch.size=6400`, `linger.ms=1000`, and `max.request.size=8192`. It
enqueues three 1,024-byte values per send group in the small control,
or six in the large shape, then flushes and waits for all acknowledgements
before starting the next group. The client checks contiguous
acknowledged offsets. The stock consumer reads back every warmup and
measurement record and compares its exact value, key, partition, and
offset. Output MiB/s counts value payload bytes only. Latency is measured
from each record submission to its acknowledgement callback.

Bloom uses its RF3 page-cache profile with the whole-record validator,
replication pipeline, grouped append, and WAL descriptor reuse enabled.
It requires both followers to accept the prefix and the leader to commit
and apply it. Apache Kafka uses three combined broker/controller JVMs,
RF3, `min.insync.replicas=3`, disabled unclean leader election, and the
maximum flush thresholds at broker and topic scope. The fresh benchmark
topic has time and size retention disabled so Kafka keeps the fixed-timestamp
fixture records through verification. The stock Admin
client checks ISR before and after each Apache arm and samples it every
five seconds during measurement. The implementations have different
replication protocols, wire framing, process layouts, and post-reboot
recovery behavior. Bloom's page-cache profile fences a prior-boot local
store. The measurement covers a healthy cluster with no forced sync
per measured batch and gives no power-loss guarantee.

The same interposer counts `fsync` and `fcntl(F_FULLFSYNC)` on each server.
It matches the Bloom WAL path or Kafka topic-partition path, and measures
directory and other syncs separately. The paired runner disables stack
sampling and the optional extra WAL I/O counters during measurement.
The counters do not observe OS writeback or uninstrumented kernel paths.

[Paired runner](../bench/bloom-kafka-paired.sh) ·
[Stock client driver](../bench/BloomKafkaConcurrency.java) ·
[Earlier baseline and recovery contract](bloom-kafka-throughput.md)

## Results

Three successful pairs per shape on a 12-core Apple M2 Max with macOS
27.2.1, JDK 21.0.1, and stock Kafka 4.0.0. Each entry shows the median
of three arms and the observed minimum and maximum. The latency columns
summarize each arm's percentile.

| Shape | Backend | Records/s | Payload MiB/s | p50 ACK ms | p99 ACK ms | Throughput CV |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3 × 1,024 B | Bloom | 535.9 [240.4–554.2] | 0.523 [0.235–0.541] | 4.59 [4.32–8.12] | 16.45 [15.25–34.81] | 39.7% |
| 3 × 1,024 B | Kafka | 822.6 [822.1–908.7] | 0.803 [0.803–0.887] | 2.64 [2.50–2.74] | 13.21 [11.69–13.78] | 5.9% |
| 6 × 1,024 B | Bloom | 621.3 [400.0–1,043.0] | 0.607 [0.391–1.019] | 6.49 [4.82–12.85] | 33.79 [15.82–34.95] | 47.5% |
| 6 × 1,024 B | Kafka | 1,637.4 [501.5–1,831.9] | 1.599 [0.490–1.789] | 2.65 [2.38–9.05] | 13.79 [13.05–36.29] | 54.3% |

CV is the sample standard deviation divided by the mean. The host
reported 0.0% idle CPU in every before/after snapshot and one-minute
load averages from 72.40 to 91.14. These are loaded-host observations
from one closed-loop lane. The spread does not support a stable
throughput ratio or a parity claim. An exploratory run was excluded
after Kafka's default retention expired its fixed-timestamp records
during readback. The reported run uses the same retention-disabled
topic configuration in every Kafka arm.

| Shape | Stock producer batch bytes, both | Bloom TCP request bytes | Kafka TCP request bytes |
| --- | ---: | ---: | ---: |
| Small | 3,160 | 3,216 | 3,210 |
| Large | 6,259 | 6,315 | 6,309 |

The batch sizes and request totals come from Kafka producer metrics.
The request totals include the four-byte length prefix. The measured
records-per-request averages were exactly three and six. Bloom's
Produce v4 framing and Kafka's negotiated framing account for the
six-byte difference.

The stock consumer checked 154,590 values across all twelve arms,
including warmups, with contiguous acknowledged and fetched offsets
in each arm. All eighteen timed Kafka ISR samples showed three
in-sync members and three assigned replicas. All three Bloom replicas
reached the expected applied prefix in each Bloom arm. No timed arm
recorded a matched topic-data `fsync` or `F_FULLFSYNC`. Directory and
other syncs still occurred. Each Kafka warmup recorded two
topic-path `fsync` calls, outside the measured windows.

[Per-run metrics](evidence/bloom-kafka-paired/runs.csv) ·
[Ambient snapshots](evidence/bloom-kafka-paired/ambient.txt)

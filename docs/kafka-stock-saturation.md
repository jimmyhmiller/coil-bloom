# Stock Kafka 4.0 saturation-oriented loopback baseline

This sweep measures pinned Apache Kafka 4.0.0 with its stock
`kafka-producer-perf-test.sh`. It is separate from the
[matched Bloom comparison](bloom-queue-vs-stock.md). That comparison
kept the same 6,400-byte batches, 8,192-byte requests, 48 pending
records per producer and per-request client debug logs for both
products. This sweep retains the same 1 KiB uncompressed payloads,
RF3, minimum ISR 3, `acks=all`, and idempotence. The producer perf
client makes unthrottled offers and has no application pending-record
limit. Producer debug logs are off. Its 5 ms linger, 32 MiB buffer
and five in-flight requests per connection remain in force.

The bounded benchmark starts a new three-broker KRaft cluster on
checked loopback ports. Two-partition cases place both leaders on
one broker. Six-partition cases distribute the preferred leaders
evenly over all three brokers. The fixture checks the actual leaders
and ISR before and after each arm. Each arm uses a fresh topic.
It verifies that every producer's successful callback count matches
its requested record count, rejects terminal producer errors, checks
the committed count, and independently counts magic-2, uncompressed
batches in one copy of each partition log. It deletes its test topics
and stops its own processes. Producer arms are bounded by record
count and a 100-second watchdog per producer JVM.

```sh
bash bench/kafka-stock-saturation.sh build/fresh-stock-sweep
ruby bench/kafka-stock-summary.rb build/fresh-stock-sweep
BENCH_STOCK_PLAN=followup bash bench/kafka-stock-saturation.sh build/fresh-stock-followup
ruby bench/kafka-stock-summary.rb build/fresh-stock-followup
```

The stock client's `MB/sec` output divides by 1024², so throughput
here is payload MiB/s. An arm's wall rate is total successful callbacks
divided by the shared launch-to-last-completion interval, including JVM
startup. One Admin sampler measures the sum of the partitions' latest
committed offsets over a shared clock. Peak sustained intervals use
samples 8–18 seconds apart, exclude the first 5% of each run and the
fully drained final sample, and use the outer bounds of the sample
requests to calculate the rate. The sampler adds one small periodic
ListOffsets query. Concurrent results use aggregate offset deltas
on that clock. Callback p99 is reported across lane-level percentiles
without pooling them.

Broker periodic data-log flushing is disabled by setting both flush
intervals to the maximum signed 64-bit value. The original sweep's
syscall filter matches any file in a benchmark topic directory.
The follow-up filters specifically to topic `.log` files, since
the broader count can include indexes and producer state. This tracks
fsync and F_FULLFSYNC observed through the existing macOS interposer
and does not describe how the OS pages dirty data to disk.

## Results

| Batch target | Partitions / leaders | Producers | Launch-to-drain MiB/s | Best committed MiB/s (window) | Callback p99 ms | Modal records/batch |
|---|---:|---:|---:|---:|---:|---:|
| 6,400 bytes | 2 / 1 | 1 | 0.30 | 0.41 (9.63 s) | 32,311 | 6 |
| 64 KiB | 2 / 1 | 1 | 7.67 | 11.97 (9.64 s) | 5,471 | 63 |
| 256 KiB | 2 / 1 | 1 | 16.48 | 23.59 (9.66 s) | 2,227 | 253 |
| 256 KiB | 6 / 3 | 1 | 35.03 | 57.17 (9.66 s) | 1,048 | 253 |
| 256 KiB, repeat | 6 / 3 | 1 | 43.76 | 70.17 (9.69 s) | 704 | 253 |
| 256 KiB | 6 / 3 | 3 | 44.60 | 80.11 (9.65 s) | 402–786 | 253 |
| 256 KiB | 6 / 3 | 6 | 45.76 | 89.19 (9.71 s) | 2,866–3,076 | 253 |
| 1 MiB | 6 / 3 | 3 | 56.38 | 104.39 (9.73 s) | 1,325–1,535 | 1,014 |
| 1 MiB | 6 / 3 | 6 | 54.41 | **108.57 (9.68 s)** | 2,394–2,568 | 1,014 |

The fastest interval used six stock JVMs and leaders distributed
across all three brokers. The six-producer 1 MiB case acknowledged
1,440,000 records and averaged 898.3 records per stored batch.
The three-producer case averaged 936.3. The batch histograms retain
the partially filled batches as well as the mode. All nine completed
arms reconcile **8,412,000 callbacks, committed offsets and stored
records**. Both pre- and post-arm snapshots show three in-sync
replicas on every test partition. The 23 producer JVMs logged zero
terminal send errors and zero record retries. All seven arms with
the exact topic `.log` filter measured zero fsync and F_FULLFSYNC
calls on those files in the timed interval. The older broad filter
recorded four fsync and four F_FULLFSYNC calls in each control arm.
Those calls were not classified by file type.

The 6,400-byte control keeps the old wire limits and co-location,
with one unthrottled stock JVM and a 32 MiB buffer. Its callback
latency includes queues that build under those limits. Compared with
that setup, larger batches and spread leadership lifted throughput.
These different stock workloads explain why the earlier approximately
1 MiB/s matched result was a workload-specific point. The earlier
matched harness remains the direct apples-to-apples Bloom comparison.

Six producers raised the 1 MiB window rate about 4% over three
producers, while whole-arm rate fell and p99 rose. The one-producer
256 KiB repeat varied from 57.17 to 70.17 MiB/s. Sampled one-minute
load ranged from 86.12 to 112.61 on the shared 12-core Apple M2 Max.
The sweep shows diminishing returns at the largest tested setting.
It does not establish a reproducible saturation plateau or general
Kafka capacity.

The first small-control attempt exceeded its watchdog, so its
partial callbacks were excluded. Both replacement controls completed.
Editing the driver while that process was still running interrupted
it between arms. The distributed and follow-up cases then completed
from a frozen driver in fresh clusters. The largest accepted arm
contained 1.44 million 1 KiB payloads, about 4.12 GiB in three replicas
before framing. The fixture deletes topics between arms and removes
the temporary cluster after the sweep.

[Exact producer commands, callback metrics, ISR, batch histograms, host load, and matched samples](evidence/kafka-stock-saturation/)

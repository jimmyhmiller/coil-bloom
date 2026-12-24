# Wide replication send guard

Set `BLOOM_WIDE_SEND_GUARD=1` on the Raft nodes to use the experimental guard. It applies to extended batches over 7,168 bytes with serial per-peer replication. The independent Produce reservation window can remain enabled. The standard broker configuration leaves the guard off.

Bloom keeps one volatile lease per follower in the fixed topology, recording the term, candidate index and the earliest retry time. A duplicate send trigger within 50 ms can produce a header-only AppendEntries on a heartbeat or a commit update. It uses the predecessor index and term and carries the latest committed watermark. A success on that frame verifies the predecessor only. New candidate indexes and terms bypass the prior lease, including a matched NACK that moves the existing backtrack cursor. Ordinary replication triggers reevaluate the lease after its deadline. The 25 ms idle pulse normally gives a retry in 50–75 ms, with additional delay possible under scheduler contention or when the idle pulse defers to incoming work. The guard does not change quorum, offset, durability, sequence, or boot-fence rules.

The extended TCP executor opens a socket per frame and has no connection-generation or asynchronous failure effect delivered to Bloom. A lost connection without Raft feedback therefore recovers through the timed retry. Immediate retry on a bare reconnect is outside this slice.

## Results

The traced stock-client runs each accepted 112 batches, including warmup, of 248,157 encoded bytes with 240 distinct 1 KiB records each. Payload-bearing AppendEntries effects fell from **540 to 224**, or **4.82 to 2.00 per accepted batch**. These counts are the guest's attempted data frames. Header-only heartbeat and commit traffic is excluded.

The four trace-off arms ran off, on, on, off with the same binaries and input settings. Two stock producer connections targeted separate partitions with five offered batches per connection, RF3, default idempotence and acks=all requiring all three replicas. Every arm had stable observed terms, zero record retries, zero measured data-log syncs and exact stock readback of 32,640 records per partition. The Mac's one-minute load average ranged from 159 to 167 across these arms.

| Guard | Payload MiB/s | ACK p50 / p99 (ms) | Peak sampled requests per producer |
| --- | ---: | ---: | ---: |
| Off 1 | 19.191 | 108.9 / 179.8 | 4 |
| On 1 | 16.219 | 133.3 / 209.9 | 4 |
| On 2 | 17.145 | 124.7 / 258.0 | 5 |
| Off 2 | 16.351 | 131.5 / 280.7 | 5 |

These 3.1–3.7 second fixed-work arms show opposing pairwise throughput effects. The guard reduces payload sends but a throughput or tail improvement is inconclusive.

The Bloom reader replay injects the same replication candidate with simulated time. It checks suppression, an empty predecessor heartbeat with the correct commit watermark, exact retry bytes at 50 ms, and immediate sends after candidate index or term changes. A stock extended fixture pauses the third replica before sending and observes local index 2 with commit and apply still at 1. It resumes the follower, drops the successful stock reply over the test relay, verifies the exact retry and original offset, then checks all replicas and same-boot recovery. The cold replay independently checks original offset and WAL-backed exact comparison under the same mode.

Raw logs are under `build/wide-send-guard-*`. The full gate command is `BLOOM_WIDE_SEND_GUARD=1 BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify`.

The full gate exited 0. Log: `build/wide-send-guard-verify.log`.

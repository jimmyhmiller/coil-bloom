# Post-fix wide Produce comparison

The December 2, 2026 run compared native Bloom's opt-in indexed, file-backed page-cache path with stock Kafka 4.0 on the same Apple M2 Max Mac. The run order was Bloom, Kafka, Kafka, Bloom. The Mac has 12 logical CPUs and the one-minute load average at arm boundaries was 187.99–197.27. These are measurements on a heavily loaded shared host.

Both backends used the same Kafka 4.0 Java producer and consumer harness, two producer connections pinned to separate partitions on a common Kafka listener, default idempotence, RF3, and acks=all. Kafka required all three ISR members and Bloom required all three Raft replicas to acknowledge. Bloom's two partition Raft groups run in six processes plus the gateways, while Kafka runs three brokers. There were eight warmup and 128 measured batches per partition. The producer's default maximum of five in-flight requests was unchanged, with the harness offering at most one unacknowledged batch per producer. Client linger was 100 ms. Each run acknowledged 60 MiB of measured record payload, with request logging and product timing traces off.

| Arm | Measured duration (s) | 10 s payload (MiB/s) | 10 s record ACK p50 / p99 (ms) | 10 s ACKed records p0 / p1 | Full phase (MiB/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bloom 1 | 17.697 | 3.375 | 137.836 / 152.051 | 17,280 / 17,280 | 3.390 |
| Kafka 1 | 14.045 | 4.289 | 107.345 / 162.434 | 21,840 / 22,080 | 4.272 |
| Kafka 2 | 14.219 | 4.172 | 108.915 / 157.831 | 21,360 / 21,360 | 4.220 |
| Bloom 2 | 18.411 | 3.234 | 139.907 / 177.372 | 16,560 / 16,560 | 3.259 |

Windows use elapsed [1, 11) seconds of each timed phase and count ACKed value bytes. Record ACK latency runs from the application calling send to the successful callback, so it includes batching and client wait. The paired window rates put Bloom about 21–22% below Kafka. This scoped result includes the 100 ms linger and a one-batch offer budget per connection. The separate stock Kafka saturation run used a different workload and larger offered concurrency.

All four arms returned exact stock consumer bytes and contiguous offsets [0, 32640) on each partition, including warmup. Client record retry totals and measured data-log fsync and full-sync calls were zero in every phase. Stored batches were 240 distinct 1,024-byte values with a 248,157-byte uncompressed encoded batch. The largest client-reported request was 248,212 bytes for Bloom and 248,207 for Kafka, with the versions negotiated by the same client. Pre/post Bloom Raft terms, roles, and leaders matched on all six members. Kafka reported the same co-located leader and three ISR members on both partitions at both endpoints, and persisted a single leader epoch on each replica.

At completion, every Bloom replica had matching committed and applied tails, 139 in partition 0 and 137 in partition 1, including metadata. The run used fresh journals per arm and never reset them mid-arm. The file-backed profile retains index metadata as history grows and uses a two-frame, 640 KiB hot cache and a 16 MiB tick arena per Raft process. The WAL uses 512 KiB segments and a 320 KiB per-transaction frame bound. Its 262,144-byte guest batch limit, 250-record bound and 278,528-byte client frame ceiling were above the measured shapes. An earlier post-fix isolated run demonstrated 1,000 data batches per partition with tails 1,003 and 1,001. The current runs did not reach those depths. A separate 400-batch recovery run measured 38,400 bytes of locator metadata, 8,256 bytes of dense index, 33,024 bytes of keyed index, and 541,728 bytes of durable rows on one replica, with zero owned wide payload bytes. Index memory was not resampled during timing. The pre-fix deep run did not complete exact readback, so it supplies no qualified before/after rate.

## Five-batch offer budget

A second alternating comparison offered up to five unacknowledged batches per producer with 240 measured batches per partition. The Kafka client's `requests-in-flight` gauge sampled at 5 ms reached four outstanding requests on each producer in every arm. This is a sampled client request count across nodes, including any metadata traffic, and a lower bound on peak depth. It came from the regular client with request logging off.

| Arm | Measured duration (s) | Full phase payload (MiB/s) | Record ACK p50 / p99 (ms) | Record retries |
| --- | ---: | ---: | ---: | ---: |
| Bloom 1 | 6.862 | 16.394 | 135.779 / 257.178 | 1,920 |
| Kafka 1 | 2.028 | 55.474 | 36.672 / 112.852 | 0 |
| Kafka 2 | 2.013 | 55.884 | 35.469 / 85.584 | 0 |
| Bloom 2 | 7.966 | 14.122 | 160.575 / 307.981 | 1,920 |

These are 112.5 MiB fixed-work phases that all drained within eight seconds. At Kafka’s observed rate, the harness’s current 1,000-batch cap per partition would supply about 8.4 measured seconds after warmup. Sustaining that rate for ten seconds would take about 1,190 batches per partition, before warmup. The host's one-minute load average ranged from 186.55 to 189.94. The stock consumer verified exact bytes and offsets [0, 59520) per partition in all arms. Data-log sync counters stayed at zero. Bloom reported eight retryable Produce requests per arm following client disconnects, four per producer. Both Bloom partition leaders and terms matched before and after. Every replica finished committed and applied through tails 251 and 249. Kafka retained the same leaders and ISR3. Offline headers on all replicas showed the same 240-record, 248,157-byte stored batch in both backends. The retry cost is included in the observed Bloom rate and tails. The runs did not identify the cause of the disconnect.

## Reproduce

From the repo root, supply the normal native broker binaries compiled from the post-fix checkout and run the paired harness. If omitted, the harness builds the binaries itself.

```sh
BENCH_LEADER_PROOF=1 BENCH_EXTENDED_PENDING_BATCHES=1 BENCH_EXTENDED_DEPTH=1000 \
  BENCH_BINARIES=build/stall-probe-fixed-bin \
  ./bench/bloom-kafka-extended-paired.sh build/postfix-one-paired 8 128
```

For the higher offer budget, add `BENCH_SAMPLE_REQUEST_DEPTH=1`, set `BENCH_EXTENDED_PENDING_BATCHES=5`, and pass `build/postfix-five-paired 8 240` to the same harness.

The local artifact directories contain tool and binary hashes, JVM result logs, sync probes, host and ISR snapshots, final Raft depths and stored batch shapes.

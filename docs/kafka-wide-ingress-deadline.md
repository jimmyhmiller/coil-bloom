# Wide Produce ingress deadline

Two stock Kafka 4.0 producers sent 240 × 1 KiB records per batch to separate partitions whose leaders shared a Bloom gateway. The indexed, file-backed page-cache profile used RF3, default idempotence and acks=all with three required acknowledgements. The client offered five batches per producer. Sampling the client's request gauge every 5 ms observed up to four outstanding requests on each producer. The serial gateway had one admitted Produce awaiting a reply per connection and partition. Each partition had one such stream. Additional wire requests remained in the ingress buffer or socket.

The first trace caught the gateway retiring both connections with `expanded-input` rather than `await-reply`. Both held 278,528 input bytes at expiry. One connection had consumed 173 wide requests and the other 175. Of those, 171 and 172, respectively, reduced the buffered length from 278,528 bytes to 30,316 bytes, still above the 8,192-byte base lease. After the last return to the base buffer, each retained a single expanded lease across a run of successful requests. The lease's original five-second timer then closed the connections, and the stock client retried four requests on each.

The trace observed the full 1,114,120-byte shared budget in use while the two client leases and two peer frames overlapped. It recorded no allocation denials and matched 2,004 acquisitions to 2,004 releases. The timer was tied to the lifetime of the expanded lease and continued counting across successful guest consumption. Slow scheduling, peer write blockage or partition admission would delay consumption, but the valid requests continued to be consumed while the lease aged. The trace identifies the disconnect mechanism. It does not attribute the remaining throughput gap to a particular stage.

The stream executor now starts the next incomplete frame's five-second deadline when the guest consumes a complete prefix and the next frame is already in the expanded buffer. Socket reads alone do not extend it. The base-buffer compaction path still returns the lease as soon as the remainder fits. Connection, allocation and reply limits are unchanged. Kafka and Raft ordering, retry and ACK rules are unchanged.

The native wide-channel regression feeds one complete frame followed by part of the next, checks that the first response did not release the expanded lease, then finishes the second after the old deadline and inside its own deadline. The original executable resets the socket. The fixed executable replies with the expected CRCs and returns the allocation. The existing check also fills the shared budget with incomplete frames and checks reclamation and small request progress.

Trace artifacts are under `build/five-disconnect-trace`. Focused before/after results are `build/five-deadline-regression-before.log` and `build/five-deadline-regression-after.log`.

## Post-fix paired workload

Two counterbalanced pairs used eight warmup batches and 240 timed batches per partition. Every arm acknowledged 115,200 measured records (112.5 MiB of value bytes). Stored batch metrics were 248,157 bytes and 240 records. The largest client request was 248,212 bytes for Bloom and 248,207 for Kafka.

| Arm | Seconds | Payload MiB/s | ACK p50 / p99 (ms) |
| --- | ---: | ---: | ---: |
| Bloom 1 | 7.304 | 15.403 | 150.176 / 182.463 |
| Kafka 1 | 1.643 | 68.482 | 27.790 / 78.845 |
| Kafka 2 | 1.828 | 61.554 | 33.570 / 77.375 |
| Bloom 2 | 7.320 | 15.368 | 150.783 / 190.480 |

All arms had stable pre/post leader observations, no retries, zero measured data-log syncs and exact stock consumer readback for offsets [0, 59520) in each partition. The failure-only deadline trace emitted no events. Detailed request and tick traces were off. Host one-minute load ranged from 161.45 to 168.01, versus 186.55–189.94 for the previous pairs. Bloom throughput remained in its earlier range of 14.12–16.39 MiB/s and its observed p99 dropped from 257–308 ms to 182–190 ms. The host load changed between runs, so the tail comparison is observational. The disconnect fix leaves a substantial throughput gap in this serial gateway workload. These are fixed-work rates and all phases lasted less than ten seconds.

With the post-fix gateway in the native binary directory, run from the repository root.

```sh
BLOOM_TCP_DEADLINE_TRACE=1 BENCH_SAMPLE_REQUEST_DEPTH=1 BENCH_LEADER_PROOF=1 \
  BENCH_EXTENDED_PENDING_BATCHES=5 BENCH_EXTENDED_DEPTH=1000 \
  BENCH_BINARIES=build/five-deadline-after-bin \
  ./bench/bloom-kafka-extended-paired.sh build/five-deadline-fixed-paired 8 240
```

Full verification with `KAFKA_VERIFY=1 ./dev verify` exited 0. Log: `build/five-deadline-full.log`.

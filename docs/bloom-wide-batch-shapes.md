# Wide batch experiment with stock Kafka 4.0

An uncompressed 63 KiB payload took roughly five times as much server CPU
when split into 63 records. Gateway validation accounted for most of the
difference. The two shapes used the same RF3 Bloom page-cache topology and
stock Kafka 4.0 client with default idempotence and `acks=all`.

## Method

Run `./bench/bloom-kafka-wide-batches.sh NEW_OUTPUT_DIRECTORY 20 180`. It
builds native binaries on the first arm and reuses them thereafter. The
recorded runs reused binaries from the verified wide page-cache build via
`BENCH_BINARIES`. The harness enables the Bloom window, sequence index,
gateway pipeline and partition queue. The workload uses one producer,
flushes after each offered batch, and alternates partitions. Each arm has
20 warm-up batches and 180 timed batches. Fresh stores keep depth below
the 256-row durable bound. Observed tail, commit and apply agreed on all
six members (103 entries per p0 replica, 102 per p1 replica).
The first mixed Produce is outside the timed window.

Timing uses wall time from the first timed submission to the last complete
batch ACK. Batch latency includes producer submission and flush. Process
CPU is summed across six Raft nodes and three gateways. Kafka NetworkClient
debug logging, Bloom traces and stack sampling are disabled in the six
throughput arms. The two traced arms and the separate gateway stack sample
are diagnostic runs. The host was a shared Apple M2 Max with one-minute
load averages around 103–131 during the recorded series. Measurements
describe this serial workload on that host.

## Actual wire shapes

The diagnostic runs matched 180 requests and 180 successful responses per
shape, with 90 batches per partition, one outstanding request at a time,
zero retries, and no partition errors. The record count comes from the
gateway validation/admission rows and the contiguous stock ACKs.

| Shape | Records × value bytes | Payload bytes | Encoded batch bytes | Produce frame bytes |
| --- | ---: | ---: | ---: | ---: |
| Few | 4 × 16,128 | 64,512 | 64,617 | 64,672 |
| Many | 63 × 1,024 | 64,512 | 65,140 | 65,195 |

Frames include the four-byte length prefix. The cap is 73,728 bytes.
Two of either wide batch exceed the cap before adding framing. The
stock producer sent one wide batch plus a 470-byte encoded batch on
the sibling partition in one frame, at 65,150 bytes for the few arm
and 65,673 bytes for the many arm. Both partitions returned exact values
and offsets.

All nine completed runs verified exact stock consumer readback, including
warm-up and mixed traffic. The few fixture read p0 [0,404) and p1
[0,401). The many fixture read p0 [0,6363) and p1 [0,6301). The measured
Produce windows added zero WAL `fsync` and `F_FULLFSYNC` calls.

## Throughput with tracing disabled

| Pair | Shape | Payload MiB/s | Records/s | Batch ACK p50 ms | Batch ACK p99 ms | Server CPU ms/batch |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Few | 2.620 | 170.33 | 22.569 | 59.295 | 21.778 |
| 1 | Many | 0.573 | 586.67 | 98.149 | 276.442 | 100.444 |
| 2 | Many | 0.705 | 722.16 | 83.498 | 162.030 | 96.000 |
| 2 | Few | 3.698 | 240.41 | 15.293 | 40.489 | 19.722 |
| 3 | Few | 3.845 | 250.01 | 15.013 | 46.225 | 20.389 |
| 3 | Many | 0.741 | 758.63 | 77.256 | 184.639 | 97.889 |

## Stage attribution

| Diagnostic stage | Few | Many |
| --- | ---: | ---: |
| Validation wall p50, ms | 1.125 | 58.709 |
| Validation tick evaluation CPU, mean ms/batch | 0.278 | 55.903 |
| Gateway-to-Raft delivery p50, ms | 0.777 | 0.795 |
| Raft admission evaluation p50, ms | 1.872 | 1.935 |
| Forward to both followers p50, ms | 3.572 | 3.711 |
| Reply assembly p50, ms | 0.649 | 0.625 |

There was one validation tick per batch in both arms. The many-record
gateway stack sample attributed 273 of 513 samples to
`merge-values! → insert-row!` under the generated tick, including 181
under `bud-value.same?`. These are stack samples, and the equality
samples do not establish that entire byte buffers were compared. The
same-byte workload and the stable Raft stages point to repeated work
inside the validation fixed point. The traced payload rates were 3.436
and 0.781 MiB/s for few and many respectively. Shared-host variation
prevents isolating tracing overhead from those comparisons.

The next target is the bounded fixed point. Evaluate only newly reached
cursor rows and deduplicate the validation intermediates on request
and record ordinal, keeping one retained batch value for the request.
Check the change against the same malformed-batch cases and verify that
the 63-record arm spends less CPU in merge and tuple equality at the
same encoded byte count before increasing the limits.

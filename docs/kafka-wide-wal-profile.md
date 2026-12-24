# Wide Produce admission and WAL profile

The workload used two stock Kafka 4.0 producer connections, two partitions, five offered batches per connection, RF3/all-three acknowledgement, default idempotence, the indexed extended Produce window and file-backed page cache. Both the wide-send guard and producer-authority sharing were off. Every data batch contained 240 distinguishable 1 KiB records in 248,157 encoded bytes. Shallow arms used 8 warmup batches per partition and deep arms used 280. Each arm timed the subsequent 96 batches per partition. There were no mid-run resets.

## Low-overhead control

| History at start of timed interval | Trace off MiB/s | I/O counters and 2 ms external sampling MiB/s |
| --- | ---: | ---: |
| 8 batches per partition | 17.812 | 17.204 |
| 280 batches per partition | 18.397 | 17.749 |

All four arms completed exact stock consumer readback and recorded zero producer retries and timed data-log syncs. Profiling plus counters corresponded to about 3–4% lower observed throughput in these single pairs. The shallow external attach produced no usable stacks. The deep leader produced 817 wall-clock stack samples, including 642 in poll and 103 directly in CRC32C under WAL-reference reads during replication encoding. The latter is about 13% of all samples and 59% after excluding poll. These are sampled wall stacks, with no conversion to CPU time. The deep follower had many more idle samples and too few checksum stacks to estimate a separate share.

An isolated profiling build added thread CPU clocks around the WAL writer, existing CPU tick marks and keyed candidate counters. It also completed exact readback and zero timed data syncs at both depths. Its observed rates were 17.597 MiB/s shallow and 19.906 MiB/s deep. Host and scheduling variance prevent a single overhead correction.

## Where the work went

Ranges below are node-level per-batch medians across the two depths, milliseconds of thread CPU unless noted. Only ticks writing a new wide frame are included. The existing tick trace includes adjacent work in the same clock interval.

| Stage | Leaders | Followers |
| --- | ---: | ---: |
| Guest evaluation | 4.66–4.78 | 0.06–0.12 |
| Entire WAL stage | 1.84–1.87 | ~1.9–2.4 |
| WAL CRC32C alone | 1.437 | 1.44–1.53 |
| Frame construction before CRC | 0.143–0.144 | 0.14–0.62 |
| Prepare edits | ~0.017 | 0.017–0.035 |
| Publish, including file operations | 0.157–0.170 | 0.16–0.19 |
| Install reference rows | 0.004–0.005 | 0.005–0.006 |

At the deeper history the residue between leader admission tick completions and prior **traced** tick completions had medians of 8.17–8.92 ms and p99 of 32.1–33.5 ms. This is wall inter-event time with untraced ticks, scheduler time, poll, and work for other requests mixed in. It is insufficient to identify scheduler latency separately. Leader evaluation remained around 4.7 ms at both depths. The scoped allocation-authority journal rule examined about six keyed candidates per accepted batch in partition zero, from 549 examined by 93 batches to 2,256 by 376. The indexed sequence-to-journal rule examined ~1.1–1.3 candidates per accepted batch. For instance it examined 116 at 93 batches and 476 at 376 on partition zero. Partition one examined 96 at 105 and 440 at 376. These are compiler probe counters for those joins. They do not measure all hash probes or CPU spent in sequence rules.

The on-disk wide frame was exactly 248,280 bytes on every replica at both depths. There was one full 248,157-byte payload copy into each newly encoded frame and one CRC pass over its 248,256-byte body. Replicated ingress and reference materialization also move bytes. No full physical copy counter was available; the captured stack shows CRC under cache-miss reads, separate from the publication checksum. The file-backed value installed after commit is a locator.

Each replica retained 104 wide frames in 52 segments in shallow runs and 376 in 188 segments in deep runs. Exactly half of the 96 timed wide writes rolled segments on each replica. Publisher CPU medians by kind were 0.10–0.12 ms without rollover and 0.17–0.20 ms with rollover. The stock controls wrote about 25.84 MB per replica shallow and 93.41 MB deep, including metadata. The end-of-run counters included startup, warmup, timed Produce and readback. The shallow leaders had 576–582 open calls and 316–322 write calls; deep leaders had 2,072–2,078 open calls and 1,132–1,138 writes. Followers had 473–482 and 1,708–1,720 opens respectively, and equal per-partition write counts. There were as many successful closes as opens, and one fewer seek than open per process. This counts opened read paths as well as append paths. Segment rollover and opens are visible, but the isolated publication CPU ranks well below checksum CPU.

## Change and verification method

The general CRC32C codec now uses a sixteen-entry lookup table advancing the same reflected Castagnoli polynomial four bits at a time. It preserves the existing seed, final XOR, output, byte layout and durability protocol. Bloom rules and the journal format are unchanged. The normal receipt fixture checks the standard vector, all 256 single bytes and several buffer lengths through 262,144 bytes against the old bitwise algorithm. The grouped torn-frame test passed with both cached and synced appends and verified the surviving frame and recovered local batches.

Raw evidence is in `build/wal-depth-*`, `build/wal-cpu-*` and `build/wal-crc-*`. The isolated profiling source is in `build/wal-profile-src`. All sampled wall-clock and thread-CPU figures should be read with the trace-off controls above.

## Checksum result

In the deep isolated probe, leader frame CRC went from 1.437 ms median to 1.300–1.302 ms and p99 from 2.11–2.13 ms to 1.63 ms. Follower medians went from 1.45–1.53 ms to 1.30–1.32 ms. The candidate's leader evaluation was ~4.10 ms, compared with ~4.67 ms in the old deep probe. That comparison also differs in keyed work-counter settings, so only the isolated checksum delta is attributable here. In a cross-version run, the old binary wrote both cached and synced grouped WALs. The new binary recovered their complete frames and rejected a copy truncated by one byte.

| Trace-off arm | MiB/s | ACK p50 / p99 (ms) |
| --- | ---: | ---: |
| Shallow old 1 | 18.429 | 113.3 / 200.0 |
| Shallow table 1 | 18.738 | 113.2 / 195.7 |
| Shallow table 2 | 16.891 | 129.5 / 203.1 |
| Shallow old 2 | 17.473 | 124.4 / 188.2 |
| Deep table | 19.225 | 110.2 / 217.3 |
| Deep old | 18.074 | 118.7 / 188.8 |

All arms had stable observed terms, no producer retries, zero measured data-log sync, and exact stock readback including warmup. These timed intervals were about 2.3–2.8 seconds. The shallow pairs disagree on throughput direction and the faster deep arm had a worse p99. Host load was high and changing. Keep the generic CRC change on the strength of exact equivalence and lower isolated CPU, without attributing an end-to-end gain.

The remaining largest unresolved CPU cost is leader evaluation and WAL-reference work. The smallest follow-up is to count per-tick cache misses and full bytes materialized by frame locator, split by replication encoding and sequence evaluation. That would test whether repeated cache eviction across three live reservations makes a third bounded cache slot or admitting a freshly published frame into the cache worthwhile. Publication syscalls and observed history growth have weaker evidence as optimization targets.

The full gate passed with `BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify` after removing the benchmark environment from the first attempt. Final log: `build/wal-crc-verify-clean.log`.

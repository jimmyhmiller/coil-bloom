# All-Coil ARM CRC32C

Bloom's generic CRC32C module uses the installed Coil compiler's existing target-checked `primitive/machine-code` facility. It emits a short Apple AArch64 C-ABI leaf kernel using `crc32cx` for complete eight-byte words and `crc32cb` for tails. The code bounds each load, including at unaligned addresses. Coil supplies the return instruction. On Darwin AArch64, a cached runtime `hw.optional.armv8_crc32` check gates execution. An unavailable feature or failed probe uses the existing Coil nibble table. On other compilation targets, only the table path is called. Set `BLOOM_PORTABLE_CRC32C=1` before process start to force that table path on Darwin AArch64.

Normal `coil build src/bud-election-node.coil --release` and the corresponding Kafka node build use no extra link object or runtime tool. Disassembly contains both CRC32C instructions and the Mach-O dependency listing contains only libSystem. The low-level kernel is in `src/crc32c.coil`. Kafka and Raft rules, checksums stored in the WAL, and persistence policy are unchanged.

The sibling Coil tree at d77d93156f3c had an untracked `coil` file. No sibling source changes, compiler builds, global installs or commits were needed. Local builds used the existing toolchain.

## Compatibility

The normal receipt fixture compares the standard CRC vector, all single-byte inputs and 16 alignments at lengths spanning zero, short tails, the eight-byte boundary and up to 262,144 bytes against the old bitwise algorithm. It passed under debug checks with hardware active and the exact table fallback. A standalone application reported hardware selection both ways under LLVM and Coil's native backend on the Mac. Cross-emitted IR for x86_64 Darwin and both AArch64 and x86_64 Linux selects the table and omits the ARM kernel call. Those other targets were inspected as IR only.

The previous table binary wrote grouped journals in cached and synced modes. The new all-Coil hardware binary recovered the intact old journals and discarded a one-byte-truncated suffix. The previous surviving batch remained accessible. Captured results are in `build/coil-crc-cross.log`.

## Matched stock benchmark

Four fixed-work runs used the same two broker binaries in table/default/default/table order, switching only the CRC environment override. Each run used stock Kafka 4.0, two producers, two partitions, the indexed extended Produce window and file-backed page cache. The send guard and authority sharing were off. Brokers required all three replicas, with default idempotence and acks=all. Batches contained 240 distinct 1 KiB records, 248,157 bytes encoded. Each arm warmed eight batches and measured 128 per partition. All arms reached four sampled client requests per connection, held stable observed terms, and returned exact stock readback of 32,640 records per partition. Producer retries and timed data-log sync counts were zero. The one-minute host load ranged from 98 to 107.

| Arm | Payload MiB/s | ACK p50 / p99 ms | Timed seconds |
| --- | ---: | ---: | ---: |
| Table 1 | 17.905 | 122.5 / 198.8 | 3.351 |
| ARM 1 | 33.831 | 60.6 / 124.8 | 1.774 |
| ARM 2 | 32.276 | 64.7 / 127.1 | 1.859 |
| Table 2 | 17.345 | 124.4 / 190.6 | 3.459 |

The paired increases were 89% and 86%. These are short fixed-work rates. Raw logs and binary checksums are under `build/coil-crc-*`; the receive and recovery fixtures use the normal reader path.

The full gate passed with `BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify` and no compiler wrapper or foreign link object. Log: `build/coil-crc-full.log`.

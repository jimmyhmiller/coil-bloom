# WAL reference consumers and ARM CRC32C

## Materialization

The isolated diagnostic build logs one record per WAL-reference copy, with cache hit/miss, process, locator and copied bytes. Generic exact equality has a separate marker, and addressed encodes are attributed to their relation. No payload bytes are logged and cache policy is unchanged. A locator is counted separately on each replica. A cache hit still copies the requested range into its target. These counts exclude repeated byte views within the same epoch that reuse an arena allocation without calling the reference again.

Both runs used stock Kafka 4.0, two producers, the indexed extended Produce window, five offered batches per connection, default idempotence, RF3/all-three ACK and 248,157-byte encoded batches of 240 distinct 1 KiB records. Send guard and authority sharing were off. The two histories began timing at eight and 280 batches per partition. The 96 measured batches per partition had exact readback, zero producer retries and zero measured data-log syncs. Both runs also performed exact stock readback after restarting all six Raft processes.

The following write-path counts begin at the first tick observing each replica's 9th or 281st wide entry intent and continue through the trace. The cutoff is based on entry intent rather than a synchronized client wall-clock marker. It can include adjacent work crossing the boundary. Bytes are decimal.

| Consumer | Shallow misses / hits / locators / bytes | Deep misses / hits / locators / bytes |
| --- | ---: | ---: |
| Leader replication encoding | 192 / 386 / 192 / 143,434,746 | 191 / 377 / 192 / 140,953,176 |
| Leader exact equality on sequenced-admission ticks | 0 / 105 / 97 / 26,056,485 | 0 / 97 / 93 / 24,071,229 |
| Follower exact equality | 298 / 181 / 304 / 118,867,203 | 303 / 188 / 305 / 121,845,087 |
| Other follower evaluation, mainly small ranges | 99 / 4,509 / 384 / 20,736 | 92 / 4,516 / 384 / 20,736 |

The equality marker is generic. The leader grouping observes `authorized_append` in the same tick, so it does not claim a particular sequence predicate generated each equality. The high-volume categories remained similar at matched load. More elapsed history increased total readback, with no proportional rise in measured write-path reference materialization. Leader replication made roughly three full reads per accepted batch while missing about once. Follower equality had more misses than hits and materialized more bytes than leader sequenced-admission equality.

Full stock Fetch before restart showed 208 misses, 104 hits, 208 locators and 77,424,984 copied bytes shallow, versus 752 misses, 376 hits, 752 locators and 279,921,096 bytes deep. Both have 1.5 materializations per distinct locator. Startup replay reads WAL segments sequentially outside the reference cache. It validated 1,914 frames (624 wide), 155,016,438 bytes shallow, and 6,810 frames (2,256 wide), 560,434,614 bytes deep across six replicas. Cache hits and misses are inapplicable to the sequential scan.

## Hardware CRC experiment

The Mac advertised `hw.optional.armv8_crc32=1`. The isolated Coil build calls a C-ABI checksum helper linked with an explicit object. The helper checks that feature at runtime once, and only the ARM routine is built with the CRC target attribute. It uses Castagnoli CRC32C over 8-byte words and byte tails. The Coil table path remains the fallback when the helper reports the feature unavailable. No CRC or storage semantics move into host protocol code.

The accelerated implementation matched the table on the standard vector, empty input, 16 alignments, short and 256 KiB inputs, and all 1,138 historical WAL frames from a previously written deep journal. A forced-unavailable Coil build also passed its CRC oracle fixture. A separate C microbenchmark over a 248,256-byte frame body measured 1.17–1.20 ms CPU for the nibble table and 0.030–0.034 ms for the ARM routine. This microbenchmark excludes Coil FFI dispatch, broker work and disk I/O.

The separate stock benchmark had the diagnostics and both earlier experiments off, with identical cache settings and 128 timed batches after eight warmup batches per partition. Every arm read back exact bytes and offsets, and measured zero data-log syncs.

| Arm | MiB/s | ACK p50 / p99 (ms) | Stable pre/post terms |
| --- | ---: | ---: | --- |
| Table 1 | 16.456 | 134.1 / 228.7 | yes |
| ARM 1 | 31.070 | 65.1 / 126.7 | yes |
| ARM 2 | 33.263 | 61.3 / 118.2 | yes |
| Table 2 | 17.549 | 123.3 / 230.9 | no, excluded |

The optimized builds show a large improvement on this fixed-work workload. Only one table arm qualifies, so these results do not establish a repeated paired speedup. No cache modification contributed to the ARM result.

The grouped torn-frame check passed on the accelerated Coil build. Production source and defaults retain the Coil table. The hardware path currently needs an explicit external object on the link line and there is no repository-standard compiler primitive or portable package integration in this slice. The prototype, source, benchmark and reducer are under `build/wal-crc-arm-ffi`, `build/wal-arm-crc-*`, `build/wal-consumer-probe` and `build/wal-consumer-refined-*`.

The isolated accelerated build passed the full `BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify` gate via its link wrapper. Initial gate attempts exposed relocated lang-kit path resolution in the scratch package. The successful run used consistent absolute manifest paths. A separate cross-version torn-frame fixture wrote cached and synced grouped journals with the existing Coil table binary, then reopened them with the ARM binary. Complete frames replayed and torn suffixes were discarded. Logs are `build/wal-arm-crc-isolated-verify-fixed.log` and `build/wal-arm-crc-cross-version.log`.

### Qualified timing repeat

A second counterbalanced comparison ran ARM/table/table/ARM with unchanged cache and client settings. All arms had four sampled outstanding requests per producer, stable observed terms, zero client retries, exact stock readback of 32,640 records per partition and zero measured data-log syncs. The one-minute host load ranged from 118 to 124.

| Arm | MiB/s | ACK p50 / p99 (ms) |
| --- | ---: | ---: |
| ARM 3 | 32.274 | 62.0 / 125.4 |
| Table 3 | 17.945 | 119.6 / 187.0 |
| Table 4 | 17.818 | 120.4 / 194.0 |
| ARM 4 | 34.080 | 57.7 / 122.8 |

The qualified pairs gained 80% and 91% in acknowledged payload throughput. Timed phases lasted 1.8–3.4 seconds, so this establishes the effect on the fixed-work workload. It does not establish a saturation rate.

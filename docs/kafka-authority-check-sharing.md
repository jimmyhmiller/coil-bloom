# In-flight producer-authority checks

`BLOOM_PRODUCER_CHECK_SHARE=1` enables the experiment on gateways that already use the page-cache Produce continuation path. The default remains one authority check per sequenced batch.

The designated partition-zero authority looks for the allocation marker at that producer ID in the Raft journal and requires a matching applied entry. It answers only as a ready leader in the current term. The gateway already rejects every nonzero epoch before sequenced Produce enters this path. The target partition still runs its own leadership, readiness, sequence, retry and all-three ACK rules. The boot fence and journal are unchanged.

The Bloom gateway groups live validated waiters by producer ID and the currently observed allocator endpoint and term. The oldest ticket sends one check. Only a positive reply matching that ticket, ID, endpoint and current term can release the group. A rejection or unavailable reply completes only its originating ticket. Other requests must reach the authority independently. A changed route fails affected waiters with a retryable leadership error and invalidates their group. Each shared entry is tied to live requests and the 2,200 ms lookup deadline. The gateway drops it when the response arrives or when no current waiter remains. Later requests perform a fresh check.

This slice retains no positive or negative results after completion. The gateway currently learns the peer and Raft term, with no separate authority incarnation or configuration token that would fence an allocator reinitialized under the same endpoint. A positive cache needs a design that covers that reset and preserves the current authority/readiness contract.

## Wide stock-client results

Two Kafka 4.0 producers on separate partitions sent batches with 240 distinct 1 KiB records (248,157 encoded bytes), with five offered batches per connection, default idempotence, RF3/all-three ACK and file-backed page cache. The Produce window was on and the wide-send guard was off throughout.

The two qualified trace arms accepted 80 batches apiece including warmup. The number of gateway `check_producer` round trips issued fell from **80 to 38** with sharing. Both emitted 80 authorized appends, reached four sampled outstanding requests per connection, recovered the exact 9,600 records per partition, and recorded stable observed terms, zero retries and zero measured data-log syncs.

Final trace-off measurements used eight warmup and 96 timed batches per partition in off/on/on/off order. All arms eventually had exact stock readback of 24,960 records per partition.

| Arm | MiB/s | ACK p50 / p99 (ms) | Outcome |
| --- | ---: | ---: | --- |
| Off 1 | 15.095 | 144 / 276 | Stable terms, zero retries and syncs, depth 5 / 4 |
| On 1 | — | — | Excluded, 2,400 record retries and 12 timed WAL fsyncs |
| On 2 | 17.952 | 121 / 176 | Stable terms, zero retries and syncs, depth 4 / 4 |
| Off 2 | — | — | Excluded, 2,400 record retries and 12 timed WAL fsyncs |

Host one-minute load was around 121–133. There is one eligible arm per side and the achieved depths differ. The data establish fewer authority messages, with no reliable throughput or latency attribution. A provisional implementation before the stale-route and rejection isolation refinements had four healthy arms, ranging from 14.76–17.56 MiB/s off and 16.06–17.78 MiB/s on. These are separate runs.

The full gate command is `BLOOM_PRODUCER_CHECK_SHARE=1 BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify`. It propagates the experiment into the applicable stock retry/failover and raw identity checks. Raw evidence is under `build/check-share-final-*`. The provisional logs and summaries are under `build/check-share-*`; interim WAL segments from this task were reclaimed after exact readback to leave room for the gate.

## Verification

The full gate passed with sharing and the extended Produce window enabled. Its raw fixture rejected producer ID 99 both before and after allocator leader replacement, rejected a nonzero epoch, and used the original allocated ID on both partitions after the current-term barriers. The stock producer reused its identity after both leaders and their gateway died. The wide lost-ACK and cold WAL paths returned original offsets with exact readback and zero additional measured data-log syncs. An earlier full run stopped on ENOSPC. A second attempt stopped at the unrelated lattice-field negative fixture while space was low, and an isolated reproduction reported ENOSPC while staging that fixture. The completed run is `build/check-share-verify-third.log`.

## Matched timing repeat after verification

The same binary and workload ran on/off/off/on. Each arm had stable observed terms, four sampled outstanding requests on each connection, exact readback of 24,960 records per partition, zero record retries, and zero measured data-log syncs. One-minute load was 182–188.

| Arm | MiB/s | ACK p50 / p99 (ms) |
| --- | ---: | ---: |
| On 3 | 17.584 | 122.874 / 209.442 |
| Off 3 | 17.717 | 121.957 / 202.239 |
| Off 4 | 17.722 | 122.266 / 180.662 |
| On 4 | 17.240 | 127.591 / 194.967 |

Sharing did not improve either pair. It remains opt-in.

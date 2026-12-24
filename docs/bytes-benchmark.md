# End-to-end 1 KiB Raft byte path

The strict-sync TCP path now accepts up to 64 opaque records in one local journal
write and sync. A client can overlap completion waits for several accepted batches.
Followers receive up to 64 records per AppendEntries, and acknowledge only after
writing and syncing the changed suffix. The leader sends to both followers
concurrently. Each follower has one outstanding AppendEntries; the client window
overlaps local writes, replication, and completion without speculative follower
progress. The existing guest current-term/quorum rule authorizes advancement.

The byte TCP frames carry uncompressed raw records. JSON remains for control,
legacy integer workloads, and the JSON ablation. The leader wakes the replication
scheduler on new local records and progress. On the native interface, the node
updates a cached term array only on a stable write or recovery. The follower
projects **exact same-position payload equality** into the Coil prefix planner's
comparison token; this is a byte comparison with the actual local entry. It does
not rely on a digest or a truncated payload. The original integer frames still load.

## Design and evidence

All benchmark trials ran on the same Apple M2 Max and local APFS volume. Both RF3
measurements use one partition, one client, 1,024-byte uncompressed payloads with
identical sequence/content, 64 warmup records, and a two-second submission window,
plus completion drain. The grouped workloads precompute payloads before timing.
The serial pre-change path generates payloads while sending and verifies the echoed
payload and exact token for each TCP operation. Every Raft run reads back all
records with exact sequence and data on all three nodes. The Kafka consumer
verifies offsets and exact payloads after the measured producer window.

The headline grouped runs submit 64 records per application batch with up to
four batches outstanding. Kafka 4.0.0 used three brokers, RF3, one partition,
`acks=all`, min ISR 2, idempotence, no compression, a 66,600-byte producer batch,
1 ms linger and four in-flight requests per connection. Both controls had all
three replicas in the ISR before and after measurement. Producer metrics report
about 62 records per request. Both use a group-level completion latency assigned
to all records in that group. Kafka uses the time of the last broker callback;
Raft measures the client's observed applied-range reply.

### Results

| Run | Records/s | MiB/s | p50 ms | p99 ms | Client CPU s | Aggregate server CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before, serial JSON | 235 | 0.23 | 4.39 | 6.66 | 0.25 | 1.45 |
| Updated, serial JSON | 370 | 0.36 | 2.68 | 3.31 | 0.30 | 2.22 |
| JSON, batch 64 × window 1 | 22,856 | 22.32 | 2.66 | 3.75 | 0.73 | 3.33 |
| JSON, batch 64 × window 4 | 34,695 | 33.88 | 7.22 | 10.91 | 0.99 | 3.57 |
| Binary, batch 64 × window 1 | 33,296 | 32.52 | 1.80 | 3.06 | 0.74 | 3.25 |
| Binary, batch 64 × window 4 | 52,546 | 51.31 | 4.71 | 6.72 | 0.96 | 3.38 |
| Binary, batch 64 × window 4 repeat | 51,320 | 50.12 | 4.78 | 7.41 | 0.98 | 3.38 |
| Final binary, batch 64 × window 4 | 41,743 | 40.76 | 5.83 | 9.86 | 0.87 | 3.17 |
| Final binary, batch 64 × window 4 repeat | 49,503 | 48.34 | 4.62 | 10.74 | 0.97 | 2.25 |
| Final binary, batch 64 × window 8 | 36,814 | 35.95 | 12.64 | 25.67 | 0.85 | 2.78 |
| Kafka RF3, batch 64 × window 4 | 24,441 | 23.87 | 9.12 | 26.09 | 1.15 | 4.50 |
| Kafka RF3, batch 64 × window 4 retry | 30,829 | 30.11 | 6.94 | 27.59 | 1.27 | 5.18 |

The final binary four-window runs synced once per 64 records on each Raft node.
The two trials completed 1,307 and 1,549 batches respectively per node through
catch-up. The pre-change run performed 470 log syncs per node for 470 records.
The timing files retain interval CPU and flush counts separately from eventual
follower catch-up. The Kafka control reports broker CPU differences from macOS
`ps` and JVM producer CPU. Its configured flush interval disables forced per-write
log flush, and its actual sync syscall counts were not collected.

Kafka and Raft used the same application workload on one host, with distinct
protocols and promises. Kafka waited for its active ISR, which contained all
three replicas in the observations, and wrote to the OS page cache. Raft applied
after a **synced majority of two** using the current-term rule. A lagging third
replica may catch up after the Raft response. Kafka numbers also include Kafka
wire framing, its Java implementation, and its own request batching. These
short single-partition loopback results do not establish Kafka performance parity
or production throughput. [Kafka design and flush policy](https://kafka.apache.org/40/design/design/)

### What limits this path now

The 4-window JSON/binary ablation increased throughput from 33.88 to 50.12–51.31
MiB/s with the same synced batch size. The two final binary repeats were
40.76–48.34 MiB/s, and expanding the window to eight in the follow-up produced
35.95 MiB/s and 25.67 ms p99. The latter is a single diagnostic run, so its exact
delta is variable. It gives no evidence that a deeper window helps this adapter.
The leader consumed 1.11–1.58 CPU seconds over each final two-second window.
In a separate 1 ms wall-stack sample of that process, `fsync` appeared on 21 of
657 main-thread samples and `pwrite` on eight. The active stacks include Python
dispatch and socket work. These are sampled stacks, with no exclusive CPU
attribution and no measurements of physical disk stalls. Along with the JSON
ablation, the measurements point to spending the next effort on per-batch adapter
and transport costs. Each data RPC still opens a fresh TCP connection and
constructs and copies record frames in Python. Reusing channels and moving
frame construction and segmented writes toward Coil are the next measurable
experiments. [Profile and raw runs](evidence/raft-bytes/)

## Acknowledgement and failure boundaries

- Client **accepted** means its batch was synced locally and has an index/term token.
  It may still be replaced. **Applied** means the exact range survived the term
  check and the leader applied a committed prefix through the end of the range.
  Follower success confirms the exact matching endpoint after any changed suffix
  has been synced. Group commit amortizes the sync while retaining those boundaries.
- Hard state still persists and syncs before term or vote acknowledgement.
  An OS-level `fsync` is the storage contract the tests use. Tests cover process
  failure and checksummed recovery on the same system. They reject a partial byte
  frame and exercise an exact same-term byte collision on an uncommitted follower.
  The benchmark does not test power failure, device caches, or recovery at every
  cut between truncation, frame write, and sync.
- An eventual-flush queue could buffer or transmit a prospective suffix early.
  Only a separately tracked stable endpoint may contribute to Raft's match/commit
  decision or recoverable election tail. If an acknowledged majority could lose
  its suffix on a reboot, preserving term/vote alone would fail to uphold Raft's
  persistence assumptions. Process kill can leave dirty pages intact. A future
  explicitly weaker external acknowledgement would need a separate API outcome,
  durable-prefix recovery and rejoin fencing, and its own benchmark. This change
  enables only the strict path. [Raft paper, Figure 2](https://raft.github.io/raft.pdf)
  [Storage contract](storage.md)

## Produce and fetch boundary

The later [Kafka gateway milestone](kafka-gateway.md) uses this adapter with a stock
client and introduces persistent streams. The numbers on this page are the earlier
custom-byte-protocol measurements.

The [single-partition adapter](../raft/partition.py) is runnable and tested against
the actual server. Produce turns the applied-range token into a zero-based base
offset. Fetch translates a zero-based offset into a bounded binary range and returns
only the local committed bytes, along with the next uncommitted offset as its
high watermark. Tests verify the base offset, high watermark, fetch at the
watermark and exact byte order across pipelined submissions. This supplies the
data-plane contract for a Kafka gateway. Kafka Produce/Fetch request versions,
record-batch CRC and offset encoding, topic metadata, client error mapping,
producer identity and retries, and group coordination remain separate protocol
work. Local committed fetch has no linearizable read barrier.

## Reproduce

Use the fresh output directory printed by the verifier as `out`.

```sh
./dev verify
python3 -m bench.raft_bytes "$out/vote" "$out/raft-core" --seconds 2 --model serial
python3 -m bench.raft_bytes "$out/vote" "$out/raft-core" --seconds 2 --model json --batch 64 --inflight 1
python3 -m bench.raft_bytes "$out/vote" "$out/raft-core" --seconds 2 --model json --batch 64 --inflight 4
python3 -m bench.raft_bytes "$out/vote" "$out/raft-core" --seconds 2 --model binary --batch 64 --inflight 4
bench/raft_kafka.sh build/raft-kafka-rf3 2
```

The pre-change raw file and source hashes were recorded before optimizing the
serial kernel. The current serial command also uses the new native cache and
scheduler wakeup. The Kafka repeat named `kafka-repeat` failed on
`UnknownTopicOrPartitionException` during initial topic discovery. Its logs are
retained. The readiness gate now retries that transient response before producer
measurement. `kafka-ready` is the successful repeat after the fix.
[Raw results and configuration](evidence/raft-bytes/)
[Verification log](evidence/raft-bytes/verify.txt)

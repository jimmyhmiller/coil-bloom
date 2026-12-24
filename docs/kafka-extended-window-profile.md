# Extended-window stage profile

Two stock Kafka 4.0 producers targeted separate partitions on one Bloom listener. The indexed, file-backed page-cache profile used the active gateway and Raft reservation windows, five offered batches per connection, RF3, default idempotence and acks=all with all three required. Each encoded batch was 248,157 bytes with 240 distinct 1 KiB values. Each arm ran eight warmup and 128 timed batches per partition. Serial replication below refers to the per-peer send policy, with the Produce window still active.

## Observer effect

The off/on/on/off arms had stable pre/post terms, zero record retries, zero measured data-log syncs, and exact stock readback of 32,640 records per partition. One-minute host load ranged from 86 to 94.

| Arm | MiB/s | ACK p50 / p99 (ms) | Peak sampled requests p0 / p1 |
| --- | ---: | ---: | ---: |
| Off 1 | 18.011 | 124 / 188 | 4 / 4 |
| On 1 | 12.290 | 180 / 270 | 5 / 5 |
| On 2 | 11.743 | 189 / 299 | 5 / 5 |
| Off 2 | 9.601 | 207 / 461 | 5 / 5 |

Trace-on was 13% below the mean trace-off rate, but the individual pairs moved in opposite directions and reached different depth. No reliable overhead correction follows. The heavy traces include relation output, thread CPU clocks, ingress events and stock wire logs. Their elapsed path times are higher than the previous short trace.

## Critical path

Each trace matched 256 timed requests. Values are ranges of per-run medians in milliseconds. Stages overlap across requests and medians need not sum.

| Stage | Wall | CPU and accounting |
| --- | ---: | --- |
| Gateway validation | 6.05–6.35 | 2.49–2.51 evaluation at the publishable tick, including record walking and CRC |
| Authority round trip | 13.56–16.38 | 0.073–0.108 authority evaluation. Request delivery alone was 1.21–1.27 wall |
| Authority result to dispatch | 28.19–28.85 | Includes dispatch prerequisites, gateway scheduling, retained-value handling and send |
| Gateway dispatch to leader receive | 2.78–2.88 | TCP enqueue, send, receive and scheduling combined |
| Leader admission evaluation | 6.29–6.41 | 4.96–5.17 evaluation. Median sample wall less CPU was 0.65–0.80, p99 10.2–14.7 |
| Admission to WAL receipt | 3.48–3.78 | 2.12–2.28 persistence on admission ticks |
| First forwarding to both follower receipts | 20.15–21.95 | 0.42–0.56 leader flush CPU per payload send tick, p99 3.68–3.79. Follower data receive ticks used ~0.15 evaluation and 0.11–0.14 persistence, p99 ~2.6 and 3.6–3.9. Includes duplicate receives |
| Both follower receipts to commit intent | 0.185–0.188 | Commit ticks used ~0.05 eval and ~0.11 persistence |
| Commit intent to leader apply and ACK | 0.98–1.11 | ACK endpoint ticks used ~0.05 eval |
| Leader ACK to gateway | 3.13–3.59 | Delivery and scheduling combined |

Thread CPU excludes time blocked or off-core. A stage may share a tick with adjacent work. No timestamp marks peer socket write completion, so the transport interval cannot isolate poll wait, TCP drain and receive scheduling. CRC, encoding, copies and first-only follower apply cannot be timed individually from these counters. The largest attributed CPU block was leader evaluation plus WAL on admission ticks, about 7.1–7.3 ms by summing their medians.

## Occupancy and byte traffic

Every accepted batch had one authority request and response, authorized append, reservation and final ACK. In the heavy trace, a validated batch was ready and waiting 37–42% of each partition's observed span. It shared only 0.3–3.4% of the span with three dispatched appends and at most 0.3% with three confirmed reservations. No append was outstanding for 24–25% of the span. These data rule out the three-entry ceiling as the main source of waiting in these runs. They do not isolate individual reservation ordering waits from scheduler delays.

Two heavy traces emitted 1,280 and 1,433 wide AppendEntries for 272 accepted batches each, spanning exactly 544 distinct follower/index pairs per run. Followers observed 1,266 and 1,416 wide frames. That is 4.71–5.27 emitted and 4.65–5.21 received per accepted batch for two followers. Every received peer frame had to be encoded into the sender's frame buffer. Counting the gateway append and those follower frames gives **at least 1.40–1.54 MB of userspace payload encoding copies per accepted 248,157-byte batch**. This is derived from the observed frames and byte-by-byte codec loop. It excludes framing, WAL encoding, allocations and kernel copies. Extended transport transfers the encoded buffer to the queued socket write. Repeated retain operations can share already-owned bytes. Gateway validation scans a batch-sized CRC range and the WAL separately checksums its encoded frame.

## Lighter replication-band control

With CPU, ingress and stock wire tracing off, the qualified serial-replication arm emitted 1,422 wide sends (5.23/batch). Early-index duplicate sends occurred on ticks with prior-entry commit, new-entry or heartbeat triggers, sometimes more than one per tick. The qualified existing replication-band arm emitted 902 (3.32/batch), but reached 11.60 MiB/s and 342 ms p99 versus serial replication's 12.39 MiB/s and 269 ms. A second band arm completed exact readback but had 2,400 record retries and 12 measured WAL fsyncs, while the second serial arm changed terms and retried 960 records. Both are excluded from healthy-rate comparisons.

The clearest removable work is re-encoding and receiving the same wide peer/term/index before its ACK arrives. A focused next regression can hold the first ACK in flight, distinguish redundant new-entry and prior-commit sends from an actual retry deadline, then require later catch-up and commit updates. The existing band did not demonstrate safe speedup. No product behavior changed, so the full gate was not rerun.

Raw artifacts are under `build/extended-stage-*` and `build/extended-light-*`. Reducers are `tools/bloom-produce-profile.rb`, `build/extended-stage-reduce.rb`, and `build/extended-stage-window.rb`.

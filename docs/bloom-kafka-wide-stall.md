# Sustained wide Produce stall

Run the stock-client diagnostic on a fresh, bounded fixture. The default
is 640 batches per partition, including eight warmup batches. Both lanes
submit one batch at a time. The command records gateway input ownership,
guest relation transitions, peer buffer use and file-backed value access.
It uses the existing per-record wait and phase bounds. Client protocol
debug logging stays off.

```sh
BENCH_BINARIES=build/prior-bin ./bench/bloom-kafka-wide-stall.sh build/wide-stall wide
BENCH_BINARIES=build/prior-bin ./bench/bloom-kafka-wide-stall.sh build/small-stall small
ruby tools/bloom-stall-trace.rb build/wide-stall/bloom
```

Both arms used ordinary stock Kafka 4.0 sends, 240 uncompressed records per
batch, fixed two-partition RF3, default idempotence and acks=all.
Lowering records from 1,024 to 256 bytes reduced the encoded batch from
248,157 to 63,837 bytes. The original wide arm timed out around 600
batches per partition with roughly 306 segments per replica. The small
arm also timed out in that depth range, with 74–75 segments. Its
directory occupied 246 MiB versus 908 MiB for the wide arm. This is evidence against
a shared byte or segment threshold at the observed point. The small
arm was stopped after repeated timeouts.

## First timeout in the wide trace

The first warning concerned Produce correlation 615 on partition 1,
offsets [145440,145680), journal index 608. Times below are relative to
gateway admission. The ingress trace shows 8,192 base bytes plus
240,020 expanded bytes. The gateway consumed all 248,212 framed bytes
and returned its expanded reservation immediately.

| Event | Time after admission |
| --- | ---: |
| Gateway emitted the authorized append | 880 ms |
| Leader read the authorized append and admitted sequence 145440 | 975 ms |
| Leader published the local entry and began replication | 1,001 ms |
| First follower emitted its cached append ACK | 1,020 ms |
| Second follower emitted its cached append ACK | 1,047 ms |
| Gateway emitted the timeout response | 1,500 ms |
| Leader saw the first current follower ACK | 1,566 ms |
| Leader published the all-three commit | 1,589 ms |
| Gateway saw the successful sequenced ACK | 1,604 ms |

The leader trace records a cache miss and full byte read at segment 303,
frame offset zero, immediately before the first replication. Both
followers completed their actual WAL publication in time. The leader
processed 53 predecessor ACKs between the first follower's current ACK
and its own first receipt of a current ACK. A later partition-zero
request processed 103 predecessor ACKs over a roughly 1.3-second gap.
A live socket sample showed 30,952 bytes waiting on that leader's UDP
receive queue. No peer budget denial or expanded-input deadline was
logged by the original one-pending-batch wide arm.

These traces establish that delayed control-message processing can make
an already replicated batch miss the gateway deadline. They do not
explain why the backlog starts at that depth or establish a journal
limit. The gateway also spent 880 ms between admission and authorized
dispatch in the first timeout, before the follower ACK gap began.

## Tested intervention

The experimental patch enabled contiguous batches of up to 16 Raft
append-result datagrams in the extended profile. Bloom selected the
greatest valid current-term advance per follower and let it supersede
a same-tick rejection. It kept the existing all-three commit rule and
timers. The traced candidate processed as many as four distinct append
results in one tick, but the attempted 1,000-batch run still saw Produce
timeouts and leadership changes. A second run with tracing off and the
regression suite already finished also stalled. The candidate passed
`KAFKA_VERIFY=1 ./dev verify` and was then reverted because neither
sustained run completed.

No complete timed write interval or stock exact readback is available
for the stalled arms. The former 400-batch readback and recovery proof
still covers the established successful depth. Further diagnosis needs
to distinguish why the leader's control-message service falls behind
and why the candidate run loses leadership at depth.

[The append-origin and idle-work investigation](bloom-kafka-append-work.md)
identifies and removes history probes from the idle consumer-group rules
and verifies stock completion at 1,000 wide batches per partition.

# Heartbeat retries and idle history work

Run the wide-stall fixture with the append-route trace and CPU sampling,
then pass a leader trace to the origin analyzer. Set
`BLOOM_WORK_PROFILE=1` to emit cumulative work samples every 2,048
daemon ticks. The origin analyzer groups outgoing data by destination
peer, term and index. It labels first sends and duplicates using visible
local-entry, heartbeat, route-change, commit and leadership triggers
on the same tick. The heartbeat pulse is also the retransmission
trigger. There is no separate application reconnect trigger for these
sends.

```sh
BLOOM_WORK_PROFILE=1 ./bench/bloom-kafka-wide-stall.sh build/origin-run wide
ruby tools/bloom-append-origins.rb build/origin-run/bloom/raft-1.log
```

The baseline wide run kept the same stock producer settings and one
pending batch per partition in both windows. On partition zero's
original leader, entries 50–99 generated 135 data effects for 100
distinct peer/term/index keys. Entries 400–449 generated 213 effects
for the same number of keys. Every duplicate aligned with a heartbeat
pulse. Leader step CPU median on those send ticks rose from 0.130 to
1.449 ms. The sampled buffer reservation reached 557,064 bytes in both
windows. These are equal entry-count and producer-budget windows. The
elapsed times differed as acknowledgements slowed.

The deterministic Raft replay withholds a follower ACK and proves that
the next pulse emits the exact outstanding wire frame to that follower.
It also verifies leader replacement, current-term guarding, and exact
durable output in debug, release and reference modes.

The separate smaller-byte diagnostic sampled indexed work without any
consumer-group requests. Both membership and offset rules nevertheless
began by joining durable journal and applied history on every tick. Each
had examined 1,432,162 applied rows by tick 2,048 and 225,667,447 by
tick 10,240. Earlier traces show the resulting control-traffic failure
mode, with stale follower ACKs queued ahead of the current result.
The membership and offset rules now start with the requesting relation,
so idle ticks perform no history probes in either rule. An assertion in
the retained-history fixture passes with the fix and fails when the old
join order is restored. Heartbeat cadence, retries, exact byte
comparison, deadlines and all-three acknowledgement are untouched.

In the instrumented fixed run, partition zero's leader changed between
the early and late windows. Its late leader emitted 128 effects for
100 keys at entries 400–449, with 0.081 ms median step CPU and the same
557,064-byte sampled reservation. The same window on partition one's
leader emitted 129 effects at 0.075 ms median step CPU. These diagnostic
samples include host scheduling and leadership differences. They show
that the large depth-related workload went away without delaying
retransmission or increasing the buffer limit.

The instrumented fixed run acknowledged 1,000 batches per partition
but registered 18 WAL fsync calls during leadership churn and was
disqualified. The subsequent isolated trace-off run acknowledged all
1,000 batches on both partitions with zero retry records, zero WAL
fsync or F_FULLFSYNC, and exact stock Fetch of [0,240000) on each
partition. Every member of p0 reached tail, commit and apply 1,003.
Every member of p1 reached 1,001. Both runs used the 240-record,
1 KiB wide batch shape and one pending batch per partition. These runs
verify completion and durability accounting under the tested policy.
They are not throughput benchmarks.

A second trace-off arm independently completed the same 1,000-batch
workload, again with zero retries and zero WAL syncs during the write
interval. Stock Fetch compared every value at the same offsets on both
partitions. The three members of each partition agreed on committed
and applied depth.

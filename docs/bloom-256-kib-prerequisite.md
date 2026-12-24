# Storage prerequisite for 256 KiB Kafka batches

The native append-backed WAL now accepts a 262,144-byte value and its
accompanying metadata as one transaction. The WAL codec caps values at
262,144 bytes and complete transaction frames at 327,680 bytes.
The existing on-disk framing and 524,288-byte segment limit still apply.
The new reader accepts earlier frames under the same format. An older
reader rejects a journal containing a frame or value beyond its limits.
Base snapshot limits stay at 262,144 bytes per image and 128,000 bytes per
byte cell.

The larger Kafka tier is gated on the rest of the path. The current stock
page-cache idempotent profile continues to accept batches up to 65,536
bytes and 64 records.

## End-to-end limit audit

| Layer | Current limit and implication |
| --- | --- |
| Kafka ingress | 73,728 bytes per opt-in connection buffer, including the four-byte prefix. The Produce v4 body limit is 73,724 bytes. There are at most 16 connection slots per gateway. A near-256 KiB batch plus its request header cannot fit. |
| Addressed peer channels | TCP frame body cap is 131,072 bytes, with a 128,000-byte typed value cap. There are four receive slots, eight send slots, and one reusable encode buffer per driver. A large append and its corresponding Fetch result both need more room. |
| Record validation | The guest caps accepted idempotent batches at 64 records. The bounded evaluator allows 1,024 changing rounds. The current cursor uses eight recursive relation transitions per validated record, so 240 records need roughly 1,920 rounds even with delta evaluation. A scheduler-free cursor extension needs an explicit bound. |
| Retained bytes | The gateway uses a 4 MiB transient byte arena and at most five active stream continuations per connection. The runtime separately owns retained payloads. The append-backed Raft journal retains applied payloads in memory. The 256-row check for snapshot-backed stores does not bound the append-backed journal. A new tier needs an explicit byte budget covering concurrent Produce and Fetch work and retained history. |
| WAL | 262,144-byte value and 327,680-byte complete frame with this change, with unchanged 512 KiB segments. Two 256 KiB values plus metadata cannot share one segment. The individual sequenced proposal path remains relevant. Segment rollover syncs the directory and cached writes continue without a WAL file sync. |
| Kafka Fetch | 128,000 selected record bytes and 131,072 bytes of stream output per response. Returning a whole near-256 KiB batch requires widening both the guest selection and the executor output bounds, including protocol overhead. |

Widening wire limits by themselves would allow expensive requests before
validation, durability, and Fetch could handle them. This slice leaves the
Kafka and Raft rules, advertised API versions, boot fence and all-three
acknowledgment policy in place.

## Native WAL evidence

`tools/check-bloom-wal-capacity.sh` exercises an ordinary Bloom guest with
cached effects for a value and a separate frontier. It writes two atomic
262,144-byte values, each producing a **262,222-byte** frame, and observes
rollover. Both append implementations reject a 262,145-byte value and
a transaction containing 256 KiB and 64 KiB values whose metadata pushes
its frame past 320 KiB. Neither rejection applies its frontier edit. A fresh process recovers both values byte-for-byte with the expected
frontier in optimized and reference modes. Removing the final CRC word from
a copy of the second segment leaves neither its value nor its metadata
installed, while the earlier transaction survives.

On arm64 macOS the WAL tracker observed the one existing startup file sync
for the empty segment and **zero additional WAL file syncs** during the two
cached publications in either writer mode. This fixture exercises the storage
mechanism directly. It has no Kafka record count or stock wire frame.


## Stock-client regression at the existing cap

With rebuilt Raft nodes and the existing gateway, the stock Kafka 4.0
producer ran 24 timed, uncompressed batches of 63 unique 1,024-byte
records with default idempotence and `acks=all`. Every encoded batch was
65,140 bytes. There were 12 timed batches per partition, no partition
errors, and no additional measured WAL file syncs. Stock Fetch verified
all warm-up, mixed and timed values at exact offsets p0 [0,1071) and
p1 [0,1009). This was a correctness regression at the current tier.

# Wide Bloom peer channels

`BLOOM_WIDE_CHANNELS=1` on each native election node enables a loopback TCP
listener on the same numeric port as its UDP listener. Peers retain the existing
8,192-byte UDP packet and 7,168-byte byte-cell bounds for datagram encoding. A
typed channel packet that exceeds those bounds can use TCP with the same guest
tuple encoding. A 65,536-byte batch already exceeds the 65,507-byte IPv4 UDP
payload ceiling before adding the tuple fields. The wide limits are 131,072
bytes per framed packet and 128,000 bytes per byte cell. The four-byte big-endian length is outside the
packet limit. Every TCP connection carries one frame. Each driver has four
receive slots, eight send slots and one encoding buffer (about 1.625 MiB total),
with a 1,500 ms slot deadline. Incomplete frames are discarded. Small packet
handling and due timers get turns even when stream frames are ready.

The transport supplies a bounded best-effort channel. Queueing a frame or
writing it to the socket confers no delivery or durability guarantee. The next
guest send opens a fresh TCP connection. Bloom owns Raft packet fields, retry
and index/term checks, offset assignment, and acknowledgement after durable
application. The TCP and UDP paths provide no joint delivery order.

| Boundary | Limit |
| --- | --- |
| Kafka listener | Default 8,192-byte receive buffer and 8,188-byte Produce v4 body. Opt-in 73,728-byte receive buffer and 73,724-byte Produce v4 body. The four-byte prefix is included in the buffer size. Other API bodies remain capped at 4,096 bytes. |
| Kafka Produce validation | 7,168 bytes by default. Opt-in 65,536 bytes for plain synced and page-cache idempotent Produce v4. All modes retain the 64-record bound. |
| Synced Raft append | 7,168 bytes by default. With the opt-in, ordinary batch appends accept 65,536 bytes and up to 64 records. Wide rows bypass grouped append. |
| Sequenced Raft append | 7,168 bytes by default. The page-cache producer opt-in with wide channels accepts 65,536 bytes. The record cap stays at 64. |
| Bloom relations | Received bytes are copied into runtime-owned storage, with rows referencing the exact-length values. The wire and durable codecs enforce their own byte-cell limits. |
| Durability | Snapshot image capped at 256 KiB and snapshot byte cells at 128,000 bytes. WAL frames are capped at 320 KiB, WAL byte cells at 256 KiB, and segments at 512 KiB. The 256-row check applies to snapshot-backed relations. See [the storage prerequisite](bloom-256-kib-prerequisite.md). |
| Kafka Fetch | Up to 128,000 selected record bytes per response and 131,072 total stream response bytes. |

The two-process fixture compares byte cells in Bloom at 65,536 and 128,000
bytes and checks a new send after receiver restart and malformed input.
The RF3 test uses Kafka 4.0's `MemoryRecords` to construct one uncompressed
65,536-byte record batch. The Bloom fixture submits it through `batch_append`,
then reads offset zero from each replica and compares all bytes and the
offset range `[0,1)`. It repeats the read after leader replacement and after
the old leader starts from its own disk without other replicas. The stock
Kafka gate includes this fixture.

## Stock Kafka v4 gateway

Set `BLOOM_WIDE_CHANNELS=1` on all replicas and on all synced gateways serving
the topic. Give each gateway a unique `BLOOM_PEER_PORT` distinct from its
Kafka port and every replica port. This is the gateway's internal UDP and TCP
endpoint. Kafka Metadata still advertises the Kafka client port. Coil supplies
the generic peer polling and a bounded receive slab (16 connections, about
1.125 MiB total at the wider ingress setting). Bloom still selects partitions,
validates complete uncompressed magic-2 batches and CRCs, and builds the
responses. The aggregate frame cap accommodates a wide batch plus a small
sibling partition batch. Two maximum-sized batches exceed that request cap.

The stock fixture sends one 65,536-byte batch and one 958-byte batch in a
single 66,560-byte Produce v4 frame using explicit partition assignment, `acks=1`,
and idempotence disabled. It checks that all three replicas apply the partition
zero log and that a stock consumer reads exact values and offsets both before
and after killing the partition-zero leader. A 65,537-byte batch returns
`MESSAGE_TOO_LARGE`, and the subsequent small append receives the next offset.
A bad CRC and a malformed record with a recomputed CRC both return
`CORRUPT_MESSAGE` without advancing the log.
Compressed batches, transactions, and wide sequenced Produce in the synced
profile remain outside this slice.

## Page-cache idempotent gateway

On top of the wide configuration, start both three-replica groups and all
three gateways with the existing `page-cache` profile and
`BLOOM_EXPERIMENTAL_CACHE_PRODUCER=1`. The 65,536-byte cap applies to
nontransactional idempotent Produce with `acks=all` and epoch zero.
Plain page-cache Produce remains capped at 7,168 bytes.
The existing Bloom reservation window, exact retry index, bounded queue, and
boot fence retain their rules. The wide fixture runs with the window, index,
and queue enabled. Large sequenced entries still use the existing individual
journal proposal path. A TCP write never counts as a replica result.

The stock fixture verifies both partitions before and after same-boot leader
replacement, holds the third replica to observe an unacknowledged wide batch
already in the leader journal, and rejects startup from a journal copy carrying
a foreign boot marker. A separate relay drops a successful reply and compares
every byte of the retry before forwarding the original offset. The macOS WAL
instrumentation counts both `fsync` and `F_FULLFSYNC` and checks for zero
additional calls during the live Produce phases and lost-reply retry.
The counters have separate baselines on either side of election and restart.

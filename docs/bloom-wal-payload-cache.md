# Staged WAL payload cache

The native storage layer can now return a committed frame's segment and
starting byte offset from either WAL writer. A failed publication returns
no offset. The bounded cache accepts a physical location and a byte range
within the frame body. On a miss it opens a separate read-only descriptor,
checks the frame envelope, length complement, segment bounds and CRC, then
copies the requested bytes to caller-owned memory. A failed read leaves the
caller's memory intact. Eviction cannot invalidate a previous result.

The cache uses a fixed number of FIFO frame slots, from one to eight, and a
fixed backing allocation per slot. It owns no logical index and interprets
no Kafka or Raft fields. It is scoped to one open store, after that store
has passed its normal boot fence and recovery. Recreate the cache after
any operation that can truncate or replace WAL bytes. Append-only logical
overwrite writes a new frame at a new location. The caller chooses which
location represents the current key.

## Short and long history fixture

Both WAL writer modes publish opaque 65,140-byte values in 65,172-byte
frames. This matches the byte size of the known-good stock batch workload.
A fresh process rebuilds the fixture's location array, sweeps the history
through a two-slot cache, then reads the evicted oldest and newest entries
exactly. It also checks a hot repeat. Separate cold-read checks reject a
complete frame with a damaged CRC and a frame with a truncated footer.
Existing WAL fixtures still exercise recovery and atomic installation of
complete versus torn multi-row transactions.

| History entries | Live frame bytes | Reserved cache bytes | Caller locator array bytes |
| ---: | ---: | ---: | ---: |
| 8 | 130,344 | 655,360 | 256 |
| 96 | 130,344 | 655,360 | 3,072 |

The byte counts are allocations or occupied frame lengths, including WAL
headers and footers. They exclude the fixed 48-byte cache slot metadata
array, the store's reusable buffer and process overhead. They do not
measure broker RSS or OS page-cache residency. The fixture keeps exactly
two hot frames regardless of history size. The locator array grows with
history.

## Broker integration boundary

The Raft journal still stores ordinary owned bytes in Bloom relations.
The cache is currently exercised by the standalone WAL fixture. To replace
these bytes in the broker, the durability layer must carry locators for
specific byte fields through successful installs and recovery, alongside
existing atomic row metadata. A retained logical locator must change only
when the matching journal edit is installed. Fetch, replica catch-up and
idempotent retries must request bytes for the current locator selected by
Bloom, check read status, and compare exact bytes before returning the
original offset. An obsolete locator must never satisfy a request after a
suffix replacement. Recovery and boot fencing remain prerequisites before
serving cold reads.

The staged primitive leaves the current Kafka batch limits and broker
residency model in place. The stock 63-record regression and the full
Kafka gate exercise the existing broker path.

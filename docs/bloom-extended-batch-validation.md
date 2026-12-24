# 256 KiB batch validation prerequisite

The native reader runs the extended Produce v4 validator through the same
admission, CRC, record cursor, and publication rules as the live gateway.
The test fixture populates `extended_batch_tier` in the isolated reader.
The [opt-in stock client path](bloom-kafka-extended.md) uses the same rules.

The fixture uses distinguishable 1,024-byte values and gets 248,157
encoded bytes at 240 records and 258,497 bytes at 250 records. The
250-record cap fits below the compiler's finite ceiling of 2,048 changing
rounds. There are eight stages around the recursive cursor loop, so 250
records require 2,000 stage advances plus the seed. The optimized test
counts one length parse per reached ordinal. The reference evaluator checks
the same accepted bytes and transitions. Each valid batch publishes once,
in the tick after admission. Malformed records at the first, middle, and
final position leave no pending work and never publish. Disconnects clear
the cursor. The fixture also accepts 262,144 encoded bytes, rejects
262,145 with Kafka error 10, and rejects 251 records with error 2. An
unbounded scratch fixture still fails closed at the compiler ceiling.

The test supplies the unread Produce stream prefix in memory. It exercises
the guest framing and batch caps but does not use Kafka TCP, a producer ID,
replication, the WAL, or Fetch at this size. The provisional guest frame
body cap is 278,524 bytes, or 278,528 with the length prefix.

The default live transport caps remain 73,728 bytes of client ingress,
131,072 bytes per peer frame and 131,072 bytes of client output. The
opt-in 256 KiB path pairs wider transport and Fetch limits with the
test-verified validator and the existing WAL transaction capacity.

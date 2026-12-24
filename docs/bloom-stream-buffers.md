# Bounded wide stream buffers

The framed peer executor and the wide client ingress executor share a
1,048,576-byte budget per process in the standard tier and 1,114,128
bytes in the extended tier. It covers active peer receive frames,
queued peer writes, temporary peer encoding, and expanded client ingress.
The 16 client slots keep an 8 KiB base prefix buffer each. A client slot
acquires a larger buffer only when the base prefix fills and the guest
still needs input. After consumption leaves at most 8 KiB, the executor
copies the remaining prefix back and returns the large buffer. Disconnect
or the five-second expansion deadline also returns it.

Peer slots acquire four bytes for the length prefix and allocate the exact
frame after validating its length. The executor returns a receive frame
after decoding it into guest-owned values. It returns queued sends on
completion or error. Both directions have a 1.5-second deadline. Exhausting
the shared budget closes an incoming frame that needs more space or
reports a failed peer enqueue. Extended peer sends transfer the encoding
buffer to the queue, which avoids allocating a second copy. Small client
requests and UDP remain
available. Client output, guest state, socket kernel buffers and allocator
overhead are outside this budget.

The transport-only switch `BLOOM_EXTENDED_TRANSPORT=1` raises the wide
client prefix cap to 278,528 bytes including the four-byte prefix. A peer
frame can contain 278,528 encoded bytes plus its four-byte prefix, with
individual byte values capped at 262,144. Without that switch, the
existing wide transport limits apply. The switch does not enable the
extended Kafka guest tier or change any Kafka or Raft policy.

The native Bloom fixture compares an echoed 262,144-byte peer payload
byte for byte. The measured peer frame was 262,217 bytes including the
prefix. A separate stream rule validates the payload length and returns
its CRC32C at 262,148 and 278,528 framed bytes. It rejects 278,529 bytes.
Two partial client frames and two partial peer frames hold 1,114,120 bytes
simultaneously. Further large client and peer frames are refused while a
small client request completes, and usage returns to zero after disconnect
and incomplete-frame deadlines. A fresh maximum-size client frame then
completes. Existing 65,536- and 128,000-byte peer transfers and reconnect
coverage run in the same fixture.

The [opt-in Kafka extended profile](bloom-kafka-extended.md) combines
these mechanisms with the Bloom admission and Fetch limits.

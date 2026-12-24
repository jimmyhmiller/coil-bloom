# Native nontransactional producer idempotence

The native Coil Kafka listener supports the default nontransactional
idempotent producer in the stock Kafka 4.0.0 Java client on one preconfigured
partition. [Kafka policy](../native/kafka.flow) negotiates InitProducerId v0
and maps routing, allocation and append outcomes. [Raft guest rules](../native/cluster.flow)
derive producer identity, epoch validity, sequence admission, exact repeated
batches and the acknowledgement fence from the replicated log. The runtime
transports opaque record fragments and checksummed journal edits. The
non-idempotent path remains available.
[Kafka 4.0.0 InitProducerId request](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/InitProducerIdRequest.json),
[response](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/resources/common/message/InitProducerIdResponse.json).

## Committed producer history

- The leader appends a control entry for a fresh producer ID. Its physical
  Raft index is the ID and the allocated epoch is 0. The client receives it
  after commit and stable matching on the captured ISR. Control entries use
  no Kafka offsets. InitProducerId retries can allocate another ID when the
  response is lost.
- After taking leadership or recovering without a current-term committed
  prefix, the leader appends a zero-record fence or waits for a suitable
  current-term entry already in flight. Idempotent Produce and allocation
  require a committed entry in the current term. This brings inherited durable
  entries into the leader's committed view before it classifies a retry.
  The follow-on request is fenced to that same leader term.
- A new batch must start at the next sequence for its allocated producer and
  epoch. The sequence frontier includes the current leader's locally stable
  pending batches. A later contiguous batch can enter the log while an earlier
  one is pending. The leader serves neither Produce success nor Fetch data
  from a merely local append.
- An exact repeat joins the original entry using producer ID, epoch, sequence,
  record count and complete stored bytes. It waits for committed application
  and for the captured ISR's durable matches through that original index,
  then returns the original base offset. The journal checksum filters byte
  candidates and the actual compare uses all bytes. A retry of an older-term
  entry uses the new leader term for the authority fence and the old entry term
  to identify the batch. A sequence gap or overlapping range without exact
  equality returns Kafka error 45. Unknown producer IDs return error 59.
  A different epoch on a known ID returns error 47.
- Producer metadata is stored in a checksummed prefix inside the native journal
  body. The prefix is reconstructed in memory after restart. Fetch rebuilds
  the stock Kafka record batch and changes its base offset without changing
  the record CRC. Commit and captured-ISR acknowledgement still use the
  strict OS sync contract. [Raft §§5.4 and 8](https://raft.github.io/raft.pdf)

This slice accepts new allocations and epoch 0, with sequence numbers
starting at zero and advancing by record count through the signed 32-bit
maximum. It checks exact complete batches anywhere in the retained log.
The 4,096-entry bound counts control entries as well as data. There is no
producer expiration, history compaction, sequence wrap or epoch bump.
Epoch-aware InitProducerId versions, transactions, transactional offsets
and multi-partition guarantees remain unsupported. Transactions are rejected
at InitProducerId v0. This is a one-partition retry guarantee under the tested
process-crash and trusted storage model.

## Reproduce the tests

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev native
KAFKA_VERIFY=1 LEAN=/no-lean-installed ./dev verify
# Use the absolute build directory shown by the gate.
native/kafka-check.sh "$out" idem
native/kafka-check.sh "$out" overlap
```

The [stock fixture](../native/StockIdempotent.java) leaves
`enable.idempotence`, `retries` and `max.in.flight.requests.per.connection`
unset, and checks their effective values are true, 2,147,483,647 and 5.
It sets `acks=all`, no compression, linger 60 ms, batch size 66,600 bytes,
request timeout 2,400 ms, delivery timeout 16,000 ms and metadata refresh
100 ms. It creates one producer and calls send once per record.

The verification-only listener withholds the first successful Produce
response after the native Raft effect acknowledged it. The controller
checks the committed index, kills that Raft process, waits for a replacement,
and closes the old wire listener. The same Java producer completes the
original pending futures at offsets 0–11 by automatic retry, submits new
batches, and verifies 147 records with exact offsets, values, timestamps and
the final high watermark through stock Fetch. The raw wire checks reject
a transaction, foreign epoch, sequence gap, conflicting repeat and unknown ID.
A raw exact repeat returns offset 0 before and after all three Raft processes
restart. The post-restart retry appends only the current-term fence.
[Lost-reply and restart transcript](evidence/native-idempotence/stock.txt).

The [overlap replay](evidence/native-idempotence/overlap.txt) controls the
clock of three native processes. It holds the first batch on the leader at
index 3. A second request for the same batch and a third request for the next
sequence enter before commitment. The repeat shares index 3 and base 0.
The next sequence uses index 4 and base 12. All wait for their committed
prefix. The construction, ticks and failures are in
[kafka-check.sh](../native/kafka-check.sh). The existing byte, election,
current-term commit, captured ISR and plain-versus-traced wire checks
continue to run. [Python-free gate](evidence/native-idempotence/no-python.txt),
[full gate](evidence/native-idempotence/verify.txt).

## Connection measurement

Set `KAFKA_TCP_COUNTS=1` for the test launcher to record Kafka client
accepts and successful gateway-to-Raft TCP opens separately. The latter
includes topology probes, fetch, producer fences and appends. The counters
are per gateway process and exclude Raft peer-to-peer sockets. This run used a new Raft connection per RPC. The later
[connection reuse comparison](native-reuse.md) uses a controlled workload
and also counts peer opens.

In the instrumented lost-reply and cold-restart run, the last emitted
snapshots across four gateway lifetimes recorded 17 Kafka client accepts
and 386 successful gateway-to-Raft opens. The replacement gateway recorded
11 client accepts and 341 Raft opens. Counts include verification and
negative requests in this scenario. [Per-process counts](evidence/native-idempotence/tcp-opens.txt),
[instrumented transcript](evidence/native-idempotence/profile-stock.txt).

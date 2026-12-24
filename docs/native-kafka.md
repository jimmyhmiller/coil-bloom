# Native Kafka wire slice

The native Coil listener serves one preconfigured topic and partition 0 on a
three-process native Raft cluster. The stock Kafka 4.0.0 producer and consumer
run across a real Raft leader kill. The same client objects verify 73 records
before failover and 141 in total afterwards, including payload bytes,
CreateTime timestamps, offsets and the exclusive high watermark.

## Run locally

```sh
KAFKA_VERIFY=1 PYTHON=/no-python ./dev native
KAFKA_VERIFY=1 ./dev verify
```

Use the absolute build directory printed by the gate. The first command runs
the native and Java fixtures and does not invoke Python. The second also checks
the separate Python reference. Both use local Kafka 4.0.0 client jars and Java
21. Set `KAFKA_HOME` when the distribution is outside the sibling Blossom tool
cache. The tests launch the native executables with an empty environment and
`PATH=/nonexistent`.

For manual use, launch the three native Raft nodes as in the
[Raft instructions](native-raft.md), then run one listener for each ID. Set
`out` to the absolute build directory and use matching native ports.

```sh
for id in 0 1 2; do
  "$out/native-kafka" "$id" 42810 42811 42812 42910 42911 42912 bloom-bytes &
done
```

Clients bootstrap on the three Kafka ports. This static topic has a dedicated
native log. Kafka producers should use `acks=all` with compression disabled. The
[native idempotence slice](native-idempotence.md) supports the stock
nontransactional default. The earlier failover and control fixtures disable
idempotence and retries. The consumer fixture
uses manual partition assignment and disables auto-commit.

## Guest policy and wire boundaries

[kafka.flow](../native/kafka.flow) owns advertised versions, admission, routing,
the observed ISR, the commit frontier selected for reads, and the conversion
of backend completions to Kafka outcomes. The Coil adapter implements frame
parsing, socket workers and typed RPCs. The listeners observe Raft status and
match positions on request. They choose a unique leader in the highest
observed term and require two in-sync members for data requests.

| API | Advertised version | Supported form |
| --- | --- | --- |
| ApiVersions (18) | 0–4 | Standard classic and flexible envelopes |
| Metadata (3) | 7 | Static topic and partition 0. Null means all. Empty and single-topic queries are supported. |
| InitProducerId (22) | 0 | Allocate a nontransactional producer ID at epoch 0. |
| Produce (0) | 3 | One topic, one partition, one uncompressed nontransactional magic-2 batch. Only `acks=all`. |
| Fetch (1) | 4 | One client partition with `read_uncommitted` isolation. Reads the committed prefix and returns at most the containing record batch. |
| ListOffsets (2) | 1 | Client earliest and latest only. |

The record codec checks CRC32C and retains the original Kafka batch bytes.
The backend stores one fragment per record, with the Kafka header and a format
marker on the first fragment. Returning the batch changes only the base
offset, which is outside the CRC. Batches contain at most 64 nonempty values
of 1,024 bytes each. Records use CreateTime and have neither keys nor headers.
Transactional encodings, producer epoch changes, compression, additional topics,
group coordination, offset commits, authentication and other API versions are
outside the slice. Unadvertised operations or unsupported frame cardinalities
close the connection. Supported response shapes report protocol errors for
invalid CRC, acks, topic, offset, isolation, or routing. `acks=0` closes without
writing. Fetch returns immediately and does not implement min-bytes long polling.
The containing batch may exceed the requested soft byte budget so the client
can make progress. [Apache Kafka 4.0 protocol](https://kafka.apache.org/40/design/protocol/),
[record batch format](https://kafka.apache.org/40/implementation/message-format/).

## Acknowledgement and failover

For each Produce, the guest selects the leader and an observed set of in-sync
replicas. A follower must be reachable, name the same leader in the same term,
and have leader-confirmed matching through the observed commit index. The
Raft request captures those exact follower IDs and the expected leader term.
[The native Raft rules](../native/cluster.flow) allow a successful reply only
when the leader applies the entry and every captured follower has confirmed
stable matching through it. Dropping or timing out a captured member never
shrinks that request's set. A subsequent request may observe a smaller set
with a minimum of two. A timeout can still describe an already committed
batch. Idempotent Produce can retry the batch at the original offset within
the [retained-history contract](native-idempotence.md).

Fetch and ListOffsets fence the observed leader term and use an upper bound
on the commit frontier selected from the same observation. Reads return no
bytes past that frontier. No quorum-based read barrier or Kafka group
semantics are claimed. The gate tests that the locally synced pending append
is invisible to Kafka Fetch. It then commits the append on a majority of the
same cluster, withholds a captured third replica, and requires Produce timeout
instead of success. A separate live test kills the current leader and has the
stock producer resume on the replacement. Plain and traced gateway runs
produce identical client observations, and the normal emitted IR contains
no traced evaluator. [Stock transcript](evidence/native-kafka/stock.txt),
[captured ISR check](evidence/native-kafka/isr.txt),
[verification log](evidence/native-kafka/verify.txt).

Coil uses strict OS sync for Raft hard state and each sequential log edit.
These process failures do not test host reboot or power loss. The sampled
Kafka ISR is a conservative observation of stable Raft matches. Apache
Kafka's own ISR, leader election, and page-cache flush policy use different
mechanisms. [Kafka replication design](https://kafka.apache.org/40/design/design/).

## Historical same-client control

For the current matched wire batches and replay commands, see [native backend reuse](native-reuse.md).

Both commands use the same small Java workload and Kafka 4.0.0 client. Each
uses 1 KiB values, 32 records per application group, 16 warmup groups and
96 timed groups, one outstanding group, `acks=all`, no compression,
idempotence off and no retries. Both checks use RF3, one partition,
min ISR 2 and observe three ISR members before and after. Both read back
all 3,584 records and check their payloads and offsets.

| Backend | Payload MiB/s | p50 batch ms | p99 batch ms | Mean records per Produce request |
| --- | ---: | ---: | ---: | ---: |
| Native Coil strict sync | 2.42–4.05 | 4.76–13.55 | 26.92–33.29 | 28.90–29.87 |
| Apache Kafka 4.0.0 page cache | 1.37–2.76 | 9.88–21.56 | 27.75–42.19 | 31.44–31.72 |

These are the ranges of two separate runs on the same Mac. The first pair
ran native then Apache. The repeat reversed that order. The workload measures
time from sending each application group through all 32 acknowledgements.
Startup, warmup and verification are outside the timed interval.
[Native run](evidence/native-kafka/native-result.json),
[native repeat](evidence/native-kafka/native-repeat.json),
[Apache run](evidence/native-kafka/apache/apache-result.json),
[Apache repeat](evidence/native-kafka/apache-repeat/apache-result.json).

A short run of 3 MiB per target provides a smoke control. The native
gateway sends status probes and data over local TCP, and native replicas
sync before signalling success. Apache Kafka uses the recorded page-cache
flush settings. Actual Kafka records per request vary even with the same
Java settings. The runs provide no parity claim. The later controlled A/B run removes most
gateway-to-Raft opens and profiles evaluation cost as producer history grows.
[Native connection reuse](native-reuse.md).

# Kafka 4.0 default idempotent producer on Bloom

Enable `BLOOM_EXPERIMENTAL_PRODUCER=1` on all Kafka gateways and Raft
members in the fixed synced two-partition deployment. The gateway adds
exactly InitProducerId v0 to Produce v4, Fetch v4, Metadata v4, and
ApiVersions v0. Standalone, page-cache, and ordinary listeners keep
their prior advertisements. All configured members of this deployment
use the same opt-in setting.

On election, a synced opt-in leader whose durable tail predates its
term proposes one zero-record barrier. It uses the ordinary replicated
entry format and has identical starting and ending offsets. The barrier
has priority over client proposals on the first leader tick. The durable
tail term prevents a repeated proposal after local success. The
allocator lookup and sequenced append rules wait for current-term
application before classifying an ID or sequence. A later leader can
append its barrier after an inherited suffix. No external command drives
readiness.

## Verification

The deterministic replay injects a valid sequenced offer on the first
leader tick, after local barrier persistence, and after commit but
before application. Each attempt gets a retryable error with no data
append. After application, the next proposal starts at offset zero. The
replay uses the same Bloom reader and durable executor as the daemon.

The live stock scenario uses one Kafka 4.0.0 Java KafkaProducer with
the idempotence, retry, and max-in-flight settings left at their defaults.
It acknowledges offsets [0,3) on each partition. The harness kills
both partition leaders and their co-located Kafka broker, then releases
the same producer to send again without waiting for the new barriers.
It acknowledges offsets [3,6) on each partition. A stock manually
assigned consumer checks every payload byte at [0,6) in each partition.
The client trace shows one successful InitProducerId v0 allocation at
epoch zero.

The separate raw regression uses Kafka-generated batches. It repeats
an exact batch on each partition across leader replacement and sees the
original offset without another append. It also checks a group-local
allocation, an unknown ID, and an unsupported epoch, and verifies exact
offsets [0,3) on partition zero and [0,9) on partition one. Its barrier
probe only reads applied journal state.

This slice covers nontransactional epoch-zero batches with ordinary
stock producer defaults and the synced profile. Epoch changes,
transactions, sequence wrap, producer expiration, compression, and the
page-cache profile remain outside this synced slice. The
[separate page-cache opt-in](bloom-producer-cache.md) has a same-boot
recovery contract. The stock
workload keeps one outstanding batch per partition. It exercises
default client retry settings across leader loss, while the raw fixture
covers exact duplicate replay. Saturated multi-in-flight workloads and
stock lost-ack replay are unverified.

[Stock producer transcript](evidence/bloom-producer-auto/stock.log) ·
[Raw retry transcript](evidence/bloom-producer-auto/raw.log)

The opt-in accepts the producer's `acks=all` requests under Bloom's
existing synced Raft contract. Success follows a synced majority and
local durable application. Metadata has no Kafka ISR telemetry.

`KAFKA_VERIFY=1 ./dev verify` exited 0. [Local verification log](../build/producer-auto/verification.log)

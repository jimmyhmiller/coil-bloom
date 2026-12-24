# Extended Produce reservation window

The extended paired harness had forced the Produce continuation, partition queue and sequence-window switches off. Production already accepts the three existing opt-ins on the extended, indexed, file-backed page-cache profile. The gateway's Bloom rules gate continuations on live producer scope and the cache profile. The Raft rules gate reservations on the cache profile and a current-term tail. Neither gate excludes extended batches. No protocol or runtime change was needed.

The paired harness now accepts `BENCH_EXTENDED_WINDOW=1` to enable all three switches, with serial still the default. The normal Kafka verification gate accepts `BLOOM_TEST_EXTENDED_WINDOW=1` to exercise the same switches in its extended stock lost-reply, restart and cold-retry fixtures. Existing boot-fence and all-three ACK rules remain in Bloom.

The existing bounds are five streaming continuations per connection and 16 connections per gateway, three partition dispatch credits, three pending Raft indexes in a reservation window, a 262,144-byte batch limit and a 278,528-byte client frame limit. Expanded client and peer framing share a fixed 1,114,120-byte allocation budget in each gateway. The guest owns the request, append and reply state and emits FIFO responses through the generic Coil continuation interface.

## Observed overlap and service

Two stock Kafka 4.0 producers each targeted one partition on a common listener, at five offered batches per producer. Each trace included 40 wide batches per partition including warmup. The existing trace checker found 54 same-partition dispatch overlaps with a prior reservation receipt and 80 FIFO responses for 80 appends. Counting reservation receipts through their ACKs showed a peak of three concurrently reserved batches on partition 0 and two on partition 1. Both clients reached four sampled outstanding requests, and each connection peaked at four open gateway continuations before replies.

With the same switches enabled, the stock lost-reply fixture returned original offset 0 and verified all replicas and same-boot restart. The cold retry fixture reported a WAL cache miss and a full exact 248,157-byte comparison, returned original offset 720 and read exact records through offset 959. Neither fixture added a data-log sync.

The following times are p50 / p99 milliseconds over 80 matched requests in each trace. Ingress begins when the gateway has read the last frame byte into user space. Client-side linger and socket-buffer wait are outside that interval. Admission to dispatch includes validation, identity and queue waiting.

| Gateway interval | Serial | Window |
| --- | ---: | ---: |
| Complete ingress to admission | 29.789 / 60.366 | 0.025 / 0.059 |
| Admission to Raft dispatch | 12.352 / 41.929 | 31.291 / 58.267 |
| Raft dispatch to ACK at gateway | 24.075 / 56.637 | 24.994 / 41.906 |
| ACK to reply ready | 0.063 / 7.302 | 0.222 / 4.560 |
| Complete ingress to reply ready | 69.021 / 113.343 | 60.647 / 95.109 |

The window made the next request eligible to enter Bloom immediately after the complete frame was read. More waiting and processing then occurred between admission and dispatch. The median dispatch-to-ACK interval was nearly unchanged. The paired throughput arms below ran with tracing off. Trace artifacts and the timing reducer are under `build/extended-window-trace` and `build/extended-serial-trace`.

## Fixed-work paired run

Each arm used eight warmup batches and 240 timed batches per partition, default idempotence, RF3, acks=all and all three replicas required. Actual encoded batches were 248,157 bytes with 240 distinct 1 KiB records. Both systems read exact values and offsets [0, 59520) on each partition, including warmup. Each arm observed stable leaders, zero record retries and zero measured data-log syncs.

| Arm | Payload MiB/s | ACK p50 / p99 (ms) |
| --- | ---: | ---: |
| Window Bloom 1 | 16.599 | 131.074 / 218.880 |
| Kafka 1 | 50.382 | 37.562 / 105.012 |
| Kafka 2 | 53.421 | 35.841 / 85.911 |
| Window Bloom 2 | 17.130 | 129.633 / 191.527 |

The previous serial Bloom run delivered 15.37–15.40 MiB/s with p99 of 182–190 ms. Host load differed materially between the runs, so these figures do not isolate a throughput change from enabling the window. The new arms measured roughly two to seven seconds of fixed work. The window proves concurrent reservations and leaves a substantial Kafka throughput gap.

```sh
BENCH_EXTENDED_WINDOW=1 BENCH_SAMPLE_REQUEST_DEPTH=1 BENCH_LEADER_PROOF=1 \
  BENCH_EXTENDED_PENDING_BATCHES=5 BENCH_EXTENDED_DEPTH=1000 \
  ./bench/bloom-kafka-extended-paired.sh build/extended-window-paired 8 240

BLOOM_TEST_EXTENDED_WINDOW=1 KAFKA_VERIFY=1 ./dev verify
```

The full verification gate with the extended window enabled exited 0. Log: `build/extended-window-full.log`.

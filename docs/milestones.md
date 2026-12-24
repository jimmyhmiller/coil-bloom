# Milestones and acceptance evidence

The production implementation starts with the [Bloom compiler and its
conformance checklist](bloom-compiler.md). The production Raft slice is
tracked below. The linked earlier native Kafka and benchmark results
come from prototype paths.

- [x] Replicate exact byte batches with real offset ranges in the Bloom Raft log.
  Check current-term commit, isolated writes, divergent suffix repair and restart.
  Round-trip an uncompressed batch with the Kafka 4.0.0 record library.
  [Native batch evidence](bloom-batch-log.md)
- [x] Route stock Kafka 4.0.0 Produce v4 and manually assigned Fetch v4
  through the Bloom Raft log with record validation and leader-aware Metadata.
  Check exact offsets, slot reuse, failover, and minority visibility.
  [Kafka data evidence](bloom-kafka-data.md)
- [x] Negotiate ApiVersions and read Metadata with stock Kafka 4.0.0 over a
  native listener whose wire rules compile from Bud-style `.bloom`.
  Check fragmented and coalesced TCP input and malformed lengths.
  [Kafka wire evidence](bloom-kafka-wire.md)
- [x] Run the same Bud-style `.bloom` Raft program on three native nodes.
  Verify durable suffix repair, current-term commit, ordered application,
  client acknowledgements, process restart, and a term-guard mutation.
  [Bloom replication and evidence](bloom-replication.md)
- [x] Establish the local workflow. AOT compile two real guest lattices with the lang-kit
  provider, compare debug and release results with an independent reference, and check a
  guest-spanned failure through the application entry point. See `./dev test`.
- [x] Check bottom and ACI exhaustively on the emitted finite lattice tables in the default
  language-native gate. Preserve the earlier Lean experiments behind `./dev lean`.
- [x] Compile a guest property and an AND/OR derivation graph from the same program.
  Search and replay one concrete counterexample. Exhaustively cross-check the declared
  bounds and compare plain and debug outputs. Preserve the earlier socket fanout
  experiment as a separate regression.
- [x] Measure the first physical path. Fixed-record append/fetch in Coil, raw timing and
  work counts, historical Blossom acceptance failure, and a native local Kafka RF1
  control with its own workload accounting. [Benchmark evidence](evidence/benchmark.md)
- [x] Exercise fixed-member RequestVote. Run three separate localhost voter processes,
  check stale term and tail predicates and one vote per term, and restart after
  persisting with and without a response.
- [x] Replicate, commit and apply via fixed-membership AppendEntries over three actual
  processes. Exercise old-term majority, committed-prefix replay, and suffix repair.
  Removing the current-term guest premise fails the client regression. [Raft scope](raft.md)
- [x] Run wall-clock elections, heartbeats, append, follower catch-up and failover over
  three TCP nodes. Replay a timed partition and delayed reply with the same kernel.
  [Autonomous Raft and strict-sync baseline](raft.md)
- [x] Measure a short 1 KiB RF3 workload through real TCP for serial, batched
  and pipelined Raft and a documented Kafka page-cache control. Keep strict sync
  and verify every byte and sequence. [Byte benchmark](bytes-benchmark.md)
- [x] Produce and fetch exact committed 1 KiB values with the stock Kafka 4.0.0
  client on a preconfigured partition before and after actual leader loss.
  Verify the negotiated protocol, failover, and matched local RF3 control.
  [Kafka gateway](kafka-gateway.md)
- [x] AOT compile keyed relations, variable joins and stratified absence to ordinary
  Coil. Run native RequestVote with typed disk intents, durable completions, state
  updates and socket replies. Check lineage, mutation and restart.
  [Native architecture and evidence](native-architecture.md)
- [x] Run native autonomous elections, AppendEntries, apply and failover over
  three Coil processes, with a bounded integer log. Check guest old-term commit
  mutation and traced replay equivalence. [Native verification](native-raft.md)
- [x] Replicate checksummed variable-size byte batches on the native Raft path.
  Acknowledge after majority commit and check exact record ranges and bytes after
  failover and restart. Measure 1 KiB batches. [Native byte log](native-bytes.md)
- [x] Run stock Kafka 4.0.0 over the native Coil listener. Verify exact committed
  bytes and offsets over leader loss, native launch, captured ISR fencing and
  traced equivalence. [Native Kafka](native-kafka.md)
- [ ] Establish fixed-membership election safety across reachable histories. Extend
  delayed, lost, duplicate and simultaneous-election schedules including crash
  recovery. Model assumptions about origin and persistent votes explicitly.
- [ ] Strengthen the checksummed journal to cover storage crash cuts and stable-prefix
  recovery. Add replayable disk faults and asynchronous retry, reorder and duplicate
  scenarios. Establish Log Matching, Leader Completeness and State Machine Safety
  for fixed authorized membership beyond the existing replay schedules.
- [ ] Prove client history refinement. Define completed/incomplete operations, retry
  identity, visible prefix, append and fetch semantics, and a current-leadership
  barrier for reads. State the exact acknowledgement/failure contract for every
  observed success. End-to-end linearizability is separate from per-index agreement.
- [ ] Establish liveness under stated assumptions. Require eventual synchrony among a
  healthy quorum, fair scheduling and retry/delivery during that period, storage
  operations completing, a sufficiently long stable leadership opportunity, and legal
  eventual client input. Delays or a minority partition may prevent progress before
  those conditions hold. Quantify timer and fault bounds independently in simulation.
- [x] Select a Bloom page-cache ACK profile with durable term and vote.
  Measure the first RF3 single-lane Kafka 4.0 control with three required replicas.
  [Profile, comparison and limits](bloom-kafka-throughput.md)
- [ ] Establish the concurrent RF3 data-plane benchmark. Match payload distribution and size,
  producer/consumer concurrency, partitions, compression, batching/linger, RF,
  acknowledgement and min ISR, storage media, warmup, timed load and drain. Compare
  one-node and three-node measurements separately, reporting payload MiB/s, p50/p99,
  CPU and calls where available. Keep control- and data-plane costs visible. Reproduce
  the historical per-message flush regime separately from page-cache runs. Repeat
  tests in alternating order with disk headroom and verified consumed records.
- [ ] Add authorized snapshot install/compaction, then membership change and generation
  fencing. Prove committed-prefix identity across snapshots and configuration history.
  Model the durable recovery and join authority before allowing either in the benchmark.
- [x] Verify default nontransactional Kafka idempotence across a lost reply,
  real leader kill and cold restart. Check pending overlap and invalid producer
  sequences. [Native idempotence](native-idempotence.md)
- [x] Reuse native Kafka backend sockets and verify failover with a superseded
  reply. Match stock wire batches against Kafka and profile log-history costs.
  [Transport A/B](native-reuse.md)
- [ ] Add producer expiration and epoch changes as needed, then consumer
  groups, offset commits and any transactional contract. Establish protocol
  visibility and acknowledgement beyond the observed histories.

The language-native run is recorded in the [guest verification log](evidence/guest-verify.txt)
and its [broken trace](../rules/fixtures/broken-trace.json). The previous
[verification log](evidence/verify.txt) and [transport fault campaign](evidence/quorum-campaign.json)
remain as historical evidence.

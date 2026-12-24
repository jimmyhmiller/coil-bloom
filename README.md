# Coil Bloom

A clean-slate Bloom and BloomL compiler that emits ordinary Coil. The first
native Bud-compatible fragment runs compiled collections, recursive joins,
deferred updates, stratified queries and an integer lattice. All production
Raft and Kafka behavior belongs in Bloom guest programs. The existing
`.flow` and Python Raft/Kafka paths provide prototype and regression evidence.

## Run locally

Use Coil with reader providers, the sibling `../lang-kit` checkout, Python 3, and ripgrep.
The Bloom provenance replay harness uses Ruby's standard library. Network checks open transient TCP and UDP sockets on loopback.

```sh
coil run --debug-checks
./dev bloom
./dev native
./dev verify
./dev bench coil
./dev bench kafka
```

`./dev bloom` checks the AOT Bloom compiler and runs compiler-derived provenance and bounded omission replay without Python. `coil run` runs
the older finite join-table fixtures. `./dev verify` checks the
compiled lattice laws, runs bounded fault search over compiler-generated guest derivations,
replays the recorded guest counterexample, and exercises Raft elections, replication, failover, and recovery. `./dev test`
runs the same checks. The launcher prints the path to its run evidence.

`./dev lean` also runs the preserved Lean experiments using the existing Lean 4.35.0
toolchain. The Kafka benchmark uses Java 21 and Kafka 4.0.0. Set `KAFKA_HOME` if the
distribution is outside the sibling Blossom tool cache.

- [Bloom compiler and language conformance](docs/bloom-compiler.md)
- [Native Bloom channels, timers, and replay](docs/bloom-network.md)
- [Typed durable Bloom effects and RequestVote](docs/bloom-durability.md)
- [Three-node Bloom election, failover and replay](docs/bloom-election.md)
- [Three-node Bloom replication, commit and recovery](docs/bloom-replication.md)
- [Kafka ApiVersions and Metadata in Bloom](docs/bloom-kafka-wire.md)
- [Bloom byte-batch Raft log and recovery](docs/bloom-batch-log.md)
- [Stock Kafka Produce and Fetch over Bloom Raft](docs/bloom-kafka-data.md)
- [RF3 page-cache profile and Kafka comparison](docs/bloom-kafka-throughput.md)
- [Readiness-driven ticks and paired RF3 benchmark](docs/bloom-scheduler.md)
- [Selective retained-history lowering and scaling](docs/bloom-history.md)
- [Growable Bloom logs and sustained RF3](docs/bloom-sustained.md)
- [Produce stage timings and bounded Raft replication](docs/bloom-pipeline.md)
- [Retained WAL handles and grouped payload appends](docs/bloom-wal-groups.md)
- [User-defined BloomL lattices and Bud differential](docs/blooml-custom.md)
- [Lattice-valued tuple fields](docs/blooml-fields.md)
- [Typed lattice values in addressed channels](docs/blooml-channel.md)
- [Compiler-derived Bloom provenance and omission replay](docs/bloom-provenance.md)
- [Verification workflow and replay](docs/proof-workflow.md)
- [Primary-source research and Blossom comparison](docs/research.md)
- [Milestones, evidence, and acceptance criteria](docs/milestones.md)
- [Native three-process Raft and launch commands](docs/native-raft.md)
- [Native batched bytes, commit acknowledgement, and benchmarks](docs/native-bytes.md)
- [Native architecture and RequestVote](docs/native-architecture.md)
- [Three-process Raft and replay](docs/raft.md)
- [Native Kafka wire, failover, and same-client control](docs/native-kafka.md)
- [Native producer idempotence and response-loss replay](docs/native-idempotence.md)
- [Native backend connection reuse and Kafka throughput control](docs/native-reuse.md)
- [Reference Kafka client and gateway](docs/kafka-gateway.md)
- [End-to-end Raft byte path and Kafka RF3 comparison](docs/bytes-benchmark.md)
- [Storage and acknowledgement contract](docs/storage.md)
- [Benchmark commands, evidence, and comparison limits](docs/evidence/benchmark.md)

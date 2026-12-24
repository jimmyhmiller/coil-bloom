# Bloom compiles to Coil

The production language target is Bloom and BloomL. The compiler builds
Bloom programs ahead of time through Coil reader metaprograms and lang-kit.
Raft and Kafka will be Bloom programs, including their state transitions,
durability choices, wire parsing and encoding, and response policy.
Handwritten Coil supplies the Bloom implementation and protocol-independent
mechanisms such as byte slices, socket operations, file I/O, clocks and
storage completions.

`src/bud.syntax` accepts Bud collection expressions. `bloom.reader` invokes
`src/bud-compiler.coil` at build time through the `.bloom` mapping in
`Coil.toml`. The compiler resolves collection and column names, checks
tuple widths and lexical bindings, computes same-tick strata, and emits
ordinary Coil definitions for each program's schema, constructor, and
tick function. Joins, projections, guards and scheduling appear in
generated Coil. The generic runtime stores tuples and applies set or
lattice merges. The executable runs without source files or parser
code. [lang-kit reader guide](../../lang-kit/docs/readers.md).

## This compiler slice

Run `PYTHON=/no-python ./dev bloom`. The gate builds and runs both debug and
release binaries from real imported guest modules, compares observations,
checks emitted IR for reader leakage, and requires precise diagnostics for
invalid guest source. The gate also runs a live two-process Bloom heartbeat
and deterministic network and timer replay. [Channel and timer contract](bloom-network.md).
It also drives typed persistence, process-kill recovery, and RequestVote
written in Bloom, plus live three-node elections, replication and deterministic fault replay.
[Durability and RequestVote](bloom-durability.md), [replication](bloom-replication.md).
The broader `./dev verify` also invokes this gate. Set `KAFKA_VERIFY=1`
to exercise the native Kafka wire slice with stock Kafka 4.0.0 tools.
[Kafka wire protocol in Bloom](bloom-kafka-wire.md).

| Canonical surface | Implemented and tested | Remaining compatibility work |
| --- | --- | --- |
| `state do`, `bootstrap do`, `bloom do` and `bloom :name do` | Multiple blocks, declaration resolution, bootstrap literals, optional simple Ruby shell, and same-file `include`. | Block override/inheritance and exported/imported names. |
| `table`, `scratch`, schemas | Default `key/val`, all-key column lists, explicit key/value lists, earlier collection `.schema`, distinct full tuples, and runtime key-conflict errors. | Rich Ruby value domains, interface collections, temporary and foreign collections, durable collections. |
| Typed durability extension | Typed keyed upserts and exact deletes, atomic batches, reload, and explicit success/failure facts. Byte-bearing durable schemas append checksummed changes. | Compaction, partitioned file management and schema evolution. |
| `<=`, `<+`, `<-`, `<+-`, `<-+` | Immediate set merge, deferred insert, exact delete, key upsert through the Bud spelling and its equivalent alias. | Full operator-by-collection matrix and live persistence. |
| Collection expressions | Tuple literals, direct copies, named-field projections, conjunctive and disjunctive projection/join guards, binary and three-input `.pairs` with explicit column matches, and `.matches` using shared column names. | Full Ruby strings and compound values, general expression and guard evaluation, qualified binary predicates, joins of four or more inputs, outer joins, other collection methods. |
| Recursion and stratification | Finite positive closure, explicit-match `.notin`, strict edges for negation, aggregation and value generation, and compile-time rejection of such cycles. | Richer recursion/domain analysis, incremental joins, and monotonicity checks for broader expressions. |
| Aggregation | `.argmin` returns every minimum input tuple in its group, including ties. Group/metric columns accept symbols or qualified names. | Summary/group aggregates, more exemplary aggregates, and aggregate/lattice analysis. |
| `loopback`, `channel`, `periodic` and `<~` | Live one-hop UDP and local loopback, scratch inboxes, channel location markers, `.payloads`, `ip_port`, monotonic scheduling, typed wall timestamps, and native encoding of typed lattice values. [Lattice channel coverage](blooml-channel.md). | Broader network addresses, interoperable encodings, richer clock and capability collections. |
| TCP stream and bytes extension | Borrowed byte values, explicit `retain_bytes` promotion, typed durable byte rows and datagram fields, checked slicing, fixed-width big-endian reads and writes, CRC32C and shifts, and typed stream input, output, await, reply and end effects. | Richer byte expressions and additional I/O capabilities. |
| BloomL | Built-in integer `lmax` and a native subset of Bud custom classes, including guest constructors, merges, `morph`, `monotone`, recursive methods, stratified scalar observations and keyed lattice-valued tuple fields with typed projection, join forwarding and declared methods. [Custom lattice coverage](blooml-custom.md). | Other built-in wrappers, general lattice field expressions and durable field encoding, richer Ruby method bodies, and morphism delta optimization. |
| Modules and extensions | One source file compiles to a Coil module and includes prior same-file modules. | Qualified/cross-file imports, interface wiring, reusable library modules, typed byte and storage capabilities needed by Kafka. |
| Verification | Compile-time source spans, debug/release equivalence, and opt-in rule-instance AND/OR explanations with channel lineage and bounded omission replay. [Provenance coverage](bloom-provenance.md). | Multi-tick state and effect lineage, negation and aggregation, broader fault models, and invariant verification of complete protocols. |

The [composite join fixture](../fixtures/bud/composite-join.bloom) compares
explicit predicates in both orders with a natural join on two shared column
names. All three outputs match across a deferred keyed update. The default
gate checks native debug, release, and reference execution. Supplying
`BUD_CHECKOUT` and an appropriate `BUD_RUBY` also checks the same source
against the pinned Bud revision. [Verification transcript](evidence/bloom-composite-join/verify.txt).

The [three-input join fixture](../fixtures/bud/three-join.bloom) tests
`.matches` across all input pairs and `.pairs` with both qualified equalities
and uniquely named symbols. It also checks a guard on the third tuple and the
third input's visibility after a deferred insert. For three-input `.pairs`,
qualify shared columns as `collection.column`. Three-input joins require
distinct collections and one tuple binding per input. The compiler emits
nested scans and checks predicates on the first two inputs before scanning the
third. The fixture shares the debug, release, reference, and optional pinned
Bud gate described above.

The supplied examples adapt Bud's shortest-path graph into
[recursive endpoint closure](../fixtures/bud/paths.bloom) and a separate
[`argmin` case](../fixtures/bud/minimum.bloom).
The [loopback counter](../fixtures/bud/tickle.bloom) uses the local-channel
rules from Bud's `TickleCount` and observes the count of five exactly once.
The [native heartbeat](bloom-network.md) exercises addressed channels and timers.
A [temporal keyed store](../fixtures/bud/temporal.bloom) checks
the deferred operators. The [maximum fixture](../fixtures/bud/max.bloom)
uses the published BloomL wrapper syntax and exercises duplicate, lower,
and higher values. [Bud paths example](https://github.com/bloom-lang/bud/blob/master/examples/basics/paths.rb),
[Bud channel tests](https://github.com/bloom-lang/bud/blob/master/test/tc_channel.rb),
[Bud collection and operator reference](https://github.com/bloom-lang/bud/blob/master/docs/cheat.md),
[BloomL paper](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/EECS-2012-167.html).

### Tick and error contract

Each instance starts with tick number zero. At a tick boundary the runtime
clears scratches and inbound channel rows, then applies prior scheduled
deletions, upserts and inserts, and queues the supplied arrivals into the
visible snapshot. Deletes match the full value. Upserts delete by key.
Insertions follow both delete classes, so a same-boundary insertion can
replace a deleted row. On tick zero the compiler evaluates the bootstrap
literals before normal rules.

An immediate rule reads a stable snapshot of its current round. The stratum
repeats through new rows or larger lattice values until no merge changes the
snapshot. Negative inputs and `argmin` inputs reach their fixed point in
lower strata before their consumers run. Deferred and asynchronous rules
read the completed immediate state. The implementation enumerates joins
and extrema directly and makes no incremental evaluation claim.

The scalar subset includes signed 64-bit integers, byte strings up to
64 bytes and typed millisecond timestamps. Projections may use checked
addition/subtraction and integer modulo. A timestamp minus an integer
subtracts seconds. `budtime` exposes the logical tick. `monotonic_ms` and
`tick_entropy` read the current generic observation supplied by the host.
Ordinary immediate rules using arithmetic depend on a completed lower
stratum. `bounded_scratch` opts a scratch relation into value-generating
positive recursion with other bounded scratch relations. Edges between
bounded and ordinary relations cross strata, as do negation, aggregation,
and lattice reveal. The evaluator runs bounded rules apart from unrelated
ordinary rules at the same rank. A bounded fixed point that reaches 1,024
changing rounds fails the tick before deferred rules emit effects. The
round limit is a runtime guard. A guest can impose a smaller domain limit,
as the Kafka validator does with its 64-record admission bound. The wrapper
accepts the supported declarative subset of Bud's Ruby embedding.

`bytes_literal('text')` uses static storage and does not require a byte
arena. It takes a string literal and returns borrowed bytes. Use
`retain_bytes` before storing them across ticks.

A key violation fails the affected tick and poisons the instance. The host
can identify the conflicting collection and must discard that instance.
No subsequent tick runs or publishes an outbox on the failed instance.
Tuple iteration order is internal. The live driver promotes local loopback
sends on a subsequent tick. Replay controls delivery by supplying explicit
clock readings and completed packet arrivals.

## What carries forward

- The older finite `lattice { ... }` fixture remains registered for exhaustive
  bottom and ACI checks of Permissions and Diamond. It is separate from the
  Bud grammar and provides no custom lattice integration in Bloom programs
  yet. Join laws, monotonicity of application operations, and termination
  need separate checks.
- `.flow` is an earlier all-i64, acyclic, Datalog-style guest. Its
  `input/state/derive/effect/check` declarations and `head :- body` syntax are
  different from Bud collections and staged merge operators. Its runtime
  supplies snapshots and consumes effect rows. The live Raft/Kafka
  implementations using it are prototype evidence for failover, sync,
  idempotence and controlled throughput.
- Rust Blossom's typed `.bls` modules, roles and `on`/`while` handlers lower
  to a different Dedalus-derived IR. Its documented tick, durable effects,
  custom lattices, compatibility front ends, Kafka design and regressions
  are read-only references. They inform required behaviors and tests.
  [Blossom language](../../bloom-remake/docs/design/LANGUAGE.md),
  [Blossom Raft example](../../bloom-remake/examples/kafka/raft.bls).
- Generic socket readiness, framed byte transfer, buffer ownership, disk
  publication and clock primitives can support the Bloom runtime. The
  Kafka-specific codecs and stage selectors, Raft-specific journal layout,
  protocol policies in the prototype, and Python servers stay as evidence
  and oracles. Production protocol rules and codec layouts belong in Bloom
  guest modules. New general language primitives should work for unrelated
  guest applications as well.

The remaining implementation includes incremental durable storage, byte and
expression facilities broad enough for guest codecs, cross-file module boundaries,
custom lattices and their analysis, and language-native lineage for actual
Bloom programs. The protocol milestones start once these
primitives can host a Bloom source program without a protocol-aware executor.

# Research and implementation choices

## Language and proofs

Bloom's analysis follows data dependencies to identify order-sensitive operations.
CALM concerns consistency under its distributed execution model. In a monotone fragment,
prior positive conclusions survive added information. Eventual delivery and evaluation
still matter for convergence, and termination and latency are separate claims. Use three
distinct effects for instantaneous derivation, next-tick durable changes, and message send
or delivery. Track coordination where observable output requires absence, a selected
value, a quorum, or a closed input. A local clock observation cannot certify globally
complete input. [Bloom and CALM (CIDR 2011)](https://www.cidrdb.org/cidr2011/Papers/CIDR11_Paper35.pdf)
[Keeping CALM](https://arxiv.org/abs/1901.01930)

BloomL extends Bloom with user-defined lattices. ACI laws are obligations on merge,
a monotone map preserves the induced order, and a morphism preserves joins and can
enable stronger delta reasoning. Keep these as separate contracts. The finite table
surface lets the reader and the verification command check bottom and ACI
exhaustively against the emitted native join results. Next accept map tables with a
separate order-preservation check before adding unrestricted host functions. Fixed
point evaluation also needs a finite-height or ascending-chain argument over the
*reachable* key and value space. [BloomL paper, Berkeley copy](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/Archive/EECS-2012-167.pdf)

Dedalus separates same-time deduction, next-time state and asynchronous delivery
through logical time. Its later stable-model treatment adds causal constraints to
exclude deliveries justified by their own effects. The first evaluator should advance
local logical time from explicit input events, compute a positive closure and then
stage effects. Same-tick negation needs a completed lower stratum. A distributed
absence decision needs closure evidence for its specific epoch or partition. Blazes
suggests tracking evidence for sealing a partition so negation does not force a
global stop when local coordination suffices. [Dedalus (2009)](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2009/EECS-2009-173.html)
[Declarative semantics (2011)](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2011/EECS-2011-120.html)
[Blazes](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2013/EECS-2013-133.html)

## Three verification precedents

**Datalog proof trees explain tuple derivation.** Soufflé’s provenance interface selects
a minimal-height proof tree for a tuple and can expand it interactively. A rule body
is a conjunction of premises. Different successful rules for the same head are
alternative derivations. A single minimal-height tree is a useful explanation,
but removing its leaves may leave another derivation intact. It cannot by itself
justify a fault candidate that would eliminate the tuple. [Soufflé provenance](https://souffle-lang.github.io/provenance)

**Molly searches for executions that falsify a desired outcome.** It rewrites a
Dedalus program to evaluate with provenance. Starting from a successful observation,
the goal/rule graph expresses alternatives at facts and conjunctions at rules.
Molly translates candidate support cuts into admissible message losses and node
crashes, reruns the program, and checks the specification. Its result depends on
the modeled schedule and the end-of-time, end-of-finite-failures, and crash bounds.
Nemo applies this workflow to Dedalus protocols with properties expressed as pre-
and postcondition relations. The paper uses Molly to find omission schedules and
Nemo’s graph queries to diagnose or suggest targeted repairs, especially for missing
ordering constraints. Some logic bugs were diagnosed without an automated repair.
This is the precedent for a program and its property living in the same guest language
and a failed execution carrying a source-linked explanation. [Molly](https://people.ucsc.edu/~palvaro/molly.pdf)
[Nemo](https://people.ucsc.edu/~palvaro/p122-oldenburg-cidr19.pdf)

**Datalog-family program verification checks properties over derivations or state
histories.** The NDlog work constructs static derivation pools, records constraints
for rule choices, and queries first-order safety properties with Z3. The authors
give completeness for their nonrecursive analysis and soundness for the recursive
analysis subject to its restrictions and invariants. The SANDLog work defines an
invariant logic with an operational semantics and generates verification conditions
from the same declarations it uses for compilation. Its case studies discharged
conditions manually in Coq. These papers show a path to claims quantified beyond an
enumerated fault campaign. Choosing an obligation language, a discharge method, and
the implementation relation requires deciding which properties and semantics are
in scope. [Automated Verification of Safety Properties of Declarative Networking Programs](https://netdb.cis.upenn.edu/strands/papers/verification_on_declarative_programs.pdf)
[A Program Logic for Verifying Secure Routing Protocols](https://arxiv.org/abs/1510.03531)

Coil Bloom starts with source-level properties, complete derivation records for a
small positive fragment, and deterministic replay. The default checker exhaustively
audits its bounded search. It commits to neither an SMT backend nor a theorem
prover. The positive ground fragment has a precise argument for when pruning is
valid, while future temporal or negative inference needs stronger assumptions.
FoundationDB’s simulation suggests how to put timers, storage, and delivery behind
a reusable deterministic interface when the Raft data plane reaches that stage.
[Verification workflow](proof-workflow.md)
[FoundationDB simulation](https://www.foundationdb.org/files/fdb-paper.pdf)

## Consensus and durability

Raft's voting restriction uses the candidate's last term and then last index, with a
persisted term and vote before responding. A leader must establish log matching before
extending a follower prefix. Majority replication commits an entry directly only in the
leader's current term. The committed prefix can then cover preceding entries. Reads
need a current-leadership check or a committed log barrier before exposing state. Prove
elections, AppendEntries/prefix preservation, leader completeness, state machine safety,
and client history refinement in that order. Treat the ability to elect or make progress
as a separate liveness property. [Raft extended paper](https://raft.github.io/raft.pdf)

Verdi isolates network semantics and runs extracted event handlers through a trusted
shim. Its published linearizability result builds on a large reachable-state invariant
library. Use one transition relation with transport/persistence effects at its boundary
and small preservation lemmas that compose under a reusable induction scheme. IronFleet
similarly separates a high-level spec, protocol and implementation refinements, with
explicit fairness for liveness. Use this decomposition when the executable byte/batch
representation diverges from the logical model. [Verdi Raft proofs](https://homes.cs.washington.edu/~mernst/pubs/raft-proof-cpp2016.pdf)
[IronFleet](https://www.microsoft.com/en-us/research/publication/ironfleet-proving-practical-distributed-systems-correct/)

Kafka batches and serves an append-oriented filesystem log using OS cache and, when the
transport permits, sendfile. An ISR member must catch up before rejoining, including after
loss of an unflushed suffix. Kafka producer `acks=all` waits for the current ISR, subject to
a min-ISR floor. Log flush policy is a separate knob. KRaft handles metadata; the Kafka
partition data plane follows the ISR replication protocol. Report the two systems'
different replication and acknowledgement behavior even in matched comparisons.
[Apache Kafka 4.0 design](https://kafka.apache.org/40/design/design/)
[Kafka KRaft module](https://github.com/apache/kafka/tree/4.0.0/raft)

## What the Rust Blossom evidence contributes

Read the sibling checkout in place. The older profile sampled 13,493 weighted user-cycle
samples. Engine threads accounted for 90.9%; categories assigned exclusively by stack
showed engine store operations at 31.35%, other engine evaluation at 23.12%, LSM at
19.63%, row support at 8.08%, and expression evaluation at 7.54%. A different leaf
partition attributed about 43.8% to value/hash/comparison, object lifetime and copying
together. The META writer originally blocked the engine in sync calls for 4.14–4.45
seconds per 30-second diagnostic window. Keep these denominators separate. The profile
and the later engine were different builds. [Blossom gap analysis and profile](../../bloom-remake/docs/plan/notes/KAFKA-GAP-ANALYSIS.md)

The physical redesign moved META durability off the evaluation thread, avoided cloning
the replay blob map, improved keyed lookup and fusion, and removed redundant normal WAL
payload writes. It still averaged 19,143.5 records/s (18.69 MiB/s of 1 KiB payload) versus
Kafka's 42,920 (41.91 MiB/s) in interleaved RF3 controls. Measured broker CPU was 168.20
versus 20.93 µs/record and physical writes 7,054.6 versus 4,214.1 bytes/record. Both used
three brokers, four producers, four consumers, 120 partitions and idempotent
`acks=all`. Kafka used per-message flush configuration and Blossom required pack and
WAL barriers. The original drive's second Bloom run ran out of space and is excluded.
The later engine replay still made about 133 support updates per newly inserted batch
even after eliminating 53 intermediate relations. Reusing the semantic workloads and
keeping record bytes out of tuple maintenance address more of the measured cost than
just translating the expression interpreter to native code. Raw Linux perf/trace captures
live on the recorded benchmark host; this checkout provides summarized samples and
configuration copies. There is no fresh profile of that Linux build in this repo.
[Physical engine plan](../../bloom-remake/docs/plan/notes/KAFKA-PHYSICAL-ENGINE-PLAN.md)
[Physical engine results](../../bloom-remake/docs/plan/notes/KAFKA-PHYSICAL-ENGINE-RESULTS.md)
[Recorded configurations and counters](../../bloom-remake/docs/plan/notes/kafka-physical-data)
[Local extraction from the recorded counters](evidence/blossom-baseline.txt)

Blossom's Lean modules supply local mathematical lemmas. Rust checkers bind them to
compiled IR under scoped premises about storage, provenance and generation authority.
The paused handoff still has global Log Matching, leader completeness, snapshot
authority and client/consumer finality open. Preserve the instructive guard cases:
same-term one-vote, stale candidate tails, stale generations, prefix holes, old-term
majority without commit, duplicated ACKs and rejoin with lost state. The vote tests cover
the first two. The three-process AppendEntries schedules now exercise predecessor mismatch,
old-term majority without commit, and suffix replacement. Stale generations, duplicated
responses and rejoin authority still need their own histories. Implement fresh-generation
rejoin only after modeling the fixed membership history and durable recovery.
[Raft verification and replay](raft.md) [Blossom Raft rules](../../bloom-remake/examples/kafka/raft.bls)
[Local proof README](../../bloom-remake/proofs/raft/README.md)
[Remaining Raft verification](../../bloom-remake/docs/design/RAFT-VERIFICATION-REMAINING.md)

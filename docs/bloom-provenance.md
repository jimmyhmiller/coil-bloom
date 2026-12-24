# Compiler-derived Bloom provenance and bounded omission replay

The first line `# bloom: provenance` opts a supported `.bloom` module into a
companion `tick-traced!` entry point. The lang-kit reader lowers the usual
`tick!` and the companion with the same rule generator. The companion records
each evaluated head and its actual input bindings before ordinary insertion.
A repeated derivation of a row still produces a firing. No trace calls or
runtime tracing conditionals are generated in the ordinary tick. Non-opted
modules do not generate a traced companion. [Compiler](../src/bud-compiler.coil),
[event encoder](../src/bud-provenance.coil).

A firing has a module-local rule ID, target, operator, node address, logical
tick, and round as delimited by the actual merge barriers. Rule metadata
maps the ID to its source revision and half-open UTF-8 byte span (the replay
schedule records the source hash). Row identities carry the full typed
tuple; lattice events carry the structural value emitted by the rule.
The harness joins a compiled `<~` firing to the actual outgoing channel
row and serialized packet, and joins that send to the matching decode at
the receiving node. An omitted delivery never creates an input fact.
The nodes are independent native states in a deterministic single-process
runner. The runner uses the regular datagram codec and controls delivery
between those states. [Compiled fixture](../fixtures/bud/quorum-provenance.bloom),
[native driver](../src/bud-provenance-check.coil).

The analysis makes a fact version at a merge barrier an OR over its previous
version and all newly observed firings for that row. A rule firing is an AND
of the visible input versions. A channel delivery requires both its send
and the scheduled delivery. A lattice version depends on the preceding
snapshot and each distinct concrete contribution, with an OR across firings
of an identical contribution in the round. Following every contribution
can retain even values absorbed by the merge or irrelevant to a particular
method result. The resulting witness is a sufficient retained-packet set for
this experiment. It can be larger than a minimal semantic witness. The
analysis does not infer general lattice laws or semantic equivalences between
differently serialized maps. [Lineage and replay harness](../tools/bloom-omissions.rb).

## Quorum campaign

The voter lattice is a guest-defined map keyed by runtime voter ID with
guest-defined max flags as values. Two distinct keys enable its guest
`monotone :quorum` method. This method is monotone on the finite fixture
domain and is not a join homomorphism: applying it to either singleton
produces zero, while applying it to their merged map produces one. The
compiler calls it on the accumulated value. Three voters first contribute
in rounds 2, 3, and 4 of the same receive tick, with the order reversed
in the reverse fixture. The first threshold of one uses the first two
contributions, before the third merges. Repeated votes from one voter
derive the same set row. Its three packet supports survive; the threshold
stays zero. An A/B/B case reaches exactly two distinct voters.

The `eligible` rule joins the delivered votes independently and requires
distinct voter IDs. The invariant checks that a service result exists
exactly when `eligible` exists. The fixture's seeded policy branch also
requires A. Omitting A therefore leaves a real B/C quorum and the positive
threshold, but suppresses `served`. With each one-packet omission in the
correct fixture, replay rediscovers the surviving pair (AB, AC, or BC).
The harness does not claim that the initial full-snapshot trace alone
minimizes or enumerates all three semantic supports.

For a replay with `served` present, choose one live witness and branch by
omitting each packet in it. Reexecute the compiled artifact at each chosen
mask and rebuild the graph. Any extension of that mask that removes
`served` must hit that witness. Once `served` is absent, record an
eligible failure or stop if `eligible` is already absent. Removal cannot
restore eligibility in this fixture. Together these steps cover
inclusion-minimal missing-result failures within the bound, assuming
the positive rules, fixed seeds and stages, lawful lattice merge, and
monotone threshold in this particular model. The exhaustive oracle is
a separate enumeration of the same masks using the trace-free tick.
It also checks for `served` without eligibility. Those checks establish
bounded observations, not program invariance. At this size the conservative
witness can visit every mask in the bound. The search is an initial
lineage-driven omission experiment in the style of Molly, related to
Dedalus protocol analysis in Nemo. It does not implement their broader
fault models. [Molly](https://people.ucsc.edu/~palvaro/molly.pdf),
[Nemo](https://people.ucsc.edu/~palvaro/p122-oldenburg-cidr19.pdf).

## Scope

- One logical tick per participant in the decoder, three fixed attempted
  deliveries, trusted initial inputs, and two explicitly chosen delivery
  and fixpoint orders. Guided search covers omission budgets zero through
  two. Equivalence also covers the all-omitted mask, duplicate-voter
  fixtures, and both policies. Duplication is represented by separate
  witnessed sends with distinct packet IDs and the same voter identity.
  No arbitrary delays, packet forgery, crash/restart, storage loss,
  or fairness assumptions are part of this experiment.
- The traced compile surface covers scratch relations, typed addressed
  channels, custom lattice collections, positive immediate literal,
  projection, join and copy rules, custom lattice contributions and
  scalar observations, and addressed sends. Trace atoms are integer, text,
  or time. Bytes inside untyped scratch or lattice values are outside
  the trace format and fail at the encoder. Unsupported rule or collection
  shapes fail on opt-in. Deferred updates, negation, standard aggregates,
  tables, durable effects, timers and streams still need lineage semantics.
- The graph does not explain absent facts from their missing premises.
  It explains the positive evidence for the violation and shows the omitted
  send in the replay. Real Raft needs multi-tick state lineage, explicit
  timer and durable completion roots, and semantics for absence. The
  existing Raft and Kafka regressions still run through the normal compiler
  path.

## Run and replay

```sh
BLOOM_HISTORY_DEEP=1 KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The provenance harness uses Ruby's standard library (`RUBY` can override
the executable); the native runner needs no Ruby or Python. The gate checks
trace-free versus traced runs with ordinary and reference scheduling,
replays on debug and release builds, verifies that the normal program's
IR has no provenance dependency, and rejects a traced deferred-rule
mutation with a Bloom source span. With `BUD_CHECKOUT` and `BUD_RUBY` set,
the optional upstream check runs the same guest lattice definitions under
pinned Bud with local scratch inputs. It verifies the threshold for A/A,
A/B and B/A. [Bud revision](https://github.com/bloom-lang/bud/tree/cbcc907061ddd5630847f1587c87dd82a9e45f00),
[threshold results](evidence/bloom-provenance/bud-threshold.txt).

Use the path printed by the gate as `OUT`.

```sh
ruby tools/bloom-omissions.rb "$OUT/bloom-provenance" \
  fixtures/bud/quorum-provenance.bloom --replay "$OUT/provenance/counterexample.json"
```

[Saved schedule](evidence/bloom-provenance/counterexample.json),
[source-level derivation](evidence/bloom-provenance/counterexample.derivations.txt),
[raw trace](evidence/bloom-provenance/counterexample.trace),
[full regression transcript](evidence/bloom-provenance/verify.txt).

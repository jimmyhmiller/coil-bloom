# Verification workflow

`./dev verify` runs two language-native checks. It compares compiled finite lattice
observations with an independent reader and exhaustively checks bottom, associativity,
commutativity and idempotence. It also compiles ground guest rules, evaluates their
properties under omissions, and replays a checked-in counterexample. The earlier lattice
and election models are reproducible with [the optional Lean command](lean-experiments.md).
The existing transport and three-process voter regressions still run in the default gate.

## Guest rules and provenance

The [fixed guest](../rules/fixtures/fixed.rules) declares scheduled input facts, derives an
ACK only when both receipt and flush have arrived, and derives a quorum from any two ACKs.
Its check is an ordinary guest declaration.

```text
quorum(job) :- ack(a), ack(b).
quorum(job) :- ack(a), ack(c).
quorum(job) :- ack(b), ack(c).
require commit(job) when request(job) at 3;
```

The [broken guest](../rules/fixtures/broken.rules) recognizes only the first pair. Omit
`received(a)` at tick 1. Replicas B and C both have ACKs by tick 2, and a request
exists, yet the guest derives a deadline violation at tick 3. Replay verifies the
observation and rule locations at each recorded tick. [Recorded counterexample](../rules/fixtures/broken-trace.json)

The lang-kit reader interns atoms, checks declarations, and orders the positive
dependency graph. Each rule contributes a bitset conjunction. All rules deriving the
same atom contribute alternatives. The generated normal evaluator contains direct Coil
conditions and has no provenance parameter, tracing callback, or lineage storage.
The debug entry evaluates the same facts and uses generated rule bodies to report every
active rule instance and its guest line and column. This includes multiple simultaneous
derivations of an already-present head. It also reports the property, base input clocks,
and derived atoms. The checker compares plain release and debug observations at each
tick, independently reaches closure over the emitted rule records, and checks the release
LLVM IR for absence of the debug routines and record strings.

## Exact scope

The reader accepts up to 32 named, ground relational atoms over identifier constants,
base facts, one arrival slot per input atom, acyclic positive rules, and a single
`require target when trigger at tick` check. It accepts ticks 0 through 32. For a
snapshot at tick T, every supplied input whose arrival slot is at most T is visible,
along with unconditional base facts. Evaluate the positive closure first. The only
absence check happens at the explicit assertion tick and produces a violation if
the trigger is present and the target is absent. Rules cannot depend on this check.

The two fixtures have one request, three replicas, six independent omission opportunities
at ticks 1 and 2, and one late notice at tick 4. Their end-of-finite-failures tick is 2.
The assertion ends at tick 3, with replay also observing tick 4 to check late visibility.
An omission suppresses an input tuple entirely. Receipt and flush are modeled observations
with independent slots. This slice has no rules for sending packets, scheduling work or
actually flushing storage. Reordering, duplicates, crashes, timer changes, retries,
variables, recursion, aggregates, rule-body negation and durable state fall outside it.

Every surviving derivation under a deletion-only fault uses a subset of healthy inputs.
For this positive acyclic graph, evaluating the healthy derivation graph with omitted
leaves removed recovers the target's exact truth under that omission. This follows in
dependency order because every rule is a conjunction and every head is a disjunction
of its rules. Candidate schedules must destroy all healthy alternatives. The guest
execution still determines whether the trigger is true and whether the property fails.
The fixture checker independently enumerates all schedules at each bound and checks
target survival and the plain/debug observations. The finite check establishes the
deadline property for the fixed guest within the declared single-omission model.
There is no all-history invariance result for a running consensus protocol.

| Guest | Omission bound | Schedules checked | Guided candidates | Violations |
| --- | ---: | ---: | ---: | ---: |
| Broken | 1 | 7 | 4 | 4 |
| Fixed | 1 | 7 | 0 | 0 |
| Broken | 2 | 22 | 18 | 18 |
| Fixed | 2 | 22 | 12 | 12 |

Every `./dev verify` run prints a directory containing the native runners and
`rules-campaign.json`. Replay a specific trace with these runners.

```sh
python3 rules/search.py "$out/rules-trace" "$out/rules-plain" \
  --replay rules/fixtures/broken-trace.json
```

The earlier [loopback fanout experiment](../sim/quorum.py) uses the same Coil transition
functions in its virtual and socket adapters. Its observer supplies hand-coded support
sets. It tests transport and observability independently of the guest-rule checker.

## Growing the language

Lattice tables retain their own closed finite-law checks. A lawful merge does not make
an arbitrary map monotone. A join-preserving map is a stronger contract than a monotone
map. Finite height with a finite fixed key space bounds strict changes during an
inflationary evaluation. Unbounded key generation, temporal effects, explicit commit
and distributed negation need their own admissibility or progress conditions.

When adding actual temporal rules and protocol transitions, specify their state and
network model and tie each property to the generated operations it observes. Check
where omission can enable a new derivation before transferring the pruning argument.
For invariants, define the transition relation, write down initialization and preservation
obligations, and record where compiler and runtime correspondence still rely on tests.
The current gate trusts Coil, lang-kit, generated observations and the Python harness.

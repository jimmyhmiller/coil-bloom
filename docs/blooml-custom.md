# User-defined BloomL lattices

The `.bloom` reader compiles `class ... < Bud::Lattice` declarations,
`wrapper_name`, an initializer with a default bottom, `merge`, and
`morph` or `monotone` method blocks. A state block declares lattice
collections by wrapper name. The compiled module contains ordinary
Coil functions for the guest operations. The runtime dispatches
merges by the declared class and stores immutable structural values.
[Published BloomL semantics, §§3.1–3.5 and 4.1](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/Archive/EECS-2012-167.pdf),
[pinned Bud implementation](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/lib/bud/lattice-core.rb).

The fixture declares both max and min over signed integers using
guest merge bodies, plus two custom map classes. The nested map
uses guest hash-merge blocks to dispatch first to an account map
and then to a max lattice. Keys arrive at runtime and can be
signed integers or text, with the existing 64-byte text limit.
The fixture propagates values along a cycle using a method chain
whose arguments come from relation rows. [Guest fixture](../fixtures/bud/custom-lattice.bloom),
[compiler](../src/bud-compiler.coil),
[structural runtime](../src/bud-lattice.coil).

## Lifting and scheduling

Wrapper declaration installs the class's bottom. An immediate rule
can merge a value of the same class or lift a raw value using the
target class. A one-column relation folds its scalars through the
class's constructor and merge. A projection may produce a scalar,
a hash or a constructed lattice value for each row. A deferred
`<+` rule makes its merged value visible on the next tick.
The fixture exercises a deferred update and an update already
subsumed by the current value.

Annotated method dependencies are positive and can form a
recursive component. Both `monotone` and `morph` evaluate against
the whole current input in each fixpoint round. The separate
`morph` declaration records the stronger author contract through
the syntax. The implementation does not use that contract to
evaluate a method on deltas. The cardinality method is the
non-homomorphic example. Counting two maps independently and
merging their counts can miss the size of their union.

A `reveal` in a same-tick rule adds a strict dependency to the
source lattice. `sizes <= [[counted.reveal]]` observes one scalar
after the recursive input has converged, and a same-tick cycle
through that observation is rejected. The fixture checks the
computed stratum and the exact output rows. A custom program
fails a tick after 2,048 changing rounds in one stratum.

## Enforced checks and author contracts

The reader checks wrapper and method names, their scopes and arity,
the supported constructor form, known result classes and explicit
cross-class merges. Lattice collections reject deletion,
replacement and asynchronous sends. Runtime checks cover
primitive input shape, returned class, and colliding map entries
whose classes differ. Nested map shapes are checked at the
operation that consumes them. Nominal identity distinguishes
classes with the same carrier, including their bottoms. Structural
equality ignores map insertion order.

Authors are responsible for an identity bottom and an associative,
commutative, idempotent merge. The annotations promise monotonicity
or, for a morphism, preservation of binary join. The compiler uses
the promises for scheduling. It does not prove them. Convergence
also depends on the reachable chains of states for the program
and its input. Replay and the round limit provide test evidence and
a bounded failure mode. The separate finite-table reader retains
its exhaustive checks over the finite carrier it is given.

The compiled Ruby expression subset covers constructor defaults
`nil`, integers and `{}`, assignment of that input to `@v`, scalar
and hash values, lookup, fallback, cardinality, numeric
`compact.min` and `compact.max`, and hash merge with a
three-argument collision block. Class definitions are local to the
guest file. A collision helper can use its parameters and
constructors. Captured outer bindings, arbitrary Ruby execution,
generic ordinary methods, other built-in lattice wrappers,
general lattice-field projections, lattice values on the wire, and
structural reveals into relations remain outside this slice. The compiler
supports keyed merges, typed field extraction and declared methods on
lattice-valued tuple fields. [Lattice-valued tuple fields](blooml-fields.md).
Single-column observations accept concrete integers and text.

## Verification

```sh
BLOOM_HISTORY_DEEP=1 KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The gate compares debug, optimized and reference execution. It
checks three update schedules, including reversed batch order and
updates split across ticks, a repeating recursive path, exact
values for 257 runtime keys, and reclamation across quiescent
ticks. It compiles isolated mutations for cross-type merges,
method arity and lookup, an invalid merge result type and a
same-tick reveal cycle. A compiled runtime mutation also exercises
different classes under the same map key. The emitted-IR check
verifies the guest runner is ahead-of-time compiled.
[Gate](../tools/check-bloom-lattice.sh),
[native test runner](../src/bud-lattice-check.coil),
[verification transcript](evidence/blooml-custom/verify.txt).

The two canonical observations derive from Bud's
`TestMap#test_hash_lit` and `TestPendingLatticeMerge`.
Those tests and `TestMap#test_map_at` ran unmodified at
`cbcc907061ddd5630847f1587c87dd82a9e45f00`. The optional
differential runner also loads the same `.bloom` source in
that Bud checkout and compares map literals, pending merge,
recursive propagation and nested-key observations byte-for-byte
with the native executable. The optional upstream run also needs Bud and its Ruby dependencies. [Upstream tests](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/test/tc_lattice.rb),
[differential runner](../tools/check-bud-lattice-upstream.rb),
[upstream transcript](evidence/blooml-custom/bud-upstream-selected.txt).

```sh
# BUD_CHECKOUT points to the pinned checkout. Use a Ruby with Bud's dependencies available.
BUD_CHECKOUT="$BUD_CHECKOUT" BUD_RUBY="$BUD_RUBY" \
  KAFKA_VERIFY=1 PYTHON=/no-python ./dev bloom
```

The Mac run used Ruby 3.4.7 and isolated gems. Its Bud source was
unmodified. The successful compatibility versions and the older
system Ruby extension failure are recorded alongside the
transcript. [Local dependency log](evidence/blooml-custom/bud-runtime-setup.txt).

## Provenance integration

The compiled module exports `rule-count`, `rule-site(id)` and
`collection-stratum(id)`. The opt-in traced build uses the rule table's
module-local IDs and source spans and records the contributing tuple
bindings and lattice snapshots. The structural voter-set fixture checks
a monotone, non-homomorphic threshold and rediscovers alternate packet
supports by replay. [Compiler-derived Bloom provenance](bloom-provenance.md).

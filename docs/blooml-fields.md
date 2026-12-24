# Lattice-valued tuple fields

BloomL tables and scratch relations can carry custom lattices in non-key
columns. The compiler infers the nominal class from constructors, typed field
reads, and the declared result of lattice methods in guest tuples. Programs use the ordinary Bud schema and rule syntax, with no
column annotations.

```ruby
table :scores, [:key] => [:high, :low]
scores <= readings { |r| [r.key, FieldScore.new(r.high), FieldFloor.new(r.low)] }
```

Rows with the same key join their corresponding lattice fields using each
class's guest `merge` implementation. Ordinary value fields must agree.
Earlier rows remain stable during a deduction round. A merge that leaves
every lattice field structurally unchanged contributes no fixpoint progress.
Deferred `<+` rows join the table at the next tick, where the previous
visible lattice values remain available. Dominated deferred additions to
a table do not make the runtime request another tick. The lattice collector
keeps visible and staged tuple fields alive alongside standalone lattice
collections. [Pinned Bud keyed merge implementation](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/lib/bud/collections.rb#L403-L495).

## Reading and forwarding fields

A tuple binding preserves the field's lattice class. Project it directly
with `row.field` or dispatch a guest-declared method on that receiver with
`row.field.method(arguments)`. A projection or binary join can write the
value into a differently named field in another schema. A projection can
also extract that value into a standalone lattice collection. Schema
inference propagates nominal classes across rules even when readers precede
writers in source order. Each writer to a lattice column must produce the
same class. Joins match ordinary columns while their result tuples can
carry lattice values.

The compiler uses the existing synchronous fixpoint rounds. A larger value
at an existing key counts as progress and causes downstream joins and
methods to observe the new row. A monotone method runs against the
accumulated carrier. The routing fixture has a nested map of custom scores,
a lookup that returns a score, and a method that reaches one only when the
full map has at least two keys. Its first increase can enter the ledger
only after the original row has already joined. The join, projection, and
extracted lattice then grow without creating duplicate keys. A deferred
copy becomes visible the next tick.

The conformance fixture uses standard Ruby/Bud field access and method
syntax. Write parentheses for declared method calls, including zero-argument
ones such as `row.field.ready()`. Ruby also permits bare calls and executes
arbitrary method bodies. This compiler resolves declared methods and uses
its existing lattice expression subset. The differential observes final
carriers after the tick. Direct scalar reveal into an ordinary result tuple,
whole-relation copy of lattice-bearing rows, and lattice keys or aggregate
operands remain outside this slice. It covers untraced in-memory relations
and leaves durable encoding separate. [Typed lattice-valued channels](blooml-channel.md) share the same value semantics. Lattice laws and method
monotonicity remain author obligations.

## Evidence

The same [guest fixture](../fixtures/bud/lattice-fields.bloom) runs under
Bud at `cbcc907061ddd5630847f1587c87dd82a9e45f00` and the Coil native
compiler. Four ticks test arbitrary runtime keys, two different joins
on the same row, both input orders, duplicate and dominated proposals,
and deferred visibility. The original scalar `unit` appears in every expected row.
The native test also checks idle scheduling after a dominated deferred merge
and stable allocation counts across twenty quiet ticks.
The check also builds an isolated mixed-constructor variant and requires
the error at the constructor's source span.

```sh
mkdir -p "$PWD/build/lattice-fields/conformance"
./tools/check-bloom-lattice-fields.sh "$PWD/build/lattice-fields/conformance" "$(command -v coil)"
```

For a live differential, set `BUD_CHECKOUT` to the pinned Bud checkout
and `BUD_RUBY` to a Ruby with Bud's dependencies. The default gate
compares to the checked-in upstream result. [Native snapshots](evidence/blooml-fields/lattice-fields.txt),
[Bud snapshots](evidence/blooml-fields/lattice-fields-bud.txt),
[guest diagnostic](evidence/blooml-fields/lattice-fields-invalid.txt).

The existing native broker and Raft nodes also ran a positive Kafka 4.0.0
interoperability check. The stock producer and manually assigned consumer
agreed on three exact payloads and offsets, and all three nodes applied
the batch. The run used the initial-cluster section of
`tools/check-bloom-kafka-data.sh` with only positive client checks.
[Broker result](evidence/blooml-fields/broker-positive.txt).

The [routing fixture](../fixtures/bud/lattice-field-routing.bloom) runs
under the same pinned Bud revision and native debug, optimized release,
and reference execution. Both input orders agree. The gate rejects an
unknown method, wrong method arity, a scalar receiver, and forwarding a
map into a score field, each with a guest-source span.

```sh
mkdir -p "$PWD/build/field-routing"
./tools/check-bloom-lattice-field-routing.sh "$PWD/build/field-routing" "$(command -v coil)"
```

[Routing differential and diagnostics](evidence/blooml-field-routing/verify.txt),
[Kafka 4.0.0 positive smoke](evidence/blooml-field-routing/broker-positive.txt).

# Typed lattice values in addressed channels

An ordinary Bud channel declaration can carry custom lattices in value
columns. The reader infers the nominal class from the existing send rules
and propagates it to receive-side projections. A shared Bloom module can
run with either endpoint's inputs. For example, this rule publishes the
standalone lattice's value after the sender finishes its fixpoint:

```ruby
channel :maxima, [:@addr] => [:payload]
maxima <~ send_max { |s| [s.addr, peak] }
```

Both a version joined into an outgoing row and a value read by the
receiving rules use the guest class's `merge`. The collector roots
incoming and outgoing tuple fields. The codec carries values and names.
It does not carry implementations or runtime pointers.

## Datagram format

A lattice channel uses the `BLM2` marker followed by the usual one-byte
channel-name length, channel bytes, one-byte column count, and column
values. Existing scalar channels keep the `BLM1` format. Ordinary cells
in `BLM2` use the existing scalar cell format. A lattice cell starts
with byte 5 and carries a recursive value:

| Tag | Value | Following bytes |
| --- | --- | --- |
| 0 | Nil | None |
| 1 | Integer | Signed 64-bit, big-endian |
| 2 | Text | One-byte length and text bytes |
| 3 | Map | One-byte entry count, then key/value pairs |
| 4 | Custom lattice wrapper | One-byte name length, guest class name, then carrier value |

Map keys are signed integers or text. Integers sort first and use numeric
order. Text keys sort lexicographically by their bytes. Strictly increasing
order is required at every map level, so a map cannot encode duplicate
keys or depend on insertion order. The recipient resolves each class
name against its own guest program, validates the wrapper carrier and
requires the declared class in the channel column. Class names are
identities within the shared guest schema. Peers must agree on the class
definitions. The same declared name does not authenticate or negotiate a
definition.

Limits are 8,192 bytes per datagram, 32 tuple columns, 128 entries per
map and 16 levels below a lattice cell root. Text values retain the
existing 64-byte limit. A truncated value, unknown wrapper, wrong
outer class, invalid carrier or noncanonical map is rejected before
enqueuing a row. A rejected read releases its temporary lattice nodes.

This slice covers lattice values inferred from send rules in a shared
addressed-channel declaration. Receiver-only schemas with separately
declared lattice types, loopback lattices, built-in wrapper references
such as `lmax`, cross-language Marshal interoperability, and durable
lattice encoding remain separate. The fixture uses a guest maximum
whose bottom is `nil`. Its behavior follows the sending idiom in Bud's
`MaxOverChannel`. [Pinned Bud upstream test](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/test/tc_lattice.rb#L93-L108).

## Verification

Two separate native loopback UDP processes carry bottom, then the
same-tick maximum 30. Five nested map contributions produce two
datagrams and the receiver merges them into one table row with exact
nested types, signed and text keys, and values. Forward/reverse input
orders, debug/release and reference execution produce identical
serialized datagrams. One receiver uses the opposite order of class
declarations. Tests also check rejected truncated and wrong-class
packets leave no queued rows or temporary nodes. Pinned Bud executes
the same guest source and produces the same observations with its
own transport.

```sh
mkdir -p "$PWD/build/lattice-channel/verify"
./tools/check-bloom-lattice-channel.sh "$PWD/build/lattice-channel/verify" "$(command -v coil)"
```

Set `BUD_CHECKOUT` to the pinned source and `BUD_RUBY` to a Ruby
with its dependencies to run the live differential. The default
gate compares against the recorded Bud observations.

[Guest program](../fixtures/bud/lattice-channel.bloom),
[native and Bud gate](evidence/blooml-channel/verify.txt),
[canonical packet hex](evidence/blooml-channel/release.packets.txt),
[stock Kafka 4.0.0 smoke](evidence/blooml-channel/broker-positive.txt).

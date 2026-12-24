# Bloom channels and periodic timers

[Heartbeat](../fixtures/bud/heartbeat.bloom) runs the same compiled Bloom
module on both processes. The initiating instance receives one peer address
as an input. Its `periodic` collection drives `ping <~ ...`; the included
`EchoWire` module defines the addressed channels and derives every reply
from the inbound `ping` relation. The receiver echoes the original event
key and typed wall timestamp. Coil binds UDP, observes the clocks, buffers
tuples, and calls the compiled tick. The fixture driver checks observed
echoes against the original timer facts.

```sh
PYTHON=/no-python ./dev bloom
coil build src/bud-node.coil --release -o build/bloom-node
# Run the first command in one terminal, then run the second during its window.
build/bloom-node 127.0.0.1:47001 12000
build/bloom-node 127.0.0.1:47002 3000 127.0.0.1:47001
```

The gate starts both native children with an empty environment and an
unusable PATH, checks real replies, and runs the virtual-clock path twice.
Debug and release replays produce identical transcripts. The programs run
from generated Coil code. The shell sets fixture endpoints and collects
observations.

## Semantics and bounds

- `channel :name, [:@destination, ...]` uses exactly one location marker in
  the declared key or value columns. Field selection uses its name without
  `@`. The default is an all-key address/value pair. `ip_port` gives the
  local advertised endpoint. `.payloads` projects the remaining columns
  in order. Both `channel` and `loopback` require the asynchronous `<~`
  operator on the left. Inboxes are scratch state.
- A successful tick finishes deduction and stages its deferred rules
  before the driver flushes sends. Network input is decoded and queued,
  then becomes visible at the next recipient tick. A local loopback send
  enters the same next-tick inbox directly. The driver services at most
  32 UDP datagrams per wake. Identical tuples merge within one tick.
  A later arrival is eligible again. The example's in-memory `seen` table
  retains one tuple across those later deliveries.
- `periodic :pulse, 0.025` declares an input-only collection with
  `[:key] => [:val]`. The default period is one second. This slice accepts
  decimal seconds that are exact positive milliseconds up to one day.
  The key is an opaque, unique string for each event in an instance.
  The value is a typed millisecond wall timestamp. Monotonic time drives
  deadlines. Late servicing coalesces elapsed periods into one event,
  preserves the next deadline's phase, and attaches the observed wall
  time. A user-managed tick can run with no timer event. Tick number,
  monotonic scheduling time, and wall time are distinct.
- Same-file `module` declarations and `include` share schemas and rules.
  A class has at most one executable root per file. An included module
  must appear earlier. A repeated include contributes its declarations
  once. `collection.schema` reuses an earlier collection's field and key
  layout. Qualified imports, cross-file composition and Ruby inheritance
  are outside this slice.
- The current transport supports numeric IPv4 loopback addresses in
  canonical decimal form. UDP is best effort. The generic Bloom packet
  frame carries a channel name and typed tuple with limits of 1,200 bytes,
  32 fields, and 64 bytes per string. It is a native wire format independent
  of Ruby Bud's MessagePack and Marshal framing. Datagram origin is
  unauthenticated. Missing or malformed bytes, unknown channels,
  mismatched tuple widths, and a destination unequal to the bound
  endpoint are rejected before enqueueing.

## Pinned Bud cases and replay

The compatibility reference is upstream Bud commit
`cbcc907061ddd5630847f1587c87dd82a9e45f00`. The gate runs
[`RescanNotInMix`](../fixtures/bud/rescan.bloom) with the actual
eight-tick `foo`/`bar` sequence and outputs `foo`, silence for three
ticks, then `bar` and silence for three ticks. The `delivered <+ inp`
updates mature on the following tick, so they do not erase the current
anti-join result. A same-tick negative cycle still fails compilation.
[`TemporalBudTest`](../fixtures/bud/periodic.bloom) retains both timer
rows and their `t.val - 100` wall timestamps across two virtual deliveries.
Unlike the upstream Ruby test harness, the Coil regressions supply
explicit clocks and require no Ruby. [Pinned anti-join test](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/test/tc_notin.rb#L190-L250),
[pinned timer test](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/test/tc_timer.rb),
[pinned channel tests](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/test/tc_channel.rb),
[pinned language reference](https://github.com/bloom-lang/bud/blob/cbcc907061ddd5630847f1587c87dd82a9e45f00/docs/cheat.md).

The [replay driver](../src/bud-replay.coil) links the same compiled
Heartbeat rules and uses the live packet encoder, ingress decoder and
monotonic/wall clock boundary. It supplies event arrivals in a fixed
schedule instead of waiting on the kernel. It holds the first ping,
inserts two copies in one recipient tick and a third in a later tick,
holds the response through a backward wall-clock change, then delivers
it twice in separate ticks. Observations distinguish the new scratch
echo from the resident table row. Truncation and wrong-destination checks
exercise the same ingress decoder. This is a bounded replay, with no
general delivery, liveness, or exactly-once claim.

[Live and replay verification](evidence/bloom-channels/verify.txt),
[deterministic transcript](evidence/bloom-channels/bloom-replay.txt).

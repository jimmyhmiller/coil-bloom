# Architecture

Bloom and BloomL are the production guest language and compile ahead of time
to Coil through reader metaprograms. Implement all of Raft and Kafka in Bloom,
including wire parsing and encoding, storage decisions, routing and reply
policy. Handwritten Coil provides the Bloom implementation and generic byte,
I/O, timing, and storage mechanisms for any guest. The existing .flow and
Python paths serve as prototypes and regression evidence.

Protocol state, transitions, decisions, and properties belong in declarative
guest programs compiled to ordinary Coil by a lang-kit reader. Extend the Bloom implementation when a program
needs richer relations, keyed state, explicit ticks, lattices, or stratified
coordination. Keep protocol policy out of host callbacks
and imperative Coil adapters.

Handwritten Coil and native code provide reusable mechanisms such as storage,
sockets, timers, framing, allocation, and the executor. Guest modules emit typed
effects and consume typed completions. A durable completion must describe the
actual operation and be published only after its required barriers. Document
state ownership, executor assumptions, and acknowledgement boundaries as each
slice lands.

The Python Raft and Kafka servers are working reference implementations. Preserve
their regression and benchmark value. Implement new protocol features on the
guest/Coil path. Python and Java remain available for drivers, stock clients,
and benchmarking.

Verification uses the same guest sources as the production evaluation. Keep
provenance out of the production hot path and report the bounds of replay and
fault search. Run `./dev verify` after changes and `KAFKA_VERIFY=1 ./dev verify`
when the local Kafka 4.0.0 fixture is available. Lean is optional and stays outside
the default gate.

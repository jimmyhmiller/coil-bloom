# Delta evaluation for Bloom batch validation

The 63-record validator now uses about 0.58 CPU ms per batch, down from
55.17 ms in the matched traced runs. Both paths validate in one scheduler
tick. The difference is which tuples are scanned within that tick.

The guest retains the admitted batch once per partition ticket.
A ticket distinguishes the connection, request and partition.
Bounded cursor and intermediate relations carry only numeric positions
and deduplicate on ticket and record ordinal. Byte reads join back to
the retained batch. A successful final cursor supplies the original
batch bytes for publication. Invalid or disconnected requests publish
no batch, and the existing retirement rules clear their pending state.

The reader enables delta scans for positive linear bounded strata with
one changing input per recursive rule and completed other inputs.
Recursive projections and copies scan the new suffix. A supported binary
join scans the new left suffix and still sees the full right input.
Identical emissions deduplicate, key conflicts still fail, and the
1,024-changing-round limit still applies. Unsupported strata, provenance
and reference runs use the full-scan path. No Kafka parsing moved into Coil.

## Matched stock Kafka 4.0 measurements

Each arm used the same Raft binary, one stock default-idempotent producer,
RF3, `acks=all`, the opt-in wide page-cache profile and the existing
window, queue and sequence index. Each fresh store received 20 warm-up
and 180 timed batches. The 4- and 63-record arms both carry 64,512 payload
bytes per batch. Their timed Produce frames were 64,672 and 65,195 bytes.
The benchmark also tested a wide batch with one small batch for the
other partition. All arms verified exact offsets and byte payloads with
zero measured WAL syncs during Produce and no recorded producer retries.

| Pair | Records/batch | Old MiB/s | New MiB/s | Old server CPU ms/batch | New server CPU ms/batch |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 2.013 | 2.189 | 25.222 | 24.111 |
| 2 | 4 | 3.644 | 3.491 | 21.222 | 21.389 |
| 1 | 63 | 0.721 | 2.059 | 97.889 | 26.722 |
| 2 | 63 | 0.696 | 2.632 | 100.056 | 23.889 |

Those arms ran with tracing off. Order within each shape was reversed in
the second pair. The shared Mac's one-minute load averaged 74–84 at the
measurement boundaries. In each diagnostic arm, 180 requests matched 180
validation ticks.

| Records/batch | Old validation CPU ms/batch | New validation CPU ms/batch | Old validation wall p50 ms | New validation wall p50 ms |
| --- | ---: | ---: | ---: | ---: |
| 4 | 0.278 | 0.137 | 1.205 | 1.551 |
| 63 | 55.168 | 0.585 | 58.242 | 1.971 |

The CPU values are the mean entire gateway evaluation tick containing
validation, including any other rules run in that tick. The CPU numbers
quantify the fixed-point improvement. Trace-off throughput still includes
client flush, journal publication, scheduling and follower replies.

Raw outputs and the command sequence are in `build/validation-delta`.
The old gateway is the prior verified binary. The new gateway was built
from the changed reader, runtime and guest source. The native verifier
checks first, middle and final malformed records, trailing data, overflow
past 64 records, disconnect cleanup, byte identity at publication and
exactly one optimized length-stage visit per reached ordinal.

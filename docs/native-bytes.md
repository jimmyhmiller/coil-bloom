# Native batched byte replication

The native three-process Coil cluster accepts length-delimited byte records,
replicates each batch as one Raft entry, and returns its record range after
commit and application. [cluster.flow](../native/cluster.flow) owns acceptance,
assignment of offsets, conflict handling, visibility, and reply timing. Coil
handles socket ownership, framing, exact buffer comparison, sequential journal
I/O, and persistence completions. Integer fixtures still run through the same
cluster.

## Run and verify

```sh
PYTHON=/no-python ./dev native
KAFKA_VERIFY=1 ./dev verify
```

Use the section on manual launch in [native Raft](native-raft.md). Set `out`
to the absolute build directory printed by `./dev native` and `leader_port`
to the current leader's port. The native status tool reports its ID.

```sh
"$out/native-bytes" append "$leader_port" 32 0
"$out/native-bytes" check "$leader_port" 1 32 0
"$out/native-bytes" offset "$leader_port" 17 32 0
"$out/native-bytes" watermark "$leader_port"
"$out/native-bytes" file "$leader_port" ./opaque.bin
"$out/native-bytes" fetch "$leader_port" 2 ./encoded-batch.bin
```

The deterministic client uses 1,024-byte records for `append`, `check`, and
`offset`. `file` submits one arbitrary nonempty record. `fetch` writes the
batch body including each record's four-byte big-endian length. Limits are
64 records per batch, 65,536 bytes per record, 73,728 framed bytes per batch,
4,096 retained Raft entries, and 64 pending byte clients per node.

Byte request kinds are 9 for append, 10 for batch-index fetch, 13 for record-offset
fetch, and 14 for the high watermark. Byte AppendEntries uses wire kind 11.
Byte replies are six signed big-endian words `code term index first count length`
followed by `length` bytes. The tool prints the first five fields. A successful
append has code 20 and names `[first, first + count)` in zero-based record offsets.
Code 21 means outcome unknown. It may follow loss of a quorum or leadership.
Code 22 indicates a nonleader and code 23 indicates capacity. A successful fetch
has code 24 and code 25 means the requested batch or offset is unavailable.
Code 26 returns the local exclusive record high watermark in `first`.
Fetch indexes are one-based. Offset reads return the entire containing batch.
An integer fixture consumes no byte offsets.

## Stable storage and replies

[The journal](../native/edit-journal.coil) appends checksummed sequential
edits. Each edit contains the retained prefix length, entry term, logical
offset, record count, and exact bytes. A conflicting suffix is retired by a
new edit, so the actor never truncates the live file before writing the
replacement. Recovery replays edits, validates boundaries and checksums, and
fails closed on torn or corrupt frames. The digest also filters potential
duplicates, but equality requires checking all bytes. Live opaque handles
are per process and do not travel over the network or survive in the journal.

Hard state still uses file sync, atomic rename, then directory sync. If both
hard state and log change, hard state completes first. The log uses two
sequential writes per nonempty payload edit, normally one for the header
and one for the body, followed by one file sync. The actor emits a completion
only after all required barriers. A successfully synced edit may be recovered
even if its response was lost. These local process-crash tests use the OS
`fsync` contract and provide no power-loss evidence.

On the leader a locally synced append parks its client socket. Guest rules
release success once that entry is applied after a durable majority match.
The leader and one follower are sufficient for this mode. The third replica
may lag. All replicas in the verification and benchmark runs subsequently
fetched the original bytes. Committed reads are local and can lag, including
after restart. A new current-term commit or publication from a leader
reestablishes visibility. The protocol provides neither automatic produce
deduplication nor a linearizable read barrier. [Raft §§5.4 and 8](https://raft.github.io/raft.pdf)

The old whole-image integer disk format is a previous fixture format. This
path expects a new `native-raftctl init` directory or an existing directory
using the sequential journal. `init` refuses an existing image. Log
compaction, journal repair after an incomplete edit, and a disk migration
tool remain open.

## Native benchmark

```sh
/usr/bin/time -lp env BATCHES=1024 RECORDS=64 WARMUP=32 \
  native/cluster-check.sh bench "$out/native-raft" "$out/native-raftctl" \
  "$out" '' "$out/native-bytes"
```

The workload uses three local native processes, one serial native producer,
one TCP connection per append, 1 KiB records, and a stable-majority reply.
Each trial initializes fresh local disks. The measured wall window starts
before generating the first timed batch and ends at the last acknowledgement.
Batch latency starts after payload generation and includes connect, framing,
persistence, quorum, and the complete acknowledgement. The benchmark validates
all ack ranges during load, then verifies all record bytes on all three replicas.
The counters snapshot after load and before the verification reads. They include
warmup. The separate `time-*.txt` files include startup and verification.
No Kafka benchmark was used in this comparison.

| 1 KiB records per batch | Timed batches | Wall payload MiB/s | p50 batch ms | p99 batch ms |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 160 | 7.9–9.8 | 0.739–0.806 | 1.481–3.224 |
| 32 | 160 | 27.3–28.6 | 0.909–0.935 | 2.155–3.972 |
| 64 | 160 | 40.8–48.9 | 1.085–1.256 | 2.472–4.572 |
| 64 | 1,024 | 29.9 | 1.147 | 7.658 |

Short rows are ranges across three runs per batch size, each with 16 warmup
batches. The 64 MiB row has 32 warmup batches. The run took 2.142 s from
generation of the first timed batch to the last reply. The full harness
reported 1.06 s user and 2.00 s system CPU across all processes and phases.
After load all three replicas read back 67,584 exact records including warmup.

In the 64 MiB run the leader recorded 2,112 journal write calls, 1,056
log syncs after startup, and 69,476,352 framed bytes copied into retained
buffers. Its counters accumulated 584 ms in outbound TCP, 169 ms in
write and sync, and 36 ms evaluating guest rules over load, including
warmup. A separate leader sample mostly found the process waiting in
`poll`, with `connect` visible in the active send path. The work counts
and timings describe different phases and should be read together.

One back-to-back profiling attempt finished Produce but returned status 71
during the first post-load connect. The host had 25,489 sockets in
`TIME_WAIT` when checked. The profiler and three-replica readback succeeded
on a separate retry after the count drained. Connection reuse is the
concrete next performance target. [Summary CSV](evidence/native-bytes/summary.csv),
[leader sample](evidence/native-bytes/leader-sample.txt),
[interrupted profiling run](evidence/native-bytes/profile-first-64.txt).

Set `SAMPLE_OUT` to an absolute file path to collect a separate two-second
macOS stack sample of the native leader during load. The sampling trial is
recorded separately. [Raw native benchmark and profile](evidence/native-bytes/)

## Evidence and next adapter step

The [TCP failover](evidence/native-bytes/bytes-live.txt) holds a local append
without quorum, observes the unknown outcome and hidden payload, and verifies
that the replacement reuses the record range with different bytes. A returning
node exits after both required persistence steps and before sending success.
The normal restart recovers the replacement. A whole-cluster restart and a new
current-term batch preserve the committed range sequence. The test also rejects
a torn frame, checks a binary file with NULs, and verifies offsets across integer
fixtures.

The [controlled byte replay](evidence/native-bytes/bytes-replay.txt) checks that
even after the second stable copy exists, the parked TCP client receives no
success until the guest applies the entry. Plain and traced outputs match.
The scalar election, visibility, old-term commit mutation, and reference
gateway gates still run. [Full verification](evidence/native-bytes/verify.txt)

Logical-offset lookup and the exclusive high watermark feed the
[native Kafka listener](native-kafka.md). That listener captures an observed
ISR for each Produce and waits for the specified stable matches. Durable
producer IDs and sequence replay use the [native idempotence rules](native-idempotence.md).
The native byte benchmark measures strict quorum acknowledgements on one Mac.

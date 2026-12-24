"""Measure applied and payload-verified Raft commands over real loopback TCP."""
import argparse
import asyncio
from collections import deque
import hashlib
import json
import math
from pathlib import Path
import resource
import statistics
import struct
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns, sleep

from election.voter import MEMBERS
from raft.autonomous import elect, expect, wait_for
from raft.check import Cluster
from raft.client import append
from raft.runtime import peer_request
from raft.storage import MAX_LOG

PAYLOAD = 1024
WARMUP = 64


def value(sequence):
    header = struct.pack("<Q", sequence)
    return header + hashlib.shake_256(header).digest(PAYLOAD - len(header))


def verify_contents(cluster, count):
    for member in MEMBERS:
        wait_for("committed byte prefix", lambda: cluster.call(member, {"op": "state"}),
                 lambda state: state["committed"] == count)
        for start in range(1, count + 1, 64):
            reply = cluster.call(member, {"op": "fetch_range", "index": start, "limit": 64})
            expect("read starts at requested offset", reply["index"], start)
            expect("replica high watermark", reply["high_watermark"], count)
            expect("batch length", len(reply["entries"]), min(count + 1 - start, 64))
            for sequence, (term, stored) in enumerate(reply["entries"], start):
                if term <= 0:
                    raise AssertionError("invalid record term")
                expect(f"payload at node {member} index {sequence}", stored, value(sequence))


async def pipeline(port, begin, limit, batch, inflight, term, byte_wire, dataset, seconds=None):
    pending = deque()
    latencies = []
    started = perf_counter_ns()
    stop = None if seconds is None else started + seconds * 1e9
    next_record = begin

    async def rpc(request):
        return await asyncio.wait_for(peer_request(port, request, byte_wire), timeout=5)

    async def complete(token, at):
        reply = await rpc({"op": "await_batch", **token})
        expect("client applied exactly its accepted range", reply, {"status": "applied", **token})
        return [perf_counter_ns() - at] * token["count"]

    try:
        while next_record < limit and (stop is None or perf_counter_ns() < stop):
            if len(pending) == inflight:
                latencies.extend(await pending.popleft())
                if stop is not None and perf_counter_ns() >= stop:
                    break
            count = min(batch, limit - next_record)
            at = perf_counter_ns()
            records = dataset[next_record - 1:next_record - 1 + count]
            token = {"first": next_record, "count": count, "term": term}
            reply = await rpc({"op": "submit_batch", "records": records})
            expect("batch received local stable token", reply, {"status": "accepted", **token})
            pending.append(asyncio.create_task(complete(token, at)))
            next_record += count
        while pending:
            latencies.extend(await pending.popleft())
    finally:
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
    return latencies, (perf_counter_ns() - started) / 1e9, next_record - 1


def measure(vote, core, seconds, batch, inflight, model):
    byte_wire = model == "binary"
    if model == "serial":
        batch, inflight = 1, 1
    dataset = None if model == "serial" else [value(i) for i in range(1, MAX_LOG + 1)]
    with TemporaryDirectory(prefix="raft-bytes-") as directory:
        with Cluster(Path(directory), vote, core, False, mode="live", byte_wire=byte_wire) as cluster:
            leader, term = elect(cluster)
            port = cluster.ports[leader]

            def append_one(sequence):
                payload = value(sequence)
                got = append(port, payload, poll=0.001)
                expect("client acknowledged exact payload and token", got,
                       {"status": "applied", "value": payload,
                        "token": {"index": sequence, "term": term}})

            if model == "serial":
                for sequence in range(1, WARMUP + 1):
                    append_one(sequence)
            else:
                asyncio.run(pipeline(port, 1, WARMUP + 1, batch, inflight, term, byte_wire, dataset))
            verify_contents(cluster, WARMUP)
            before = [cluster.call(node, {"op": "metrics"}) for node in MEMBERS]
            usage = resource.getrusage(resource.RUSAGE_SELF)
            before_cpu = usage.ru_utime + usage.ru_stime
            if model == "serial":
                durations = []
                start = perf_counter_ns()
                cutoff = start + seconds * 1e9
                sequence = WARMUP + 1
                while (started := perf_counter_ns()) < cutoff and sequence <= MAX_LOG:
                    append_one(sequence)
                    durations.append(perf_counter_ns() - started)
                    sequence += 1
                elapsed = (perf_counter_ns() - start) / 1e9
                last = sequence - 1
            else:
                durations, elapsed, last = asyncio.run(
                    pipeline(port, WARMUP + 1, MAX_LOG + 1, batch, inflight, term, byte_wire, dataset, seconds)
                )
            usage = resource.getrusage(resource.RUSAGE_SELF)
            after = [cluster.call(node, {"op": "metrics"}) for node in MEMBERS]
            verify_contents(cluster, last)
            caught_up = [cluster.call(node, {"op": "metrics"}) for node in MEMBERS]
    records = len(durations)
    if last == MAX_LOG or records == 0:
        raise RuntimeError("run exhausted the log or recorded no successful samples")
    return {
        "variant": model, "records": records, "record_bytes": PAYLOAD, "warmup": WARMUP,
        "duration_target_s": seconds, "duration_with_drain_s": elapsed, "batch": batch,
        "inflight_batches": inflight, "nodes": len(MEMBERS), "leader": leader, "compression": "none",
        "applied_per_s": records / elapsed, "payload_mib_s": records / (1024 * elapsed),
        "p50_ms": statistics.median(durations) / 1e6,
        "p99_ms": sorted(durations)[math.ceil(records * 0.99) - 1] / 1e6,
        "client_cpu_s": usage.ru_utime + usage.ru_stime - before_cpu,
        "nodes_counters": [{key: end[key] - initial[key] for key in end}
                           for initial, end in zip(before, after)],
        "log_syncs_through_catchup": [stop["log_syncs"] - start["log_syncs"]
                                        for start, stop in zip(before, caught_up)],
        "record_latency_ns": durations,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    parser.add_argument("--seconds", type=float, default=2)
    parser.add_argument("--model", choices=("serial", "json", "binary"), default="binary")
    parser.add_argument("--batch", type=int, default=64)
    parser.add_argument("--inflight", type=int, default=4)
    args = parser.parse_args()
    if not 0 < args.seconds <= 60 or not 1 <= args.batch <= 64 or not 1 <= args.inflight <= 32:
        parser.error("invalid duration, batch, or in-flight limit")
    print(json.dumps(measure(args.vote, args.core, args.seconds, args.batch, args.inflight, args.model),
                     indent=2))


if __name__ == "__main__":
    main()

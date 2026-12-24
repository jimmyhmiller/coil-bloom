"""Actual TCP verification and a strict-sync baseline for autonomous Raft."""
import argparse
import json
import math
from pathlib import Path
import statistics
import sys
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns, sleep

from election.voter import MEMBERS
from raft.check import Cluster, Diverged, audit
from raft.client import append as client_append

HERE = Path(__file__).resolve().parent


def expect(label, actual, expected):
    if actual != expected:
        raise Diverged(label, expected, actual)
    return actual


def wait_for(label, read, predicate, timeout=6, poll=0.005):
    deadline = monotonic() + timeout
    while True:
        actual = read()
        if predicate(actual):
            return actual
        if monotonic() >= deadline:
            raise Diverged(label, "condition before timeout", actual)
        sleep(poll)


def leaders(cluster):
    states = [(node, cluster.call(node, {"op": "state"})) for node in sorted(cluster.processes)]
    return [(node, state["term"]) for node, state in states if state["role"] == "leader"]


def elect(cluster, after=0):
    found = wait_for("autonomous leader election", lambda: leaders(cluster),
                     lambda hosts: len(hosts) == 1 and hosts[0][1] > after)
    return found[0]


def applied(cluster, node, value, token, poll=0.005):
    request = {"op": "status", "index": token["index"], "term": token["term"]}
    result = wait_for("client append applies", lambda: cluster.call(node, request),
                      lambda reply: reply["status"] != "pending", poll=poll)
    return expect("client applied value", result, {"status": "applied", "value": value})


def submit(cluster, node, value, index, term):
    return expect("client local acceptance", cluster.call(node, {"op": "submit", "value": value}),
                  {"status": "accepted", "index": index, "term": term})


def prefix(cluster, values):
    def read():
        return {node: cluster.call(node, {"op": "fetch"})["applied"] for node in sorted(cluster.processes)}

    return wait_for("committed prefix on every running node", read,
                    lambda prefixes: all(result == values for result in prefixes.values()))


def live_run(vote, core):
    observations, trace = {}, []

    def capture(cluster, label):
        trace.append({"label": label, "events": cluster.events()})

    with TemporaryDirectory(prefix="coil-raft-live-") as root:
        with Cluster(Path(root), vote, core, True, mode="live") as cluster:
            old, term = elect(cluster)
            expect("manual controls disabled in a live cluster",
                   cluster.call(old, {"op": "campaign", "peers": []}),
                   {"status": "invalid", "reason": "manual scheduling disabled"})
            sleep(0.45)  # Longer than a follower's entire configured election window.
            expect("idle heartbeat stability", leaders(cluster), [(old, term)])
            first = submit(cluster, old, 101, 1, term)
            observations["first"] = applied(cluster, old, 101, first)
            observations["first_prefixes"] = prefix(cluster, [101])
            capture(cluster, "initial live election, idle heartbeats, and append")

            started = monotonic()
            cluster.kill(old)
            replacement, next_term = elect(cluster, term)
            observations["failover_ms"] = round(1000 * (monotonic() - started), 2)
            if replacement == old:
                raise AssertionError("killed leader remained active")
            observations["second"] = expect(
                "client append completes on replacement", client_append(cluster.ports[replacement], 202),
                {"status": "applied", "value": 202, "token": {"index": 2, "term": next_term}},
            )
            observations["majority_after_failure"] = prefix(cluster, [101, 202])
            capture(cluster, "kill leader, elect replacement, and append")

            cluster.start(old)
            cluster.configure(old)
            observations["rejoined_prefixes"] = prefix(cluster, [101, 202])
            expect("former leader recognizes replacement", cluster.call(old, {"op": "state"}),
                   {"role": "follower", "term": next_term, "leader": replacement,
                    "last": 2, "committed": 2})
            capture(cluster, "reintegrate old node and catch up by heartbeat")
    audit(trace)
    observations["leaders"] = [{"node": old, "term": term}, {"node": replacement, "term": next_term}]
    return {"observations": observations, "trace": trace}


class TimedReplay:
    def __init__(self, cluster):
        self.cluster = cluster
        self.isolated = None
        self.held = {}

    def complete(self, source, message, reply):
        expect("source consumed a completion",
               self.cluster.call(source, {"op": "complete", "ticket": message["ticket"], "reply": reply}),
               {"status": "completed"})

    def tick(self, now, hold):
        cluster = self.cluster
        for node in MEMBERS:
            expect("advance clock", cluster.call(node, {"op": "tick", "now": now}), {"status": "ticked"})
        messages = []
        for source in MEMBERS:
            for message in cluster.call(source, {"op": "outbound"})["messages"]:
                dest = message["peer"]
                record = dict(message, source=source)
                if self.isolated in (source, dest):
                    self.complete(source, message, None)
                    record["disposition"] = "dropped"
                else:
                    reply = cluster.call(dest, message["body"])
                    record["reply"] = reply
                    if hold and (source, dest, message["body"]["op"]) == tuple(hold["match"]):
                        self.held[hold["name"]] = source, message, reply
                        record["disposition"] = "reply-delayed"
                    else:
                        self.complete(source, message, reply)
                        record["disposition"] = "delivered"
                messages.append(record)
        return messages

    def run(self, steps, traced):
        results, trace = [], []
        for step in steps:
            label = step["label"]
            row = {"label": label}
            if "tick" in step:
                row["messages"] = self.tick(step["tick"], step.get("hold"))
            elif "isolate" in step:
                self.isolated = step["isolate"]
            elif "release" in step:
                self.complete(*self.held.pop(step["release"]))
            else:
                row["reply"] = expect(label, self.cluster.call(step["node"], step["rpc"]), step["reply"])
            results.append(row)
            if traced:
                trace.append({"label": label, "events": self.cluster.events()})
        expect("all delayed messages were resolved", self.held, {})
        audit(trace)
        return {"steps": results, "trace": trace}


def deterministic(vote, core, schedule):
    runs = []
    for traced in (False, True):
        with TemporaryDirectory(prefix="coil-raft-clock-") as folder:
            with Cluster(Path(folder), vote, core, traced, mode="replay") as cluster:
                runs.append(TimedReplay(cluster).run(schedule, traced))
    expect("tracing preserves wire outcomes", runs[1]["steps"], runs[0]["steps"])
    messages = [packet for step in runs[1]["steps"] for packet in step.get("messages", [])]
    if not any(packet["disposition"] == "dropped" and packet["body"]["op"] == "append"
               and [1, 99] in packet["body"]["entries"] for packet in messages):
        raise AssertionError("the isolated suffix was not subject to an actual omission")
    if not any(packet["disposition"] == "reply-delayed" for packet in messages):
        raise AssertionError("the delayed completion was not injected")
    return runs[1]


def baseline(vote, core, count):
    warm = 16
    with TemporaryDirectory(prefix="coil-raft-baseline-") as root:
        with Cluster(Path(root), vote, core, False, mode="live") as cluster:
            leader, term = elect(cluster)
            values = list(range(1, count + warm + 1))
            def append_checked(value):
                expect("strict-sync client completion", client_append(cluster.ports[leader], value, poll=0.001),
                       {"status": "applied", "value": value,
                        "token": {"index": value, "term": term}})

            for value in values[:warm]:
                append_checked(value)
            prefix(cluster, values[:warm])
            latencies = []
            start = perf_counter_ns()
            for value in values[warm:]:
                at = perf_counter_ns()
                append_checked(value)
                latencies.append(perf_counter_ns() - at)
            elapsed = perf_counter_ns() - start
            prefix(cluster, values)
    return {
        "clients": 1, "inflight": 1, "processes": 3, "payload_bytes": 8, "warmup": warm,
        "measured": count, "poll_ms": 1, "wall_seconds": elapsed / 1e9,
        "applied_per_second": count * 1e9 / elapsed,
        "payload_mib_s": count * 8 * 1e9 / (elapsed * (1 << 20)),
        "p50_ms": statistics.median(latencies) / 1e6,
        "p99_ms": sorted(latencies)[math.ceil(count * 0.99) - 1] / 1e6,
        "latency_ns": latencies,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    parser.add_argument("--schedule", type=Path, default=HERE / "schedules/autonomous.json")
    parser.add_argument("--baseline", type=int)
    args = parser.parse_args()
    if args.baseline is not None:
        if not 1 <= args.baseline <= 1000:
            parser.error("--baseline must be in 1..1000")
        result = baseline(args.vote, args.core, args.baseline)
    else:
        schedule = json.loads(args.schedule.read_text())
        result = {"replay": deterministic(args.vote, args.core, schedule),
                  "live": live_run(args.vote, args.core)}
        print(f"{len(schedule)} deterministic steps, including message loss, reply delay and rejoin",
              file=sys.stderr)
        print("live election, heartbeat, append, leader kill, failover and catch-up passed",
              file=sys.stderr)
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()

"""Replay fixed schedules against distinct localhost processes and audit the trace."""
import argparse
import json
from itertools import product
from pathlib import Path
import select
import subprocess
import sys
from tempfile import TemporaryDirectory

from election.voter import MEMBERS
from raft.wire import exchange
from raft.storage import Core, bootstrap

HERE = Path(__file__).resolve().parent


class Diverged(AssertionError):
    def __init__(self, label, expected, actual):
        super().__init__(f"{label}: expected {expected!r}, observed {actual!r}")
        self.label, self.actual = label, actual


class Cluster:
    def __init__(self, directory, vote, core, traced, mode="manual", byte_wire=True, persistent=True):
        self.directory, self.vote, self.core, self.traced = directory, vote, core, traced
        self.mode, self.byte_wire, self.persistent = mode, byte_wire, persistent
        self.ports = [0] * len(MEMBERS)
        self.generation = [0] * len(MEMBERS)
        self.processes = {}
        for node in MEMBERS:
            bootstrap(directory / str(node))

    def __enter__(self):
        try:
            for node in MEMBERS:
                self.start(node)
            for node in MEMBERS:
                self.configure(node)
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *exc):
        for node in list(self.processes):
            self.kill(node)

    def start(self, node):
        cmd = [sys.executable, "-m", "raft.node", str(node), str(self.directory / str(node)),
               str(self.vote), str(self.core), "--port", str(self.ports[node]), "--mode", self.mode]
        if self.traced:
            cmd.append("--trace")
        if not self.byte_wire:
            cmd.append("--json-wire")
        if not self.persistent:
            cmd.append("--one-shot")
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
        self.processes[node] = process
        if not select.select([process.stdout], [], [], 5)[0]:
            raise RuntimeError(f"node {node} reported no port")
        self.ports[node] = int(process.stdout.readline())
        self.generation[node] += 1

    def configure(self, node):
        result = self.call(node, {"op": "configure", "ports": self.ports})
        if result != {"status": "configured"}:
            raise RuntimeError(result)

    def kill(self, node):
        process = self.processes.pop(node)
        process.kill()
        process.wait(timeout=5)
        process.stdout.close()

    def call(self, node, request):
        return exchange(self.ports[node], request, timeout=12)

    def events(self):
        events = []
        for node in sorted(self.processes):
            while True:
                reply = self.call(node, {"op": "events"})
                events.extend(dict(event, boot=self.generation[node]) for event in reply["events"])
                if not reply["more"]:
                    break
        return events


def audit(trace):
    global_values, committed, applied = {}, {}, {}
    for step in trace:
        for event in step["events"]:
            kind = event["event"]
            if kind not in ("committed", "applied"):
                continue
            process = event["node"], event["boot"]
            at = event["index"]
            identity = event["term"], event["value"]
            if kind == "committed":
                prefix = committed.setdefault(process, [])
                if at != len(prefix) + 1:
                    raise AssertionError(f"noncontiguous commit: {event!r}")
                prefix.append(identity)
            else:
                prefix = applied.setdefault(process, [])
                commits = committed.get(process, [])
                if at != len(prefix) + 1 or at > len(commits) or commits[at - 1] != identity:
                    raise AssertionError(f"application without a contiguous matching commit: {event!r}")
                prefix.append(identity)
                if global_values.setdefault(at, identity) != identity:
                    raise AssertionError(f"conflicting applications at index {at}: {event!r}")


def subset(expected, actual):
    return all(key in actual and actual[key] == value for key, value in expected.items())


def run(vote, core, schedule, traced):
    outputs, trace = [], []
    with TemporaryDirectory(prefix="coil-raft-") as path:
        with Cluster(Path(path), vote, core, traced) as cluster:
            for step in schedule:
                label = step["label"]
                if "kill" in step:
                    cluster.kill(step["kill"])
                elif "start" in step:
                    node = step["start"]
                    cluster.start(node)
                    cluster.configure(node)
                else:
                    reply = cluster.call(step["node"], step["rpc"])
                    if reply != step["reply"]:
                        raise Diverged(label, step["reply"], reply)
                    outputs.append({"label": label, "reply": reply})
                if traced:
                    events = cluster.events()
                    for expected in step.get("events", []):
                        if not any(subset(expected, actual) for actual in events):
                            raise Diverged(label, expected, events)
                    kinds = {event["event"] for event in events}
                    if kinds.intersection(step.get("forbid", [])):
                        raise Diverged(label, {"forbid": step["forbid"]}, events)
                    trace.append({"label": label, "events": events})
    audit(trace)
    return {"outputs": outputs, "trace": trace}


def check_core(path):
    core = Core(path)
    for matches in product((0, 1), repeat=len(MEMBERS)):
        for term in (1, 2):
            expected = int(term == 1 and sum(matches) >= 2)
            if core.frontier([(1, 11)], term, 0, matches) != expected:
                raise AssertionError(f"incorrect guest decision for {matches=}, {term=}")

    # A heartbeat confirms only the prev index, even if the receiver has extra rows.
    local = [(1, 11), (1, 22)]
    reply = core.plan(2, 2, local, 1, 1, [], 0, 2)
    if (reply.status, reply.keep, reply.skip, reply.matched, reply.commit) != (1, 2, 0, 1, 1):
        raise AssertionError("heartbeat acknowledged or committed beyond its matching prefix")

    # Check the monitor itself with distinct nodes applying different identities.
    trace = [{"events": [
        {"event": kind, "boot": 1, "node": node, "index": 1, "term": 2, "value": node}
        for node in (0, 1) for kind in ("committed", "applied")
    ]}]
    try:
        audit(trace)
    except AssertionError as error:
        if "conflicting applications at index 1" not in str(error):
            raise
    else:
        raise AssertionError("the trace monitor accepted conflicting applications")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    parser.add_argument("--schedule", type=Path, action="append")
    parser.add_argument("--mutant", type=Path)
    args = parser.parse_args()
    check_core(args.core)
    print("16 guest decision cases, heartbeat commit cap, and trace monitor rejection passed", file=sys.stderr)
    section = HERE / "schedules/section-5.4.2.json"
    schedules = args.schedule or [section, HERE / "schedules/conflict.json"]
    evidence = {}
    for path in schedules:
        schedule = json.loads(path.read_text())
        plain = run(args.vote, args.core, schedule, False)
        traced = run(args.vote, args.core, schedule, True)
        if plain["outputs"] != traced["outputs"]:
            raise AssertionError("tracing changed client-visible observations")
        evidence[path.name] = traced
        print(f"{path.name}: {len(schedule)} steps, matching normal and traced replies", file=sys.stderr)
    if args.mutant:
        try:
            run(args.vote, args.mutant, json.loads(section.read_text()), False)
        except Diverged as error:
            if error.label != "old-term entry must stay pending after majority" or error.actual != {
                "status": "applied", "value": 11
            }:
                raise
            evidence["guest-mutation"] = str(error)
            print(f"guest mutation rejected: {error}", file=sys.stderr)
        else:
            raise AssertionError("removing the current-term guest guard escaped the regression")
    print(json.dumps(evidence, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

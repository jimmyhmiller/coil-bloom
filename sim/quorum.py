"""One fixed-leader append over a virtual or an actual loopback transport."""
from contextlib import ExitStack
from ctypes import CDLL, c_int64
from dataclasses import dataclass
from itertools import combinations
import argparse
import json
from pathlib import Path
import socket
from typing import Literal

REPLICAS = (1, 2)
END_TICK = 3
LAST_OMISSION_TICK = 2


class Protocol:
    def __init__(self, library):
        self.library = CDLL(str(Path(library).resolve()))
        for name, arity in (
            ("replica_targets", 1), ("accepts_append", 2),
            ("accept_ack", 3), ("reply_ready", 1),
        ):
            function = getattr(self.library, name)
            function.argtypes = [c_int64] * arity
            function.restype = c_int64
            setattr(self, name, function)


@dataclass(frozen=True)
class Packet:
    kind: Literal["append", "ack"]
    replica: int

    @property
    def identity(self):
        return f"{self.kind}:{self.replica}"

    @property
    def sender(self):
        return 0 if self.kind == "append" else self.replica

    @property
    def receiver(self):
        return self.replica if self.kind == "append" else 0


class Deterministic:
    def __init__(self, omissions=frozenset()):
        self.omissions = omissions

    def deliver(self, packet, tick):
        return tick > LAST_OMISSION_TICK or packet.identity not in self.omissions


class Loopback:
    def __enter__(self):
        with ExitStack() as stack:
            self.nodes = [
                stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                for _ in range(3)
            ]
            for node in self.nodes:
                node.bind(("127.0.0.1", 0))
                node.settimeout(1)
            self.addresses = [node.getsockname() for node in self.nodes]
            self.stack = stack.pop_all()
        return self

    def __exit__(self, *exc):
        return self.stack.__exit__(*exc)

    def deliver(self, packet, tick):
        body = packet.identity.encode("ascii")
        self.nodes[packet.sender].sendto(body, self.addresses[packet.receiver])
        received, origin = self.nodes[packet.receiver].recvfrom(32)
        return received == body and origin == self.addresses[packet.sender]


class Lineage:
    def __init__(self):
        self.events = []
        self.supports = []

    def delivery(self, packet, tick, delivered):
        self.events.append({
            "tick": tick, "packet": packet.identity, "action": "deliver" if delivered else "drop"
        })

    def support(self, replica):
        # All acknowledgements in this single-request model require their unique append.
        self.supports.append(frozenset((f"append:{replica}", f"ack:{replica}")))


def run(protocol, transport, replica_fanout, lineage=None):
    mask = protocol.replica_targets(int(replica_fanout))
    pending = [Packet("append", replica) for replica in REPLICAS if mask & (1 << replica)]
    seen = 1  # This experiment assumes local acceptance at tick zero.
    reply_tick = None
    for tick in range(1, END_TICK + 1):
        following = []
        for packet in pending:
            delivered = transport.deliver(packet, tick)
            if lineage is not None:
                lineage.delivery(packet, tick, delivered)
            if delivered and packet.kind == "append":
                if protocol.accepts_append(packet.sender, packet.receiver):
                    following.append(Packet("ack", packet.replica))
            elif delivered:
                seen = protocol.accept_ack(seen, packet.sender, packet.receiver)
                if protocol.reply_ready(seen):
                    if lineage is not None:
                        lineage.support(packet.replica)
                    if reply_tick is None:
                        reply_tick = tick
        pending = following
    return {"reply_tick": reply_tick, "seen_mask": seen}


def allowed_masks(baseline, budget):
    eligible = sorted({
        event["packet"] for event in baseline.events if event["tick"] <= LAST_OMISSION_TICK
    })
    return [
        frozenset(mask) for size in range(budget + 1) for mask in combinations(eligible, size)
    ]


def campaign(protocol, replica_fanout, budget):
    healthy = Lineage()
    baseline = run(protocol, Deterministic(), replica_fanout, healthy)
    if baseline["reply_tick"] is None or not healthy.supports:
        raise AssertionError("healthy run must produce the target reply and its lineage")
    masks = allowed_masks(healthy, budget)
    hits = [mask for mask in masks if all(mask & support for support in healthy.supports)]
    failures = []
    for mask in hits:
        trace = Lineage()
        result = run(protocol, Deterministic(mask), replica_fanout, trace)
        if result["reply_tick"] is None:
            failures.append({
                "replica_fanout": replica_fanout, "omissions": sorted(mask),
                "events": trace.events, "observable": result,
            })

    # A finite independent search checks both the lineage pruning and debug-path transparency.
    exhaustive = []
    for mask in masks:
        traced = run(protocol, Deterministic(mask), replica_fanout, Lineage())
        plain = run(protocol, Deterministic(mask), replica_fanout)
        if traced != plain:
            raise AssertionError(f"tracing changed observable state for {sorted(mask)}")
        if plain["reply_tick"] is None:
            exhaustive.append(sorted(mask))
    if [trace["omissions"] for trace in failures] != exhaustive:
        raise AssertionError("lineage-guided search disagrees with exhaustive search")
    return {
        "bounds": {"end_tick": END_TICK, "last_omission_tick": LAST_OMISSION_TICK, "budget": budget},
        "healthy": baseline, "supports": [sorted(support) for support in healthy.supports],
        "guided_runs": len(hits), "exhaustive_runs": len(masks), "counterexamples": failures,
    }


def check(protocol):
    broken = campaign(protocol, False, 1)
    fixed = campaign(protocol, True, 1)
    two = campaign(protocol, True, 2)
    if (len(broken["counterexamples"]), len(fixed["counterexamples"]),
        len(two["counterexamples"])) != (2, 0, 4):
        raise AssertionError("unexpected counterexample counts")

    for mode in (False, True):
        virtual = run(protocol, Deterministic(), mode)
        with Loopback() as network:
            if run(protocol, network, mode) != virtual:
                raise AssertionError("loopback and simulation disagree on the healthy run")
    return {"broken": broken, "fixed": fixed, "fixed_two_omissions": two}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true")
    group.add_argument("--replay", type=Path)
    args = parser.parse_args()
    protocol = Protocol(args.library)
    if args.check:
        print(json.dumps(check(protocol), indent=2, sort_keys=True))
    else:
        spec = json.loads(args.replay.read_text())
        trace = Lineage()
        result = run(protocol, Deterministic(frozenset(spec["omissions"])),
                     spec["replica_fanout"], trace)
        if trace.events != spec["events"] or result != spec["observable"]:
            raise AssertionError("replay diverged from the recorded trace")
        print(json.dumps({"events": trace.events, "observable": result}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

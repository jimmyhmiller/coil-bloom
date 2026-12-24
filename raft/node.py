"""Raft node state and framed-TCP request/response handling."""
import argparse
from collections import deque
import fcntl
from pathlib import Path
import resource

from election.voter import MAX_I64, MEMBERS, NONE, hard_state, load_vote, natural, persist
from raft.storage import Core, MAX_LOG, MAX_PAYLOAD, recover, replace_suffix
from raft.wire import InvalidRequest, exchange, require

MAX_BATCH = 64
# Keep an entire page of base64-encoded maximum-size records below MAX_FRAME.
TRACE_PAGE = 128


def member(value):
    return type(value) is int and value in MEMBERS


def command(value):
    return (type(value) is int and -MAX_I64 - 1 <= value <= MAX_I64
            or isinstance(value, bytes) and 1 <= len(value) <= MAX_PAYLOAD)


def index(value):
    return natural(value) and value <= MAX_LOG


def valid_replicas(replicas):
    return (type(replicas) is list and 2 <= len(replicas) <= 3
            and all(map(member, replicas)) and len(replicas) == len(set(replicas)))


class Node:
    def __init__(self, id, directory, file, vote, core, trace):
        self.id = id
        self.hard = directory / "hard-state.json"
        self.term, self.voted_for = hard_state(self.hard)
        self.file, self.vote, self.core = file, vote, core
        self.log, self.offsets = recover(file, self.term)
        self.core.bind_log(self.log)
        self.revision = 0
        self.log_syncs = 0
        self.hard_syncs = 0
        self.role = "follower"
        self.leader = None
        self.committed = 0
        self.applied = []
        self.ports = ()
        self.trace = deque() if trace else None

    def trace_entries(self, kind, first, last, peer=None):
        for at in range(first, last + 1):
            term, value = self.log[at - 1]
            self.trace.append({"event": kind, "node": self.id, "index": at,
                               "term": term, "value": value, "peer": peer})

    def set_hard_state(self, term, voter):
        if (term, voter) != (self.term, self.voted_for):
            persist(self.hard, term, voter)
            self.hard_syncs += 2
            self.term, self.voted_for = term, voter

    def step_down(self, term, leader=None):
        if term > self.term:
            self.set_hard_state(term, NONE)
        self.role, self.leader = "follower", leader

    def term_at(self, at):
        return self.log[at - 1][0] if at else 0

    def store(self, keep, entries):
        replace_suffix(self.file, self.core, self.offsets, keep, entries)
        self.log_syncs += 1
        self.log[keep:] = entries
        self.core.update_log(keep)
        self.revision += 1
        if self.trace is not None:
            self.trace_entries("accepted", keep + 1, len(self.log))

    def apply_through(self, frontier):
        if frontier == self.committed:
            return
        if not self.committed < frontier <= len(self.log):
            raise RuntimeError("invalid commit frontier")
        start = self.committed
        self.committed = frontier
        self.revision += 1
        if self.trace is not None:
            self.trace_entries("committed", start + 1, frontier)
        self.applied.extend(value for _, value in self.log[start:frontier])
        if self.trace is not None:
            self.trace_entries("applied", start + 1, frontier)

    def request_vote(self, req):
        term, candidate, last_term, last = (req[k] for k in ("term", "candidate", "last_term", "last"))
        require(natural(term) and term > 0 and member(candidate) and index(last)
                and natural(last_term) and last_term <= term and ((last == 0) == (last_term == 0)),
                "RequestVote fields")
        result = self.vote(self.term, self.voted_for, term, candidate, last_term, last,
                           self.term_at(len(self.log)), len(self.log))
        if term > self.term:
            self.role, self.leader = "follower", None
        self.set_hard_state(result.term, result.voted_for)
        return {"term": self.term, "granted": bool(result.granted)}

    def begin_election(self):
        require(self.ports and self.term < MAX_I64, "cannot start an election")
        self.set_hard_state(self.term + 1, self.id)
        self.role, self.leader = "candidate", None
        self.votes = {self.id}
        return {"op": "vote", "term": self.term, "candidate": self.id,
                "last_term": self.term_at(len(self.log)), "last": len(self.log)}

    def newer_reply(self, reply):
        term = reply.get("term")
        if natural(term) and term > self.term:
            self.step_down(term)
            return True
        return False

    def vote_reply(self, peer, sent, reply):
        term = reply.get("term")
        if (self.role != "candidate" or sent["term"] != self.term
                or not natural(term) or term != self.term or reply.get("granted") is not True):
            return
        self.votes.add(peer)
        if len(self.votes) >= 2:
            self.role, self.leader = "leader", self.id
            self.next_index = [len(self.log) + 1] * len(MEMBERS)
            self.matched = [0] * len(MEMBERS)
            self.matched[self.id] = len(self.log)

    def campaign(self, peers):
        require(type(peers) is list and all(member(p) and p != self.id for p in peers),
                "campaign peers")
        sent = self.begin_election()
        for peer in dict.fromkeys(peers):
            try:
                reply = exchange(self.ports[peer], sent)
            except (OSError, InvalidRequest):
                continue
            if self.newer_reply(reply):
                break
            self.vote_reply(peer, sent, reply)
        return {"role": self.role, "term": self.term}

    def append(self, req):
        term, leader, prev, prev_term, published, incoming = (
            req[k] for k in ("term", "leader", "prev", "prev_term", "commit", "entries")
        )
        require(natural(term) and term > 0 and member(leader) and leader != self.id
                and index(prev) and natural(prev_term) and prev_term <= term
                and ((prev == 0) == (prev_term == 0)) and index(published)
                and type(incoming) is list and len(incoming) <= MAX_BATCH
                and prev + len(incoming) <= MAX_LOG, "AppendEntries fields")
        entries = []
        earlier = prev_term
        for raw in incoming:
            require(type(raw) is list and len(raw) == 2 and natural(raw[0])
                    and 0 < raw[0] <= term and earlier <= raw[0] and command(raw[1]), "log entry")
            entries.append(tuple(raw))
            earlier = raw[0]
        if term >= self.term:
            require(term > self.term or self.leader in (None, leader), "two leaders in one term")
            self.step_down(term, leader)
        plan = self.core.plan(self.term, term, self.log, prev, prev_term, entries, self.committed, published)
        if plan.status == 1:
            if plan.skip < len(entries):
                self.store(plan.keep, entries[plan.skip:])
            self.apply_through(plan.commit)
        return {"term": self.term, "status": plan.status, "matched": plan.matched}

    def append_request(self, peer):
        prev = self.next_index[peer] - 1
        return {"op": "append", "term": self.term, "leader": self.id, "prev": prev,
                "prev_term": self.term_at(prev), "commit": self.committed,
                "entries": self.log[prev:prev + MAX_BATCH]}

    def append_reply(self, peer, sent, reply):
        term = reply.get("term")
        if (self.role != "leader" or sent["term"] != self.term
                or sent["prev"] + 1 != self.next_index[peer] or not natural(term) or term != self.term
                or type(reply.get("status")) is not int or reply["status"] not in (0, 1)):
            return {"status": "rejected"}
        prev = sent["prev"]
        if reply["status"] == 0:
            if self.trace is not None:
                self.trace.append({"event": "prefix-rejected", "node": self.id, "peer": peer, "index": prev})
            if prev <= self.matched[peer]:
                return {"status": "prefix-lost"}
            self.next_index[peer] -= 1
            return {"status": "retry"}
        endpoint = prev + len(sent["entries"])
        if not index(reply.get("matched")) or reply["matched"] != endpoint:
            return {"status": "rejected"}
        prior = self.matched[peer]
        self.matched[peer] = max(prior, endpoint)
        self.next_index[peer] = endpoint + 1
        if endpoint > prior:
            self.revision += 1
            if self.trace is not None:
                self.trace_entries("replicated", prior + 1, endpoint, peer)
            self.apply_through(self.core.frontier(self.log, self.term, self.committed, self.matched))
        return {"status": "matched", "index": endpoint}

    def replicate(self, peer):
        require(member(peer) and peer != self.id, "replication peer")
        if self.role != "leader":
            return {"status": "not-leader", "leader": self.leader}
        for _ in range(MAX_LOG + MAX_LOG // MAX_BATCH + 2):
            sent = self.append_request(peer)
            try:
                reply = exchange(self.ports[peer], sent)
            except (OSError, InvalidRequest):
                return {"status": "unreachable"}
            if self.newer_reply(reply):
                return {"status": "stepped-down", "term": self.term}
            result = self.append_reply(peer, sent, reply)
            if result["status"] == "retry":
                continue
            if result["status"] != "matched" or result["index"] == len(self.log):
                return result
        raise RuntimeError("replication exhausted retry bound")

    def request(self, req):
        op = req["op"]
        if op == "configure":
            ports = req["ports"]
            require(not self.ports and type(ports) is list and len(ports) == len(MEMBERS)
                    and all(natural(p) and 0 < p <= 65535 for p in ports)
                    and len(set(ports)) == len(MEMBERS), "fixed peer addresses")
            self.ports = tuple(ports)
            return {"status": "configured"}
        if op == "vote":
            return self.request_vote(req)
        if op == "campaign":
            return self.campaign(req["peers"])
        if op == "append":
            return self.append(req)
        if op == "replicate":
            return self.replicate(req["peer"])
        if op in ("submit", "submit_batch"):
            single = op == "submit"
            records = [req["value"]] if single else req["records"]
            require(type(records) is list and 0 < len(records) <= MAX_BATCH
                    and all(map(command, records)), "client batch")
            if self.role != "leader":
                return {"status": "not-leader", "leader": self.leader}
            require(len(self.log) + len(records) <= MAX_LOG, "log capacity")
            first = len(self.log) + 1
            self.store(len(self.log), [(self.term, value) for value in records])
            self.matched[self.id] = len(self.log)
            if single:
                return {"status": "accepted", "index": first, "term": self.term}
            return {"status": "accepted", "first": first, "count": len(records), "term": self.term}
        if op == "await_batch":
            first, count, term = (req[k] for k in ("first", "count", "term"))
            require(index(first) and first > 0 and natural(count) and 0 < count <= MAX_BATCH
                    and natural(term) and term > 0 and first + count - 1 <= MAX_LOG, "batch token")
            required = req.get("synced")
            if required is not None:
                require(valid_replicas(required), "invalid acknowledgement replica set")
                if self.role != "leader" or self.term != term:
                    return {"status": "not-leader", "leader": self.leader}
            last = first + count - 1
            if last > len(self.log):
                return {"status": "unknown"}
            if self.term_at(first) != term or self.term_at(last) != term:
                return {"status": "replaced"}
            if last > self.committed or (
                required is not None and any(self.matched[peer] < last for peer in required)
            ):
                return {"status": "pending"}
            return {"status": "applied", "first": first, "count": count, "term": term}
        if op == "status":
            at, term = req["index"], req["term"]
            require(index(at) and at > 0 and natural(term) and term > 0, "client token")
            if at > len(self.log):
                return {"status": "unknown"}
            if self.term_at(at) != term:
                return {"status": "replaced"}
            if at > self.committed:
                return {"status": "pending"}
            return {"status": "applied", "value": self.applied[at - 1]}
        if op == "fetch":
            require(len(self.applied) <= 4096 and not any(isinstance(value, bytes) for value in self.applied),
                    "use ranged fetch for large or byte logs")
            return {"applied": self.applied}
        if op == "fetch_range":
            start, limit = req["index"], req["limit"]
            require(natural(start) and start > 0 and natural(limit) and 0 < limit <= MAX_BATCH,
                    "fetch range")
            fence = req.get("leader_term")
            if fence is not None and (self.role != "leader" or self.term != fence):
                return {"status": "not-leader", "leader": self.leader}
            high = self.committed
            required = req.get("synced")
            if required is not None:
                require(fence is not None and valid_replicas(required), "invalid fetch replica set")
                high = min(high, *(self.matched[peer] for peer in required))
            end = min(start - 1 + limit, high)
            return {"index": start, "high_watermark": high, "entries": self.log[start - 1:end]}
        if op == "partition_state":
            return {"role": self.role, "term": self.term, "leader": self.leader,
                    "last": len(self.log), "committed": self.committed,
                    "matched": self.matched if self.role == "leader" else None}
        if op == "metrics":
            usage = resource.getrusage(resource.RUSAGE_SELF)
            return {"cpu_s": usage.ru_utime + usage.ru_stime, "log_syncs": self.log_syncs,
                    "hard_syncs": self.hard_syncs}
        if op == "state":
            return {"role": self.role, "term": self.term, "leader": self.leader,
                    "last": len(self.log), "committed": self.committed}
        if op == "events" and self.trace is not None:
            events = [self.trace.popleft() for _ in range(min(len(self.trace), TRACE_PAGE))]
            return {"events": events, "more": bool(self.trace)}
        raise InvalidRequest("unknown operation")


def serve(args):
    import asyncio
    from raft.runtime import serve_tcp

    with (args.directory / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with (args.directory / "raft.log").open("r+b", buffering=0) as log:
            node = Node(args.id, args.directory, log, load_vote(args.vote), Core(args.core), args.trace)
            asyncio.run(serve_tcp(node, args.port, args.mode, not args.json_wire, not args.one_shot))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("id", type=int, choices=MEMBERS)
    parser.add_argument("directory", type=Path)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--json-wire", action="store_true")
    parser.add_argument("--one-shot", action="store_true")
    parser.add_argument("--mode", choices=("live", "replay", "manual"), default="live")
    serve(parser.parse_args())


if __name__ == "__main__":
    main()

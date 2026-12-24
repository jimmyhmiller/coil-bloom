"""Byte log regressions for exact equality, stable batch tokens, and follower restart."""
import argparse
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from raft.autonomous import elect, expect
from raft.check import Cluster, audit
from raft.partition import Partition
from raft.storage import encode_entry, recover
from raft.wire import exchange


def check(vote, core):
    records = [b"\x00\xff" * 512, b"\x01" * 1024, b"\x02" * 1024]
    with TemporaryDirectory(prefix="raft-byte-check-") as folder:
        with Cluster(Path(folder), vote, core, False, mode="manual") as cluster:
            expect("leader", cluster.call(0, {"op": "campaign", "peers": [1]}),
                   {"role": "leader", "term": 1})
            before = [cluster.call(node, {"op": "metrics"})["log_syncs"] for node in range(3)]
            reply = exchange(cluster.ports[0], {"op": "submit_batch", "records": records}, byte_frames=True)
            token = {"first": 1, "count": 3, "term": 1}
            expect("accepted", reply, {"status": "accepted", **token})
            get = {"op": "await_batch", **token}
            expect("no quorum, no applied response", cluster.call(0, get), {"status": "pending"})
            expect("replica persists", cluster.call(0, {"op": "replicate", "peer": 1}),
                   {"status": "matched", "index": 3})
            expect("majority applied", cluster.call(0, get), {"status": "applied", **token})

            # B has persisted but the leader has not published the commit to B yet.
            expect("B has not learned commit", cluster.call(1, get), {"status": "pending"})
            collision = {"op": "append", "leader": 0, "term": 1, "prev": 0,
                         "prev_term": 0, "commit": 0, "entries": [[1, b"other"]]}
            expect("same-term uncommitted byte collision",
                   exchange(cluster.ports[1], collision, byte_frames=True),
                   {"term": 1, "status": -2, "matched": 0})
            cluster.kill(1)
            cluster.start(1)
            cluster.configure(1)
            expect("B loaded the byte frames from disk", cluster.call(1, get), {"status": "pending"})
            for follower in (1, 2):
                expect("publish commit", cluster.call(0, {"op": "replicate", "peer": follower}),
                       {"status": "matched", "index": 3})
            for node in range(3):
                expect("exact bytes and indexes", cluster.call(node, {"op": "fetch_range", "index": 1, "limit": 3}),
                       {"index": 1, "high_watermark": 3, "entries": [[1, payload] for payload in records]})
                counters = cluster.call(node, {"op": "metrics"})
                if node != 1:
                    expect("one sync for three records", counters["log_syncs"] - before[node], 1)
                else:
                    expect("recovered B needed no repeat append sync", counters["log_syncs"], 0)

        async def offsets(partition, term):
            expect("produce returns zero-based committed offset", await partition.produce(records),
                   {"status": "applied", "base_offset": 0, "count": 3, "term": term})
            expect("fetch returns only committed bytes and high watermark", await partition.fetch(1, 2),
                   {"offset": 1, "high_watermark": 3, "records": records[1:]})
            expect("fetch at high watermark is empty", await partition.fetch(3, 2),
                   {"offset": 3, "high_watermark": 3, "records": []})
            tokens = [
                {"first": 4, "count": 2, "term": term},
                {"first": 6, "count": 2, "term": term},
            ]
            pending = []
            for token in tokens:
                got = await partition.rpc({"op": "submit_batch", "records": records[:2]})
                expect("pipelined local token", got, {"status": "accepted", **token})
                pending.append(asyncio.create_task(partition.rpc({"op": "await_batch", **token})))
            replies = await asyncio.gather(*pending)
            expect("pipelined replies preserve exact ranges", replies,
                   [{"status": "applied", **token} for token in tokens])
            expect("pipelined bytes are ordered and committed", await partition.fetch(3, 4),
                   {"offset": 3, "high_watermark": 7, "records": records[:2] * 2})
            expect("binary batch fills trace page", await partition.produce(records[:1] * 64),
                   {"status": "applied", "base_offset": 7, "count": 64, "term": term})

        live = Path(folder) / "partition"
        live.mkdir()
        with Cluster(live, vote, core, True, mode="live") as cluster:
            leader, term = elect(cluster)
            asyncio.run(offsets(Partition(cluster.ports[leader]), term))
            events = cluster.events()
            audit([{"events": events}])
            expect("every leader application survived trace pagination",
                   sum(event["event"] == "applied" and event["node"] == leader for event in events), 71)

        truncated = Path(folder) / "truncated"
        truncated.write_bytes(encode_entry(1, 45) + encode_entry(1, b"abc")[:-1])
        with truncated.open("rb") as file:
            try:
                recover(file, 1)
            except ValueError as error:
                if str(error) != "incomplete log payload":
                    raise
            else:
                raise AssertionError("recovery accepted a partial byte frame")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    args = parser.parse_args()
    check(args.vote, args.core)
    print("Byte batches: strict acceptance, majority apply, exact collision rejection, restart, and partition offsets passed")


if __name__ == "__main__":
    main()

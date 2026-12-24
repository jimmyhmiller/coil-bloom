"""Negative and visibility checks over real gateway and Raft sockets."""
import argparse
import json
from pathlib import Path
import socket
from struct import pack, unpack
from tempfile import TemporaryDirectory

from kafka_gateway import codec as k
from kafka_gateway.check import TOPIC, start_gateway
from raft.autonomous import expect
from raft.check import Cluster


def framed(port, key, version, payload, expect_close=False):
    request = pack(">hhi", key, version, 17) + k.string("probe") + payload
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(pack(">i", len(request)) + request)
        with sock.makefile("rb") as reader:
            raw = reader.read(4)
            if expect_close:
                expect("rejected wire request closes connection", raw, b"")
                return None
            size, = unpack(">i", raw)
            response = k.Read(reader.read(size))
            expect("correlation id", response.num("i"), 17)
            return response


def fetch(port, topic=TOPIC, offset=0):
    part = pack(">iqi", 0, offset, 128 * 1024)
    request = pack(">iiiib", -1, 0, 1, 128 * 1024, 0) + k.array([k.string(topic) + k.array([part])])
    response = framed(port, 1, 4, request)
    expect("fetch throttle", response.num("i"), 0)
    expect("fetch topic array", response.count(), 1)
    expect("fetch topic name", response.string(), topic)
    expect("fetch partition array", response.count(), 1)
    index, error, high, stable, aborted, length = response.unpack("ihqqii")
    expect("partition", index, 0)
    expect("transactions absent", aborted, -1)
    records = bytes(response.take(length))
    response.end()
    return error, high, stable, records


def produce(port, record, acks=-1):
    item = pack(">ii", 0, len(record)) + record
    request = k.string(None) + pack(">hi", acks, 900) + k.array([k.string(TOPIC) + k.array([item])])
    response = framed(port, 0, 3, request, expect_close=acks == 0)
    if response is None:
        return None
    expect("produce topic array", response.count(), 1)
    expect("produce topic", response.string(), TOPIC)
    expect("produce partition array", response.count(), 1)
    index, error, base, _ = response.unpack("ihqq")
    expect("produce partition", index, 0)
    expect("produce throttle", response.num("i"), 0)
    response.end()
    return error, base


def check(vote, core, crc_path):
    crc = k.load_crc(crc_path.resolve())
    envelope = k.ENVELOPE.pack(k.MARKER, 1234) + b"pending\0binary"
    batch = k.fetch_records(0, [envelope], crc, 128 * 1024)
    corrupted = bytearray(batch)
    corrupted[-1] ^= 1
    with TemporaryDirectory(prefix="coil-kafka-wire-") as disk:
        with Cluster(Path(disk), vote, core, False) as cluster:
            expect("elected leader", cluster.call(0, {"op": "campaign", "peers": [1, 2]}),
                   {"role": "leader", "term": 1})
            for peer in (1, 2):
                cluster.call(0, {"op": "replicate", "peer": peer})
            with start_gateway(cluster, crc_path.resolve()) as (gateway, info):
                port, follower, _ = info["ports"]
                expect("unsupported acks", produce(port, batch, 1), (k.BAD_ACKS, -1))
                expect("acks=0 rejection", produce(port, batch, 0), None)
                expect("invalid CRC", produce(port, corrupted), (k.CORRUPT, -1))
                expect("wrong leader", produce(follower, batch), (k.NOT_LEADER, -1))
                expect("unknown topic", fetch(port, "absent")[0], k.UNKNOWN_TOPIC)
                framed(port, 22, 0, b"", expect_close=True)
                expect("unsupported operations did not write", cluster.call(0, {"op": "state"})["last"], 0)

                token = {"first": 1, "count": 1, "term": 1}
                expect("local stable accept", cluster.call(0, {"op": "submit_batch", "records": [envelope]}),
                       {"status": "accepted", **token})
                expect("local-only byte is invisible over Kafka", fetch(port), (0, 0, 0, b""))
                cluster.call(0, {"op": "replicate", "peer": 1})
                wait = {"op": "await_batch", **token, "synced": [0, 1, 2]}
                expect("majority alone does not satisfy advertised all-three", cluster.call(0, wait),
                       {"status": "pending"})
                cluster.call(0, {"op": "replicate", "peer": 2})
                expect("stable ISR covers ack", cluster.call(0, wait), {"status": "applied", **token})
                expect("exact bytes after commit", fetch(port), (0, 1, 1, batch))
                expect("outside range", fetch(port, offset=2)[0], k.OFFSET_RANGE)

                expect("Kafka all-acks never acknowledges a local-only write",
                       produce(port, batch), (k.TIMED_OUT, -1))
                expect("ambiguous produce reached the local stable log",
                       cluster.call(0, {"op": "state"})["last"], 2)
                expect("ambiguous produce is still hidden from Kafka",
                       fetch(port, offset=1), (0, 1, 1, b""))
                gateway.stdin.close()
                return [json.loads(line) for line in gateway.stdout]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("vote", "core", "crc"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    print(json.dumps(check(args.vote, args.core, args.crc), indent=2))


if __name__ == "__main__":
    main()

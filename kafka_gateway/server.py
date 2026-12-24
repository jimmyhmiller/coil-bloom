"""Local Kafka-wire gateway for one existing fixed-member Coil partition."""
import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import json
from pathlib import Path
from struct import pack, unpack
from time import monotonic, perf_counter_ns

from kafka_gateway import codec as k
from raft.partition import Partition
from raft.runtime import peer_request
from raft.wire import Channel, InvalidRequest

# This is the entire advertised surface. Only ApiVersions has flexible request headers.
APIS = {0: (3, 3), 1: (4, 4), 2: (1, 1), 3: (7, 7), 18: (0, 4)}
IO_ERRORS = (OSError, TimeoutError, InvalidRequest, asyncio.IncompleteReadError)


def grouped(reader, fields):
    return [(reader.string(), [fields(reader) for _ in range(reader.count())])
            for _ in range(reader.count())]


def groups(rows):
    return k.array([k.string(topic) + k.array(items) for topic, items in rows])


class Backend:
    def __init__(self, port, persistent):
        self.channels = {name: Channel(port) for name in ("write", "wait", "fetch", "meta")}
        self.partition = Partition(port, self.rpc)
        self.port, self.persistent = port, persistent
        self.opened = Counter()

    async def rpc(self, request):
        kind = {"submit_batch": "write", "await_batch": "wait", "fetch_range": "fetch",
                "partition_state": "meta"}[request["op"]]
        if self.persistent:
            return await self.channels[kind].call(request)
        self.opened[kind] += 1
        return await peer_request(self.port, request, byte_frames=True)

    async def state(self):
        try:
            return await asyncio.wait_for(self.partition.rpc({"op": "partition_state"}), 0.25)
        except IO_ERRORS:
            return None

    def close(self):
        for channel in self.channels.values():
            channel.close()


class Gateway:
    def __init__(self, raft_ports, topic, cluster_id, crc, persistent=True, profile=False):
        self.nodes = tuple(Backend(port, persistent) for port in raft_ports)
        self.ports = []
        self.topic, self.cluster_id, self.crc = topic, cluster_id, crc
        self._meta = None
        self._expires = 0
        self._lock = asyncio.Lock()
        self.counts = Counter()
        self.profile = [] if profile else None

    def trace(self, event, **fields):
        print(json.dumps({"event": event, **fields}, sort_keys=True), flush=True)

    async def metadata(self):
        async with self._lock:
            if monotonic() < self._expires and self._meta is not None:
                return self._meta
            states = await asyncio.gather(*(node.state() for node in self.nodes))
            online = [i for i, state in enumerate(states) if state is not None]
            term = max((states[i]["term"] for i in online), default=0)
            leaders = [i for i in online if states[i]["role"] == "leader" and states[i]["term"] == term]
            leader = leaders[0] if len(leaders) == 1 and len(online) >= 2 and term <= 0x7fffffff else -1
            synced = []
            if leader >= 0:
                frontier = states[leader]["committed"]
                synced = [leader] + [
                    i for i in online if i != leader and states[i]["term"] == term
                    and states[i]["leader"] == leader and states[i]["last"] >= frontier
                    and states[leader]["matched"][i] >= frontier
                ]
            observation = leader, term, online, sorted(synced)
            if self._meta != observation:
                self.trace("metadata", leader=leader, term=term, online=online, caught_up=sorted(synced))
            self._meta, self._expires = observation, monotonic() + 0.05
            return observation

    async def metadata_reply(self, reader):
        size = reader.count(nullable=True)
        topics = [self.topic] if size is None else [reader.string() for _ in range(size)]
        reader.num("b")  # Autocreation is deliberately disabled for this static partition.
        reader.end()
        leader, term, online, synced = await self.metadata()
        brokers = k.array([pack(">i", i) + k.string("127.0.0.1") + pack(">i", self.ports[i]) +
                           k.string(None) for i in online])
        rows = []
        for topic in topics:
            if topic != self.topic:
                rows.append(pack(">h", k.UNKNOWN_TOPIC) + k.string(topic) + b"\0" + k.array([]))
                continue
            partition = pack(">hiii", k.NO_LEADER if leader < 0 else 0, 0, leader, term if leader >= 0 else -1)
            for ids in (range(3), synced, [i for i in range(3) if i not in online]):
                partition += k.array([pack(">i", i) for i in ids])
            rows.append(pack(">h", 0) + k.string(topic) + b"\0" + k.array([partition]))
        return pack(">i", 0) + brokers + k.string(self.cluster_id) + pack(">i", -1) + k.array(rows)

    async def produce_reply(self, broker, reader):
        txn = reader.string(nullable=True)
        acks, timeout_ms = reader.unpack("hi")

        def read_partition(data):
            part, length = data.unpack("ii")
            return part, None if length == -1 else data.take(length)

        rows = grouped(reader, read_partition)
        reader.end()
        # Kafka acks=0 expects no response. Closing rejects the operation without writing.
        k.require(acks != 0, "acks=0 unsupported", k.BAD_ACKS)
        one = len(rows) == 1 and len(rows[0][1]) == 1
        result = []
        for topic, partitions in rows:
            output = []
            for part, records in partitions:
                status, base = 0, -1
                try:
                    k.require((topic, part) == (self.topic, 0), "unknown topic or partition", k.UNKNOWN_TOPIC)
                    k.require(one and txn is None, "only one nontransactional partition", k.INVALID_REQUEST)
                    k.require(acks == -1, "only acks=all", k.BAD_ACKS)
                    k.require(records is not None and timeout_ms > 0, "invalid produce fields")
                    started = perf_counter_ns() if self.profile is not None else 0
                    leader, _, _, synced = await self.metadata()
                    routed = perf_counter_ns() if started else 0
                    k.require(leader == broker, "wrong leader", k.NOT_LEADER)
                    k.require(len(synced) >= 2, "minimum two in-sync replicas",
                              k.INSUFFICIENT_REPLICAS)
                    values = k.produce_records(records, self.crc)
                    decoded = perf_counter_ns() if started else 0
                    try:
                        async with asyncio.timeout(min(timeout_ms / 1000, 3)):
                            reply = await self.nodes[broker].partition.produce(values, synced=synced)
                    except TimeoutError:
                        reply = {"status": "pending"}
                    if started:
                        self.profile.append({"records": len(values), "route_ns": routed - started,
                                             "decode_ns": decoded - routed,
                                             "raft_submit_and_ack_ns": perf_counter_ns() - decoded})
                    if reply["status"] == "applied":
                        base = reply["base_offset"]
                    else:
                        status = {"pending": k.TIMED_OUT, "outcome-unknown": k.TIMED_OUT,
                                  "replaced": k.NOT_LEADER, "not-leader": k.NOT_LEADER,
                                  "invalid": k.STORAGE_ERROR}.get(reply["status"], k.TIMED_OUT)
                        self._expires = 0
                except k.ProtocolError as error:
                    status = error.code
                self.counts[f"produce_{status}"] += 1
                output.append(pack(">ihqq", part, status, base, -1))
            result.append((topic, output))
        return groups(result) + pack(">i", 0)

    async def fetch_partition(self, broker, topic, part, offset, byte_limit):
        k.require((topic, part) == (self.topic, 0), "unknown topic or partition", k.UNKNOWN_TOPIC)
        leader, term, _, synced = await self.metadata()
        k.require(leader == broker and len(synced) >= 2, "wrong or unavailable leader", k.NOT_LEADER)
        k.require(0 <= offset < (1 << 63) - 1, "invalid offset", k.OFFSET_RANGE)
        k.require(byte_limit > 0, "invalid byte limit")
        try:
            reply = await self.nodes[broker].partition.fetch(offset, k.MAX_RECORDS, leader_term=term, synced=synced)
        except IO_ERRORS as error:
            self._expires = 0
            raise k.ProtocolError("backend unavailable", k.NOT_LEADER) from error
        if "status" in reply:
            self._expires = 0
            raise k.ProtocolError("leader changed", k.NOT_LEADER)
        return reply

    async def fetch_reply(self, broker, reader):
        replica, wait, minimum, maximum, isolation = reader.unpack("iiiib")
        rows = grouped(reader, lambda r: r.unpack("iqi"))
        reader.end()
        one = len(rows) == 1 and len(rows[0][1]) == 1
        deadline = monotonic() + min(max(wait, 0) / 1000, 1)
        result = []
        for topic, partitions in rows:
            output = []
            for part, offset, maximum_partition in partitions:
                status, hw, data = 0, -1, b""
                try:
                    k.require(one and replica == -1 and isolation == 0 and wait >= 0 and minimum >= 0,
                              "client read-uncommitted single-partition fetch only")
                    limit = min(maximum, maximum_partition)
                    while True:
                        reply = await self.fetch_partition(broker, topic, part, offset, limit)
                        hw = reply["high_watermark"]
                        k.require(offset <= hw, "past committed high watermark", k.OFFSET_RANGE)
                        data = k.fetch_records(offset, reply["records"], self.crc, limit)
                        if len(data) >= minimum or monotonic() >= deadline:
                            break
                        await asyncio.sleep(min(0.015, max(0, deadline - monotonic())))
                except k.ProtocolError as error:
                    status, data = error.code, b""
                self.counts[f"fetch_{status}"] += 1
                output.append(pack(">ihqqii", part, status, hw, hw, -1, len(data)) + data)
            result.append((topic, output))
        return pack(">i", 0) + groups(result)

    async def offsets_reply(self, broker, reader):
        replica = reader.num("i")
        rows = grouped(reader, lambda r: r.unpack("iq"))
        reader.end()
        result = []
        for topic, partitions in rows:
            output = []
            for part, stamp in partitions:
                status, offset = 0, -1
                try:
                    k.require(replica == -1 and stamp in (-2, -1), "earliest/latest client offsets only")
                    reply = await self.fetch_partition(broker, topic, part, 0, 1)
                    offset = 0 if stamp == -2 else reply["high_watermark"]
                except k.ProtocolError as error:
                    status = error.code
                self.counts[f"offsets_{status}"] += 1
                output.append(pack(">ihqq", part, status, -1, offset))
            result.append((topic, output))
        return groups(result)

    def api_versions(self, version, reader):
        if not 0 <= version <= 4:
            # The Kafka bootstrap fallback is always encoded as ApiVersions v0.
            return pack(">hi", k.UNSUPPORTED_VERSION, 0)
        if version >= 3:
            for _ in range(2):
                text = bytes(reader.take(reader.unsigned() - 1)).decode("utf-8")
                k.require(bool(text), "client software name and version required")
            reader.tags()
        reader.end()
        entries = [pack(">hhh", key, low, high) for key, (low, high) in sorted(APIS.items())]
        if version >= 3:
            return (pack(">h", 0) + k.unsigned(len(entries) + 1) +
                    b"".join(entry + b"\0" for entry in entries) + pack(">iB", 0, 0))
        return pack(">h", 0) + k.array(entries) + (pack(">i", 0) if version >= 1 else b"")

    async def respond(self, broker, data):
        reader = k.Read(data)
        key, version, correlation = reader.unpack("hhi")
        self.counts[f"key_{key}_v{version}"] += 1
        reader.string(nullable=True)
        if key == 18:
            if 3 <= version <= 4:
                reader.tags()
            result = self.api_versions(version, reader)
        else:
            k.require(key in APIS and APIS[key] == (version, version), "API or version not advertised")
            if key == 0:
                result = await self.produce_reply(broker, reader)
            elif key == 1:
                result = await self.fetch_reply(broker, reader)
            elif key == 2:
                result = await self.offsets_reply(broker, reader)
            else:
                result = await self.metadata_reply(reader)
        # ApiVersions is the exception to flexible response headers and always uses v0.
        return pack(">ii", len(result) + 4, correlation) + result

    async def handle(self, broker, reader, writer):
        self.counts["client_connections"] += 1
        try:
            while True:
                async with asyncio.timeout(30):
                    size, = unpack(">i", await reader.readexactly(4))
                    k.require(10 <= size <= k.MAX_FRAME, "invalid Kafka request frame")
                    frame = await reader.readexactly(size)
                writer.write(await self.respond(broker, frame))
                await writer.drain()
        except IO_ERRORS:
            pass
        except (k.ProtocolError, UnicodeError) as error:
            self.trace("rejected_connection", broker=broker, reason=str(error))
        finally:
            writer.close()

    async def serve(self, bind_ports=(0, 0, 0)):
        async with AsyncExitStack() as stack:
            for broker, port in enumerate(bind_ports):
                async def connection(reader, writer, broker=broker):
                    await self.handle(broker, reader, writer)

                listener = await asyncio.start_server(connection, "127.0.0.1", port)
                await stack.enter_async_context(listener)
                self.ports.append(listener.sockets[0].getsockname()[1])
            self.trace("listening", ports=self.ports, versions=APIS)
            # A closed control stdin also terminates the gateway cleanly.
            try:
                await asyncio.to_thread(input)
            except EOFError:
                pass
            finally:
                if self.profile is not None:
                    self.trace("produce_profile", samples=self.profile)
                self.trace("counters", counts=dict(self.counts), channels=[
                    {kind: channel.connections + node.opened[kind] for kind, channel in node.channels.items()}
                    for node in self.nodes
                ])
                for node in self.nodes:
                    node.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raft", required=True, type=int, nargs=3)
    parser.add_argument("--listen", type=int, nargs=3, default=(0, 0, 0))
    parser.add_argument("--topic", required=True)
    parser.add_argument("--cluster-id", required=True)
    parser.add_argument("--crc", type=Path, required=True)
    parser.add_argument("--one-shot", action="store_true")
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    if (len(set(args.raft)) != 3 or not args.topic or len(args.topic) > 249
            or any(not (ch.isascii() and (ch.isalnum() or ch in "._-")) for ch in args.topic)
            or args.topic in (".", "..") or not 1 <= len(args.cluster_id.encode("utf-8")) <= 512):
        parser.error("three distinct backend ports and a valid static topic and cluster ID are required")
    gateway = Gateway(args.raft, args.topic, args.cluster_id, k.load_crc(args.crc.resolve()),
                      persistent=not args.one_shot, profile=args.profile)
    asyncio.run(gateway.serve(args.listen))


if __name__ == "__main__":
    main()

"""Drive the Raft state with either wall-clock TCP or externally scheduled messages."""
import asyncio
from dataclasses import dataclass
from functools import partial
import random
from time import monotonic_ns

from election.voter import MAX_I64, MEMBERS, natural
from raft.wire import Channel, InvalidRequest, MAX_FRAME, read_async, require, wire_message

HEARTBEAT_MS = 40
ELECTION_MIN_MS = 220
ELECTION_MAX_MS = 380
RPC_TIMEOUT = 0.15
FRAME_TIMEOUT = 2


@dataclass(frozen=True)
class Message:
    ticket: int
    peer: int
    body: dict


class Driver:
    def __init__(self, node, send, election_delay):
        self.node = node
        self.send = send
        self.election_delay = election_delay
        self.peers = tuple(peer for peer in MEMBERS if peer != node.id)
        self.now = 0
        self.deadline = 0
        self.due = [0 for _ in MEMBERS]
        self.serial = 0
        self.pending = {}

    def reset_election(self):
        self.deadline = self.now + self.election_delay()

    def epoch(self):
        return self.node.term, self.node.role

    def role_changed(self, before):
        if before != self.epoch():
            self.pending.clear()
            if self.node.role == "leader":
                self.due = [self.now for _ in MEMBERS]
            else:
                self.reset_election()

    def dispatch(self, peer, body):
        self.serial += 1
        message = Message(self.serial, peer, body)
        self.pending[peer] = message
        self.send(message)

    def advance(self, now):
        require(natural(now) and now >= self.now, "tick must advance monotonically")
        self.now = now
        if not self.node.ports:
            return
        if self.node.role == "leader":
            for peer in self.peers:
                if peer not in self.pending and self.due[peer] <= now:
                    self.due[peer] = now + HEARTBEAT_MS
                    self.dispatch(peer, self.node.append_request(peer))
        elif now >= self.deadline and self.node.term < MAX_I64:
            before = self.epoch()
            request = self.node.begin_election()
            self.role_changed(before)
            for peer in self.peers:
                self.dispatch(peer, request)

    def receive(self, request):
        op = request["op"]
        require(op not in ("campaign", "replicate"), "manual scheduling disabled")
        before = self.epoch()
        result = self.node.request(request)
        self.role_changed(before)
        if before == self.epoch() and (
            op == "configure" or op == "vote" and result["granted"]
            or op == "append" and result["status"] in (0, 1)
        ):
            self.reset_election()
        if op in ("submit", "submit_batch") and result["status"] == "accepted":
            self.due = [self.now for _ in MEMBERS]
        return result

    def complete(self, message, reply):
        before = self.epoch()
        current = self.pending.get(message.peer) is message
        if current:
            del self.pending[message.peer]
        if reply is None or self.node.newer_reply(reply):
            self.role_changed(before)
            return
        if not current:
            return
        if message.body["op"] == "vote":
            self.node.vote_reply(message.peer, message.body, reply)
            self.role_changed(before)
            return

        prior_commit = self.node.committed
        result = self.node.append_reply(message.peer, message.body, reply)
        if self.node.committed > prior_commit:
            # Schedule an immediate publication of the new committed frontier.
            self.due = [self.now for _ in MEMBERS]
        elif result["status"] == "retry" or (
            result["status"] == "matched" and result["index"] < len(self.node.log)
        ):
            self.due[message.peer] = self.now


class Replay:
    """The test controls delivery of outbound messages and their completions."""
    def __init__(self, node):
        self.emitted = {}
        self.outbox = []
        self.driver = Driver(node, self.send, lambda: ELECTION_MIN_MS + 60 * node.id)

    def send(self, message):
        self.emitted[message.ticket] = message
        self.outbox.append({"ticket": message.ticket, "peer": message.peer, "body": message.body})

    def request(self, request):
        op = request["op"]
        if op == "tick":
            self.driver.advance(request["now"])
            return {"status": "ticked"}
        if op == "outbound":
            messages, self.outbox = self.outbox, []
            return {"messages": messages}
        if op == "complete":
            ticket, reply = request["ticket"], request["reply"]
            require(natural(ticket) and ticket in self.emitted and (reply is None or type(reply) is dict),
                    "invalid message completion")
            self.driver.complete(self.emitted.pop(ticket), reply)
            return {"status": "completed"}
        return self.driver.receive(request)


async def peer_request(port, request, byte_frames=False):
    reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=MAX_FRAME)
    try:
        writer.write(wire_message(request, byte_frames))
        await writer.drain()
        return await read_async(reader)
    finally:
        writer.close()


async def serve_tcp(node, port, mode, byte_frames, persistent=True):
    loop = asyncio.get_running_loop()
    fatal = loop.create_future()
    outbound = set()
    peer_channels = {}
    one_shot_peer_attempts = 0
    driver = None
    kick, changed = asyncio.Event(), asyncio.Event()

    def notify(before):
        nonlocal changed
        if node.revision != before:
            changed.set()
            changed = asyncio.Event()

    def fail(error):
        if not fatal.done():
            fatal.set_exception(error)

    async def deliver(message):
        nonlocal one_shot_peer_attempts
        try:
            try:
                port = node.ports[message.peer]
                if persistent:
                    channel = peer_channels.get(port)
                    if channel is None:
                        channel = peer_channels[port] = Channel(port, byte_frames)
                    rpc = channel.call(message.body)
                else:
                    one_shot_peer_attempts += 1
                    rpc = peer_request(port, message.body, byte_frames)
                reply = await asyncio.wait_for(rpc, RPC_TIMEOUT)
            except (OSError, TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, InvalidRequest):
                reply = None
            if not fatal.done():
                before = node.revision
                driver.complete(message, reply)
                notify(before)
                kick.set()
        except Exception as error:
            fail(error)

    def send(message):
        task = asyncio.create_task(deliver(message))
        outbound.add(task)
        task.add_done_callback(outbound.discard)

    if mode == "live":
        random_delay = partial(random.randint, ELECTION_MIN_MS, ELECTION_MAX_MS)
        driver = Driver(node, send, random_delay)
        driver.advance(monotonic_ns() // 1_000_000)
        request = driver.receive
    elif mode == "replay":
        request = Replay(node).request
    else:
        request = node.request

    async def handle(reader, writer):
        try:
            while True:
                try:
                    received = await asyncio.wait_for(read_async(reader), 30)
                except (OSError, TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, InvalidRequest):
                    return
                if fatal.done():
                    return
                try:
                    before = node.revision
                    reply = request(received)
                    if received["op"] == "metrics":
                        reply["peer_connections"] = one_shot_peer_attempts + sum(
                            channel.connections for channel in peer_channels.values()
                        )
                    notify(before)
                    if mode == "live" and received["op"] in ("submit", "submit_batch"):
                        kick.set()
                    if mode == "live" and received["op"] == "await_batch" and reply["status"] == "pending":
                        try:
                            async with asyncio.timeout(FRAME_TIMEOUT):
                                while not fatal.done() and reply["status"] == "pending":
                                    await changed.wait()
                                    reply = request(received)
                        except TimeoutError:
                            pass
                    if fatal.done():
                        return
                    frame = wire_message(reply, byte_frames)
                except (InvalidRequest, KeyError) as error:
                    frame = wire_message({"status": "invalid", "reason": str(error)})
                except Exception as error:
                    fail(error)
                    return
                writer.write(frame)
                try:
                    await asyncio.wait_for(writer.drain(), FRAME_TIMEOUT)
                except (OSError, TimeoutError):
                    return
        finally:
            writer.close()

    async def pump():
        try:
            while not fatal.done():
                # TCP I/O yields to handlers. All Raft transitions run on this event loop.
                kick.clear()
                driver.advance(monotonic_ns() // 1_000_000)
                try:
                    async with asyncio.timeout(0.004):
                        await kick.wait()
                except TimeoutError:
                    pass
        except Exception as error:
            fail(error)

    server = await asyncio.start_server(handle, "127.0.0.1", port, limit=MAX_FRAME, reuse_address=True)
    async with server:
        print(server.sockets[0].getsockname()[1], flush=True)
        ticker = asyncio.create_task(pump()) if mode == "live" else None
        try:
            await fatal
        finally:
            if ticker is not None:
                ticker.cancel()
            for task in outbound:
                task.cancel()
            for channel in peer_channels.values():
                channel.close()

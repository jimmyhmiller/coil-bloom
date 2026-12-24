"""Socket driver for the native Bloom stream buffer fixture."""

import contextlib
import pathlib
import random
import socket
import struct
import sys
import time

CLIENT_CAP = 278528
PEER_CAP = 278528
BASE = 8192


def socket_at(port):
    return socket.create_connection(("127.0.0.1", port), timeout=8)


def wait_usage(log, usage):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        usage_events = [
            int(fields[3])
            for line in log.read_text().splitlines()
            if len(fields := line.split()) == 4
            and fields[0] == "stream-buffer"
            and fields[3].isdigit()
        ]
        if usage_events and usage_events[-1] == usage:
            return
        time.sleep(0.01)
    raise AssertionError(f"Expected shared usage {usage}, observed {usage_events}")


def crc32c(body):
    result = 0xFFFFFFFF
    for byte in body:
        result ^= byte
        for _ in range(8):
            result = (result >> 1) ^ (0x82F63B78 if result & 1 else 0)
    return result ^ 0xFFFFFFFF


def send_frame(connection, body):
    connection.sendall(struct.pack("!I", len(body)) + body)
    with connection.makefile("rb") as reader:
        reply = reader.read(8)
    assert reply == struct.pack("!II", len(body), crc32c(body)), reply


def closed(connection):
    try:
        assert connection.recv(1) == b""
    except ConnectionResetError:
        pass


def main(client, peer, log):
    rand = random.Random(335)
    large = bytes(rand.randrange(256) for _ in range(CLIENT_CAP - 4))
    with socket_at(client) as first, socket_at(client) as second:
        send_frame(first, large[:262144])
        wait_usage(log, 0)
        send_frame(second, large)
        wait_usage(log, 0)
        send_frame(second, b"small after near-cap frame")
        second.sendall(struct.pack("!I", CLIENT_CAP - 3))
        closed(second)
    print("Client accepted 262,148- and 278,528-byte framed messages, then rejected 278,529")

    # A complete frame and the following prefix can share one expanded buffer.
    # Each incomplete frame gets its own deadline, even if the lease stays live.
    with socket_at(client) as queued:
        first_body = large[:65536]
        first = struct.pack("!I", len(first_body)) + first_body
        second = struct.pack("!I", len(large)) + large
        queued.sendall(first[:BASE])
        wait_usage(log, CLIENT_CAP)
        releases = log.read_text().count("stream-buffer release")
        started = time.monotonic()
        with queued.makefile("rb") as replies:
            time.sleep(2.5)
            queued.sendall(first[BASE:] + second[:2 * BASE])
            assert replies.read(8) == struct.pack("!II", len(first_body), crc32c(first_body))
            assert log.read_text().count("stream-buffer release") == releases
            time.sleep(max(0, started + 5.5 - time.monotonic()))
            queued.sendall(second[2 * BASE:])
            assert replies.read(8) == struct.pack("!II", len(large), crc32c(large))
        wait_usage(log, 0)
    print("A queued wide frame survived past the previous frame's ingress deadline")

    prefix = struct.pack("!I", CLIENT_CAP - 4) + large[: BASE - 4]
    with contextlib.ExitStack() as stack:
        client_a, client_b = (stack.enter_context(socket_at(client)) for _ in range(2))
        client_a.sendall(prefix)
        wait_usage(log, CLIENT_CAP)
        client_b.sendall(prefix)
        wait_usage(log, 2 * CLIENT_CAP)
        peer_a = stack.enter_context(socket_at(peer))
        peer_a.sendall(struct.pack("!I", PEER_CAP) + b"incomplete")
        peer_b = stack.enter_context(socket_at(peer))
        peer_b.sendall(struct.pack("!I", PEER_CAP) + b"incomplete")
        held = 2 * CLIENT_CAP + 2 * (PEER_CAP + 4)
        wait_usage(log, held)
        with socket_at(client) as denied:
            denied.sendall(prefix)
            closed(denied)
        with socket_at(peer) as denied:
            denied.sendall(struct.pack("!I", PEER_CAP))
            closed(denied)
        with socket_at(client) as small:
            send_frame(small, b"small while the shared budget is full")
        wait_usage(log, held)
        client_a.close()
        wait_usage(log, held - CLIENT_CAP)
        closed(peer_a)
        closed(peer_b)
        wait_usage(log, CLIENT_CAP)
        closed(client_b)
        wait_usage(log, 0)
    print("Four connections held 1,114,120 shared bytes. Further large frames were refused; small requests continued")

    with socket_at(peer) as denied:
        denied.sendall(struct.pack("!I", PEER_CAP + 1))
        closed(denied)
    wait_usage(log, 0)
    with socket_at(client) as recovered:
        send_frame(recovered, large)
    wait_usage(log, 0)
    print("Disconnects and absolute deadlines reclaimed all shared bytes; an over-cap peer prefix was rejected")


if __name__ == "__main__":
    main(int(sys.argv[1]), int(sys.argv[2]), pathlib.Path(sys.argv[3]))

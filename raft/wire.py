"""Shared JSON frame encoding for TCP peers and clients."""
import base64
import binascii
import json
import socket

from raft import byte_wire

MAX_FRAME = 262144
SOCKET_TIMEOUT = 2


class InvalidRequest(ValueError):
    pass


def require(valid, field):
    if not valid:
        raise InvalidRequest(field)


def bytes_json(value):
    if isinstance(value, bytes):
        return {"$bytes": base64.b64encode(value).decode("ascii")}
    raise TypeError(f"cannot serialize {type(value).__name__}")


def decode_bytes(obj):
    if obj.keys() == {"$bytes"}:
        return base64.b64decode(obj["$bytes"], validate=True)
    return obj


def decode_message(data):
    require(len(data) <= MAX_FRAME and data.endswith(b"\n"), "incomplete or oversized frame")
    try:
        result = json.loads(data, object_hook=decode_bytes)
    except (ValueError, TypeError, UnicodeError, binascii.Error) as error:
        raise InvalidRequest("invalid JSON") from error
    require(type(result) is dict, "message must be an object")
    return result


def wire_message(msg, byte_frames=False):
    if byte_frames:
        frame = byte_wire.encode(msg)
        if frame is not None:
            require(len(frame) <= MAX_FRAME, "binary frame too large")
            return frame
    return json.dumps(msg, separators=(",", ":"), default=bytes_json).encode("ascii") + b"\n"


def binary_header(header):
    require(len(header) == byte_wire.OUTER.size, "truncated binary header")
    kind, size = byte_wire.OUTER.unpack(header)
    require(size <= MAX_FRAME - byte_wire.OUTER.size - 1, "oversized binary frame")
    return kind, size


def decode_binary(kind, payload, size):
    require(len(payload) == size, "truncated binary message")
    try:
        return byte_wire.decode(kind, payload)
    except ValueError as error:
        raise InvalidRequest(str(error)) from error


def read_message(sock):
    with sock.makefile("rb") as stream:
        lead = stream.read(1)
        if lead == b"\0":
            kind, size = binary_header(stream.read(byte_wire.OUTER.size))
            return decode_binary(kind, stream.read(size), size)
        return decode_message(lead + stream.readline(MAX_FRAME))


async def read_async(reader):
    lead = await reader.readexactly(1)
    if lead == b"\0":
        kind, size = binary_header(await reader.readexactly(byte_wire.OUTER.size))
        return decode_binary(kind, await reader.readexactly(size), size)
    return decode_message(lead + await reader.readuntil(b"\n"))


def exchange(port, msg, timeout=SOCKET_TIMEOUT, byte_frames=False):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(wire_message(msg, byte_frames))
        return read_message(sock)


class Channel:
    """Serialize requests on a reusable TCP stream. Never resend an ambiguous write."""

    def __init__(self, port, byte_frames=True):
        import asyncio

        self.port, self.byte_frames = port, byte_frames
        self.reader = self.writer = None
        self.lock = asyncio.Lock()
        self.connections = 0

    def close(self):
        if self.writer is not None:
            self.writer.close()
        self.reader = self.writer = None

    async def call(self, request):
        import asyncio

        async with self.lock:
            try:
                if self.writer is None or self.writer.is_closing() or self.reader.at_eof():
                    self.close()
                    self.reader, self.writer = await asyncio.open_connection(
                        "127.0.0.1", self.port, limit=MAX_FRAME
                    )
                    self.connections += 1
                self.writer.write(wire_message(request, self.byte_frames))
                await self.writer.drain()
                return await read_async(self.reader)
            except (Exception, asyncio.CancelledError):
                self.close()
                raise

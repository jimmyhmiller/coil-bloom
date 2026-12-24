"""Opaque-record wire framing. Control and numeric legacy RPCs can use JSON."""
from struct import Struct

OUTER = Struct("!BI")
APPEND = Struct("!QQQQB")
FETCH_PREFIX = Struct("!QQ")
SIZE = Struct("!H")
RECORD = Struct("!QH")
INTEGER = Struct("!q")

SUBMIT, REPLICA, FETCH = 1, 2, 3
BYTE_LIMIT = 1036
BATCH_LIMIT = 64


def pack_entries(entries):
    parts = []
    for term, value in entries:
        if isinstance(value, bytes):
            parts.extend((RECORD.pack(term, len(value)), value))
        else:
            parts.append(RECORD.pack(term, 0) + INTEGER.pack(value))
    return parts


def encode(message):
    entries = message.get("entries", ())
    if message.get("op") == "submit_batch" and all(isinstance(v, bytes) for v in message["records"]):
        kind = SUBMIT
        parts = [chunk for value in message["records"] for chunk in (SIZE.pack(len(value)), value)]
    elif entries and any(isinstance(value, bytes) for _, value in entries):
        if message.get("op") == "append":
            kind = REPLICA
            parts = [APPEND.pack(message["term"], message["prev"], message["prev_term"],
                                 message["commit"], message["leader"])]
        elif "index" in message:
            kind = FETCH
            parts = [FETCH_PREFIX.pack(message["index"], message["high_watermark"])]
        else:
            return None
        parts.extend(pack_entries(entries))
    else:
        return None
    return b"".join([b"\0", OUTER.pack(kind, sum(map(len, parts))), *parts])


class Cursor:
    def __init__(self, payload):
        self.payload = payload
        self.at = 0

    def take(self, count):
        end = self.at + count
        if end > len(self.payload):
            raise ValueError("truncated binary frame")
        data = self.payload[self.at:end]
        self.at = end
        return data

    def unpack(self, layout):
        end = self.at + layout.size
        if end > len(self.payload):
            raise ValueError("truncated binary fields")
        data = layout.unpack_from(self.payload, self.at)
        self.at = end
        return data

    def records(self, entry):
        result = []
        while self.at < len(self.payload):
            if len(result) == BATCH_LIMIT:
                raise ValueError("oversized binary batch")
            if entry:
                term, length = self.unpack(RECORD)
                if length > BYTE_LIMIT:
                    raise ValueError("invalid binary entry size")
                result.append([term, self.take(length) if length else self.unpack(INTEGER)[0]])
            else:
                length, = self.unpack(SIZE)
                if not 1 <= length <= BYTE_LIMIT:
                    raise ValueError("invalid binary record size")
                result.append(self.take(length))
        return result


def decode(kind, payload):
    cursor = Cursor(payload)
    if kind == SUBMIT:
        return {"op": "submit_batch", "records": cursor.records(False)}
    if kind == REPLICA:
        term, prev, prev_term, commit, leader = cursor.unpack(APPEND)
        return {"op": "append", "term": term, "prev": prev, "prev_term": prev_term,
                "commit": commit, "leader": leader, "entries": cursor.records(True)}
    if kind == FETCH:
        index, high_watermark = cursor.unpack(FETCH_PREFIX)
        return {"index": index, "high_watermark": high_watermark, "entries": cursor.records(True)}
    raise ValueError("binary frame type")

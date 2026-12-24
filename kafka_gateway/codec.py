"""Bounded primitives for the Kafka 4.0 classic wire envelope and magic-2 batches."""
from ctypes import CDLL, c_char_p, c_size_t, c_uint32
from struct import Struct, pack
from functools import cache

# Kafka protocol errors.
OFFSET_RANGE, CORRUPT, UNKNOWN_TOPIC, NO_LEADER, NOT_LEADER = 1, 2, 3, 5, 6
TIMED_OUT, TOO_LARGE, INSUFFICIENT_REPLICAS, BAD_ACKS, UNSUPPORTED_VERSION = 7, 10, 19, 21, 35
INVALID_REQUEST, STORAGE_ERROR, OUT_OF_ORDER, INVALID_TIMESTAMP = 42, 56, 45, 32
UNSUPPORTED_COMPRESSION, INVALID_RECORD = 76, 87

MAX_VALUE = 1024
MAX_RECORDS = 64
MAX_FRAME = 1 << 20

# base offset, batch length, epoch, magic, CRC, attrs, last delta, timestamps, producer state, count
BATCH = Struct(">qiibIhiqqqhii")
ENVELOPE = Struct(">4sq")
MARKER = b"KBR2"


class ProtocolError(ValueError):
    def __init__(self, detail, code=INVALID_REQUEST):
        super().__init__(detail)
        self.code = code


def require(test, detail, code=INVALID_REQUEST):
    if not test:
        raise ProtocolError(detail, code)


@cache
def layout(fmt):
    return Struct(">" + fmt)


class Read:
    def __init__(self, data):
        self.data, self.at = memoryview(data), 0

    def take(self, size):
        require(0 <= size <= self.remaining, "truncated or invalid field")
        start = self.at
        self.at += size
        return self.data[start:self.at]

    @property
    def remaining(self):
        return len(self.data) - self.at

    def unpack(self, fmt):
        spec = layout(fmt)
        return spec.unpack(self.take(spec.size))

    def num(self, fmt):
        return self.unpack(fmt)[0]

    def string(self, nullable=False):
        size = self.num("h")
        if nullable and size == -1:
            return None
        return bytes(self.take(size)).decode("utf-8")

    def count(self, nullable=False):
        count = self.num("i")
        if nullable and count == -1:
            return None
        require(0 <= count <= 64, "array exceeds configured bound")
        return count

    def unsigned(self, width=32):
        value = 0
        for shift in range(0, width, 7):
            part = self.num("B")
            value |= (part & 127) << shift
            if part < 128:
                require(value < 1 << width, "varint overflow")
                return value
        raise ProtocolError("overlong varint")

    def signed(self, width=32):
        value = self.unsigned(width)
        return (value >> 1) ^ -(value & 1)

    def tags(self):
        count = self.unsigned()
        require(count <= 64, "too many tagged fields")
        previous = -1
        for _ in range(count):
            tag = self.unsigned()
            require(tag > previous, "unordered tagged fields")
            previous = tag
            self.take(self.unsigned())

    def end(self):
        require(not self.remaining, "trailing bytes")


def string(value):
    if value is None:
        return pack(">h", -1)
    data = value.encode("utf-8")
    return pack(">h", len(data)) + data


def array(items):
    return pack(">i", len(items)) + b"".join(items)


def unsigned(value):
    data = bytearray()
    while value >= 128:
        data.append(128 | (value & 127))
        value >>= 7
    data.append(value)
    return bytes(data)


def signed(value):
    return unsigned((value << 1) if value >= 0 else (-value << 1) - 1)


def load_crc(path):
    function = CDLL(str(path)).bloom_crc32c
    function.argtypes = [c_char_p, c_size_t]
    function.restype = c_uint32

    def checksum(data):
        return function(bytes(data), len(data))

    if checksum(b"123456789") != 0xe3069283:
        raise RuntimeError("CRC32C self-check")
    return checksum


def produce_records(data, crc):
    stream = Read(data)
    values = []
    while stream.remaining:
        head = stream.take(12)
        base, batch_length = Struct(">qi").unpack(head)
        require(base == 0 and batch_length >= BATCH.size - 12, "invalid produce batch", INVALID_RECORD)
        batch = head.tobytes() + stream.take(batch_length)
        (_, _, epoch, magic, checksum, attrs, delta, first, latest,
         producer, producer_epoch, sequence, count) = BATCH.unpack_from(batch)
        require(magic == 2 and epoch == -1, "magic-2 client batch required", INVALID_RECORD)
        require(crc(memoryview(batch)[21:]) == checksum, "batch CRC32C", CORRUPT)
        require(attrs & 7 == 0, "compression is disabled", UNSUPPORTED_COMPRESSION)
        require(attrs == 0 and (producer, producer_epoch, sequence) == (-1, -1, -1),
                "nontransactional non-idempotent CreateTime data only", INVALID_RECORD)
        require(0 < count <= MAX_RECORDS - len(values) and delta == count - 1,
                "invalid or oversized record count", TOO_LARGE)
        payloads = Read(memoryview(batch)[BATCH.size:])
        times = []
        for offset in range(count):
            value = Read(payloads.take(payloads.signed()))
            require(value.num("b") == 0, "unsupported record attributes", INVALID_RECORD)
            timestamp = first + value.signed(64)
            require(0 <= timestamp < 1 << 63, "invalid CreateTime", INVALID_TIMESTAMP)
            require(value.signed() == offset and value.signed() == -1,
                    "sequential unkeyed records only", INVALID_RECORD)
            size = value.signed()
            require(1 <= size <= MAX_VALUE, "null, empty or oversized value", TOO_LARGE)
            raw = value.take(size)
            require(value.signed() == 0, "headers are unsupported", INVALID_RECORD)
            value.end()
            values.append(ENVELOPE.pack(MARKER, timestamp) + raw)
            times.append(timestamp)
        require(times[0] == first and max(times) == latest, "inconsistent batch timestamps", INVALID_TIMESTAMP)
        payloads.end()
    require(values, "empty produce batch", INVALID_RECORD)
    return values


def fetch_records(offset, records, crc, max_bytes):
    if not records:
        return b""
    first = None
    latest = -1
    parts, size = [], BATCH.size
    for record in records:
        require(isinstance(record, bytes) and ENVELOPE.size < len(record) <= ENVELOPE.size + MAX_VALUE,
                "invalid stored gateway record", STORAGE_ERROR)
        marker, timestamp = ENVELOPE.unpack_from(record)
        require(marker == MARKER and timestamp >= 0, "invalid stored gateway record", STORAGE_ERROR)
        if first is None:
            first = timestamp
        raw = record[ENVELOPE.size:]
        body = (b"\0" + signed(timestamp - first) + signed(len(parts)) + signed(-1)
                + signed(len(raw)) + raw + signed(0))
        item = signed(len(body)) + body
        if parts and size + len(item) > max_bytes:
            break
        parts.append(item)
        size += len(item)
        latest = max(latest, timestamp)
    payload = b"".join(parts)
    # Fetched batches can span Raft terms, so omit the optional per-batch Kafka epoch.
    header = BATCH.pack(offset, size - 12, -1, 2, 0, 0, len(parts) - 1,
                        first, latest, -1, -1, -1, len(parts))
    body = header[21:] + payload
    return header[:17] + pack(">I", crc(body)) + body

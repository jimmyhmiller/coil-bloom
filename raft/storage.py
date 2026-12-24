"""Local checksummed log and native Coil bindings for the staged Raft node."""
from ctypes import CDLL, POINTER, Structure, c_char_p, c_int32, c_int64
import os
from pathlib import Path
import struct
import zlib

from election.voter import NONE, persist

MAX_LOG = 131_072
MAX_PAYLOAD = 1036
ENTRY = struct.Struct("<qq")
FRAME = struct.Struct("<qqI")


class Entry(Structure):
    _fields_ = [("term", c_int64), ("value", c_int64)]


class AppendPlan(Structure):
    _fields_ = [(name, c_int64) for name in ("status", "keep", "skip", "matched", "commit")]


class Core:
    def __init__(self, path):
        self.bound_log = None
        self.native_log = None
        self.lib = CDLL(str(Path(path).resolve()))
        self.lib.decide_append.argtypes = [
            c_int64, c_int64, POINTER(Entry), c_int64, c_int64, c_int64,
            POINTER(Entry), c_int64, c_int64, c_int64,
        ]
        self.lib.decide_append.restype = AppendPlan
        self.lib.commit_index.argtypes = [POINTER(Entry), *([c_int64] * 6)]
        self.lib.commit_index.restype = c_int64
        self.lib.write_log.argtypes = [c_int32, c_char_p, c_int64, c_int64]
        self.lib.write_log.restype = c_int64

    def bind_log(self, log):
        self.bound_log = log
        self.native_log = (Entry * MAX_LOG)()
        self.update_log(0)

    def update_log(self, keep):
        for at in range(keep, len(self.bound_log)):
            self.native_log[at].term = self.bound_log[at][0]

    def entries(self, log):
        if log is self.bound_log:
            return self.native_log
        return (Entry * len(log))(*(Entry(term, 0) for term, _ in log))

    def plan(self, term, incoming_term, log, prev, prev_term, incoming, committed, leader_commit):
        # The native planner compares only entries at the same index. Provide their
        # exact equality as a token so there is no hash collision in log matching.
        projected = (Entry * len(incoming))(*(
            Entry(term, int(prev + i < len(log) and value != log[prev + i][1]))
            for i, (term, value) in enumerate(incoming)
        ))
        return self.lib.decide_append(
            term, incoming_term, self.entries(log), len(log), prev, prev_term,
            projected, len(incoming), committed, leader_commit,
        )

    def frontier(self, log, term, committed, matched):
        return self.lib.commit_index(self.entries(log), len(log), term, committed, *matched)


def bootstrap(directory):
    directory.mkdir()
    with (directory / "raft.log").open("xb") as log:
        os.fsync(log.fileno())
    # This also syncs the new directory entries before the first server starts.
    persist(directory / "hard-state.json", 0, NONE)
    parent = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


def recover(file, term):
    if os.fstat(file.fileno()).st_size > MAX_LOG * (FRAME.size + MAX_PAYLOAD):
        raise ValueError("log exceeds configured capacity")
    log, offsets = [], [0]
    previous = 0
    while header := file.read(FRAME.size):
        if len(header) != FRAME.size or len(log) == MAX_LOG:
            raise ValueError("incomplete log frame or excess records")
        stored_term, word, checksum = FRAME.unpack(header)
        entry_term = abs(stored_term)
        if not 0 < entry_term <= term or entry_term < previous:
            raise ValueError("invalid log term")
        if stored_term < 0:
            if not 1 <= word <= MAX_PAYLOAD:
                raise ValueError("invalid payload length")
            value = file.read(word)
            if len(value) != word:
                raise ValueError("incomplete log payload")
        else:
            value = word
        expected = zlib.crc32(header[:ENTRY.size])
        if stored_term < 0:
            expected = zlib.crc32(value, expected)
        if expected != checksum:
            raise ValueError("invalid log checksum")
        log.append((entry_term, value))
        offsets.append(file.tell())
        previous = entry_term
    return log, offsets


def encode_entry(term, value):
    if isinstance(value, bytes):
        header = ENTRY.pack(-term, len(value))
        return FRAME.pack(-term, len(value), zlib.crc32(value, zlib.crc32(header))) + value
    return FRAME.pack(term, value, zlib.crc32(ENTRY.pack(term, value)))


def replace_suffix(file, core, offsets, keep, suffix):
    offset = offsets[keep]
    frames = [encode_entry(term, value) for term, value in suffix]
    if keep < len(offsets) - 1:
        os.ftruncate(file.fileno(), offset)
    payload = b"".join(frames)
    if payload:
        code = core.lib.write_log(file.fileno(), payload, len(payload), offset)
        if code:
            raise OSError(code, "Coil segment write failed")
    os.fsync(file.fileno())
    del offsets[keep + 1:]
    for frame in frames:
        offsets.append(offsets[-1] + len(frame))

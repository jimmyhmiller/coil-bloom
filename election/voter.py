"""Localhost RequestVote prototype with process-independent hard state."""
import argparse
from ctypes import CDLL, Structure, c_int64
import fcntl
import json
import os
from pathlib import Path
import socket
import tempfile

NONE = -1
MEMBERS = range(3)
MAX_I64 = (1 << 63) - 1


class Decision(Structure):
    _fields_ = [("term", c_int64), ("voted_for", c_int64), ("granted", c_int64)]


def load_vote(library):
    vote = CDLL(str(Path(library).resolve())).decide_vote
    vote.argtypes = [c_int64] * 8
    vote.restype = Decision
    return vote


def natural(value):
    return type(value) is int and 0 <= value <= MAX_I64


def hard_state(path):
    saved = json.loads(path.read_text())
    if (
        type(saved) is not list or len(saved) != 2 or not natural(saved[0])
        or type(saved[1]) is not int or saved[1] not in (NONE, *MEMBERS)
        or (saved[0] == 0 and saved[1] != NONE)
    ):
        raise ValueError("invalid hard state")
    return tuple(saved)


def persist(path, term, voted_for):
    fd, staging = tempfile.mkstemp(prefix="hard-state-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(f"[{term},{voted_for}]\n".encode("ascii"))
            output.flush()
            os.fsync(output.fileno())
        os.replace(staging, path)
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        Path(staging).unlink(missing_ok=True)


def parse_request(data):
    try:
        fields = json.loads(data)
    except (ValueError, UnicodeError):
        return None
    if type(fields) is not list or len(fields) != 4 or not all(map(natural, fields)):
        return None
    term, candidate, last_term, last_index = fields
    if term == 0 or candidate not in MEMBERS or last_term > term:
        return None
    if (last_term == 0) != (last_index == 0):
        return None
    return fields


def serve(library, directory, local_term, local_index, exit_after_persist):
    vote = load_vote(library)
    path = directory / "hard-state.json"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as listener, (directory / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = hard_state(path)
        if not (
            natural(local_term) and natural(local_index) and local_term <= state[0]
            and (local_term == 0) == (local_index == 0)
        ):
            raise ValueError("invalid supplied log tail")
        listener.bind(("127.0.0.1", 0))
        print(listener.getsockname()[1], flush=True)
        while True:
            packet, author = listener.recvfrom(1024)
            request = parse_request(packet)
            if request is None:
                continue
            result = vote(*state, *request, local_term, local_index)
            changed = (result.term, result.voted_for)
            if changed != state:
                persist(path, *changed)
                state = changed
                if exit_after_persist:
                    os._exit(86)
            listener.sendto(json.dumps([result.term, result.granted]).encode("ascii"), author)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library")
    parser.add_argument("directory", type=Path)
    parser.add_argument("local_term", type=int)
    parser.add_argument("local_index", type=int)
    parser.add_argument("--exit-after-persist", action="store_true")
    args = parser.parse_args()
    serve(args.library, args.directory, args.local_term, args.local_index, args.exit_after_persist)


if __name__ == "__main__":
    main()

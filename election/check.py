"""Exercise the compiled vote kernel and three separately hosted local voters."""
from contextlib import ExitStack, contextmanager
from itertools import product
import json
from pathlib import Path
import select
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory

from voter import load_vote, MAX_I64, MEMBERS, NONE, persist

ENTRY = Path(__file__).with_name("voter.py")


def reference(state, request, candidate_tail, local_tail):
    term, prior = state
    request_term, candidate = request
    if request_term < term:
        return term, prior, 0
    if request_term != term:
        prior = NONE
    if candidate_tail >= local_tail and prior in (NONE, candidate):
        return request_term, candidate, 1
    return request_term, prior, 0


def check_decisions(library):
    decide = load_vote(library)
    comparisons = (
        (0, 0), (0, 1), (1, 0), (1, 1), (MAX_I64 - 1, MAX_I64),
        (MAX_I64, MAX_I64 - 1), (MAX_I64, MAX_I64),
    )
    checked = 0
    for ((term, req), prior, candidate, (a, b), (i, j)) in product(
        comparisons, (NONE, *MEMBERS), MEMBERS, comparisons, comparisons
    ):
        result = decide(term, prior, req, candidate, a, i, b, j)
        actual = result.term, result.voted_for, result.granted
        expected = reference((term, prior), (req, candidate), (a, i), (b, j))
        if actual != expected:
            raise AssertionError((term, prior, req, candidate, a, i, b, j, actual, expected))
        checked += 1
    return checked


@contextmanager
def node(library, directory, *options):
    args = [sys.executable, ENTRY, library, directory, "1", "5", *options]
    with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as process:
        try:
            if not select.select([process.stdout], [], [], 5)[0]:
                raise RuntimeError("voter did not report a port")
            port = int(process.stdout.readline())
            yield process, ("127.0.0.1", port)
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)


def request(address, *fields):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
        client.settimeout(0.6)
        client.connect(address)
        client.send(json.dumps(fields).encode("ascii"))
        return json.loads(client.recv(128))


def check_network(library):
    with TemporaryDirectory() as tmp:
        voters = [Path(tmp) / str(i) for i in MEMBERS]
        for directory in voters:
            directory.mkdir()
            persist(directory / "hard-state.json", 1, NONE)
        with ExitStack() as active:
            first = active.enter_context(node(library, voters[0]))
            second = active.enter_context(node(library, voters[1]))
            third = active.enter_context(node(library, voters[2]))
            assert request(first[1], 2, 0, 1, 4) == [2, 0]  # Stale log advances term only.
            assert request(first[1], 1, 0, 1, 5) == [2, 0]
            assert request(first[1], 2, 0, 1, 5) == [2, 1]
            assert request(second[1], 2, 0, 1, 5) == [2, 1]
            assert request(second[1], 2, 1, 1, 5) == [2, 0]
            assert request(third[1], 2, 1, 1, 5) == [2, 1]

        with node(library, voters[0]) as restarted:
            assert request(restarted[1], 2, 1, 1, 5) == [2, 0]
            assert request(restarted[1], 2, 0, 1, 5) == [2, 1]

        with node(library, voters[0], "--exit-after-persist") as crashing:
            try:
                request(crashing[1], 3, 2, 1, 5)
            except (socket.timeout, ConnectionRefusedError):
                pass
            else:
                raise AssertionError("voter responded after the injected crash")
            assert crashing[0].wait(timeout=5) == 86

        with node(library, voters[0]) as restarted:
            assert request(restarted[1], 3, 1, 1, 5) == [3, 0]
            assert request(restarted[1], 3, 2, 1, 5) == [3, 1]

        missing = voters[0] / "hard-state.json"
        missing.unlink()
        failed = subprocess.run(
            [sys.executable, ENTRY, library, voters[0], "1", "5"], capture_output=True, timeout=5
        )
        assert failed.returncode and b"FileNotFoundError" in failed.stderr and not failed.stdout


if __name__ == "__main__":
    lib = sys.argv[1]
    count = check_decisions(lib)
    check_network(lib)
    print(f"{count} native vote comparisons, three localhost voters, and process crash/restart passed")

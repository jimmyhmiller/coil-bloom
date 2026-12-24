"""Drive the native RequestVote binary over TCP, then inspect its real hard state."""
import argparse
from contextlib import contextmanager
import json
import math
from pathlib import Path
import platform
import resource
import select
from shutil import copyfile
import socket
from struct import pack, unpack
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

HERE = Path(__file__).resolve().parent
STATE = "hard-state.bin"


@contextmanager
def run(binary, disk, tail, role=None):
    command = [binary, "1", *map(str, tail)]
    if role is not None:
        command.append(str(role))
    with subprocess.Popen(command, cwd=disk, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as node:
        try:
            if not select.select([node.stdout], [], [], 4)[0]:
                raise TimeoutError("native node did not listen")
            line = node.stdout.readline()
            if not line:
                raise RuntimeError(f"native node exited {node.poll()}: {node.stderr.read()!r}")
            yield node, int(line)
        finally:
            if node.poll() is None:
                node.kill()
            node.wait(timeout=4)


def provision(disk, hard):
    (disk / STATE).write_bytes(pack(">2q", *hard))


def vote(port, fields):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as conn:
        conn.sendall(pack(">4q", *fields))
        with conn.makefile("rb") as stream:
            raw = stream.read(24)
    return list(unpack(">3q", raw)) if raw else None


def act(node, port, disk, step):
    result = {**step, "reply": vote(port, step["request"]),
              "disk": list(unpack(">2q", (disk / STATE).read_bytes()))}
    if "exit" in step:
        result["exit"] = node.wait(timeout=4)
    if step != result:
        raise AssertionError(f"{step!r} != {result!r}")
    return result


def replay(binaries):
    node, seeded, crash = binaries
    schedule = json.loads((HERE / "schedule.json").read_text())
    tail = schedule["tail"]
    evidence = {"tail": tail, "boot_term_vote": schedule["boot_term_vote"],
                "initial_role": schedule["initial_role"], "steps": []}
    with TemporaryDirectory(prefix="coil-native-votes-") as dirname:
        disk = Path(dirname)
        provision(disk, schedule["boot_term_vote"])
        with run(seeded, disk, tail, schedule["initial_role"]) as (process, port):
            for step in schedule["steps"]:
                evidence["steps"].append(act(process, port, disk, step))
        # Fixture exit occurs after file and directory sync and before the guest sees
        # the synthetic completion. The old TCP request receives no reply.
        with run(crash, disk, tail, 1) as (process, port):
            evidence["steps"].append(act(process, port, disk, schedule["crash"]))
        with run(node, disk, tail) as (process, port):
            for step in schedule["recovery"]:
                evidence["steps"].append(act(process, port, disk, step))
            (disk / "hard-state.next").mkdir()
            evidence["steps"].append(act(process, port, disk, schedule["storage_failure"]))
    return evidence


def check_mutation(out, coil):
    project = out / "native-mutation-package"
    project.mkdir()
    manifest = (HERE / "Coil.toml").read_text()
    for relative in ("..", "../../lang-kit"):
        manifest = manifest.replace(f'path = "{relative}"', "path = " + json.dumps(str((HERE / relative).resolve())))
    (project / "Coil.toml").write_text(manifest)
    for source in HERE.glob("*.coil"):
        copyfile(source, project / source.name)
    copyfile(HERE / "flow.syntax", project / "flow.syntax")
    rules = (HERE / "vote.flow").read_text()
    premise = ", synced(q, n, t, v)."
    if rules.count(premise) != 1:
        raise AssertionError("expected one completion premise")
    (project / "vote.flow").write_text(rules.replace(premise, "."))
    binary = out / "native-mutant"
    subprocess.run([coil, "build", "node.coil", "--release", "-o", binary], cwd=project, stdout=sys.stderr, check=True)
    with TemporaryDirectory(prefix="coil-native-mutation-") as dirname:
        disk = Path(dirname)
        provision(disk, [0, -1])
        with run(binary, disk, [0, 0]) as (process, port):
            reply = vote(port, [1, 0, 0, 0])
            status = process.wait(timeout=4)
            error = process.stderr.read().decode()
            state = list(unpack(">2q", (disk / STATE).read_bytes()))
            if reply is not None or state != [0, -1] or status == 0 or ".violation effects" not in error:
                raise AssertionError(f"guest accepted missing completion: {reply=} {state=} {status=} {error=}")
    return {"removed": premise, "request": [1, 0, 0, 0], "reply": reply,
            "disk": state, "returncode": status, "stderr": error}


def benchmark(binary, out):
    samples = {}
    for name, runs, make in (
        ("unchanged", 1500, lambda i: ([1, 2, 0, 0], [1, 0, 0])),
        ("strict_sync", 500, lambda i: ([i + 2, 0, 0, 0], [i + 2, 1, 0])),
    ):
        with TemporaryDirectory(prefix="coil-native-vote-bench-") as dirname:
            disk = Path(dirname)
            provision(disk, [1, 1])
            before = resource.getrusage(resource.RUSAGE_CHILDREN)
            with run(binary, disk, [0, 0]) as (_, port):
                durations = []
                for i in range(runs + 100):
                    fields, expected = make(i)
                    begin = perf_counter_ns()
                    actual = vote(port, fields)
                    duration = perf_counter_ns() - begin
                    if actual != expected:
                        raise AssertionError((fields, expected, actual))
                    if i >= 100:
                        durations.append(duration)
            after = resource.getrusage(resource.RUSAGE_CHILDREN)
            cpu_s = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
            final = [1, 1] if name == "unchanged" else [runs + 101, 0]
            if (disk / STATE).read_bytes() != pack(">2q", *final):
                raise AssertionError("incorrect hard state after benchmark")
        ordered = sorted(durations)
        samples[name] = {"requests": runs, "requests_per_s": runs * 1e9 / sum(durations),
                         "p50_us": ordered[math.ceil(runs * 0.5) - 1] / 1000,
                         "p99_us": ordered[math.ceil(runs * 0.99) - 1] / 1000,
                         "duration_ns": durations, "server_cpu_s_including_warmup": cpu_s,
                         "successful_sync_calls_by_contract": 2 * runs if name == "strict_sync" else 0}
    out.write_text(json.dumps({"host": platform.platform(), "warmup_requests_per_mode": 100,
                               "execution": "one localhost TCP connection per serial request",
                               "samples": samples}, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("node", "seeded", "crash"):
        parser.add_argument(name, type=lambda x: Path(x).resolve())
    parser.add_argument("--coil")
    parser.add_argument("--benchmark", type=Path)
    args = parser.parse_args()
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    evidence = replay((args.node, args.seeded, args.crash))
    if args.coil:
        evidence["mutation"] = check_mutation(args.node.parent, args.coil)
    print(json.dumps(evidence, indent=2))
    if args.benchmark:
        benchmark(args.node, args.benchmark)


if __name__ == "__main__":
    main()

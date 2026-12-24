"""Stock Kafka 4.0.0 interoperability on the same client objects across Raft leader loss."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import select
import subprocess
from struct import pack
import sys
from tempfile import TemporaryDirectory
from time import monotonic

from kafka_gateway.codec import ENVELOPE, MARKER
from election.voter import MEMBERS
from raft.autonomous import elect, expect, wait_for
from raft.check import Cluster

ROOT = Path(__file__).resolve().parents[1]
TOPIC = "bloom-bytes"


def read_line(process, timeout):
    if not select.select([process.stdout], [], [], timeout)[0]:
        raise TimeoutError(f"process {process.pid} produced no output after {timeout}s")
    line = process.stdout.readline()
    if not line:
        raise RuntimeError(f"process {process.pid} closed stdout")
    return json.loads(line)


def build(directory):
    directory.mkdir(parents=True, exist_ok=True)
    kafka = Path(os.environ.get("KAFKA_HOME", ROOT.parent / "bloom-remake/.tools/kafka_2.13-4.0.0")).resolve()
    if not (kafka / "libs/kafka-clients-4.0.0.jar").is_file():
        raise RuntimeError(f"Kafka 4.0.0 distribution required: {kafka}")
    java_home = os.environ.get("JAVA_HOME") or subprocess.check_output(
        ["/usr/libexec/java_home", "-v", "21"], text=True
    ).strip()
    java = Path(java_home) / "bin/java"
    compiler = Path(java_home) / "bin/javac"
    classpath = f"{kafka}/libs/*"
    crc = directory / "crc32c.dylib"
    machine = ["-march=armv8-a+crc"] if platform.machine() == "arm64" else []
    subprocess.run([os.environ.get("CC", "cc"), "-O3", "-shared", "-fPIC", *machine,
                    ROOT / "kafka_gateway/crc32c.c", "-o", crc], check=True)
    subprocess.run([compiler, "-proc:none", "-cp", classpath, "-d", directory,
                    ROOT / "kafka_gateway/StockClient.java"], check=True)
    return crc, java, f"{directory}:{classpath}", kafka


@contextmanager
def start_gateway(cluster, crc, one_shot=False, topic=TOPIC, profile=False):
    cmd = [sys.executable, "-m", "kafka_gateway.server", "--raft", *map(str, cluster.ports),
           "--topic", topic, "--cluster-id", "coil-bloom-test", "--crc", crc]
    if one_shot:
        cmd.append("--one-shot")
    if profile:
        cmd.append("--profile")
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as gateway:
        try:
            info = read_line(gateway, 5)
            expect("gateway is listening", info["event"], "listening")
            yield gateway, info
        finally:
            if gateway.poll() is None and not gateway.stdin.closed:
                gateway.stdin.close()
            try:
                gateway.wait(timeout=6)
            except subprocess.TimeoutExpired:
                gateway.kill()
                gateway.wait()


def applied_on(cluster, count):
    def committed():
        return {node: cluster.call(node, {"op": "state"})["committed"]
                for node in sorted(cluster.processes)}

    return wait_for("all stored prefixes applied", committed, lambda positions: all(
        pos == count for pos in positions.values()), timeout=8)


def verify_replica_bytes(cluster, count):
    for node in MEMBERS:
        for start in range(0, count, 64):
            result = cluster.call(node, {"op": "fetch_range", "index": start + 1, "limit": 64})
            expect("replica high watermark", result["high_watermark"], count)
            entries = result["entries"]
            expect("replica range length", len(entries), min(64, count - start))
            for offset, (_, data) in enumerate(entries, start):
                value = pack(">i", offset) + bytes((offset * 89 + i * 23) % 256 for i in range(4, 1024))
                expect(f"exact bytes, time and offset on node {node}", data,
                       ENVELOPE.pack(MARKER, 1730000000000 + offset) + value)


def interop(vote, core, directory):
    crc, java, classpath, kafka = build(directory)
    with TemporaryDirectory(prefix="coil-stock-kafka-") as disks:
        with Cluster(Path(disks), vote, core, False, mode="live") as cluster:
            old, term = elect(cluster)
            with start_gateway(cluster, crc) as (gateway, info):
                bootstrap = ",".join(f"127.0.0.1:{port}" for port in info["ports"])
                args = [java, f"-Dlog4j2.configurationFile={kafka}/config/tools-log4j2.yaml",
                        "-cp", classpath, "StockClient", bootstrap, TOPIC, str(old)]
                with (directory / "stock-client.stderr").open("w") as errors:
                    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                          stderr=errors, text=True) as stock:
                        try:
                            first = read_line(stock, 20)
                            expect("stock client initial produce/fetch", first["phase"], "before")
                            applied_on(cluster, first["offsets"])
                            now = monotonic()
                            cluster.kill(old)
                            replacement, new_term = elect(cluster, term)
                            election_ms = (monotonic() - now) * 1000
                            stock.stdin.write(f"{replacement}\n")
                            stock.stdin.flush()
                            second = read_line(stock, 20)
                            expect("same stock client produced/fetched after failover", second["phase"], "after")
                            stock.wait(timeout=10)
                            expect("stock process exited successfully", stock.returncode, 0)
                        finally:
                            if stock.poll() is None:
                                stock.kill()
                                stock.wait()
                applied_on(cluster, second["offsets"])
                cluster.start(old)
                cluster.configure(old)
                all_prefixes = applied_on(cluster, second["offsets"])
                verify_replica_bytes(cluster, second["offsets"])
                gateway.stdin.close()
                events = [json.loads(line) for line in gateway.stdout]
    expect("all three have applied the full prefix", all_prefixes, {i: second["offsets"] for i in MEMBERS})
    counters = next(event for event in events if event["event"] == "counters")
    for key in ("key_18_v4", "key_3_v7", "key_0_v3", "key_1_v4", "key_2_v1"):
        if not counters["counts"].get(key):
            raise AssertionError(f"the stock client did not exercise {key}")
    return {"initial": {"leader":old,"term":term, **first},
            "failover": {"leader": replacement, "term": new_term, "election_ms": election_ms, **second},
            "rejoined_prefixes": all_prefixes, "gateway": events, "versions": info["versions"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vote", type=Path)
    parser.add_argument("core", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    print(json.dumps(interop(args.vote, args.core, args.out.resolve()), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()

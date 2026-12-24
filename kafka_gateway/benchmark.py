"""Run the same stock Kafka workload as the native RF3 control."""
import argparse
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from bench.raft_bytes import value
from kafka_gateway.check import ROOT, applied_on, build, start_gateway
from raft.autonomous import elect
from raft.check import Cluster


def run(vote, core, out, seconds, one_shot, profile):
    out.mkdir(parents=True)
    crc, java, classpath, kafka = build(out)
    subprocess.run([java.with_name("javac"), "-proc:none", "-cp", classpath, "-d", out,
                    ROOT / "bench/KafkaRaftBytes.java"], check=True)
    with TemporaryDirectory(prefix="coil-gateway-benchmark-") as folder:
        root = Path(folder)
        data = root / "input.bin"
        with data.open("wb") as file:
            for offset in range(1, 131073):
                file.write(value(offset))
        with Cluster(root, vote, core, False, mode="live", persistent=not one_shot) as cluster:
            leader, term = elect(cluster)
            before = [cluster.call(i, {"op": "metrics"}) for i in range(3)]
            with start_gateway(cluster, crc, one_shot, topic="raft-bytes", profile=profile) as (gateway, info):
                bootstrap = ",".join(f"127.0.0.1:{port}" for port in info["ports"])
                pids = ",".join(str(process.pid) for process in cluster.processes.values()) + f",{gateway.pid}"
                command = [java, "-Xms1g", "-Xmx1g",
                           f"-Dlog4j2.configurationFile={kafka}/config/tools-log4j2.yaml",
                           "-cp", classpath, "KafkaRaftBytes", bootstrap, str(seconds),
                           "64", "1", data, pids, "gateway"]
                (out / "command.json").write_text(json.dumps(list(map(str, command)), indent=2) + "\n")
                with (out / "client.stdout").open("w") as output, (out / "client.stderr").open("w") as errors:
                    result = subprocess.run(command, stdout=output, stderr=errors, timeout=75)
                gateway.stdin.close()
                (out / "gateway.jsonl").write_text(gateway.stdout.read())
                result.check_returncode()
                result = json.loads((out / "client.stdout").read_text())
                applied_on(cluster, result["records"] + result["warmup"])
                after = [cluster.call(i, {"op": "metrics"}) for i in range(3)]
    result["profiled"] = profile
    result["transport"] = "one-shot" if one_shot else "persistent"
    result["leader"], result["term"] = leader, term
    result["end_to_end_counters_including_warmup_and_drain"] = [
        {key: hi[key] - lo[key] for key in hi} for lo, hi in zip(before, after)
    ]
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("vote", "core", "out"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--seconds", type=float, default=2)
    parser.add_argument("--one-shot", action="store_true")
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    if not 0 < args.seconds <= 10:
        parser.error("seconds must be within (0, 10]")
    run(args.vote, args.core, args.out.resolve(), args.seconds, args.one_shot, args.profile)

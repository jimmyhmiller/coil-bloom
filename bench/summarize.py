"""Summarize verified raw runs. Latencies use the nearest-rank percentile."""

import csv
import math
import sys
from pathlib import Path


def summarize(path):
    with path.open(newline="") as stream:
        rows = list(csv.reader(stream))
    if not rows or rows[-1][0] != "verified":
        raise ValueError(f"{path}: missing final verification")
    phases = set()
    for kind, *fields in rows:
        if kind != "phase":
            continue
        phase, units, unit_bytes, wall_ns, cpu_ns, *counters = fields
        if phase in phases or len(counters) != 5:
            raise ValueError(f"{path}: duplicate phase or invalid counters for {phase}")
        phases.add(phase)
        samples = sorted(int(row[2]) for row in rows if row[:2] == ["sample", phase])
        if len(samples) != int(units):
            raise ValueError(f"{path}: expected {units} {phase} samples, found {len(samples)}")
        seconds = int(wall_ns) / 1e9
        cpu_seconds = int(cpu_ns) / 1e9
        payload_bytes = int(units) * int(unit_bytes)
        mib = payload_bytes / 2**20
        p50, p99 = (samples[math.ceil(len(samples) * p) - 1] / 1000 for p in (0.5, 0.99))
        yield (path.name, phase, units, f"{seconds:.6f}", f"{cpu_seconds:.6f}",
               f"{100 * cpu_seconds / seconds:.2f}", f"{mib / seconds:.2f}",
               f"{p50:.3f}", f"{p99:.3f}", payload_bytes, *counters)
    if phases not in ({"append", "fetch"}, {"rf1-ack", "rf1-delivery"}):
        raise ValueError(f"{path}: missing or mixed measurement phases")


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("file", "phase", "samples", "wall_s", "cpu_s", "cpu_pct_one_core",
                     "payload_mib_s", "p50_us", "p99_us", "payload_bytes", "data_io_calls",
                     "user_copy_calls", "heap_allocations", "sync_calls", "broker_cpu_ns"))
    for arg in sys.argv[1:]:
        writer.writerows(summarize(Path(arg)))

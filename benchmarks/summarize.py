"""Summarize completed paired trials without mixing preparation runs."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median


def collect(paths):
    trials = defaultdict(list)
    for path in paths:
        source = json.loads(path.read_text())
        for phase in source["phases"]:
            for name, group in phase["groups"].items():
                key = (phase["phase"], name, source["version"])
                trials[key].append((group, phase["service"]))
    return trials


def summarize(paths):
    output = {}
    for (phase, name, version), values in collect(paths).items():
        groups, services = zip(*values)
        errors = Counter()
        for group in groups:
            errors.update(group["errors"])
        latencies = [group["latency"] for group in groups if group["latency"]["n"]]
        acceptance = [group["acceptance"]["p95_ms"] for group in groups if group["acceptance"]["n"]]
        rate = [group["per_second"] for group in groups]
        output.setdefault(f"{phase}:{name}", {})[version] = {
            "trials": len(groups), "n": sum(value["n"] for value in latencies),
            "per_second": round(median(rate), 3), "range_per_second": [min(rate), max(rate)],
            "p50_ms": round(median(value["p50_ms"] for value in latencies), 3) if latencies else None,
            "p95_ms": round(median(value["p95_ms"] for value in latencies), 3) if latencies else None,
            "p99_ms": round(median(value["p99_ms"] for value in latencies), 3) if latencies else None,
            "accept_p95_ms": round(median(acceptance), 3) if acceptance else None,
            "cpu_cores_avg": round(median(value["cpu_cores_avg"] for value in services), 3),
            "cgroup_mib_sample_max": max(value["cgroup_mib_sample_max"] for value in services),
            "errors": dict(errors)}
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trials", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.trials), indent=2, sort_keys=True))

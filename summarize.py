#!/usr/bin/env python3
"""Validate the measurement records and compute trial-level and paired summaries."""

import argparse
import csv
import gzip
import json
import math
import random
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)]


def paired_ratio(values):
    rng = random.Random(972164)
    draws = [median(rng.choices(values, k=len(values))) for _ in range(10_000)]
    return {"median": median(values),
            "bootstrap_95pct": [percentile(draws, 0.025), percentile(draws, 0.975)]}


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def summarize(path):
    raw = defaultdict(list)
    with gzip.open(path / "requests.csv.gz", "rt", newline="") as source:
        for row in csv.DictReader(source):
            raw[(int(row["concurrency"]), row["mode"], int(row["block"]))].append(row)
    with (path / "trials.csv").open(newline="") as source:
        trials = list(csv.DictReader(source))
    with (path / "workload.csv").open(newline="") as source:
        workload = list(csv.DictReader(source))

    workload_by_request = {(int(row["block"]), int(row["request_id"])): row for row in workload}
    examined = defaultdict(dict)
    outputs = defaultdict(set)
    for row in trials:
        concurrency, mode, block = int(row["concurrency"]), row["mode"], int(row["block"])
        data = raw.pop((concurrency, mode, block))
        requested = int(row["requests"])
        ids = {int(item["request_id"]) for item in data}
        if len(data) != requested or ids != set(range(requested)):
            raise ValueError("Missing or duplicated request records")
        successes = [item for item in data if item["status"] == "ok"]
        if len(successes) != int(row["successes"]) or len(data) - len(successes) != int(row["errors"]):
            raise ValueError("Inconsistent trial count")
        if len(successes) != requested:
            raise ValueError("Cannot summarize an unsuccessful benchmark")
        if any((block, item_id) not in workload_by_request for item_id in ids):
            raise ValueError("Missing workload specification")
        latency = [float(item["total_ms"]) for item in successes]
        elapsed = float(row["wall_s"])
        examined[(concurrency, mode)][block] = {
            "qps": int(row["successes"]) / elapsed,
            "p50_ms": percentile(latency, 0.50),
            "p95_ms": percentile(latency, 0.95),
            "connect_p50_ms": percentile([float(item["connect_ms"]) for item in successes], 0.50),
            "query_p50_ms": percentile([float(item["query_ms"]) for item in successes], 0.50),
            "pg_new_sessions": int(row["pg_new_sessions"]),
            "client_cpu_cores": float(row["client_cpu_s"]) / elapsed,
            "at_limit": sum(item["row_count"] == "50" for item in successes),
            "empty_results": sum(item["row_count"] == "0" for item in successes),
        }
        outputs[(concurrency, block)].add(row["result_sha256"])
    if raw or any(len(value) != 1 for value in outputs.values()):
        raise ValueError("Dangling or inconsistent measurement records")

    summaries = {}
    for (concurrency, mode), blocks in sorted(examined.items()):
        values = list(blocks.values())
        reference = examined[(concurrency, "baseline")]
        if blocks.keys() != reference.keys():
            raise ValueError("Unpaired trial blocks")
        summary = {
            key: median([block[key] for block in values])
            for key in ("qps", "p50_ms", "p95_ms", "connect_p50_ms", "query_p50_ms",
                        "pg_new_sessions", "client_cpu_cores", "at_limit", "empty_results")
        }
        summary["qps_vs_baseline"] = paired_ratio(
            [data["qps"] / reference[b]["qps"] for b, data in blocks.items()])
        summary["p95_speedup_vs_baseline"] = paired_ratio(
            [reference[b]["p95_ms"] / data["p95_ms"] for b, data in blocks.items()])
        if mode == "index_pool":
            direct = examined[(concurrency, "index")]
            summary["qps_vs_index_only"] = paired_ratio(
                [data["qps"] / direct[b]["qps"] for b, data in blocks.items()])
            summary["p95_speedup_vs_index_only"] = paired_ratio(
                [direct[b]["p95_ms"] / data["p95_ms"] for b, data in blocks.items()])
        summaries.setdefault(str(concurrency), {})[mode] = summary

    with (path / "plans.json").open() as source:
        plans = json.load(source)
    plan_summary = {}
    for mode, cases in plans.items():
        plan_summary[mode] = {}
        for name, item in cases.items():
            explain = item["explain"]
            root = explain["Plan"]
            plan_summary[mode][name] = {
                "pickup_zone": item["zone"],
                "nodes": [node["Node Type"] for node in nodes(root)],
                "indexes": [node["Index Name"] for node in nodes(root) if "Index Name" in node],
                "actual_rows": root["Actual Rows"],
                "shared_hit_blocks": root.get("Shared Hit Blocks", 0),
                "shared_read_blocks": root.get("Shared Read Blocks", 0),
                "execution_ms": explain["Execution Time"],
                "rows_removed_by_filter": sum(node.get("Rows Removed by Filter", 0)
                                               for node in nodes(root)),
            }

    summary = {
        "trial_count": len(trials),
        "measured_requests": sum(int(row["requests"]) for row in trials),
        "errors": sum(int(row["errors"]) for row in trials),
        "trace_requests": len(workload),
        "trace_by_zone_group": dict(Counter(row["popularity"] for row in workload)),
        "trace_by_window_hours": dict(Counter(row["window_hours"] for row in workload)),
        "medians_by_concurrency": summaries,
        "plan_summary": plan_summary,
    }
    (path / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    summarize(parser.parse_args().results)

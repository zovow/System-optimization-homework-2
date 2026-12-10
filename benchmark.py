"""Measure the database API from identical short-lived TCP clients."""

import csv
import gzip
import hashlib
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Barrier

import psycopg

from dataset import COMPOSITE_INDEX, MONTH_START, QUERY, Request, make_trace, write_traces

MODES = {
    "baseline": (False, "direct"),
    "index": (True, "direct"),
    "pool": (False, "pool"),
    "index_pool": (True, "pool"),
    "index_persistent": (True, "persistent"),
}

SAMPLE_COLUMNS = ("block", "concurrency", "mode", "request_id", "status", "connect_ms",
                  "query_ms", "total_ms", "row_count", "error")
TRIAL_COLUMNS = ("block", "concurrency", "order", "mode", "requests", "successes", "errors",
                 "wall_s", "client_cpu_s", "pg_new_sessions", "result_sha256")


def write_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, default=str, indent=2) + "\n",
                          encoding="utf-8")


def result_digest(results):
    payload = json.dumps(results, default=str, ensure_ascii=False, allow_nan=False,
                         separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def perform_trial(dsn, trace, concurrency, persistent=False):
    timestamps = {}

    def mark_start():
        timestamps["cpu"] = time.process_time()
        timestamps["wall"] = time.perf_counter_ns()

    barrier = Barrier(concurrency, action=mark_start, timeout=30)

    def worker(slot):
        results = []
        retained_conn = None
        try:
            if persistent:
                retained_conn = psycopg.connect(**dsn)
            barrier.wait()
            for request_id in range(slot, len(trace), concurrency):
                conn = retained_conn
                rows = None
                error = ""
                start = time.perf_counter_ns()
                connected = executed = None
                try:
                    if conn is None:
                        conn = psycopg.connect(**dsn)
                    connected = time.perf_counter_ns()
                    rows = conn.execute(QUERY, trace[request_id].params).fetchall()
                    executed = time.perf_counter_ns()
                except psycopg.Error as exc:
                    error = type(exc).__name__ + (f" ({exc.sqlstate})" if exc.sqlstate else "")
                finally:
                    if conn is not None and not persistent:
                        conn.close()
                end = time.perf_counter_ns()
                results.append({
                    "request_id": request_id,
                    "rows": rows,
                    "error": error,
                    "status": "error" if error else "ok",
                    "connect_ms": ((connected - start) / 1e6 if connected is not None else None),
                    "query_ms": ((executed - connected) / 1e6 if executed is not None else None),
                    "total_ms": (end - start) / 1e6,
                    "finished_at": end,
                })
        except BaseException:
            barrier.abort()
            raise
        finally:
            if retained_conn is not None:
                retained_conn.close()
        return results

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, slot) for slot in range(concurrency)]
        duty = [row for future in futures for row in future.result()]
        client_cpu_s = time.process_time() - timestamps["cpu"]

    end = max(item["finished_at"] for item in duty)
    duty.sort(key=lambda item: item["request_id"])
    return duty, (end - timestamps["wall"]) / 1e9, client_cpu_s


class IndexState:
    def __init__(self, admin):
        self.admin = admin
        self.enabled = False
        self.build_s = []
        self.sizes = {}

    def set(self, enabled):
        if enabled == self.enabled:
            return
        if enabled:
            start = time.perf_counter()
            self.admin.execute(COMPOSITE_INDEX)
            self.build_s.append(time.perf_counter() - start)
            self.sizes["composite_index_bytes"] = self.size("taxi_trip_zone_time_id_idx")
        else:
            self.admin.execute("DROP INDEX taxi_trip_zone_time_id_idx")
        self.enabled = enabled

    def size(self, relation):
        return self.admin.execute("SELECT pg_relation_size(%s)", (relation,)).fetchone()[0]


def query_plans(admin, reader_dsn, state, zone_counts, out):
    ranked = sorted(zone_counts, key=lambda zone: (-zone_counts[zone], zone))
    cases = [
        (f"{group}_{hours}h", Request(ranked[rank], MONTH_START.replace(day=15, hour=10), hours, group))
        for group, rank in [("hot", 0), ("regular", 59), ("cold", 159)]
        for hours in (1, 6, 24)
    ]
    cases.append(("empty", Request(0, MONTH_START, 1, "boundary")))
    tie = admin.execute("""
        SELECT pickup_zone, pickup_at, count(*) FROM taxi_trip
        WHERE pickup_at >= '2024-01-15' AND pickup_at < '2024-01-16'
        GROUP BY pickup_zone, pickup_at HAVING count(*) > 1
        ORDER BY count(*) DESC, pickup_at, pickup_zone LIMIT 1
    """).fetchone()
    if tie is None:
        raise RuntimeError("No tie case exists in the selected dataset")
    cases.append(("timestamp_tie", Request(tie[0], tie[1], 1, "boundary")))
    records = {}
    digests = {}
    for enabled in (False, True):
        state.set(enabled)
        label = "index" if enabled else "baseline"
        records[label] = {}
        with psycopg.connect(**reader_dsn) as reader:
            results = []
            for name, request in cases:
                rows = reader.execute(QUERY, request.params).fetchall()
                keys = [(row[1], row[0]) for row in rows]
                if keys != sorted(keys, reverse=True) or len(rows) > 50:
                    raise RuntimeError(f"Unexpected order or LIMIT in case {name}")
                zone, start, end = request.params
                if any(row[2] != zone or not start <= row[1] < end for row in rows):
                    raise RuntimeError(f"Unexpected filter result in case {name}")
                results.append(rows)
                if request.popularity != "boundary":
                    explain = reader.execute(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + QUERY, request.params
                    ).fetchone()[0][0]
                    records[label][name] = {"zone": request.zone, "start": request.start,
                                            "hours": request.hours, "explain": explain}
        digests[label] = result_digest(results)
        if results[-2] or not results[-1]:
            raise RuntimeError("Empty or timestamp-tie fixture failed")
        # Test the exact timestamp at the lower bound independently of LIMIT and ORDER BY.
        with psycopg.connect(**reader_dsn) as reader:
            equal_timestamp = reader.execute("""
                SELECT trip_id FROM taxi_trip WHERE pickup_zone = %s AND pickup_at = %s
                ORDER BY trip_id DESC
            """, (tie[0], tie[1])).fetchall()
            same_second = reader.execute("""
                SELECT trip_id FROM taxi_trip WHERE pickup_zone = %s
                AND pickup_at >= %s AND pickup_at < %s ORDER BY trip_id DESC
            """, (tie[0], tie[1], tie[1] + timedelta(microseconds=1))).fetchall()
        if len(equal_timestamp) != tie[2] or same_second != equal_timestamp:
            raise RuntimeError("Half-open time range or timestamp tie failed")
    if digests["baseline"] != digests["index"]:
        raise RuntimeError("Query results differ in plan cases")
    write_json(out / "plans.json", records)
    return {"plan_result_sha256": digests, "edge_cases": [name for name, _ in cases],
            "tie_zone": tie[0], "tie_timestamp": tie[1], "tie_rows": tie[2]}


def measure(args, out, admin, monitor, dsns, zone_counts):
    state = IndexState(admin)
    state.sizes["heap_bytes"] = state.size("taxi_trip")
    state.sizes["time_index_bytes"] = state.size("taxi_trip_time_idx")
    correctness = query_plans(admin, dsns["direct"], state, zone_counts, out)
    traces = [make_trace(zone_counts, args.seed + block, args.requests)
              for block in range(1, args.blocks + 1)]
    write_traces(out / "workload.csv", traces)
    rng = random.Random(args.seed)
    checked = 0

    def session_count():
        return monitor.execute("""
            SELECT sessions FROM pg_stat_database WHERE datname = 'taxi'
        """).fetchone()[0]

    with (gzip.open(out / "requests.csv.gz", "wt", newline="") as sample_file,
          (out / "trials.csv").open("w", newline="") as trial_file):
        samples = csv.DictWriter(sample_file, fieldnames=SAMPLE_COLUMNS)
        trials = csv.DictWriter(trial_file, fieldnames=TRIAL_COLUMNS)
        samples.writeheader()
        trials.writeheader()
        for block, trace in enumerate(traces, 1):
            concurrencies = list(args.concurrency)
            rng.shuffle(concurrencies)
            for concurrency in concurrencies:
                warm = make_trace(zone_counts, args.seed + 10_000 + block,
                                  max(concurrency, args.warmup))
                modes = list(MODES)
                rng.shuffle(modes)
                hashes = {}
                for order, mode in enumerate(modes, 1):
                    indexed, route = MODES[mode]
                    state.set(indexed)
                    persistent = route == "persistent"
                    dsn = dsns["pool" if route == "pool" else "direct"]
                    warmed, _, _ = perform_trial(dsn, warm, concurrency, persistent)
                    if any(item["error"] for item in warmed):
                        raise RuntimeError(f"Warmup failed for {mode}")
                    before = session_count()
                    duty, wall_s, cpu_s = perform_trial(dsn, trace, concurrency, persistent)
                    after = session_count()
                    # Database statistics are flushed asynchronously. Connection counts here
                    # primarily distinguish the mechanisms and do not enter QPS or latency.
                    errors = sum(bool(item["error"]) for item in duty)
                    digest = result_digest([item["rows"] for item in duty])
                    for item in duty:
                        sample = {key: item[key] for key in (
                            "request_id", "status", "connect_ms", "query_ms", "total_ms", "error"
                        )}
                        sample.update(block=block, concurrency=concurrency, mode=mode,
                                      row_count=len(item["rows"]) if item["rows"] is not None else "")
                        samples.writerow(sample)
                    trials.writerow({
                        "block": block, "concurrency": concurrency, "mode": mode, "order": order,
                        "requests": len(trace), "successes": len(trace) - errors, "errors": errors,
                        "wall_s": wall_s, "client_cpu_s": cpu_s, "pg_new_sessions": after - before,
                        "result_sha256": digest,
                    })
                    trial_file.flush()
                    if errors:
                        raise RuntimeError(f"{mode}, block {block}, C={concurrency}: {errors} query failures")
                    hashes[mode] = digest
                    print(f"block={block} C={concurrency:2} {mode:16} "
                          f"{len(trace) / wall_s:8.1f} QPS", flush=True)
                if len(set(hashes.values())) != 1:
                    raise RuntimeError(f"Result mismatch in block {block} C={concurrency}: {hashes}")
                checked += len(trace) * (len(hashes) - 1)
    correctness["matched_request_results_vs_baseline"] = checked
    correctness["result_digest_scope"] = "all columns and row order, indexed by request id"
    write_json(out / "correctness.json", correctness)
    write_json(out / "index_cost.json", {**state.sizes, "composite_build_wall_s": state.build_s})

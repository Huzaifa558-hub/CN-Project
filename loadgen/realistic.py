"""Configurable threaded workload for Member 2 transport comparisons."""
import argparse
import csv
import random
import statistics
import threading
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from client import Client
from limits import positive


@dataclass
class Result:
    student: str
    submitted: bool
    requests: int
    failures: int
    latencies: list
    error: str = ""


def exercise(row, args, seed):
    rng = random.Random(seed)
    c = Client(args.host, args.port)
    latencies = []
    failures = 0
    requests = 0

    def call(op, **fields):
        nonlocal requests, failures
        requests += 1
        start = time.monotonic()
        try:
            return c.call(op, **fields)
        except Exception as exc:
            failures += 1
            raise exc
        finally:
            latencies.append((time.monotonic() - start) * 1000)

    try:
        c.token = call("LOGIN", student=row["student"], password=row["password"])["token"]
        state = call("RESUME", exam=args.exam)
        if state["receipt"]:
            return Result(row["student"], True, requests, failures, latencies)
        paper = call("GET_PAPER", exam=args.exam)["questions"]
        seq = state["max_seq"]
        saved = {}
        for index in range(args.autosaves):
            q = paper[index % len(paper)]
            seq += 1
            answer = f"{row['student']} autosave {index + 1}"
            call("SAVE", exam=args.exam, seq=seq, question=q["id"], answer=answer)
            saved[q["id"]] = answer
            if rng.random() < args.disconnect_rate:
                c.disconnect()
            time.sleep(rng.uniform(0, args.jitter_ms / 1000))
        if args.heartbeats:
            call("HEARTBEAT", exam=args.exam)
        seq += 1
        call("SUBMIT", exam=args.exam, seq=seq, answers=saved)
        return Result(row["student"], True, requests, failures, latencies)
    except Exception as exc:
        return Result(row["student"], False, requests, failures, latencies, str(exc))
    finally:
        c.disconnect()


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("students")
    p.add_argument("exam")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9100)
    p.add_argument("--users", type=positive, default=20)
    p.add_argument("--workers", type=positive, default=10)
    p.add_argument("--seed", type=int, default=12345)
    p.add_argument("--arrival-ms", type=positive, default=50)
    p.add_argument("--autosaves", type=positive, default=3)
    p.add_argument("--heartbeats", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--disconnect-rate", type=float, default=0.10)
    p.add_argument("--jitter-ms", type=positive, default=25)
    p.add_argument("--csv", default="")
    args = p.parse_args()
    if not 0 <= args.disconnect_rate <= 1:
        p.error("--disconnect-rate must be between 0 and 1")

    with open(args.students, newline="", encoding="utf-8-sig") as src:
        rows = list(csv.DictReader(src))[:args.users]

    rng = random.Random(args.seed)
    started = time.monotonic()
    results = []
    gate = threading.Semaphore(args.workers)

    def run(row, index):
        with gate:
            if args.arrival_ms:
                time.sleep(rng.uniform(0, args.arrival_ms * 2) / 1000)
            return exercise(row, args, args.seed + index)

    with ThreadPoolExecutor(args.workers) as pool:
        futures = [pool.submit(run, row, index) for index, row in enumerate(rows)]
        for future in as_completed(futures):
            results.append(future.result())
    elapsed = time.monotonic() - started

    latencies = [value for result in results for value in result.latencies]
    submitted = sum(result.submitted for result in results)
    failures = sum(result.failures for result in results)
    summary = {
        "users": len(results),
        "submitted": submitted,
        "failed_students": len(results) - submitted,
        "request_failures": failures,
        "elapsed_seconds": round(elapsed, 3),
        "request_count": len(latencies),
        "requests_per_second": round(len(latencies) / elapsed, 3) if elapsed else 0,
        "latency_ms": {
            "mean": round(statistics.mean(latencies), 3) if latencies else 0,
            "p50": round(percentile(latencies, 0.50), 3),
            "p95": round(percentile(latencies, 0.95), 3),
            "p99": round(percentile(latencies, 0.99), 3),
        },
    }
    print(__import__("json").dumps(summary))
    if args.csv:
        with open(args.csv, "x", newline="", encoding="utf-8") as dest:
            writer = csv.writer(dest)
            writer.writerow(["student", "submitted", "requests", "failures", "mean_latency_ms", "error"])
            for result in results:
                mean = statistics.mean(result.latencies) if result.latencies else 0
                writer.writerow([result.student, result.submitted, result.requests, result.failures,
                                 round(mean, 3), result.error])


if __name__ == "__main__":
    main()

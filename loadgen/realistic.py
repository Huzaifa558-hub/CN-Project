"""Reproducible, per-student workload for comparing the TCP transports."""
import argparse
import csv
import json
import math
import random
import re
import statistics
import sys
import threading
import time
import uuid
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from client import Client
from limits import positive
from metrics import resource_snapshot
from protocol import encode, send

SUBMIT_BARRIER = None


def timestamp(epoch=None):
    return datetime.fromtimestamp(epoch or time.time(), timezone.utc).isoformat()


def safe_component(value):
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-.")
    return cleaned[:100] or "run"


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(len(ordered) * fraction) - 1))]


def run_client_job(job):
    row, config, start_epoch, arrival_offset, client_index = job
    seed = config["seed"] + client_index
    rng = random.Random(seed)
    run_id = config["run_id"]
    group = f"{config['group_label'] or 'arrival'}-{int(arrival_offset // config['group_interval_seconds']):03d}"
    source_addresses = config["source_addresses"]
    source_address = None
    if source_addresses:
        source_address = (source_addresses[client_index % len(source_addresses)], 0)
    slow_client = rng.random() < config["slow_client_rate"]
    slow_reader = rng.random() < config["slow_reader_rate"]
    delay_reader = config["slow_reader_ms"] / 1000 if slow_reader else 0
    client = Client(config["host"], config["port"], source_address, delay_reader)
    requests = []
    first_failures = 0
    eventual_errors = 0
    reconnect_before = client.reconnects
    sequence = 0
    answers = {}
    latest = None
    worker_started = time.time()
    started_at = timestamp(worker_started)

    time.sleep(max(0, start_epoch + arrival_offset - time.time()))

    def finish_client():
        return finish_result(row, config, client_index, group, seed, requests,
                             first_failures, eventual_errors, client.reconnects,
                             latest, worker_started, started_at)

    def disconnect_randomly():
        if rng.random() < config["disconnect_rate"]:
            client.disconnect()

    def perform(operation, fields, lose_ack=False):
        nonlocal first_failures, eventual_errors
        if config["connection_mode"] == "per-request":
            client.disconnect()
        request_id = uuid.uuid4().hex
        first_attempt_error = None
        lost_ack = False
        simulated_connect_ms = 0.0
        started = time.monotonic()
        started_at = timestamp()
        before_reconnects = client.reconnects
        try:
            if lose_ack:
                # Deliberately discard the first response, then replay the identical ID/payload.
                if client.sock is None:
                    client._connect()
                    simulated_connect_ms += client.last_connect_ms
                msg = {"id": request_id, "op": operation, **fields}
                if client.token:
                    msg["token"] = client.token
                send(client.sock, msg)
                client.disconnect()
                lost_ack = True
                first_attempt_error = "SIMULATED_LOST_ACK"
            reply = client.call(operation, request_id=request_id, **fields)
            outcome = "ok"
            error = None
        except Exception as exc:
            reply = None
            outcome = "error"
            error = f"{type(exc).__name__}:{exc}"
            eventual_errors += 1
            if first_attempt_error is None:
                first_attempt_error = client.last_first_attempt_error or error

        elapsed_ms = (time.monotonic() - started) * 1000
        retries = client.last_retries + int(lost_ack)
        if first_attempt_error:
            first_failures += 1
        row_out = {
            "run_id": run_id,
            "configuration": config["configuration"],
            "seed": seed,
            "model": config["model"],
            "operation": operation,
            "client_id": row["student"],
            "client_index": client_index,
            "group": group,
            "started_at": started_at,
            "completed_at": timestamp(),
            "latency_ms": round(elapsed_ms, 3),
            "connection_setup_ms": round(client.connect_ms_this_call + simulated_connect_ms, 3),
            "retries": retries,
            "reconnects": client.reconnects - before_reconnects,
            "first_attempt_failure": first_attempt_error,
            "eventual_result": outcome,
            "error": error,
            "timed_out": client.last_timed_out,
            "lost_ack_simulated": lost_ack,
            "slow_client": slow_client,
            "slow_reader": slow_reader,
            "fields": {key: value for key, value in fields.items() if key not in ("password", "token")},
            "ack": ({key: reply[key] for key in ("seq", "applied", "receipt", "remaining") if key in reply}
                    if reply else None),
        }
        requests.append(row_out)
        if config["connection_mode"] == "per-request":
            client.disconnect()
        disconnect_randomly()
        return reply

    def wait_with_heartbeats(unix_deadline):
        until = time.monotonic() + max(0, unix_deadline - time.time())
        next_heartbeat = time.monotonic() + config["heartbeat_seconds"]
        while time.monotonic() < until:
            now = time.monotonic()
            next_action = min(until, next_heartbeat)
            time.sleep(max(0, next_action - now))
            now = time.monotonic()
            if config["heartbeats"] and now >= next_heartbeat and now < until:
                perform("HEARTBEAT", {"exam": config["exam"]})
                next_heartbeat = now + config["heartbeat_seconds"]

    try:
        reply = perform("LOGIN", {"student": row["student"], "password": row["password"]})
        if not reply:
            raise RuntimeError("LOGIN failed")
        client.token = reply["token"]
        state = perform("RESUME", {"exam": config["exam"]})
        if not state:
            raise RuntimeError("RESUME failed")
        if state["receipt"]:
            latest = {"receipt": state["receipt"], "already_submitted": True}
            return finish_client()

        paper = []
        while True:
            page = perform("GET_PAPER", {"exam": config["exam"], "offset": len(paper)})
            if not page:
                raise RuntimeError("GET_PAPER failed")
            paper.extend(page["questions"])
            if not page["more"]:
                break
        sequence = state["max_seq"]
        answers = {q: v["answer"] for q, v in state["saved"].items()}
        session_start = time.monotonic()
        session_end = session_start + config["session_seconds"]
        last_autosave = session_start
        next_heartbeat = session_start + config["heartbeat_seconds"]
        dirty_question = None
        while time.monotonic() < session_end and paper:
            question = rng.choice(paper)
            think = rng.uniform(config["think_min_seconds"], config["think_max_seconds"])
            if slow_client:
                think += config["slow_client_extra_seconds"]
            wait_until = min(session_end, time.monotonic() + think, next_heartbeat, last_autosave + config["autosave_seconds"])
            time.sleep(max(0, wait_until - time.monotonic()))
            now = time.monotonic()
            if now >= next_heartbeat and now < session_end:
                perform("HEARTBEAT", {"exam": config["exam"]})
                next_heartbeat = now + config["heartbeat_seconds"]
            answers[question["id"]] = f"{row['student']} response {sequence + 1}"
            dirty_question = question["id"]
            if now >= last_autosave + config["autosave_seconds"] and dirty_question:
                sequence += 1
                lose_ack = rng.random() < config["lost_ack_rate"]
                saved = perform("SAVE", {
                    "exam": config["exam"], "seq": sequence,
                    "question": dirty_question, "answer": answers[dirty_question],
                }, lose_ack=lose_ack)
                last_autosave = now
                if saved is not None:
                    dirty_question = None
        if config["deadline_spike"]:
            exams = perform("LIST_EXAMS", {})
            exam_row = next((item for item in exams["exams"] if item["id"] == config["exam"]), None)
            if exam_row is None:
                raise RuntimeError("exam missing from enrolled exam list")
            if config["synchronize_submits"]:
                SUBMIT_BARRIER.wait(timeout=config["barrier_timeout_seconds"])
            submit_at = exam_row["deadline"] - config["submit_spike_seconds"] + rng.uniform(
                0, config["submit_spike_seconds"]
            )
            wait_with_heartbeats(submit_at)
        elif config["submit_at_offset_seconds"] is not None:
            spike_start = start_epoch + config["submit_at_offset_seconds"]
            wait_until = spike_start + rng.uniform(0, config["submit_spike_seconds"])
            wait_with_heartbeats(wait_until)
        elif config["synchronize_submits"]:
            SUBMIT_BARRIER.wait(timeout=config["barrier_timeout_seconds"])
            time.sleep(rng.uniform(0, config["submit_spike_seconds"]))
        sequence += 1
        latest = perform("SUBMIT", {"exam": config["exam"], "seq": sequence, "answers": answers},
                         lose_ack=rng.random() < config["lost_ack_rate"])
        if latest and latest.get("receipt"):
            latest = {"receipt": latest["receipt"], "already_submitted": False}
        return finish_client()
    except Exception as exc:
        if latest is None:
            latest = {"error": f"{type(exc).__name__}:{exc}"}
        return finish_client()
    finally:
        client.disconnect()


def finish_result(row, config, client_index, group, seed, requests, first_failures,
                  eventual_errors, reconnects, latest, started, started_at):
    latencies = [r["latency_ms"] for r in requests]
    result = {
        "run_id": config["run_id"],
        "configuration": config["configuration"],
        "seed": seed,
        "model": config["model"],
        "client_id": row["student"],
        "client_index": client_index,
        "group": group,
        "started_at": started_at,
        "completed_at": timestamp(),
        "duration_seconds": round(time.time() - started, 6),
        "request_count": len(requests),
        "first_attempt_failures": first_failures,
        "eventual_errors": eventual_errors,
        "reconnects": reconnects,
        "successful": bool(latest and latest.get("receipt")),
        "receipt": latest.get("receipt") if latest else None,
        "error": (latest.get("error") if latest else
                  next((row["error"] for row in reversed(requests) if row["error"]), None)),
        "latency_mean_ms": round(statistics.mean(latencies), 3) if latencies else 0,
        "resource": resource_snapshot(),
    }
    return result, requests


def summarize(requests, clients, config, elapsed):
    latencies = [r["latency_ms"] for r in requests]
    total = len(requests)
    errors = sum(r["eventual_result"] != "ok" for r in requests)
    timeout_count = sum(r.get("timed_out", False) for r in requests)
    successful_by_client = [c["request_count"] - c["eventual_errors"] for c in clients]
    square_sum = sum(value * value for value in successful_by_client)
    fairness = (sum(successful_by_client) ** 2 / (len(successful_by_client) * square_sum)
                if successful_by_client and square_sum else 0.0)
    grouped = {}
    for row in requests:
        bucket = grouped.setdefault(row["group"], [])
        bucket.append(row)
    group_summary = {}
    for name, items in grouped.items():
        values = [item["latency_ms"] for item in items]
        group_summary[name] = {
            "requests": len(items),
            "eventual_errors": sum(item["eventual_result"] != "ok" for item in items),
            "mean_latency_ms": round(statistics.mean(values), 3) if values else 0,
            "p95_latency_ms": round(percentile(values, .95), 3),
        }
    return {
        "run_id": config["run_id"],
        "configuration": config["configuration"],
        "model": config["model"],
        "seed": config["seed"],
        "clients": len(clients),
        "requests": total,
        "first_attempt_failures": sum(bool(r["first_attempt_failure"]) for r in requests),
        "eventual_errors": errors,
        "timeout_requests": timeout_count,
        "failure_rate": errors / total if total else 0,
        "timeout_rate": timeout_count / total if total else 0,
        "elapsed_seconds": round(elapsed, 6),
        "throughput_requests_per_second": round(total / elapsed, 3) if elapsed else 0,
        "latency_ms": {
            "mean": round(statistics.mean(latencies), 3) if latencies else 0,
            "p95": round(percentile(latencies, .95), 3),
            "p99": round(percentile(latencies, .99), 3),
            "percentile_population": "all observed logical requests, failures included",
        },
        "jain_fairness": {
            "value": round(fairness, 6),
            "input": "per-client successful logical request counts (equal weight per simulated student)",
        },
        "groups": group_summary,
        "clients_submitted": sum(c["successful"] for c in clients),
        "clients_failed": sum(not c["successful"] for c in clients),
    }


def write_jsonl(path, rows):
    with path.open("w", encoding="utf-8") as dest:
        for row in rows:
            dest.write(json.dumps(row, separators=(",", ":"), default=str) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("students")
    parser.add_argument("exam")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=positive, default=9100)
    parser.add_argument("--users", type=positive, default=20)
    parser.add_argument("--workers", type=positive, default=10)
    parser.add_argument("--processes", type=positive, default=1)
    parser.add_argument("--seed", type=int, default=12345)
    parser.add_argument("--arrival-window-seconds", type=float, default=10)
    parser.add_argument("--group-interval-seconds", type=float, default=10)
    parser.add_argument("--session-seconds", type=float, default=60)
    parser.add_argument("--autosave-seconds", type=float, default=30)
    parser.add_argument("--heartbeat-seconds", type=float, default=15)
    parser.add_argument("--think-min-seconds", type=float, default=0.1)
    parser.add_argument("--think-max-seconds", type=float, default=1.0)
    parser.add_argument("--disconnect-rate", type=float, default=0.05)
    parser.add_argument("--lost-ack-rate", type=float, default=0.0)
    parser.add_argument("--slow-client-rate", type=float, default=0.0)
    parser.add_argument("--slow-client-extra-seconds", type=float, default=5)
    parser.add_argument("--slow-reader-rate", type=float, default=0.0)
    parser.add_argument("--slow-reader-ms", type=float, default=500)
    parser.add_argument("--connection-mode", choices=("persistent", "per-request"), default="persistent")
    parser.add_argument("--submit-spike-seconds", type=float, default=0)
    parser.add_argument("--submit-at-offset-seconds", type=float)
    parser.add_argument("--deadline-spike", action="store_true")
    parser.add_argument("--synchronize-submits", action="store_true")
    parser.add_argument("--barrier-timeout-seconds", type=float, default=180)
    parser.add_argument("--source-address", action="append", default=[])
    parser.add_argument("--output-root", default="runtime/results")
    parser.add_argument("--configuration", default="manual")
    parser.add_argument("--model", default="realistic")
    parser.add_argument("--group-label", default="")
    parser.add_argument("--no-heartbeats", action="store_true")
    args = parser.parse_args()
    for name in ("arrival_window_seconds", "group_interval_seconds", "session_seconds",
                 "autosave_seconds", "heartbeat_seconds", "think_min_seconds",
                 "think_max_seconds", "slow_reader_ms", "slow_client_extra_seconds",
                 "submit_spike_seconds"):
        if getattr(args, name) < 0:
            parser.error(f"--{name.replace('_', '-')} cannot be negative")
    if args.group_interval_seconds <= 0 or args.autosave_seconds <= 0 or args.heartbeat_seconds <= 0:
        parser.error("group interval, autosave interval and heartbeat interval must be positive")
    for name in ("disconnect_rate", "lost_ack_rate", "slow_client_rate", "slow_reader_rate"):
        if not 0 <= getattr(args, name) <= 1:
            parser.error(f"--{name.replace('_', '-')} must be between 0 and 1")
    if args.think_min_seconds > args.think_max_seconds:
        parser.error("--think-min-seconds cannot exceed --think-max-seconds")
    if args.submit_at_offset_seconds is not None and args.submit_spike_seconds <= 0:
        parser.error("--submit-at-offset-seconds requires positive --submit-spike-seconds")
    if args.deadline_spike and args.submit_spike_seconds <= 0:
        parser.error("--deadline-spike requires positive --submit-spike-seconds")
    if args.synchronize_submits and args.processes > 1:
        parser.error("--synchronize-submits currently requires --processes 1")
    if args.synchronize_submits and args.workers < args.users:
        parser.error("--synchronize-submits requires --workers >= --users")
    if args.synchronize_submits and args.submit_spike_seconds <= 0:
        parser.error("--synchronize-submits requires positive --submit-spike-seconds")
    if args.barrier_timeout_seconds <= 0:
        parser.error("--barrier-timeout-seconds must be positive")

    with open(args.students, newline="", encoding="utf-8-sig") as src:
        students = list(csv.DictReader(src))
    if len(students) < args.users:
        parser.error(f"requested {args.users} users but roster contains {len(students)} rows")
    students = students[:args.users]

    seed_rng = random.Random(args.seed)
    offsets = [seed_rng.uniform(0, args.arrival_window_seconds) for _ in students]
    run_id = uuid.uuid4().hex
    config = vars(args).copy()
    config.update({
        "run_id": run_id,
        "configuration": args.configuration,
        "model": args.model,
        "heartbeats": not args.no_heartbeats,
        "source_addresses": args.source_address,
        "synchronize_submits": args.synchronize_submits,
        "barrier_timeout_seconds": args.barrier_timeout_seconds,
    })
    if args.synchronize_submits:
        global SUBMIT_BARRIER
        SUBMIT_BARRIER = threading.Barrier(args.users)
    start_epoch = time.time() + 1
    jobs = [(row, config, start_epoch, offsets[index], index) for index, row in enumerate(students)]
    started = time.time()
    executor_type = ProcessPoolExecutor if args.processes > 1 else ThreadPoolExecutor
    worker_count = args.processes if args.processes > 1 else args.workers
    output = []
    with executor_type(max_workers=worker_count) as executor:
        futures = [executor.submit(run_client_job, job) for job in jobs]
        for future in as_completed(futures):
            output.append(future.result())
    elapsed = time.time() - started

    # Each worker returns its client record and private request stream as a tuple.
    client_records = [item[0] for item in output]
    request_records = [row for item in output for row in item[1]]
    config["source_addresses"] = args.source_address
    root = Path(args.output_root)
    root.mkdir(parents=True, exist_ok=True)
    directory = root / f"{safe_component(args.configuration)}-{run_id}"
    directory.mkdir()
    summary = summarize(request_records, client_records, config, elapsed)
    config.pop("students", None)
    config.pop("source_addresses", None)
    config["started_at"] = timestamp(started)
    config["completed_at"] = timestamp()
    config["arrival_offsets_seconds"] = offsets
    (directory / "manifest.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
    (directory / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    write_jsonl(directory / "requests.jsonl", request_records)
    write_jsonl(directory / "clients.jsonl", client_records)
    print(json.dumps({"result_dir": str(directory), **summary}, separators=(",", ":")))


if __name__ == "__main__":
    main()

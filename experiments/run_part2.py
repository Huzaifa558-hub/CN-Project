"""Reproducible E1-E3 runner; outputs are private runtime artifacts."""
import argparse
import csv
from contextlib import closing
import json
import math
import os
import platform
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
T_CRITICAL = {5: 2.776, 6: 2.571, 7: 2.447, 8: 2.365, 9: 2.306, 10: 2.262,
              11: 2.228, 12: 2.201, 13: 2.179, 14: 2.160, 15: 2.145, 16: 2.131,
              17: 2.120, 18: 2.110, 19: 2.101, 20: 2.093, 25: 2.064, 30: 2.045}


def json_lines(path):
    with path.open(encoding="utf-8") as src:
        for line in src:
            if line.strip():
                yield json.loads(line)


def confidence(values):
    if len(values) < 2:
        return None
    mean = statistics.mean(values)
    se = statistics.stdev(values) / math.sqrt(len(values))
    df = len(values)
    t = T_CRITICAL.get(df, 2.045 if df < 30 else 1.96)
    return {"mean": mean, "low95": mean - t * se, "high95": mean + t * se, "n": df,
            "method": "two-sided Student-t interval on independent run-level values"}


def verify_acknowledgements(db_path, request_path, exam):
    checked = 0
    missing = []
    with closing(sqlite3.connect(db_path)) as db:
        for record in json_lines(request_path):
            operation = record["operation"]
            if record["eventual_result"] != "ok" or operation not in ("SAVE", "SUBMIT"):
                continue
            ack = record.get("ack") or {}
            fields = record.get("fields") or {}
            student = record["client_id"]
            seq = fields.get("seq")
            row = db.execute(
                "SELECT payload,result FROM operations WHERE student=? AND exam=? AND seq=?",
                (student, exam, seq),
            ).fetchone()
            checked += 1
            if row is None:
                missing.append({"client_id": student, "operation": operation, "seq": seq,
                                "reason": "missing durable operation"})
                continue
            payload = json.loads(row[0])
            if operation == "SAVE":
                expected = ["SAVE", fields["question"], fields["answer"]]
            else:
                expected = ["SUBMIT", fields["answers"]]
            if payload != expected:
                missing.append({"client_id": student, "operation": operation, "seq": seq,
                                "reason": "durable payload differs from acknowledged request"})
                continue
            stored_result = json.loads(row[1])
            if ack.get("seq") != stored_result.get("seq"):
                missing.append({"client_id": student, "operation": operation, "seq": seq,
                                "reason": "ACK sequence differs from durable result"})
                continue
            if operation == "SUBMIT":
                submitted = db.execute(
                    "SELECT receipt,snapshot FROM submissions WHERE student=? AND exam=?",
                    (student, exam),
                ).fetchone()
                if (submitted is None or submitted[0] != ack.get("receipt")
                        or json.loads(submitted[1]) != fields["answers"]):
                    missing.append({"client_id": student, "operation": operation, "seq": seq,
                                    "reason": "durable submission receipt/snapshot mismatch"})
    return {"acknowledged_mutations_checked": checked,
            "durable_acknowledged_mutations": checked - len(missing),
            "missing_or_mismatched": missing,
            "passed": not missing}


def server_command(transport, args, db, backlog, nodelay, group_size, group_window):
    script = "server_threaded.py" if transport == "threaded" else "server_async.py"
    command = [sys.executable, script, "--host", "127.0.0.1", "--port", "0",
               "--db", str(db), "--backlog", str(backlog),
               "--connections", str(args.connections), "--requests", str(args.requests),
               "--queue", str(args.queue), "--group-commit-size", str(group_size),
               "--group-commit-window-ms", str(group_window)]
    command.append("--tcp-nodelay" if nodelay else "--no-tcp-nodelay")
    return command


def start_server(command, log_path, timeout):
    log = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                               env={**os.environ, "PYTHONUNBUFFERED": "1"})
    deadline = time.monotonic() + timeout
    port = None
    while time.monotonic() < deadline:
        log.flush()
        try:
            with log_path.open(encoding="utf-8") as src:
                for line in src:
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if event.get("event") == "ready":
                        port = event["port"]
                        break
        except OSError:
            pass
        if port is not None:
            return process, log, port
        if process.poll() is not None:
            break
        time.sleep(.05)
    stop_server(process, log)
    raise RuntimeError(f"server did not become ready; inspect {log_path}")


def stop_server(process, log):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    log.close()


def prepare_database(template, db_path, roster, exam_file):
    with closing(sqlite3.connect(template)) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    shutil.copy2(template, db_path)
    for suffix in ("-wal", "-shm"):
        leftover = Path(str(db_path) + suffix)
        if leftover.exists():
            leftover.unlink()


def set_exam_deadline(db_path, deadline):
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("UPDATE exams SET deadline=? WHERE id='part2'", (deadline,))
        db.commit()


def make_run_plan(args):
    transports = ["threaded", "asyncio"]
    plan = []
    if args.suite in ("e1", "all"):
        users = sorted(set(min(n, args.max_users) for n in (100, 500, 1000, 1500, 2000)))
        for transport in transports:
            for count in users:
                for rep in range(args.repetitions):
                    plan.append({"experiment": "E1", "transport": transport, "users": count,
                                 "arrival_seconds": 10, "backlog": args.backlogs[0],
                                 "nodelay": True, "group_size": 1, "group_window": 0,
                                 "repetition": rep})
    if args.suite in ("e2", "all"):
        for transport in transports:
            for arrival in (10, 60):
                for backlog in args.backlogs:
                    for rep in range(args.repetitions):
                        plan.append({"experiment": "E2", "transport": transport,
                                     "users": args.max_users, "arrival_seconds": arrival,
                                     "backlog": backlog, "nodelay": True,
                                     "group_size": 1, "group_window": 0, "repetition": rep})
    if args.suite in ("e3", "all"):
        for transport in transports:
            for nodelay in (True, False):
                for group_size, group_window in ((1, 0), (64, 2)):
                    for rep in range(args.repetitions):
                        plan.append({"experiment": "E3", "transport": transport,
                                     "users": args.max_users, "arrival_seconds": 0,
                                     "backlog": args.backlogs[0], "nodelay": nodelay,
                                     "group_size": group_size, "group_window": group_window,
                                     "repetition": rep})
    return plan


def scenario_name(config):
    return "|".join(str(value) for value in (
        config["experiment"], config["transport"], f"users={config['users']}",
        f"arrival={config['arrival_seconds']}s", f"backlog={config['backlog']}",
        f"nodelay={config['nodelay']}", f"group={config['group_size']}x{config['group_window']}ms",
    ))


def analyze(run_rows, output):
    grouped = {}
    for row in run_rows:
        grouped.setdefault(row["scenario"], []).append(row)
    analysis = []
    for scenario, rows in grouped.items():
        metrics = {}
        for key in ("throughput_requests_per_second", "failure_rate", "timeout_rate",
                    "p95_latency_ms", "p99_latency_ms", "mean_latency_ms"):
            metrics[key] = confidence([row[key] for row in rows if row.get(key) is not None])
        analysis.append({"scenario": scenario, "repetitions": len(rows),
                         "required_repetitions_met": len(rows) >= 5,
                         "metrics_run_level_mean_ci95": metrics,
                         "percentile_note": "CI is for the mean of independent per-run percentiles; raw request percentiles are not pooled."})
    (output / "analysis.json").write_text(json.dumps(analysis, indent=2), encoding="utf-8")
    with (output / "analysis.csv").open("w", newline="", encoding="utf-8") as dest:
        writer = csv.writer(dest)
        writer.writerow(["scenario", "repetitions", "required_repetitions_met",
                         "throughput_mean", "throughput_low95", "throughput_high95",
                         "p95_mean_ms", "p95_low95_ms", "p95_high95_ms"])
        for row in analysis:
            throughput = row["metrics_run_level_mean_ci95"]["throughput_requests_per_second"] or {}
            p95 = row["metrics_run_level_mean_ci95"]["p95_latency_ms"] or {}
            writer.writerow([row["scenario"], row["repetitions"], row["required_repetitions_met"],
                             throughput.get("mean"), throughput.get("low95"), throughput.get("high95"),
                             p95.get("mean"), p95.get("low95"), p95.get("high95")])
    write_svg(analysis, output / "throughput.svg", "Mean request throughput by configuration",
              "Requests per second", "throughput_requests_per_second")
    write_svg(analysis, output / "p95-latency.svg", "Mean of per-run p95 latency by configuration",
              "Latency (ms)", "p95_latency_ms")


def write_svg(analysis, path, title, y_label, metric):
    width = max(1000, len(analysis) * 44 + 220)
    height = 620
    left, top, chart_width, chart_height = 90, 60, width - 130, 430
    values = []
    for row in analysis:
        interval = row["metrics_run_level_mean_ci95"].get(metric)
        values.append(interval["mean"] if interval else 0)
    max_value = max(values, default=1) or 1
    bar_width = max(4, min(22, chart_width / max(1, len(values)) * .65))
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<style>text{font-family:Arial,sans-serif;fill:#222}.bar{fill:#2878b5}.grid{stroke:#ccc;stroke-width:1}</style>',
        f'<text x="{width/2}" y="28" text-anchor="middle" font-size="18">{title}</text>',
        f'<text x="18" y="{top + chart_height/2}" transform="rotate(-90 18 {top + chart_height/2})" text-anchor="middle">{y_label}</text>',
    ]
    for tick in range(6):
        y = top + chart_height - tick * chart_height / 5
        value = max_value * tick / 5
        parts.append(f'<line class="grid" x1="{left}" y1="{y:.1f}" x2="{left+chart_width}" y2="{y:.1f}"/>')
        parts.append(f'<text x="{left-8}" y="{y+4:.1f}" text-anchor="end" font-size="10">{value:.1f}</text>')
    for index, row in enumerate(analysis):
        value = values[index]
        x = left + (index + .5) * chart_width / max(1, len(values))
        bar_height = value / max_value * chart_height
        y = top + chart_height - bar_height
        parts.append(f'<rect class="bar" x="{x-bar_width/2:.1f}" y="{y:.1f}" width="{bar_width:.1f}" height="{bar_height:.1f}"/>')
        label = row["scenario"].replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        parts.append(f'<text x="{x:.1f}" y="{top+chart_height+12}" transform="rotate(55 {x:.1f} {top+chart_height+12})" font-size="8">{label}</text>')
    parts.append("</svg>")
    path.write_text("\n".join(parts), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--suite", choices=("e1", "e2", "e3", "all"), default="all")
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--max-users", type=int, default=2000)
    parser.add_argument("--backlogs", default="128,4096")
    parser.add_argument("--connections", type=int, default=2048)
    parser.add_argument("--requests", type=int, default=256)
    parser.add_argument("--queue", type=int, default=512)
    parser.add_argument("--workers", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261214)
    parser.add_argument("--results-root", default="runtime/part2-results")
    parser.add_argument("--run-timeout-seconds", type=int, default=3600)
    parser.add_argument("--deadline-lead-seconds", type=int, default=120)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.repetitions < 1 or args.max_users < 1:
        parser.error("--repetitions and --max-users must be positive")
    args.backlogs = [int(value) for value in args.backlogs.split(",")]
    if not args.backlogs or any(value < 1 for value in args.backlogs):
        parser.error("--backlogs must contain positive comma-separated integers")
    plan = make_run_plan(args)
    print(json.dumps({"suite": args.suite, "planned_runs": len(plan), "repetitions": args.repetitions,
                      "max_users": args.max_users, "linux_somaxconn": (
                          Path("/proc/sys/net/core/somaxconn").read_text().strip()
                          if platform.system() == "Linux" and Path("/proc/sys/net/core/somaxconn").exists()
                          else None)}))
    if args.dry_run:
        for config in plan:
            print(scenario_name(config), "rep", config["repetition"] + 1)
        return

    root = Path(args.results_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    output = root / f"{args.suite}-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:8]}"
    output.mkdir()
    roster = output / "students.csv"
    template = output / "template.sqlite3"
    exam_file = output / "exam.json"
    subprocess.run([sys.executable, "admin.py", "generate", str(roster), "--count", str(args.max_users)],
                   cwd=ROOT, check=True)
    exam = {"id": "part2", "title": "Part 2 synthetic load exam",
            "deadline": int(time.time()) + 86400,
            "questions": [{"id": f"q{i}", "prompt": f"Synthetic load question {i}"} for i in range(1, 5)]}
    exam_file.write_text(json.dumps(exam), encoding="utf-8")
    for command in (
        [sys.executable, "admin.py", "--db", str(template), "init"],
        [sys.executable, "admin.py", "--db", str(template), "import-students", str(roster)],
        [sys.executable, "admin.py", "--db", str(template), "load-exam", str(exam_file)],
        [sys.executable, "admin.py", "--db", str(template), "enroll", "part2", "--all"],
    ):
        subprocess.run(command, cwd=ROOT, check=True, stdout=subprocess.DEVNULL)

    metadata = {"suite": args.suite, "python": sys.version, "platform": platform.platform(),
                "seed_base": args.seed, "repetitions": args.repetitions,
                "requested_max_users": args.max_users,
                "linux_somaxconn": (Path("/proc/sys/net/core/somaxconn").read_text().strip()
                                    if platform.system() == "Linux" and Path("/proc/sys/net/core/somaxconn").exists()
                                    else "unavailable on this host"),
                "somaxconn_change": "not attempted; requires external Linux/container sysctl authorization"}
    (output / "manifest.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    run_rows = []
    failures = []
    for index, config in enumerate(plan):
        scenario = scenario_name(config)
        run_dir = output / f"run-{index+1:04d}"
        run_dir.mkdir()
        db_path = run_dir / "exam.sqlite3"
        prepare_database(template, db_path, roster, exam_file)
        exam_deadline = None
        if config["experiment"] == "E3":
            if args.deadline_lead_seconds <= 5:
                parser.error("--deadline-lead-seconds must exceed the five-second E3 spike window")
            exam_deadline = int(time.time()) + args.deadline_lead_seconds
            set_exam_deadline(db_path, exam_deadline)
        server_log = run_dir / "server.jsonl"
        command = server_command(config["transport"], args, db_path, config["backlog"],
                                 config["nodelay"], config["group_size"], config["group_window"])
        server_proc = None
        server_out = None
        try:
            server_proc, server_out, port = start_server(command, server_log, 30)
            load_args = [
                sys.executable, "-m", "loadgen.realistic", str(roster), "part2",
                "--host", "127.0.0.1", "--port", str(port),
                "--users", str(config["users"]),
                "--workers", str(config["users"] if config["experiment"] == "E3" else min(args.workers, config["users"])),
                "--processes", "1",
                "--seed", str(args.seed + index),
                "--arrival-window-seconds", str(config["arrival_seconds"]),
                "--session-seconds", "0",
                "--no-heartbeats",
                "--configuration", scenario,
                "--model", config["experiment"],
                "--output-root", str(run_dir / "load"),
                "--submit-spike-seconds", "5" if config["experiment"] == "E3" else "0",
            ]
            if config["experiment"] == "E3":
                load_args.append("--synchronize-submits")
                load_args.append("--deadline-spike")
            result = subprocess.run(load_args, cwd=ROOT, capture_output=True, text=True,
                                    timeout=args.run_timeout_seconds)
            (run_dir / "loadgen.stdout.txt").write_text(result.stdout, encoding="utf-8")
            (run_dir / "loadgen.stderr.txt").write_text(result.stderr, encoding="utf-8")
            if result.returncode:
                raise RuntimeError(f"load generator exited {result.returncode}: {result.stderr[-2000:]}")
            load_summary = json.loads(result.stdout.strip().splitlines()[-1])
            load_dir = Path(load_summary["result_dir"])
            correctness = verify_acknowledgements(db_path, load_dir / "requests.jsonl", "part2")
            run_row = {
                **config, "scenario": scenario, "seed": args.seed + index,
                "exam_deadline_epoch": exam_deadline,
                "mean_latency_ms": load_summary["latency_ms"]["mean"],
                "p95_latency_ms": load_summary["latency_ms"]["p95"],
                "p99_latency_ms": load_summary["latency_ms"]["p99"],
                "throughput_requests_per_second": load_summary["throughput_requests_per_second"],
                "failure_rate": load_summary["failure_rate"],
                "timeout_rate": load_summary["timeout_rate"],
                "clients_submitted": load_summary["clients_submitted"],
                "eventual_errors": load_summary["eventual_errors"],
                "correctness": correctness,
                "result_directory": str(load_dir),
            }
            if not correctness["passed"]:
                raise RuntimeError("acknowledged mutations failed durable-state reconciliation")
            run_rows.append(run_row)
            (run_dir / "run-summary.json").write_text(json.dumps(run_row, indent=2), encoding="utf-8")
        except Exception as exc:
            failure = {"scenario": scenario, "run_directory": str(run_dir), "error": str(exc)}
            failures.append(failure)
            (run_dir / "failure.json").write_text(json.dumps(failure, indent=2), encoding="utf-8")
        finally:
            if server_proc is not None:
                stop_server(server_proc, server_out)
    (output / "completed-runs.json").write_text(json.dumps(run_rows, indent=2), encoding="utf-8")
    (output / "failed-runs.json").write_text(json.dumps(failures, indent=2), encoding="utf-8")
    analyze(run_rows, output)
    print(json.dumps({"result_dir": str(output), "completed_runs": len(run_rows),
                      "failed_runs": len(failures), "planned_runs": len(plan)}))


if __name__ == "__main__":
    main()

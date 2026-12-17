"""Reproducible Part 3 multi-network & transport-layer experiment runner (E4-E8)."""
import argparse
import csv
from concurrent.futures import ThreadPoolExecutor
import json
import shlex
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "runtime" / "part3-results"
CONTAINER_ROSTER = "/app/runtime/part3-results/part3_students.csv"
TEMPLATE_DB = "/tmp/part3_template.sqlite3"
EXAM_FILE = ROOT / "data" / "examples" / "exam.json"


def run_cmd(cmd, timeout=300):
    proc = subprocess.run(
        cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout
    )
    return proc.returncode, proc.stdout, proc.stderr


def dc_exec(service, cmd, timeout=300):
    return run_cmd(
        ["docker", "compose", "--profile", "lab", "exec", "-T", service] + cmd,
        timeout=timeout,
    )


def get_exam_id():
    data = json.loads(EXAM_FILE.read_text(encoding="utf-8-sig"))
    return data["id"]


def prepare_shared_roster_and_template_db(exam_id, count=40):
    rc, _, err = dc_exec(
        "lab_server_threaded",
        [
            "bash",
            "-c",
            (
                f"rm -f {CONTAINER_ROSTER} {TEMPLATE_DB} && "
                f"python admin.py generate {CONTAINER_ROSTER} --count {count} && "
                f"python admin.py --db {TEMPLATE_DB} init && "
                f"python admin.py --db {TEMPLATE_DB} import-students {CONTAINER_ROSTER} && "
                f"python admin.py --db {TEMPLATE_DB} load-exam data/examples/exam.json && "
                f"python admin.py --db {TEMPLATE_DB} enroll {exam_id} --all"
            ),
        ],
        timeout=90,
    )
    if rc != 0:
        raise RuntimeError(f"Failed preparing template DB: {err}")

    rc2, _, err2 = dc_exec(
        "lab_server_asyncio",
        [
            "bash",
            "-c",
            (
                f"rm -f {TEMPLATE_DB} && "
                f"python admin.py --db {TEMPLATE_DB} init && "
                f"python admin.py --db {TEMPLATE_DB} import-students {CONTAINER_ROSTER} && "
                f"python admin.py --db {TEMPLATE_DB} load-exam data/examples/exam.json && "
                f"python admin.py --db {TEMPLATE_DB} enroll {exam_id} --all"
            ),
        ],
        timeout=90,
    )
    if rc2 != 0:
        raise RuntimeError(f"Failed preparing asyncio template DB: {err2}")


def capture_transport_counters(service="lab_server_threaded"):
    """Read kernel TCP MIB counters (/proc/net/snmp) and socket stats (ss -s)."""
    rc, out, _ = dc_exec(
        service,
        [
            "python",
            "-c",
            (
                "import subprocess, pathlib;"
                "snmp = pathlib.Path('/proc/net/snmp').read_text();"
                "ss = subprocess.check_output(['ss', '-s'], text=True);"
                "print('===SNMP==='); print(snmp);"
                "print('===SS==='); print(ss)"
            ),
        ],
        timeout=20,
    )
    tcp_counters = {}
    if rc == 0 and "===SNMP===" in out:
        snmp_part = out.split("===SNMP===")[1].split("===SS===")[0].strip().splitlines()
        for i in range(len(snmp_part) - 1):
            if snmp_part[i].startswith("Tcp:") and snmp_part[i + 1].startswith("Tcp:"):
                keys = snmp_part[i].split()[1:]
                vals = snmp_part[i + 1].split()[1:]
                for k, v in zip(keys, vals):
                    try:
                        tcp_counters[k] = int(v)
                    except ValueError:
                        pass
    return {"raw": out if rc == 0 else "", "tcp_snmp": tcp_counters}


def snmp_delta(before, after):
    keys = ["ActiveOpens", "PassiveOpens", "EstabResets", "InSegs", "OutSegs", "RetransSegs", "InErrs", "OutRsts"]
    b = before.get("tcp_snmp", {})
    a = after.get("tcp_snmp", {})
    return {k: max(0, a.get(k, 0) - b.get(k, 0)) for k in keys}


def start_temp_server(service, script, port, db_path, exam_id, extra_args=None):
    pid_file = f"/tmp/srv_{port}.pid"
    stop_temp_server(service, script, port)
    command = shlex.join(["python", script, "--host", "0.0.0.0", "--port", str(port),
                          "--db", db_path, *(extra_args or [])])
    cmd = (
        f"set -e; rm -f {db_path} {db_path}-wal {db_path}-shm; "
        f"cp {TEMPLATE_DB} {db_path}; "
        f"nohup {command} </dev/null >/tmp/srv_{port}.log 2>&1 & echo $! > {pid_file}"
    )
    rc, out, err = dc_exec(service, ["bash", "-c", cmd], timeout=30)
    if rc != 0:
        raise RuntimeError(f"Server start failed on {service}:{port}: {out} {err}")
    for _ in range(20):
        rc, out, _ = dc_exec(service, ["ss", "-H", "-lnt", f"sport = :{port}"])
        if rc == 0 and out.strip():
            return
        time.sleep(0.15)
    raise RuntimeError(f"Server did not listen on {service}:{port}")


def stop_temp_server(service, script, port):
    pid_file = f"/tmp/srv_{port}.pid"
    dc_exec(
        service,
        ["bash", "-c", f"[ -f {pid_file} ] && kill $(cat {pid_file}) 2>/dev/null || true; rm -f {pid_file}"],
        timeout=15,
    )
    for _ in range(20):
        rc, out, err = dc_exec(service, ["ss", "-H", "-lnt", f"sport = :{port}"])
        if rc != 0:
            raise RuntimeError(f"Could not inspect {service}:{port}: {err}")
        if not out.strip():
            return
        time.sleep(0.15)
    raise RuntimeError(f"Server still listening on {service}:{port} after stop")


def run_client_load(
    client_service,
    target_host,
    target_port,
    exam_id,
    users,
    seed,
    mode="persistent",
    arrival=3.0,
    spike=False,
    group_label="",
):
    out_dir = f"/app/runtime/part3-results/raw_{group_label}_{seed}"
    args = [
        "python",
        "-m",
        "loadgen.realistic",
        CONTAINER_ROSTER,
        exam_id,
        "--host",
        target_host,
        "--port",
        str(target_port),
        "--users",
        str(users),
        "--workers",
        str(users),
        "--processes",
        "1",
        "--seed",
        str(seed),
        "--arrival-window-seconds",
        str(arrival),
        "--session-seconds",
        "0",
        "--no-heartbeats",
        "--disconnect-rate",
        "0",
        "--lost-ack-rate",
        "0",
        "--slow-client-rate",
        "0",
        "--slow-reader-rate",
        "0",
        "--connection-mode",
        mode,
        "--group-label",
        group_label or client_service,
        "--output-root",
        out_dir,
    ]
    if spike:
        args.extend(["--submit-spike-seconds", "3", "--synchronize-submits", "--deadline-spike"])

    t0 = time.perf_counter()
    rc, stdout, stderr = dc_exec(client_service, args, timeout=240)
    wall_s = round(time.perf_counter() - t0, 3)
    if rc != 0:
        return {
            "ok": False,
            "error": stderr[-800:],
            "wall_s": wall_s,
            "client_service": client_service,
        }
    summary = json.loads(stdout.strip().splitlines()[-1])
    return {
        "ok": True,
        "client_service": client_service,
        "group_label": group_label or client_service,
        "users": users,
        "connection_mode": mode,
        "wall_s": wall_s,
        "mean_ms": round(summary["latency_ms"]["mean"], 2),
        "p95_ms": round(summary["latency_ms"]["p95"], 2),
        "p99_ms": round(summary["latency_ms"]["p99"], 2),
        "throughput_rps": round(summary["throughput_requests_per_second"], 2),
        "failure_rate": round(summary["failure_rate"], 4),
        "timeout_rate": round(summary["timeout_rate"], 4),
        "clients_submitted": summary["clients_submitted"],
    }


def run_e4_network_profiles(exam_id, repeats=2):
    """E4: Compare Campus, Broadband, and Mobile network profiles (RTT, loss, bandwidth, TCP retransmits)."""
    rows = []
    profiles = [
        ("campus_clients", "campus_4ms_100mbit_nat", 12),
        ("broadband_clients", "broadband_30ms_0.1pct_10mbit", 12),
        ("mobile_clients", "mobile_120ms_jitter_2pct_2mbit", 8),
    ]
    for rep in range(repeats):
        for svc, label, users in profiles:
            port = 9120 + rep
            start_temp_server("lab_server_threaded", "server_threaded.py", port, f"/tmp/e4_{port}.sqlite3", exam_id)
            before = capture_transport_counters("lab_server_threaded")
            res = run_client_load(
                svc, "10.10.0.10", port, exam_id, users=users,
                seed=4000 + rep * 10 + users, group_label=f"E4_{label}"
            )
            after = capture_transport_counters("lab_server_threaded")
            stop_temp_server("lab_server_threaded", "server_threaded.py", port)
            res["experiment"] = "E4_network_profiles"
            res["profile"] = label
            res["tcp_delta"] = snmp_delta(before, after)
            rows.append(res)
    return rows


def run_e5_connection_modes(exam_id, repeats=2):
    """E5: Persistent vs Per-Request TCP connections over Broadband & Mobile links."""
    rows = []
    cases = [
        ("broadband_clients", "broadband", "persistent", 10),
        ("broadband_clients", "broadband", "per-request", 10),
        ("mobile_clients", "mobile", "persistent", 6),
        ("mobile_clients", "mobile", "per-request", 6),
    ]
    for rep in range(repeats):
        for svc, net_name, mode, users in cases:
            port = 9130 + rep
            start_temp_server("lab_server_threaded", "server_threaded.py", port, f"/tmp/e5_{port}.sqlite3", exam_id)
            before = capture_transport_counters("lab_server_threaded")
            res = run_client_load(
                svc, "10.10.0.10", port, exam_id, users=users,
                seed=5000 + rep * 10 + len(mode), mode=mode, group_label=f"E5_{net_name}_{mode}"
            )
            after = capture_transport_counters("lab_server_threaded")
            stop_temp_server("lab_server_threaded", "server_threaded.py", port)
            res["experiment"] = "E5_persistent_vs_per_request"
            res["profile"] = net_name
            res["tcp_delta"] = snmp_delta(before, after)
            rows.append(res)
    return rows


def run_e6_tcp_nodelay(exam_id, repeats=2):
    """E6: Effect of TCP_NODELAY (Nagle disabled vs enabled) on interactive exam RPC latency."""
    rows = []
    for rep in range(repeats):
        for nodelay, flag in [(True, "--tcp-nodelay"), (False, "--no-tcp-nodelay")]:
            port = 9140 + rep
            start_temp_server(
                "lab_server_threaded", "server_threaded.py", port, f"/tmp/e6_{port}.sqlite3", exam_id, extra_args=[flag]
            )
            before = capture_transport_counters("lab_server_threaded")
            res = run_client_load(
                "broadband_clients", "10.10.0.10", port, exam_id, users=10,
                seed=6000 + rep * 10 + int(nodelay), mode="persistent", group_label=f"E6_nodelay_{nodelay}"
            )
            after = capture_transport_counters("lab_server_threaded")
            stop_temp_server("lab_server_threaded", "server_threaded.py", port)
            res["experiment"] = "E6_tcp_nodelay"
            res["tcp_nodelay"] = nodelay
            res["tcp_delta"] = snmp_delta(before, after)
            rows.append(res)
    return rows


def run_e7_heterogeneous_spike(exam_id):
    """E7: Concurrent Campus + Broadband + Mobile deadline submit spike (Threaded vs Asyncio)."""
    rows = []
    engines = [
        ("lab_server_threaded", "server_threaded.py", "10.10.0.10", 9150, "threaded"),
        ("lab_server_asyncio", "server_async.py", "10.10.0.11", 9151, "asyncio"),
    ]
    for svc, script, ip, port, eng_name in engines:
        start_temp_server(svc, script, port, f"/tmp/e7_{eng_name}.sqlite3", exam_id)
        before = capture_transport_counters(svc)
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_campus = pool.submit(
                run_client_load, "campus_clients", ip, port, exam_id, 12, 7001, "persistent", 2.0, True, f"E7_{eng_name}_campus"
            )
            f_broad = pool.submit(
                run_client_load, "broadband_clients", ip, port, exam_id, 10, 7002, "persistent", 2.0, True, f"E7_{eng_name}_broadband"
            )
            f_mobile = pool.submit(
                run_client_load, "mobile_clients", ip, port, exam_id, 6, 7003, "persistent", 2.0, True, f"E7_{eng_name}_mobile"
            )
            sub_results = [f_campus.result(), f_broad.result(), f_mobile.result()]
        after = capture_transport_counters(svc)
        stop_temp_server(svc, script, port)
        for r in sub_results:
            r["experiment"] = "E7_heterogeneous_deadline_spike"
            r["engine"] = eng_name
            r["tcp_delta"] = snmp_delta(before, after)
            rows.append(r)
    return rows


def run_e8_security_and_nat_policy(exam_id):
    """E8: Adversarial security_host flood + NAT-aware vs naive per-IP rate limiting."""
    _, nat_table, _ = dc_exec("lab_router", ["iptables", "-t", "nat", "-L", "POSTROUTING", "-v", "-n"], timeout=15)

    port = 9160
    flood_code = (
        "import socket, time;"
        "socks = [];"
        "t_end = time.time() + 4.5;"
        "\nwhile time.time() < t_end:\n"
        "  try:\n"
        "    s = socket.socket(); s.settimeout(0.3); s.connect(('10.10.0.10', 9160)); socks.append(s)\n"
        "  except Exception:\n"
        "    pass\n"
        "  time.sleep(0.02)\n"
        "print('held_sockets=', len(socks));"
        "[s.close() for s in socks]"
    )

    # Policy A: Naive tight connection cap (--connections 4) -> throttles NATted Campus subnet sharing 10.10.0.2!
    start_temp_server(
        "lab_server_threaded", "server_threaded.py", port, "/tmp/e8_naive.sqlite3", exam_id, extra_args=["--connections", "4"]
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_attack_naive = pool.submit(dc_exec, "security_host", ["python", "-c", flood_code], 20)
        time.sleep(0.4)
        campus_naive = run_client_load(
            "campus_clients", "10.10.0.10", port, exam_id, users=10, seed=8001,
            mode="persistent", arrival=1.5, group_label="E8_naive_per_ip_limit"
        )
        _, atk_out_naive, _ = f_attack_naive.result()
    stop_temp_server("lab_server_threaded", "server_threaded.py", port)

    # Policy B: NAT-aware capacity + authenticated session concurrency (--connections 64, --requests 64)
    start_temp_server(
        "lab_server_threaded", "server_threaded.py", port, "/tmp/e8_nataware.sqlite3", exam_id,
        extra_args=["--connections", "64", "--requests", "64"]
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_attack_aware = pool.submit(dc_exec, "security_host", ["python", "-c", flood_code], 20)
        time.sleep(0.4)
        campus_aware = run_client_load(
            "campus_clients", "10.10.0.10", port, exam_id, users=10, seed=8002,
            mode="persistent", arrival=1.5, group_label="E8_nat_aware_policy"
        )
        _, atk_out_aware, _ = f_attack_aware.result()
    stop_temp_server("lab_server_threaded", "server_threaded.py", port)

    return {
        "experiment": "E8_security_and_nat_policy",
        "nat_evidence": nat_table.strip(),
        "naive_per_ip_limit_policy": {
            "attacker_output": atk_out_naive.strip(),
            "campus_nat_clients": campus_naive,
        },
        "nat_aware_policy": {
            "attacker_output": atk_out_aware.strip(),
            "campus_nat_clients": campus_aware,
        },
    }


def write_csv_summary(all_rows, path):
    fieldnames = [
        "experiment", "group_label", "client_service", "users", "connection_mode",
        "mean_ms", "p95_ms", "p99_ms", "throughput_rps", "failure_rate",
        "timeout_rate", "clients_submitted", "retrans_segs", "out_segs", "in_segs",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in all_rows:
            if not r.get("ok"):
                continue
            td = r.get("tcp_delta") or {}
            writer.writerow({
                "experiment": r.get("experiment", ""),
                "group_label": r.get("group_label", ""),
                "client_service": r.get("client_service", ""),
                "users": r.get("users", ""),
                "connection_mode": r.get("connection_mode", ""),
                "mean_ms": r.get("mean_ms", ""),
                "p95_ms": r.get("p95_ms", ""),
                "p99_ms": r.get("p99_ms", ""),
                "throughput_rps": r.get("throughput_rps", ""),
                "failure_rate": r.get("failure_rate", ""),
                "timeout_rate": r.get("timeout_rate", ""),
                "clients_submitted": r.get("clients_submitted", ""),
                "retrans_segs": td.get("RetransSegs", 0),
                "out_segs": td.get("OutSegs", 0),
                "in_segs": td.get("InSegs", 0),
            })


def main():
    parser = argparse.ArgumentParser(description="Run Part 3 multi-network transport experiments (E4-E8).")
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    exam_id = get_exam_id()
    print(f"[Part 3] Preparing 40-student template DB for exam '{exam_id}'...", flush=True)
    prepare_shared_roster_and_template_db(exam_id, count=40)

    print("[Part 3] Running E4: Network Profile Baseline (Campus vs Broadband vs Mobile)...", flush=True)
    e4 = run_e4_network_profiles(exam_id, repeats=args.repeats)

    print("[Part 3] Running E5: Persistent vs Per-Request Connections...", flush=True)
    e5 = run_e5_connection_modes(exam_id, repeats=args.repeats)

    print("[Part 3] Running E6: TCP_NODELAY (Nagle Off vs On)...", flush=True)
    e6 = run_e6_tcp_nodelay(exam_id, repeats=args.repeats)

    print("[Part 3] Running E7: Heterogeneous Deadline Submit Spike (Threaded vs Asyncio)...", flush=True)
    e7 = run_e7_heterogeneous_spike(exam_id)

    print("[Part 3] Running E8: Security Host Flood & NAT-Aware Rate-Limit Policy...", flush=True)
    e8 = run_e8_security_and_nat_policy(exam_id)

    flat_rows = e4 + e5 + e6 + e7
    summary = {
        "exam_id": exam_id,
        "E4_network_profiles": e4,
        "E5_persistent_vs_per_request": e5,
        "E6_tcp_nodelay": e6,
        "E7_heterogeneous_deadline_spike": e7,
        "E8_security_and_nat_policy": e8,
    }
    json_path = RESULTS_DIR / "part3_summary.json"
    csv_path = RESULTS_DIR / "part3_metrics.csv"
    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    write_csv_summary(flat_rows, csv_path)
    print(f"[Part 3] DONE! Saved {json_path} and {csv_path}", flush=True)


if __name__ == "__main__":
    main()

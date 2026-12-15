"""Verify Docker lab routing, NAT masquerading, tc/netem RTTs, and security isolation."""
import json
import re
import subprocess
import sys
from pathlib import Path


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True, text=True)
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def ping_rtt(container, target="10.10.0.10", count=10):
    rc, out, err = run(["docker", "compose", "--profile", "lab", "exec", "-T", container,
                        "ping", "-c", str(count), "-i", "0.2", target])
    match = re.search(r"rtt min/avg/max/mdev = ([0-9.]+)/([0-9.]+)/([0-9.]+)/([0-9.]+) ms", out)
    loss_match = re.search(r"([0-9.]+)% packet loss", out)
    return {
        "ok": rc == 0,
        "loss_pct": float(loss_match.group(1)) if loss_match else None,
        "min_ms": float(match.group(1)) if match else None,
        "avg_ms": float(match.group(2)) if match else None,
        "max_ms": float(match.group(3)) if match else None,
        "mdev_ms": float(match.group(4)) if match else None,
        "raw": out or err,
    }


def main():
    report = {"profiles": {}, "isolation": {}, "nat_evidence": {}, "router_tc": {}}

    # 1. Measure RTTs from Campus (~4ms), Broadband (~30ms), Mobile (~120ms)
    for group in ("campus_clients", "broadband_clients", "mobile_clients"):
        report["profiles"][group] = ping_rtt(group, "10.10.0.10", count=10)

    # 2. Verify security isolation:
    # (a) security_host cannot reach external internet (e.g. 1.1.1.1)
    rc_ext, out_ext, err_ext = run(["docker", "compose", "--profile", "lab", "exec", "-T",
                                    "security_host", "ping", "-c", "2", "-W", "1", "1.1.1.1"])
    # (b) security_host cannot reach campus_clients (10.10.1.10)
    rc_lat, out_lat, err_lat = run(["docker", "compose", "--profile", "lab", "exec", "-T",
                                    "security_host", "ping", "-c", "2", "-W", "1", "10.10.1.10"])
    # (c) security_host CAN reach server port 9100 via router
    rc_srv, out_srv, _ = run([
        "docker", "compose", "--profile", "lab", "exec", "-T", "security_host",
        "python", "-c",
        "import socket; s=socket.create_connection(('10.10.0.10', 9100), 3); print('CONNECTED'); s.close()",
    ])
    report["isolation"] = {
        "external_internet_blocked": rc_ext != 0,
        "lateral_client_subnet_blocked": rc_lat != 0,
        "controlled_server_port_reachable": rc_srv == 0 and "CONNECTED" in out_srv,
    }

    # 3. Verify Campus NAT masquerading on lab_router
    _, nat_counters, _ = run(["docker", "compose", "--profile", "lab", "exec", "-T",
                              "lab_router", "iptables", "-t", "nat", "-L", "POSTROUTING", "-v", "-n"])
    _, tc_qdisc, _ = run(["docker", "compose", "--profile", "lab", "exec", "-T",
                          "lab_router", "tc", "qdisc", "show"])
    report["nat_evidence"] = nat_counters
    report["router_tc"] = tc_qdisc

    out_dir = Path("runtime/part3-lab-check")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "topology_verification.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))

    if not (report["isolation"]["external_internet_blocked"]
            and report["isolation"]["lateral_client_subnet_blocked"]
            and report["isolation"]["controlled_server_port_reachable"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
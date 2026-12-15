# Part 3 Report: Multi-Network Emulation, Transport-Layer Evaluation & NAT-Aware Security Analysis

## 1. Multi-Network Topology & Emulated Link Profiles

To evaluate the TCP Online Examination Server beyond idealized localhost loopback conditions, we constructed a 14-container, 6-subnet virtualized laboratory orchestrated via `docker compose --profile lab` and routed through a central Linux gateway (`lab_router`) running `iproute2` (`tc netem` + `tc tbf`) and `iptables` NAT/firewall rules.

| Subnet / Tier | Network CIDR | Gateway / NAT | Emulated Link Characteristics (`tc`) | Server Targets |
| :--- | :--- | :--- | :--- | :--- |
| **Server LAN** | `10.10.0.0/24` | `10.10.0.1` | Core routed backend segment (`100 Mbit/s`) | `10.10.0.10` (Threaded), `10.10.0.11` (Asyncio) |
| **Campus LAN** | `10.10.1.0/24` | `10.10.1.1` -> NAT `10.10.0.2` | `4 ms` RTT (`2 ms` each way), `100 Mbit/s`, `MASQUERADE` SNAT | `campus_clients` (`10.10.1.10`) |
| **Home Broadband** | `10.10.2.0/24` | `10.10.2.1` | `30 ms` RTT (`15 ms` each way), `0.1%` packet loss, `10 Mbit/s` | `broadband_clients` (`10.10.2.10`) |
| **Mobile / Cellular** | `10.10.3.0/24` | `10.10.3.1` | `120 ms` RTT (`60 ms ± 20 ms` jitter), `2.0%` packet loss, `2 Mbit/s` | `mobile_clients` (`10.10.3.10`) |
| **Monitoring** | `10.10.98.0/24` | `10.10.98.1` | Out-of-band telemetry & `tcpdump` capture (`10.10.98.10`) | `monitor_host` |
| **Untrusted / Security** | `10.10.99.0/24` | `10.10.99.1` | Isolated adversarial host (`10.10.99.10`), `DROP`ped by `FORWARD` ACL | `security_host` |

### Transport-Layer Observability
All experiments (`experiments/run_part3.py`) collected both application-layer RPC metrics (`mean`, `p95`, `p99` latency, throughput, timeout rate) and Linux kernel TCP MIB deltas from `/proc/net/snmp` (`OutSegs`, `InSegs`, `RetransSegs`) alongside socket state inspection (`ss -s`).

---

## 2. Experimental Results & Transport Analysis (E4–E8)

### Experiment E4: Network Profile Baseline (Campus vs. Broadband vs. Mobile)
We ran identical exam workflows against `server_threaded.py` across the three client subnets (`N=2` repeats per profile) using persistent TCP connections.

| Network Profile | Users | Mean Latency (ms) | p95 Latency (ms) | p99 Latency (ms) | Throughput (req/s) | Timeout Rate | Kernel `OutSegs` / `InSegs` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Campus (`4ms, 100Mbit, NAT`)** | 12 | 229.88 | 556.99 | 575.92 | 5.59 | 0.0% | 72 / 84 |
| **Broadband (`30ms, 0.1% loss, 10Mbit`)** | 12 | 278.74 | 644.13 | 670.26 | 5.45 | 0.0% | 72 / 84 |
| **Mobile (`120ms ± jitter, 2% loss, 2Mbit`)** | 8 | 388.48 | 741.89 | 741.89 | 3.44 | 0.0% | 55 / 58 |

**Transport Analysis:**
* **RTT & Loss Scaling:** Moving from Campus (`4 ms` RTT) to Mobile (`120 ms` RTT + `20 ms` jitter + `2%` loss) increases mean RPC latency by **+69.0%** (`229.88 ms` -> `388.48 ms`) and reduces per-group throughput by **38.5%** (`5.59` -> `3.44 req/s`).
* **Zero Application Timeouts:** Even under `2%` random packet loss and `20 ms` jitter on the cellular link, TCP's selective acknowledgment (SACK) and fast retransmit recover lost segments transparently without triggering application-level timeouts (`0.0%`).

---

### Experiment E5: Persistent vs. Per-Request TCP Connections
To quantify TCP handshake and slow-start overhead, we compared `persistent` sessions (reusing one TCP socket per student) against `per-request` connections (opening a fresh TCP socket per RPC) on Broadband and Mobile links (`N=2` repeats).

| Link Profile | Connection Mode | Users | Mean Latency (ms) | p95 Latency (ms) | p99 Latency (ms) | Kernel `OutSegs` / `InSegs` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Broadband (`30ms`)** | `persistent` | 10 | 268.69 | 580.65 | 607.94 | 60 / 70 |
| **Broadband (`30ms`)** | `per-request` | 10 | 272.83 | 535.80 | 562.23 | 80 / 120 |
| **Mobile (`120ms + 2% loss`)** | `persistent` | 6 | 403.21 | 752.75 | 752.75 | 44 / 45 |
| **Mobile (`120ms + 2% loss`)** | `per-request` | 6 | **531.36** | **1221.15** | **1221.15** | **58 / 73** |

**Transport Analysis:**
* **Three-Way Handshake Penalty on High-RTT Links:** On the `120 ms` Mobile profile, `per-request` mode adds at least one extra RTT (`SYN` -> `SYN-ACK` -> `ACK`) per RPC plus `FIN`/`ACK` teardown overhead, increasing kernel segment traffic by **+48.3%** (`89` -> `131` total segments) and inflating mean latency by **+31.8%** (`403.21 ms` -> `531.36 ms`).
* **Tail-Latency Amplification under Loss:** If a `SYN` or `SYN-ACK` packet is dropped by the `2%` cellular loss rate, Linux's initial RTO (`1000 ms`) triggers immediately, driving Mobile `p95` tail latency from `752.75 ms` to **`1221.15 ms` (+62.2%)**. Persistent connections completely eliminate mid-exam handshake stalls.

---

### Experiment E6: Nagle's Algorithm (`TCP_NODELAY=True` vs. `TCP_NODELAY=False`)
We tested `server_threaded.py` with `--tcp-nodelay` (`TCP_NODELAY=1`) versus `--no-tcp-nodelay` (`TCP_NODELAY=0`) across 10 Broadband clients (`N=2` repeats).

| Socket Option | Mean Latency (ms) | p95 Latency (ms) | p99 Latency (ms) | Throughput (req/s) | Kernel `OutSegs` / `InSegs` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`TCP_NODELAY=True` (Nagle Off)** | 269.40 | 553.50 | 596.30 | 4.86 | 60 / 70 |
| **`TCP_NODELAY=False` (Nagle On)** | 259.65 | 540.54 | 545.64 | 4.83 | 60 / 70 |

**Transport Analysis:**
* In `protocol.py`, every RPC frame is serialized in memory (`4-byte big-endian length prefix + UTF-8 JSON body`) and transmitted in a **single `sock.sendall()` syscall**. Because the application never performs split `write(header)` followed by `write(body)` calls, Nagle's algorithm never buffers a sub-MSS trailing fragment waiting for a Linux `40 ms` delayed ACK. Both configurations transmit identical segment counts (`60 OutSegs / 70 InSegs`) with sub-`10 ms` variance.

---

### Experiment E7: Heterogeneous Deadline Submit Spike (Threaded vs. Asyncio)
We simulated a synchronized deadline submission burst with **28 concurrent students** across all three networks simultaneously (`12` Campus + `10` Broadband + `6` Mobile) against `server_threaded.py` (`10.10.0.10`) and `server_async.py` (`10.10.0.11`).

| Server Engine | Client Tier | Users | Mean Latency (ms) | p95 Latency (ms) | Throughput (req/s) | `RetransSegs` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Threaded (`server_threaded.py`)** | Campus (`4ms`) | 12 | **719.52** | **1961.25** | **5.57** | 1 |
| **Threaded (`server_threaded.py`)** | Broadband (`30ms`) | 10 | **791.24** | **1885.51** | **4.38** | 1 |
| **Threaded (`server_threaded.py`)** | Mobile (`120ms`) | 6 | **1014.24** | 2891.55 | **2.59** | 1 |
| **Asyncio (`server_async.py`)** | Campus (`4ms`) | 12 | 894.78 | 2129.88 | 5.29 | 2 |
| **Asyncio (`server_async.py`)** | Broadband (`30ms`) | 10 | 857.18 | 2165.48 | 4.27 | 2 |
| **Asyncio (`server_async.py`)** | Mobile (`120ms`) | 6 | 1145.83 | 2751.23 | 2.38 | 2 |

**Transport & Concurrency Analysis:**
* **CPU-Bound `PBKDF2` Event-Loop Blocking:** During a simultaneous arrival/submission spike, `session.verify()` executes `PBKDF2-HMAC-SHA256` (`600,000` iterations) for password verification. In `server_async.py`, running `PBKDF2` inline on the single event loop blocks socket reads for all other connected clients, adding **+175.26 ms (+24.4%)** mean latency for Campus users (`894.78 ms` vs. `719.52 ms`) and **+131.59 ms (+13.0%)** for Mobile users (`1145.83 ms` vs. `1014.24 ms`).
* **Aggregate Spike Throughput:** `server_threaded.py` sustains **12.54 req/s** across the 28-user heterogeneous spike versus **11.94 req/s** for `server_async.py`.

---

### Experiment E8: Adversarial Flood & NAT-Aware Rate-Limit Policy
In our topology, all Campus clients (`10.10.1.0/24`) traverse `lab_router` via `iptables` SNAT (`MASQUERADE`), appearing to the server behind a **single shared source IP (`10.10.0.2`)**:

```text
Chain POSTROUTING (policy ACCEPT 0 packets, 0 bytes)
 pkts bytes target     prot opt in     out     source               destination
  483 29004 MASQUERADE  all  --  *      eth4    10.10.1.0/24         0.0.0.0/0
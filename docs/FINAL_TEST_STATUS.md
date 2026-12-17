# Final verification, 17 December 2026

This is the verification record for the merged Huzzi commit `2259b79`, with local Docker and experiment-lifecycle fixes described below. All data used in these tests was synthetic.

## Verified application behavior

- Windows Python 3.12.10, 25 tests passed in 44.915 seconds on the merged commit.
- Docker Linux, Python 3.12 image, 25 tests passed in 46.906 seconds on 17 December. The tests cover TCP framing, authentication, enrollment, retries, duplicate operations, submission, deadline checks, crash recovery, overload and group commit.
- Seven lab services started after the Dockerfile normalized shell-script line endings.
- The topology verifier measured average RTT of 4.681 ms (campus), 31.979 ms (broadband) and 127.006 ms (mobile). Its isolation probes reported external and lateral reachability blocked and the controlled server port reachable. NAT and traffic shaping were observed. The ten-packet probes observed no loss; they are too small to establish the configured loss probabilities.
- A campus student completed a real terminal exam through the router, with a forced socket reconnect between two saves. The server acknowledged sequences 1 and 2 and final submission sequence 3. Recreating the threaded server container preserved both answers and receipt `72036f9aad613a998419a2c5811e50c1`. Admin inspection matched the submitted snapshot.

## Local fixes

- Dockerfile strips Windows CRLF endings before executing the lab shell scripts. The original image failed with `pipefail\r: invalid option name`.
- The Part 3 runner now records the actual temporary server process PID, waits for its listening socket, verifies shutdown and removes stale database sidecars before copying the next fixture. The first comparison exposed reuse of a server with already-submitted students.

## Small network comparisons after the lifecycle fix

Each row is one run using the existing Part 3 runner. All submissions succeeded and the observed request failure rate was zero for these nine runs.

| Comparison | Students submitted / attempted | Mean RPC latency (ms) | p95 RPC latency (ms) |
| --- | ---: | ---: | ---: |
| Campus | 12/12 | 38.53 | 145.56 |
| Broadband | 12/12 | 71.88 | 197.90 |
| Mobile | 8/8 | 196.90 | 396.12 |
| Broadband persistent | 10/10 | 74.26 | 219.44 |
| Broadband per-request | 10/10 | 118.90 | 386.23 |
| Mobile persistent | 6/6 | 248.09 | 584.90 |
| Mobile per-request | 6/6 | 380.62 | 670.33 |
| TCP_NODELAY enabled | 10/10 | 114.07 | 352.92 |
| TCP_NODELAY disabled | 10/10 | 115.72 | 377.25 |

The corrected summaries are in `runtime/final-check/lab-benign-retest.json`. Raw data from both the initial failed comparison and retest is retained under `runtime/final-check/lab-raw/`. These small trials provide functional and transport observations. They need additional repetitions, correct assignment experiment labels and workload controls for the final analysis.

## Evidence and scope

### E2, full-roster login bursts

The isolated Linux container used Python 3.12.16, eight available CPUs, about 7.46 GiB of Docker memory, backlog 128, Linux somaxconn 4096, 2,048 connection slots, 256 request slots, a 512-entry writer queue and 2,000 client workers. Each configuration ran once with a separate fresh database copied from the 2,000-student template. The clients and server shared one container via loopback. The initial small lab retest briefly overlapped the first burst, so that run has an additional potential source of resource contention.

| Server | Planned / observed start window (s) | Logins succeeded | Failed logins | Successful login p95 (ms) | All-attempt login p95 (ms) | Submissions |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Threaded | 10 / 10.084 | 53/2000 | 1947 (97.35%) | 55329.849 | 57396.343 | 30 |
| Threaded | 60 / 59.935 | 198/2000 | 1802 (90.10%) | 5999.936 | 55940.234 | 151 |
| Asyncio | 10 / 10.017 | 25/2000 | 1975 (98.75%) | 4988.942 | 62597.480 | 0 |
| Asyncio | 60 / 59.915 | 165/2000 | 1835 (91.75%) | 5689.755 | 54237.989 | 158 |

All four workload runs completed and every observed mutation ACK was reconciled with the database (339/339 in total). The asyncio 10-second case observed no mutation ACKs. All failed login exchanges exhausted the retry budget. Both 60-second configurations missed the assignment's p95 login target of 2 seconds and failure target of 0.5%. Successful-login p95 uses only successful logical LOGIN exchanges and all-attempt p95 includes failures. Retry exhaustion describes the observed application outcome and does not isolate TCP handshake failure from authentication or queueing delay.

A mid-run Docker resource sample observed 799.74% CPU and 313.6 MiB memory in the shared workload container. A separate server/client resource measurement is needed. Password verification, admission queues and retries are candidates for further controlled comparison.

The E2 run used `--suite e2 --max-users 2000 --repetitions 1 --backlogs 128 --workers 2000 --run-timeout-seconds 900`. Raw request streams, server logs, manifests and reconciliation reports are in `runtime/final-check/e2-20261217-125535-0add5068/`. The derived login statistics are in `runtime/final-check/e2-login-summary.json`. The intermediate kernel snapshot is `runtime/final-check/e2-midrun-kernel.txt`. Single repetitions provide no confidence intervals. Separate backlog/somaxconn configurations and complete before/after TCP counters are still required.

### E1 and E3 trial runs

- E1: one two-student run per transport. All four student workflows completed, with four verified durable mutation ACKs. Overall RPC p95 was 136.043 ms for threaded and 145.657 ms for asyncio. These runs do not characterize scalability.
- E3: two students in each of eight configurations, crossing two transports, TCP_NODELAY on/off and one-operation/group commit. All 16 submissions completed and all 16 mutation ACKs matched the database. Actual submit start offsets ranged from 4.728 to 0.570 seconds before the fixed exam deadline. The trial used a 12-second deadline lead and five-second submission window.
- The full raw evidence and per-run summaries are in `runtime/final-check/e1-20261217-130759-aa23b0af/` and `runtime/final-check/e3-20261217-130813-11837816/`.

The topology output is in `runtime/part3-lab-check/topology_verification.json`. The experiment test outputs are under `runtime/final-check/`. Generated credentials and live databases are private ignored files. The report must preserve the actual test scale, observed outcomes and configuration.

The assignment requires repeated full-scale E1–E8 measurements, five repetitions per configuration, confidence intervals, raw transport evidence and a final report. The automated suite verifies correctness. The lab currently has no full verified measurement set meeting all those requirements. Specifically, the E1 scaling ramp, the repeated E2 backlog and somaxconn comparison, the 2,000-student E3 deadline spike, the E4 TIME_WAIT and port-exhaustion measurements, the E5 scaled crash/reconnection experiment, E6 heterogeneous fairness and dead-peer measurements, E7 isolated security hardening measurements and E8 tuning comparisons remain incomplete. The Part 3 runner uses different experiment numbering from the assignment. Security tests were outside the scope of the ordinary connectivity and workload checks performed here. The submitted report should state which experiments were actually performed and retain the measured failures.

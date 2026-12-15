# Member 2 handoff

## Implemented

Member 2 adds a second TCP transport without duplicating exam rules:

- `server_asyncio.py` uses `asyncio.start_server`, partial reads through `StreamReader`,
  exact 4-byte headers and exact payload reads.
- The asyncio transport dispatches the existing `Service.handle` through a bounded
  `ThreadPoolExecutor`. SQLite mutations still pass through the existing dedicated
  writer queue; no mutation returns an ACK before its transaction commits.
- Connection and request semaphores return a JSON `BUSY` envelope at capacity.
- `loadgen/realistic.py` adds seeded arrival timing, concurrent users, autosaves,
  simulated disconnect/reconnect, heartbeats, submissions and latency percentiles.
- `tests/test_member2.py` checks an asyncio server with fragmented/coalesced frames,
  duplicate SAVE replay, conflicting sequence reuse and connection saturation.
- Compose exposes a profiled `server_asyncio` service.

The thread-per-connection server remains available as `server_threaded.py`.
Both transports preserve the same protocol and durable operation identity.

## Windows commands

```powershell
py -3.12 --version
py -3.12 admin.py --db runtime/demo.sqlite3 init
py -3.12 admin.py --db runtime/demo.sqlite3 import-students data/examples/students.csv
py -3.12 admin.py --db runtime/demo.sqlite3 load-exam data/examples/exam.json
py -3.12 admin.py --db runtime/demo.sqlite3 enroll net101 --all
py -3.12 server_asyncio.py --host 127.0.0.1 --port 9100 --db runtime/demo.sqlite3
```

In another terminal:

```powershell
py -3.12 loadgen/realistic.py data/examples/students.csv net101 --host 127.0.0.1 --port 9100 --users 20 --workers 10 --arrival-ms 50 --seed 12345 --csv runtime/member2-results.csv
py -3.12 -m unittest discover -s tests -v
```

Use a fresh database or fresh enrollments for a workload. The realistic load generator
will reject already-submitted enrollments through normal application rules.

## Docker commands

Start the asyncio variant from Compose:

```powershell
docker compose --profile tools build
docker compose --profile tools up -d server_asyncio
docker compose --profile tools exec server_asyncio python admin.py init
docker compose --profile tools exec server_asyncio python admin.py import-students data/examples/students.csv
docker compose --profile tools exec server_asyncio python admin.py load-exam data/examples/exam.json
docker compose --profile tools exec server_asyncio python admin.py enroll net101 --all
docker compose --profile tools run --rm smoke
```

The asyncio host port is `127.0.0.1:9101`.

## Transport contract

`server_asyncio.py` accepts the same 4-byte unsigned big-endian length prefix,
UTF-8 JSON payload and `LOGIN`, `LIST_EXAMS`, `GET_PAPER`, `SAVE`, `HEARTBEAT`,
`RESUME` and `SUBMIT` operations as the threaded server. It does not add transport
specific fields to application replies.

Capacity knobs:

| Setting | Default | Meaning |
| --- | ---: | --- |
| `--connections` | 128 | Maximum admitted client sockets |
| `--requests` | 64 | Maximum service executor requests |
| `--queue` | 64 | Maximum committed SQLite writer jobs |

The transport has 10-second initial frame timeout, 90-second idle timeout and
15-second payload completion timeout. A request not admitted due to request capacity
is rejected with `BUSY`; a full SQLite writer queue is rejected by `Store.write`.

## Load-generator contract

`loadgen/realistic.py` reads `student,password` CSV rows and prints one JSON summary:

- submitted student count
- failed student count
- request failure count
- elapsed time and request throughput
- mean, p50, p95 and p99 request/client latency

Use `--csv runtime/results.csv` for one row per modeled student. `--disconnect-rate`
is a probability in the range 0–1. It intentionally exercises reconnect behavior,
but not packet loss or kernel/network fault injection.

## Verification

Run all tests with:

```powershell
py -3.12 -m unittest discover -s tests -v
```

Actual environment evidence recorded on 14 December 2026:

- CPython 3.12 was unavailable; CPython 3.13 ran the existing suite successfully.
- A 14-test suite passed with CPython 3.13 in 41.055 seconds. Two tests directly
  exercised `server_asyncio.py` with fragmented/coalesced frames, duplicate replay,
  sequence conflict and one-slot connection overload.
- A two-user asyncio workload against a fresh database submitted both students with
  16 observed client requests, zero failed students and zero request failures. It
  completed in 0.800 seconds. Observed mean/p50/p95/p99 client latency was
  91.450/23.770/614.246/614.246 ms. This is a small correctness workload, not a
  2,000-client capacity measurement.
- No Docker Desktop Linux engine was available for container startup or volume recovery.

## Known limitations

- This initial asyncio listener delegates blocking SQLite and password work to a
  thread pool. It is suitable for a correctness-comparison transport, not the final
  capacity claim.
- Executor admission, SQLite writer queue capacity and connection limits are global;
  no per-IP fairness or token-bucket policy is implemented.
- The realistic generator reports client-observed latency and basic throughput.
  Statistical conclusions require repeated runs on one fixed hardware/Docker setup.
- No network fault injection, kernel tuning or shared-NAT fairness experiment is
  included. Those remain Member 2 experimental work or Member 3 topology work.

## Member 3 starting tasks

- Add lab-network topology and attack/fault isolation only after the transport
  interfaces are frozen.
- Collect cross-transport hardware evidence and Docker volume behavior.
- Compare thread-per-connection and asyncio results across repeated runs.
- Produce the formal statistical report and final diagram.

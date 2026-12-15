# TCP online-exam server · Parts 1–2

Member 1's baseline runs a thread per admitted TCP connection. Students use a terminal to take an exam. Staff use a separate local CLI to import a class, set a deadline and inspect final submissions. The runtime uses Python 3.12 and the standard library.

Member 2 also provides `server_async.py`, an asyncio transport that uses the same
`protocol.py`, `service.py`, SQLite writer and commit-before-ACK rules. Run it with:

```powershell
py -3.12 server_async.py --host 127.0.0.1 --port 9100 --db runtime/demo.sqlite3
```

The asyncio server supports the same framing and operations as the threaded server.
It admits a bounded number of connections and executor requests, then sends `BUSY`
before scheduling work when capacity is unavailable.

From the repository directory, run the Windows verification suite:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\run_all.ps1
```

Each run imports fresh fixtures, starts the real server on ephemeral loopback ports, exercises the terminal and kills/restarts a server process. Existing exam databases stay independent of the tests.

- [Part 1 handoff](docs/HANDOFF_PART1.md) — Windows and Docker walkthroughs, file guide, database contract, test evidence, limitations, authorship and Git commands.
- [Member 2 handoff](docs/HANDOFF_PART2.md) — asyncio transport, realistic workload, test evidence and capacity caveats.
- [Wire protocol](docs/PROTOCOL.md) — framing, request examples, sequence ownership, deadline admission and retry rules.

## Tools and AI assistance

The application, tests, experiment scripts and documentation use Python's standard
library and SQLite; no third-party Python packages are required. Docker uses the
upstream `python:3.12-slim` image. OpenAI Codex / Copilot assistance was used to
generate and edit code and tests. Group members must review, understand, and make
their own contribution to core server logic, and disclose AI assistance according
to course policy. See both handoff documents for the implementation walkthrough
and known validation limits.
## Part 3: Multi-Network Docker Lab & Transport Evaluation (E4–E8)

Part 3 evaluates the TCP examination server across a 14-container, 6-subnet Docker topology (`compose.yaml` profile `lab`) with `tc netem`/`tbf` link shaping and `iptables` NAT/firewall isolation:

* **Start the 14-container lab:**
  ```bash
  docker compose --profile lab up -d --build
  
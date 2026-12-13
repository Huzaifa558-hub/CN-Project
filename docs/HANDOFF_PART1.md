# Member 1 handoff

The Windows baseline supports TCP login, exam selection, paged question retrieval, draft saves, heartbeats, resume and final submission. Staff can create an exam and inspect both its saved drafts and its immutable final answer sheet. The tests exercise real sockets and SQLite files. Member 2 can build a second transport around the same service.

## Run on Windows

Open PowerShell in the Git checkout. The following walkthrough assumes a new database and a Python 3.12 installation registered with the Windows launcher. The execution-policy switch below applies to the launcher process only.

```powershell
cd 'D:\Uni\CN\CN PROJECT\CN-Project'
py -3.12 --version
powershell -NoProfile -ExecutionPolicy Bypass -File .\run_all.ps1
$env:EXAM_DB = 'runtime/demo.sqlite3'
py -3.12 admin.py init
py -3.12 admin.py import-students data/examples/students.csv
py -3.12 admin.py load-exam data/examples/exam.json
py -3.12 admin.py enroll net101 --all
py -3.12 admin.py students
py -3.12 admin.py exams
py -3.12 server_threaded.py
```

Open a second terminal in the same checkout. The example students are `demo1` / `practice-one` and `demo2` / `practice-two`. Choose `net101`, type `q1`, enter an answer, then type `resume` to close the socket and restore state over a new connection. Type `submit` to freeze the displayed saved answers and receive the receipt.

```powershell
$env:EXAM_DB = 'runtime/demo.sqlite3'
py -3.12 client.py
py -3.12 admin.py inspect demo1 net101
```

For a small workload after demo1 submits, use a **fresh database** or an unused set of enrollments. Use a new filename in EXAM_DB, repeat the import/enroll steps, and start the server against that file. The workload submits exams.

```powershell
py -3.12 -m loadgen.basic data/examples/students.csv net101 --count 2 --workers 2
```

Generate a private roster using the following commands. The generator creates 2,000 students by default, uses random passwords, and refuses to overwrite its output. Import computes a separate salted password hash for each row and can take several minutes. To enroll one student use `--student s0001` in place of `--all`.

```powershell
New-Item -ItemType Directory -Force runtime | Out-Null
py -3.12 admin.py generate runtime/students.csv
py -3.12 admin.py import-students runtime/students.csv
py -3.12 admin.py enroll net101 --all
```

A server/admin `--db PATH` overrides EXAM_DB, which defaults to `data/exam.sqlite3`. Place the admin option before its subcommand. Reimporting an existing student/exam fails and rolls back the whole import. For another sitting, assign a fresh exam ID or database. Exam JSON accepts an integer Unix `deadline` or `duration_seconds` measured from import. The example gives the class one hour.

## Docker Desktop with Linux containers

From the checkout, run the following commands once for a fresh Compose volume. The server binds to all interfaces inside the container. The host port is published on loopback. Admin commands run inside the server container and share its database. The smoke service runs the same isolated fixtures as Windows. It starts its own temporary servers.

```powershell
docker compose --profile tools build
docker compose up -d server
docker compose logs server
docker compose exec server python admin.py init
docker compose exec server python admin.py import-students data/examples/students.csv
docker compose exec server python admin.py load-exam data/examples/exam.json
docker compose exec server python admin.py enroll net101 --all
docker compose run --rm client
docker compose exec server python admin.py inspect demo1 net101
docker compose run --rm smoke
docker compose down
```

The named `exams` volume holds SQLite and its WAL. The named `ledger` volume holds client ACKs. A subsequent `docker compose up -d server` reuses these volumes. To exercise the basic workload on unused enrollments, run `docker compose exec server python -m loadgen.basic data/examples/students.csv net101` before taking those exams interactively. In a Linux checkout with Python 3.12 available as python3, `sh run_all.sh` runs the test suite.

## Architecture and files

```text
student CLI / basic load generator
            | length-prefixed JSON over TCP
            v
threaded listener -> admission limits -> Service.handle(request)
                                            |          |
                                      read connection  bounded FIFO
                                                       |
                                                 writer thread
                                                       |
                                                 SQLite commit
                                                       |
                                            Future completes -> ACK
```

| File | Role |
| --- | --- |
| protocol.py | Encoding, exact reads, absolute incomplete-frame deadline, sendall and common field validation. |
| server_threaded.py | TCP listener, connection lifetime, request admission, error envelopes and ACK delivery. |
| limits.py | Connection and request semaphores and positive CLI values. |
| service.py | Transport-independent login, enrollment, paper, sequencing, deadline, mutation and recovery rules. |
| session.py | Salted PBKDF2-HMAC-SHA256 password helpers and token digest. LOGIN issues random bearer tokens. |
| store.py | Schema, connection pragmas, bounded FIFO and writer transaction lifecycle. |
| admin.py | Local roster and exam imports, enrollment, inspection and synthetic CSV generator. |
| client.py | Terminal interaction, serialized heartbeat and request/retry loop, fsynced client ACK ledger. |
| metrics.py | Thread-safe cumulative counts and one JSON record per event on stdout. |
| loadgen/basic.py | Concurrent functional workload using the real client transport. |
| tests/test_part1.py | Framing, rules, terminal, concurrency, failure and process-restart checks. |
| data/examples/students.csv, exam.json | Deliberately public synthetic logins and a sample paper. |
| Dockerfile, compose.yaml, .dockerignore | Python 3.12 image, services, volume mapping and build-context exclusions. |
| run_all.ps1, run_all.sh | Native Windows and Linux test entry points. |
| requirements.txt | Declares standard-library-only runtime. |
| .gitignore | Excludes runtime state, generated rosters, credentials, virtual environments, databases and captures. |
| experiments/.gitkeep, labnet/.gitkeep | Track the directories reserved for the later experiments and topology. |
| README.md, docs/PROTOCOL.md, docs/HANDOFF_PART1.md | Entry point, wire contract and team handoff. |

## Contracts and configuration

The service accepts one decoded request dictionary and returns an ACK dictionary or raises `protocol.Fault` with a stable error code. `Store.write(action)` enqueues a callable accepting a SQLite connection. The callable returns data to the handler after a successful commit. Member 2 should call the blocking service through bounded executor admission from asyncio. Keep SQL transactions and deadline decisions in this service. See the [full wire contract and examples](PROTOCOL.md).

| SQLite table | Identity and stored state |
| --- | --- |
| students | Student ID, hex salt and PBKDF2 digest (600,000 iterations). |
| exams / questions | Exam ID, title, fixed UTC epoch deadline. Questions keyed by exam and question ID. |
| enrollments | Unique student/exam pair. |
| sessions | Hash of random bearer token maps to student. Multiple logins share enrollment history. |
| operations | Student/exam/seq, canonical operation payload and committed result. Includes superseded saves. |
| answers | Student/exam/question, highest applied save sequence and draft text. |
| submissions | One row per enrollment containing a unique receipt and final answer snapshot. |

WAL permits read connections during a write. Every connection enables foreign keys and synchronous=FULL. One writer owns one SQLite connection and handles mutations, including login token persistence. Per-operation transactions give the baseline a simple measurable durability boundary. The service reads draft and final state together in a RESUME read transaction.

| Setting | Baseline |
| --- | --- |
| Address | Server/client default to 127.0.0.1 port 9100. Override with --host and --port. |
| Admission | --connections 128, --requests 64, --queue 64. The TCP listen backlog is 128. BUSY sheds excess work. |
| Timeouts | 10 s waiting for a first frame byte before successful authentication, then 90 s idle. Once a frame begins, allow 15 s to complete it. These are per-frame limits. |
| Liveness | TCP keep-alive enabled with OS defaults. Terminal heartbeat every 15 s while idle at an exam prompt. A 90 s idle timeout tolerates multiple missed heartbeats. |
| Retry | One in-flight exchange per client socket. Six bounded attempts with exponential full jitter spread reconnects. |
| Paper / answers | 1–32 questions, 16,384 characters per prompt, 1,024 per answer. Bounded pages and answer sizes keep responses within 1 MiB. |
| Logs | JSON lines include event counts, service latency_ms, error codes and sampled queue_depth at request completion. Accepted minus closed gives active admitted sockets. Service latency excludes socket read/write and client RTT. |

These conservative local capacities are implementation defaults. The proposal's larger limits, token buckets, NAT policy, kernel probe timing and group commit are hypotheses for later testing. V1 uses global admission without per-IP quotas.

## Verification evidence

Windows, CPython 3.12.10, Python standard-library unittest. The suite executed **12 tests, all passed** in 17.271 seconds. All fixture databases and ports were isolated. Reproduce with the Windows launcher above, or use `run_all.ps1 -Python <path-to-python.exe>` with a specific interpreter. This machine used a temporary NuGet Python 3.12.10 runtime because its default python command runs 3.14.

- A separate fresh import listed demo1 and demo2. The generator produced 2,000 synthetic data rows. The tested database import used the two-row example.
- A scripted input stream drove the actual terminal CLI. Demo1 saved “byte offset” as q1 sequence 1, used the resume command and saw that value again, then submitted sequence 2. Admin inspection returned the same answer and receipt `d91e2111eabaa604206a35b5addb1276`. Automated terminal coverage also saved q2.
- The crash test recorded three client-observed SAVE ACKs for successive edits in a separate ledger. It then sent SAVE 4 and SUBMIT 5, independently witnessed the commit, killed the server without reading either reply, and restarted on the same database and port. It reconciled all three earlier operation payloads and sequences, checked the latest draft versions, retried both unobserved replies, recovered the original receipt and counted exactly five operation rows.
- Other checks covered fragmented/coalesced frames, malformed JSON/UTF-8, oversized frames, truncated connections, failed login, enrollment rejection, atomic import rollback, stale/conflicting sequences, deadline admission, submission ordering, post-finalization retries, writer rollback, connection saturation, automatic client retry and two concurrent students.
- The crash evidence covers abrupt server-process termination. Physical power loss, device flush behavior and host failure need separate experiments. Docker CLI/Desktop was unavailable here. Docker build, service startup and volume recovery still require a Docker-equipped host.

## Limitations and Member 2 starting tasks

The baseline uses plaintext TCP on a local trusted network. Tokens persist until removed administratively from storage. The client keeps pending writes in memory across socket reconnects. Terminating the client or exhausting its retry budget discards unacknowledged local input. Login and RESUME recover the server's committed state. The default ledger contains answer text and belongs in the ignored runtime directory. The sample paper has two questions. Timings above measure a correctness suite and provide no 2,000-client capacity evidence.

1. Run the same wire and recovery cases against an asyncio listener. Bound executor admission before scheduling blocking work. Reuse the existing operation key, deadline timestamp, snapshot and receipt rules.
2. Extend the basic workload with seeded arrival windows, timed autosaves, disconnects, paper sizes and deadline submissions. Give each modeled student a persistent connection and independent ACK history.
3. Add request RTT samples and richer queue, resource and fairness metrics. Compare individual commits with bounded group commit while preserving commit-before-ACK.
4. Calibrate the proposed limits on the target hardware and under shared NAT. Record platform, configuration, observed failures and repeated runs. Coordinate Docker topology and experimental evidence with Member 3.

## Authorship and Git review

OpenAI Codex generated this reference code, tests and documentation from the Member 1 request, assignment statement and proposal. Runtime dependencies are Python's standard library and its bundled SQLite. Docker uses the upstream python:3.12-slim image. The group must write and understand its core server logic under the assignment rules. Record actual student changes, instructor-permitted assistance, test runs and individual contributions before submission.

For the viva, trace one SAVE from `receive` to enrollment lookup, through the queue into `mutation`, then through SQLite commit, Future completion and `sendall`. Trace the identical retry through the existing operations row. Finally compare a superseded draft in operations, the current draft in answers, and the frozen final snapshot in submissions.

The working branch at implementation was `Huzzi`, with a configured `origin` and no commits. Run these review commands yourself from the checkout. The staged diff shows new-file contents even in an initially empty repository.

```powershell
git status --short --branch
git remote -v
git add -- .dockerignore .gitignore Dockerfile README.md admin.py client.py compose.yaml data/examples docs experiments/.gitkeep labnet/.gitkeep limits.py loadgen/basic.py metrics.py protocol.py requirements.txt run_all.ps1 run_all.sh server_threaded.py service.py session.py store.py tests/test_part1.py
git diff --cached --stat
git diff --cached --check
git diff --cached
git commit -m "Implement Member 1 TCP exam server and recovery checks"
git push -u origin Huzzi
```

Review the remote and staged contents before running the commit and push commands. No commit or publication was performed during implementation.

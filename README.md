# TCP online-exam server · Part 1

Member 1's baseline runs a thread per admitted TCP connection. Students use a terminal to take an exam. Staff use a separate local CLI to import a class, set a deadline and inspect final submissions. The runtime uses Python 3.12 and the standard library.

From the repository directory, run the Windows verification suite:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\run_all.ps1
```

Each run imports fresh fixtures, starts the real server on ephemeral loopback ports, exercises the terminal and kills/restarts a server process. Existing exam databases stay independent of the tests.

- [Part 1 handoff](docs/HANDOFF_PART1.md) — Windows and Docker walkthroughs, file guide, database contract, test evidence, limitations, authorship and Git commands.
- [Wire protocol](docs/PROTOCOL.md) — framing, request examples, sequence ownership, deadline admission and retry rules.

This is an AI-generated reference implementation for group review. The assignment requires group-authored core logic. See the authorship section before submitting.

import json
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import encode, receive, send
from store import Store, connect, initialize
import test_part1

ROOT = Path(__file__).resolve().parents[1]


class AsyncioTransport(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.db = self.folder / "exam.sqlite3"
        self.run_admin("init")
        self.run_admin("import-students", "data/examples/students.csv")
        self.run_admin("load-exam", "data/examples/exam.json")
        self.run_admin("enroll", "net101", "--all")

    def run_admin(self, *args):
        run = subprocess.run(
            [sys.executable, "admin.py", "--db", str(self.db), *args],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        return run.stdout

    def start(self, *options):
        log = self.folder / "server.jsonl"
        with open(log, "wb") as dest:
            self.proc = subprocess.Popen(
                [sys.executable, "server_asyncio.py", "--port", "0", "--db", str(self.db), *options],
                cwd=ROOT,
                stdout=dest,
                stderr=dest,
            )

        def stop():
            if self.proc.poll() is None:
                self.proc.kill()
            self.proc.wait(timeout=5)
        self.addCleanup(stop)

        for _ in range(300):
            if log.exists():
                lines = log.read_text().splitlines()
                if lines:
                    try:
                        event = json.loads(lines[0])
                        if event.get("event") == "ready":
                            return event["port"]
                    except json.JSONDecodeError:
                        pass
            if self.proc.poll() is not None:
                self.fail(log.read_text())
            time.sleep(.02)
        self.fail("asyncio server readiness timed out")

    def login(self, sock):
        send(sock, {"id": "login", "op": "LOGIN", "student": "demo1", "password": "practice-one"})
        reply = receive(sock)
        self.assertTrue(reply["ok"])
        return reply["token"]

    def test_asyncio_fragmented_and_duplicate_save(self):
        port = self.start()
        sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        sock.settimeout(5)
        with sock:
            token = self.login(sock)
            req = {"id": "save", "token": token, "exam": "net101", "op": "SAVE",
                   "seq": 1, "question": "q1", "answer": "async answer"}
            frame = encode(req)
            sock.sendall(frame[:2])
            sock.sendall(frame[2:17])
            sock.sendall(frame[17:] + encode(
                {"id": "heartbeat", "token": token, "exam": "net101", "op": "HEARTBEAT"}
            ))
            first = receive(sock)
            heartbeat = receive(sock)
            self.assertTrue(first["applied"])
            self.assertTrue(heartbeat["ok"])

            send(sock, req)
            replay = receive(sock)
            self.assertTrue(replay["applied"])

            send(sock, {**req, "answer": "different"})
            conflict = receive(sock)
            self.assertFalse(conflict["ok"])
            self.assertEqual(conflict["error"], "SEQ_CONFLICT")

    def test_asyncio_connection_overload(self):
        port = self.start("--connections", "1")
        first = socket.create_connection(("127.0.0.1", port), timeout=3)
        first.settimeout(5)
        with first:
            send(first, {"id": "resume", "op": "RESUME"})
            self.assertFalse(receive(first)["ok"])
            second = socket.create_connection(("127.0.0.1", port), timeout=3)
            second.settimeout(5)
            with second:
                self.assertEqual(receive(second)["error"], "BUSY")

    def test_realistic_generator_records_lost_ack_and_eventual_success(self):
        port = self.start()
        output = self.folder / "runs"
        run = subprocess.run(
            [
                sys.executable, "-m", "loadgen.realistic",
                "data/examples/students.csv", "net101",
                "--host", "127.0.0.1", "--port", str(port),
                "--users", "2", "--workers", "2", "--seed", "4242",
                "--arrival-window-seconds", "0", "--session-seconds", "0.12",
                "--autosave-seconds", "0.03", "--heartbeat-seconds", "0.02",
                "--think-min-seconds", "0.001", "--think-max-seconds", "0.005",
                "--lost-ack-rate", "1", "--disconnect-rate", "0.5",
                "--connection-mode", "per-request", "--no-heartbeats",
                "--output-root", str(output), "--configuration", "test",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        summary = json.loads(run.stdout)
        self.assertEqual(summary["clients_submitted"], 2)
        self.assertGreater(summary["first_attempt_failures"], 0)
        self.assertEqual(summary["eventual_errors"], 0)
        result_dir = Path(summary["result_dir"])
        requests = [json.loads(line) for line in (result_dir / "requests.jsonl").read_text().splitlines()]
        submitted = [row for row in requests if row["operation"] == "SUBMIT"]
        self.assertEqual(len(submitted), 2)
        self.assertTrue(all(row["lost_ack_simulated"] for row in submitted))
        self.assertTrue(all(row["eventual_result"] == "ok" for row in submitted))


class AsyncioParity(test_part1.Network):
    server_script = "server_async.py"


class GroupCommit(unittest.TestCase):
    def test_batch_commit_and_per_operation_rollback(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "batch.sqlite3"
            initialize(path)
            with closing(connect(path)) as db, db:
                db.execute("CREATE TABLE values_seen(value TEXT PRIMARY KEY)")
            store = Store(path, 8, batch_size=2, batch_window_ms=500)
            result = []
            errors = []

            def submit(value, fail=False):
                def action(db):
                    db.execute("INSERT INTO values_seen VALUES(?)", (value,))
                    if fail:
                        raise RuntimeError("expected isolated failure")
                    return value

                try:
                    result.append(store.write(action))
                except RuntimeError as exc:
                    errors.append(str(exc))

            first = threading.Thread(target=submit, args=("committed",))
            second = threading.Thread(target=submit, args=("rolled-back", True))
            try:
                first.start()
                second.start()
                first.join(3)
                second.join(3)
                self.assertFalse(first.is_alive())
                self.assertFalse(second.is_alive())
                self.assertEqual(result, ["committed"])
                self.assertEqual(errors, ["expected isolated failure"])
                self.assertEqual(store.batches_committed, 1)
                self.assertEqual(store.operations_committed, 2)
                with closing(connect(path)) as db:
                    self.assertEqual(
                        [row[0] for row in db.execute("SELECT value FROM values_seen")],
                        ["committed"],
                    )
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()

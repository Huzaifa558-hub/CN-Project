import json
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from protocol import receive, send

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
            frame = __import__("protocol").encode(req)
            sock.sendall(frame[:2])
            sock.sendall(frame[2:17])
            sock.sendall(frame[17:] + __import__("protocol").encode(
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


if __name__ == "__main__":
    unittest.main()

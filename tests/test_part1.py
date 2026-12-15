import json
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from client import Client, record
from protocol import Fault, encode, receive, send
from service import Service
from store import Store, connect

ROOT = Path(__file__).resolve().parents[1]


class Framing(unittest.TestCase):
    def test_fragments_and_coalesced_messages(self):
        a, b = socket.socketpair()
        first, second = {"id": "one", "text": "café"}, {"id": "two"}
        encoded = encode(first)
        def writer():
            for chunk in (encoded[:1], encoded[1:3], encoded[3:8], encoded[8:] + encode(second)):
                a.sendall(chunk)
                time.sleep(0.01)
        with a, b:
            t = threading.Thread(target=writer)
            t.start()
            self.assertEqual(receive(b), first)
            self.assertEqual(receive(b), second)
            t.join()

    def test_invalid_frames_and_disconnect(self):
        for raw, exc in [(struct.pack("!I", 2**20 + 1), Fault), (b"\0\0\0\1{", Fault),
                         (b"\0\0\0\1\xff", Fault), (b"\0\0", EOFError), (b"\0\0\0\3a", EOFError)]:
            with self.subTest(raw=raw), self.pair(raw) as peer:
                with self.assertRaises(exc):
                    receive(peer)

    @staticmethod
    def pair(raw):
        a, b = socket.socketpair()
        with a:
            a.sendall(raw)
        return b


class Fixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.db = self.folder / "exam.sqlite3"
        self.admin("init")
        self.admin("import-students", "data/examples/students.csv")
        self.admin("load-exam", "data/examples/exam.json")
        self.admin("enroll", "net101", "--student", "demo1")

    def cli(self, *args, stdin=None, check=True):
        run = subprocess.run([sys.executable, *map(str, args)], cwd=ROOT, input=stdin,
                             capture_output=True, text=True, timeout=45)
        if check:
            self.assertEqual(run.returncode, 0, run.stderr + run.stdout)
        return run

    def admin(self, *args):
        return self.cli("admin.py", "--db", self.db, *args).stdout


class Rules(Fixture):
    def setUp(self):
        super().setUp()
        self.store = Store(self.db, 4)
        self.addCleanup(self.store.close)
        self.now = time.time()
        self.service = Service(self.store, lambda: self.now)
        self.token = self.login("demo1", "practice-one")

    def login(self, student, password):
        return self.service.handle(dict(id="l", op="LOGIN", student=student, password=password))["token"]

    def call(self, op, **fields):
        return self.service.handle({"id": "r", "token": self.token, "exam": "net101", "op": op, **fields})

    def test_login_and_enrollment(self):
        with self.assertRaisesRegex(Fault, "INVALID_LOGIN"):
            self.login("demo1", "wrong")
        self.token = self.login("demo2", "practice-two")
        self.assertEqual(self.call("LIST_EXAMS")["exams"], [])
        with self.assertRaisesRegex(Fault, "NOT_ENROLLED"):
            self.call("GET_PAPER")
        self.token = "invalid"
        with self.assertRaisesRegex(Fault, "INVALID_TOKEN"):
            self.call("RESUME")

    def test_import_rollback(self):
        file = self.folder / "invalid.csv"
        file.write_text("student,password\nnew,pw\ndemo1,pw\n")
        result = self.cli("admin.py", "--db", self.db, "import-students", file, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CSV line 3", result.stderr)
        self.assertNotIn("new", self.admin("students"))

    def test_order_replay_and_freeze(self):
        newer = dict(seq=3, question="q1", answer="new")
        self.assertTrue(self.call("SAVE", **newer)["applied"])
        self.assertFalse(self.call("SAVE", seq=1, question="q1", answer="old")["applied"])
        with self.assertRaisesRegex(Fault, "SEQ_CONFLICT"):
            self.call("SAVE", **{**newer, "answer": "conflict"})
        with self.assertRaisesRegex(Fault, "STALE_SUBMIT"):
            self.call("SUBMIT", seq=2, answers={"q1": "old"})
        with self.assertRaisesRegex(Fault, "SEQ_CONFLICT"):
            self.call("SUBMIT", seq=3, answers={})
        state = self.call("RESUME")
        self.assertEqual(state["saved"]["q1"], {"answer": "new", "seq": 3})
        final = dict(seq=4, answers={"q1": "final edit"})
        receipt = self.call("SUBMIT", **final)["receipt"]
        with self.assertRaisesRegex(Fault, "FINALIZED"):
            self.call("SAVE", seq=5, question="q2", answer="late")
        self.now += 7200
        self.assertEqual(self.call("SUBMIT", **final)["receipt"], receipt)
        self.assertEqual(self.call("SUBMIT", **{**final, "seq": 6})["receipt"], receipt)
        self.assertTrue(self.call("SAVE", **newer)["applied"])
        self.assertEqual(self.call("RESUME")["final_answers"], final["answers"])

    def test_deadline_admission(self):
        with closing(connect(self.db)) as db:
            deadline = db.execute("SELECT deadline FROM exams").fetchone()[0]
        self.now = deadline - 1
        original = self.store.write
        def delayed(action):
            self.now = deadline + 1
            return original(action)
        self.store.write = delayed
        fields = dict(seq=1, question="q1", answer="ok")
        self.assertEqual(self.call("SAVE", **fields)["remaining"], 0)
        self.assertTrue(self.call("SAVE", **fields)["applied"])
        self.now = deadline
        for op, fields in [("SAVE", dict(seq=2, question="q1", answer="no")),
                           ("SUBMIT", dict(seq=2, answers={"q1": "ok"}))]:
            with self.assertRaisesRegex(Fault, "DEADLINE"):
                self.call(op, **fields)
        self.assertIsNone(self.call("RESUME")["receipt"])
        self.now = deadline - 1
        self.assertEqual(self.call("SUBMIT", seq=2, answers={"q1": "ok"})["remaining"], 0)

    def test_writer_failure_rolls_back(self):
        def fail(db):
            db.execute("UPDATE exams SET title='uncommitted'")
            raise RuntimeError("simulated failure")
        with self.assertRaisesRegex(RuntimeError, "simulated failure"):
            self.store.write(fail)
        self.assertEqual(self.call("LIST_EXAMS")["exams"][0]["title"], "TCP fundamentals")


class Network(Fixture):
    server_script = "server_threaded.py"

    def start(self, port=0, *options):
        self.logpath = self.folder / f"server-{time.time_ns()}.jsonl"
        with open(self.logpath, "wb") as log:
            self.proc = subprocess.Popen([sys.executable, self.server_script, "--port", str(port),
                                          "--db", str(self.db), *options], cwd=ROOT, stdout=log, stderr=log)
        proc = self.proc
        def stop():
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
        self.addCleanup(stop)
        for _ in range(250):
            lines = self.logpath.read_text().splitlines()
            if lines and lines[0].endswith("}"):
                return json.loads(lines[0])["port"]
            if proc.poll() is not None:
                self.fail(self.logpath.read_text())
            time.sleep(.02)
        self.fail("server readiness timed out")

    def test_terminal_disconnect_resume_submit(self):
        port = self.start()
        ledger = self.folder / "acks.jsonl"
        run = self.cli("client.py", "--port", port, "--ledger", ledger,
                       stdin="demo1\npractice-one\nnet101\nq1\nbytes\nresume\nq2\nboundaries\nsubmit\n")
        self.assertIn("Receipt ", run.stdout)
        self.assertEqual([json.loads(line)["seq"] for line in ledger.read_text().splitlines()], [1, 2, 3])
        state = json.loads(self.admin("inspect", "demo1", "net101"))
        self.assertEqual(state["final_answers"], {"q1": "bytes", "q2": "boundaries"})
        self.assertIn(state["receipt"], run.stdout)

    def test_crash_and_unobserved_replies(self):
        port = self.start()
        c = Client("127.0.0.1", port)
        self.addCleanup(c.disconnect)
        c.token = c.call("LOGIN", student="demo1", password="practice-one")["token"]
        ledger = self.folder / "acks.jsonl"
        for seq in range(1, 4):
            fields = dict(exam="net101", seq=seq, question="q1", answer=str(seq))
            ack = c.call("SAVE", **fields)
            record(ledger, {"fields": fields, "ack": ack})
        lost = dict(exam="net101", seq=4, question="q2", answer="lost ACK")
        final = dict(exam="net101", seq=5, answers={"q1": "3", "q2": "lost ACK"})
        send(c.sock, {"id": "lost", "token": c.token, "op": "SAVE", **lost})
        send(c.sock, {"id": "last", "token": c.token, "op": "SUBMIT", **final})
        # Witness commit independently. The client never reads either reply.
        with closing(connect(self.db)) as db:
            for _ in range(200):
                row = db.execute("SELECT receipt FROM submissions").fetchone()
                if row:
                    break
                time.sleep(.01)
            self.assertIsNotNone(row)
            receipt = row[0]
        self.proc.kill()
        self.proc.wait(5)
        c.disconnect()
        self.start(port)
        state = c.call("RESUME", exam="net101")
        self.assertEqual(state["saved"]["q1"], {"seq": 3, "answer": "3"})
        self.assertEqual(state["saved"]["q2"]["seq"], 4)
        with closing(connect(self.db)) as db:
            for line in ledger.read_text().splitlines():
                entry = json.loads(line)
                f = entry["fields"]
                row = db.execute("SELECT payload,result FROM operations WHERE student=? AND exam=? AND seq=?",
                                 ("demo1", "net101", f["seq"])).fetchone()
                self.assertEqual(json.loads(row[0]), ["SAVE", f["question"], f["answer"]])
                self.assertEqual(json.loads(row[1])["seq"], entry["ack"]["seq"])
        self.assertTrue(c.call("SAVE", **lost)["applied"])
        self.assertEqual(c.call("SUBMIT", **final)["receipt"], receipt)
        with closing(connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM operations").fetchone()[0], 5)

    def test_basic_concurrent_workload(self):
        self.admin("enroll", "net101", "--all")
        port = self.start()
        run = self.cli("-m", "loadgen.basic", "data/examples/students.csv", "net101", "--port", port)
        self.assertEqual(run.stdout.count("submitted"), 2)

    def test_client_reconnects_with_identical_pending_save(self):
        port = self.start()
        c = Client("127.0.0.1", port)
        self.addCleanup(c.disconnect)
        c.token = c.call("LOGIN", student="demo1", password="practice-one")["token"]
        replies = []
        def lose_first(sock):
            replies.append(receive(sock))
            if len(replies) == 1:
                raise EOFError
            return replies[-1]
        with patch("client.receive", side_effect=lose_first):
            c.call("SAVE", exam="net101", seq=1, question="q1", answer="retried")
        self.assertEqual(len(replies), 2)
        self.assertEqual(replies[0]["id"], replies[1]["id"])
        self.assertEqual(replies[0]["seq"], replies[1]["seq"])
        with closing(connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM operations").fetchone()[0], 1)

    def test_connection_overload(self):
        port = self.start(0, "--connections", "1")
        with socket.create_connection(("127.0.0.1", port), 3) as first:
            send(first, {"id": "1", "op": "RESUME"})
            self.assertEqual(receive(first)["id"], "1")
            with socket.create_connection(("127.0.0.1", port), 3) as second:
                self.assertEqual(receive(second)["error"], "BUSY")

    def test_protocol_auth_sequence_and_finalization(self):
        port = self.start()
        c = Client("127.0.0.1", port)
        self.addCleanup(c.disconnect)
        with self.assertRaisesRegex(Fault, "INVALID_LOGIN"):
            c.call("LOGIN", student="demo1", password="wrong")
        c.token = c.call("LOGIN", student="demo2", password="practice-two")["token"]
        self.assertEqual(c.call("LIST_EXAMS")["exams"], [])
        with self.assertRaisesRegex(Fault, "NOT_ENROLLED"):
            c.call("GET_PAPER", exam="net101")

        c.token = c.call("LOGIN", student="demo1", password="practice-one")["token"]
        save = {"exam": "net101", "seq": 1, "question": "q1", "answer": "answer"}
        first = c.call("SAVE", **save)
        replay = c.call("SAVE", **save)
        self.assertEqual(first["seq"], replay["seq"])
        with self.assertRaisesRegex(Fault, "SEQ_CONFLICT"):
            c.call("SAVE", **{**save, "answer": "conflict"})
        final = c.call("SUBMIT", exam="net101", seq=2, answers={"q1": "answer"})
        self.assertTrue(final["receipt"])
        with self.assertRaisesRegex(Fault, "FINALIZED"):
            c.call("SAVE", exam="net101", seq=3, question="q2", answer="late")

    def test_protocol_deadline_admission(self):
        with closing(connect(self.db)) as db:
            db.execute("UPDATE exams SET deadline=? WHERE id='net101'", (int(time.time()) - 1,))
            db.commit()
        port = self.start()
        c = Client("127.0.0.1", port)
        self.addCleanup(c.disconnect)
        c.token = c.call("LOGIN", student="demo1", password="practice-one")["token"]
        with self.assertRaisesRegex(Fault, "DEADLINE"):
            c.call("SAVE", exam="net101", seq=1, question="q1", answer="late")

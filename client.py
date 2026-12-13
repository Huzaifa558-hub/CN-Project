import argparse
import getpass
import json
import os
import random
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

from protocol import Fault, receive, send


class Client:
    """One outstanding exchange per persistent socket (including heartbeats)."""
    def __init__(self, host, port):
        self.address = (host, port)
        self.sock = None
        self.lock = threading.Lock()
        self.token = None

    def disconnect(self):
        if self.sock:
            self.sock.close()
            self.sock = None

    def call(self, op, **fields):
        msg = {"id": uuid.uuid4().hex, "op": op, **fields}
        if self.token:
            msg["token"] = self.token
        with self.lock:
            for attempt in range(6):
                try:
                    if self.sock is None:
                        self.sock = socket.create_connection(self.address, timeout=6)
                    send(self.sock, msg)
                    reply = receive(self.sock)
                    if reply.get("error") == "BUSY":
                        raise ConnectionError("server busy")
                    if reply.get("id") != msg["id"]:
                        raise Fault("UNEXPECTED_REPLY")
                    if not reply["ok"]:
                        raise Fault(reply["error"])
                    return reply
                except (EOFError, OSError):
                    self.disconnect()
                    if attempt == 5:
                        raise ConnectionError("retry budget exhausted")
                    time.sleep(random.uniform(0, min(8, 0.5 * 2**attempt)))


def record(path, entry):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as dest:
        dest.write(json.dumps(entry) + "\n")
        dest.flush()
        os.fsync(dest.fileno())


def pages(c, op, key, **fields):
    items = []
    while True:
        page = c.call(op, offset=len(items), **fields)
        items.extend(page[key])
        if not page["more"]:
            return items


def interactive(args):
    c = Client(args.host, args.port)
    stop = threading.Event()
    heart = None
    try:
        student = input("Student ID: ").strip()
        password = getpass.getpass("Password: ") if sys.stdin.isatty() else input()
        c.token = c.call("LOGIN", student=student, password=password)["token"]
        del password
        for exam in pages(c, "LIST_EXAMS", "exams"):
            print(exam["id"], exam["title"])
        eid = input("Exam ID: ").strip()

        def resume():
            state = c.call("RESUME", exam=eid)
            print(f"Remaining {state['remaining']}s | saved", json.dumps(state["saved"]))
            if state["receipt"]:
                print("Receipt", state["receipt"])
            return state

        state = resume()
        if state["receipt"]:
            return
        questions = {q["id"]: q["prompt"] for q in pages(c, "GET_PAPER", "questions", exam=eid)}
        for q, prompt in questions.items():
            print(q, prompt)

        def heartbeat():
            while not stop.wait(15):
                try:
                    reply = c.call("HEARTBEAT", exam=eid)
                    print(f"\nRemaining {reply['remaining']}s", flush=True)
                except (Fault, ConnectionError) as exc:
                    print(f"Heartbeat: {exc}", flush=True)

        heart = threading.Thread(target=heartbeat)
        heart.start()
        while True:
            choice = input("Question ID, resume, submit or quit: ").strip()
            if choice == "quit":
                return
            if choice == "resume":
                with c.lock:
                    c.disconnect()
                state = resume()
                if state["receipt"]:
                    return
                continue
            seq = state["max_seq"] + 1
            if choice == "submit":
                op = "SUBMIT"
                fields = {"answers": {k: v["answer"] for k, v in state["saved"].items()}}
            elif choice in questions:
                op = "SAVE"
                fields = {"question": choice, "answer": input("Answer: ")}
            else:
                print("Unknown choice")
                continue
            try:
                reply = c.call(op, exam=eid, seq=seq, **fields)
            except Fault as exc:
                print(exc)
                state = resume()
                if state["receipt"]:
                    return
                continue
            record(args.ledger, {"student": student, "exam": eid, "op": op, "seq": seq,
                                 **fields, "ack": reply})
            print(f"ACK {op} {seq}, remaining {reply['remaining']}s")
            if op == "SUBMIT":
                print("Receipt", reply["receipt"])
                return
            state = resume()
    finally:
        stop.set()
        if heart:
            heart.join()
        c.disconnect()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9100)
    p.add_argument("--ledger", type=Path, default=Path("runtime/acks.jsonl"))
    try:
        interactive(p.parse_args())
    except (EOFError, Fault, OSError) as exc:
        sys.exit(f"Client stopped: {exc}")

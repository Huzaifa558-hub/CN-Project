"""Small functional workload. Use fresh enrollments for each run."""
import argparse
import csv
from concurrent.futures import ThreadPoolExecutor

from client import Client
from limits import positive


def main():
    p = argparse.ArgumentParser()
    p.add_argument("students")
    p.add_argument("exam")
    p.add_argument("--workers", type=positive, default=2)
    p.add_argument("--count", type=positive, default=2)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9100)
    args = p.parse_args()

    def exercise(row):
        c = Client(args.host, args.port)
        try:
            c.token = c.call("LOGIN", student=row["student"], password=row["password"])["token"]
            paper = c.call("GET_PAPER", exam=args.exam)["questions"]
            q = paper[0]["id"]
            state = c.call("RESUME", exam=args.exam)
            if state["max_seq"] or state["receipt"]:
                raise ValueError("basic workload needs a fresh enrollment")
            c.call("SAVE", exam=args.exam, seq=1, question=q, answer="sample")
            c.call("HEARTBEAT", exam=args.exam)
            c.call("SUBMIT", exam=args.exam, seq=2, answers={q: "sample"})
            return row["student"]
        finally:
            c.disconnect()

    with open(args.students, newline="", encoding="utf-8-sig") as src, ThreadPoolExecutor(args.workers) as pool:
        rows = list(csv.DictReader(src))[:args.count]
        for student in pool.map(exercise, rows):
            print(student, "submitted")


if __name__ == "__main__":
    main()

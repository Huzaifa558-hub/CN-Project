import argparse
import csv
import json
import secrets
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from protocol import field
from session import hash_password
from store import DEFAULT_DB, connect, initialize


def generate(path, count):
    if not 1 <= count <= 10000:
        raise ValueError("count must be 1..10000")
    with open(path, "x", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["student", "password"])
        for i in range(1, count + 1):
            writer.writerow([f"s{i:04}", secrets.token_urlsafe(12)])


def execute(db, args):
    if args.command == "import-students":
        with open(args.file, newline="", encoding="utf-8-sig") as src:
            rows = csv.DictReader(src)
            if rows.fieldnames != ["student", "password"]:
                raise ValueError("expected CSV header student,password")
            for i, row in enumerate(rows, 2):
                try:
                    if None in row:
                        raise ValueError("extra column")
                    student = field(row, "student")
                    pw = field(row, "password", 256)
                    db.execute("INSERT INTO students VALUES(?,?)", (student, hash_password(pw)))
                except (ValueError, sqlite3.IntegrityError) as exc:
                    raise ValueError(f"CSV line {i}: {exc}") from exc
    elif args.command == "load-exam":
        exam = json.loads(Path(args.file).read_text(encoding="utf-8-sig"))
        if not isinstance(exam, dict):
            raise ValueError("expected an exam object")
        eid, title = field(exam, "id"), field(exam, "title", 200)
        deadline = exam.get("deadline")
        if deadline is None:
            duration = exam.get("duration_seconds")
            if type(duration) is not int or not 1 <= duration <= 31536000:
                raise ValueError("supply deadline (Unix seconds) or duration_seconds (1..31536000)")
            deadline = int(time.time()) + duration
        if type(deadline) is not int or not 1 <= deadline <= 253402300799:
            raise ValueError("invalid deadline")
        db.execute("INSERT INTO exams VALUES(?,?,?)", (eid, title, deadline))
        questions = exam.get("questions")
        if not isinstance(questions, list) or not 1 <= len(questions) <= 32:
            raise ValueError("expected 1..32 questions")
        for q in questions:
            if not isinstance(q, dict):
                raise ValueError("expected question object")
            db.execute("INSERT INTO questions VALUES(?,?,?)", (eid, field(q, "id"), field(q, "prompt", 16384)))
    elif args.command == "enroll":
        if args.all:
            db.execute("INSERT INTO enrollments SELECT id,? FROM students WHERE true ON CONFLICT DO NOTHING", (args.exam,))
        else:
            db.execute("INSERT INTO enrollments VALUES(?,?) ON CONFLICT DO NOTHING", (args.student, args.exam))
    elif args.command == "students":
        for row in db.execute("SELECT id FROM students ORDER BY id"):
            print(row[0])
    elif args.command == "exams":
        for row in db.execute("SELECT * FROM exams ORDER BY id"):
            print(json.dumps(dict(row)))
    elif args.command == "inspect":
        owner = (args.student, args.exam)
        if not db.execute("SELECT 1 FROM enrollments WHERE student=? AND exam=?", owner).fetchone():
            raise ValueError("student is not enrolled")
        from service import current
        final = db.execute("SELECT receipt,snapshot FROM submissions WHERE student=? AND exam=?", owner).fetchone()
        print(json.dumps({"saved": current(db, owner), "receipt": final[0] if final else None,
                          "final_answers": json.loads(final[1]) if final else None}))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=DEFAULT_DB)
    sub = p.add_subparsers(dest="command", required=True)
    for cmd in ["init", "students", "exams"]:
        sub.add_parser(cmd)
    for cmd in ["import-students", "load-exam", "generate"]:
        command = sub.add_parser(cmd)
        command.add_argument("file")
        if cmd == "generate":
            command.add_argument("--count", type=int, default=2000)
    enroll = sub.add_parser("enroll")
    enroll.add_argument("exam")
    target = enroll.add_mutually_exclusive_group(required=True)
    target.add_argument("--student")
    target.add_argument("--all", action="store_true")
    inspect = sub.add_parser("inspect")
    inspect.add_argument("student")
    inspect.add_argument("exam")
    args = p.parse_args()
    try:
        if args.command == "generate":
            generate(args.file, args.count)
            return
        initialize(args.db)
        with closing(connect(args.db)) as db, db:
            execute(db, args)
    except (OSError, ValueError, sqlite3.Error) as exc:
        p.exit(1, f"admin: {exc}\n")


if __name__ == "__main__":
    main()

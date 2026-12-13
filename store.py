"""Single FIFO writer. Futures resolve only after the transaction exits."""
import os
import sqlite3
from concurrent.futures import Future
from pathlib import Path
from queue import Full, Queue
from threading import Thread

from protocol import Fault

DEFAULT_DB = os.environ.get("EXAM_DB", "data/exam.sqlite3")
SCHEMA = """
CREATE TABLE IF NOT EXISTS students(id TEXT PRIMARY KEY, password TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS exams(id TEXT PRIMARY KEY, title TEXT NOT NULL, deadline INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS questions(exam TEXT REFERENCES exams, id TEXT, prompt TEXT NOT NULL, PRIMARY KEY(exam,id));
CREATE TABLE IF NOT EXISTS enrollments(student TEXT REFERENCES students, exam TEXT REFERENCES exams, PRIMARY KEY(student,exam));
CREATE TABLE IF NOT EXISTS sessions(token_hash TEXT PRIMARY KEY, student TEXT REFERENCES students);
CREATE TABLE IF NOT EXISTS operations(student TEXT, exam TEXT, seq INTEGER, payload TEXT NOT NULL, result TEXT NOT NULL,
 PRIMARY KEY(student,exam,seq), FOREIGN KEY(student,exam) REFERENCES enrollments);
CREATE TABLE IF NOT EXISTS answers(student TEXT, exam TEXT, question TEXT, seq INTEGER, answer TEXT NOT NULL,
 PRIMARY KEY(student,exam,question), FOREIGN KEY(student,exam) REFERENCES enrollments, FOREIGN KEY(exam,question) REFERENCES questions);
CREATE TABLE IF NOT EXISTS submissions(student TEXT, exam TEXT, receipt TEXT NOT NULL UNIQUE, snapshot TEXT NOT NULL,
 PRIMARY KEY(student,exam), FOREIGN KEY(student,exam) REFERENCES enrollments);
"""


def connect(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA synchronous=FULL")
    return db


def initialize(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = connect(path)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
    finally:
        db.close()


class Store:
    def __init__(self, path, capacity):
        initialize(path)
        self.path = path
        self.queue = Queue(capacity)
        self.worker = Thread(target=self._run)
        self.worker.start()

    def write(self, action):
        future = Future()
        try:
            self.queue.put_nowait((action, future))
        except Full:
            raise Fault("BUSY")
        return future.result()

    def _run(self):
        db = connect(self.path)
        try:
            while (item := self.queue.get()) is not None:
                action, future = item
                try:
                    with db:
                        db.execute("BEGIN IMMEDIATE")
                        result = action(db)
                    future.set_result(result)
                except Exception as exc:
                    future.set_exception(exc)
        finally:
            db.close()

    def close(self):
        self.queue.put(None)
        self.worker.join()

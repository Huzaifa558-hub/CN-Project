"""Single FIFO writer. Futures resolve only after the transaction exits."""
import os
import sqlite3
import time
from concurrent.futures import Future
from pathlib import Path
from queue import Empty, Full, Queue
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
    def __init__(self, path, capacity, batch_size=1, batch_window_ms=0):
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if batch_window_ms < 0:
            raise ValueError("batch_window_ms cannot be negative")
        initialize(path)
        self.path = path
        self.queue = Queue(capacity)
        self.batch_size = batch_size
        self.batch_window = batch_window_ms / 1000 if batch_size > 1 else 0
        self.batches_committed = 0
        self.operations_committed = 0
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
            stopping = False
            while not stopping:
                first = self.queue.get()
                if first is None:
                    break
                batch = [first]
                deadline = time.monotonic() + self.batch_window
                while len(batch) < self.batch_size:
                    timeout = deadline - time.monotonic()
                    if timeout <= 0:
                        break
                    try:
                        item = self.queue.get(timeout=timeout)
                    except Empty:
                        break
                    if item is None:
                        stopping = True
                        break
                    batch.append(item)
                self._commit_batch(db, batch)
                self.batches_committed += 1
                self.operations_committed += len(batch)
        finally:
            db.close()

    @staticmethod
    def _commit_batch(db, batch):
        results = []
        try:
            db.execute("BEGIN IMMEDIATE")
            for index, (action, _) in enumerate(batch):
                savepoint = "operation_" + str(index)
                db.execute("SAVEPOINT " + savepoint)
                try:
                    results.append((action(db), None))
                    db.execute("RELEASE " + savepoint)
                except Exception as exc:
                    db.execute("ROLLBACK TO " + savepoint)
                    db.execute("RELEASE " + savepoint)
                    results.append((None, exc))
            db.commit()
        except Exception as exc:
            db.rollback()
            for _, future in batch:
                future.set_exception(exc)
            return
        for (_, future), (result, error) in zip(batch, results):
            if error is None:
                future.set_result(result)
            else:
                future.set_exception(error)

    def close(self):
        self.queue.put(None)
        self.worker.join()

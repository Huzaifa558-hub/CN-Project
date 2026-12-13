"""Transport-independent request contract. Each call returns a JSON-ready ACK."""
import json
import math
import secrets
import time
from contextlib import closing

from protocol import Fault, field
from session import token_hash, verify
from store import connect


def current(db, owner):
    rows = db.execute("SELECT question,seq,answer FROM answers WHERE student=? AND exam=?", owner)
    return {r["question"]: {"seq": r["seq"], "answer": r["answer"]} for r in rows}


def mutation(db, owner, msg, op, admitted, deadline):
    seq = msg.get("seq")
    if type(seq) is not int or not 1 <= seq < 2**63:
        raise Fault("INVALID_SEQ")
    if op == "SAVE":
        q = field(msg, "question")
        answer = msg.get("answer")
        if not valid_answer(answer):
            raise Fault("INVALID_ANSWER")
        content = [op, q, answer]
    else:
        snapshot = msg.get("answers")
        if not isinstance(snapshot, dict) or len(snapshot) > 32 or not all(valid_answer(a) for a in snapshot.values()):
            raise Fault("INVALID_ANSWERS")
        content = [op, snapshot]
    payload = json.dumps(content, sort_keys=True)
    key = (*owner, seq)
    prior = db.execute("SELECT payload,result FROM operations WHERE student=? AND exam=? AND seq=?", key).fetchone()
    if prior:
        if prior["payload"] != payload:
            raise Fault("SEQ_CONFLICT")
        return json.loads(prior["result"])
    final = db.execute("SELECT receipt,snapshot FROM submissions WHERE student=? AND exam=?", owner).fetchone()
    result = {"seq": seq}
    if final:
        if op != "SUBMIT" or json.loads(final["snapshot"]) != snapshot:
            raise Fault("FINALIZED")
        result["receipt"] = final["receipt"]
    elif admitted >= deadline:
        raise Fault("DEADLINE")
    elif op == "SAVE":
        if not db.execute("SELECT 1 FROM questions WHERE exam=? AND id=?", (owner[1], q)).fetchone():
            raise Fault("UNKNOWN_QUESTION")
        changed = db.execute("""INSERT INTO answers VALUES(?,?,?,?,?)
            ON CONFLICT(student,exam,question) DO UPDATE SET seq=excluded.seq, answer=excluded.answer
            WHERE excluded.seq > answers.seq""", (*owner, q, seq, answer)).rowcount
        result["applied"] = bool(changed)
    else:
        saved = current(db, owner)
        known = {r[0] for r in db.execute("SELECT id FROM questions WHERE exam=?", (owner[1],))}
        if not snapshot.keys() <= known:
            raise Fault("UNKNOWN_QUESTION")
        if any(q not in snapshot or row["seq"] >= seq for q, row in saved.items()):
            raise Fault("STALE_SUBMIT")
        receipt = secrets.token_hex(16)
        db.execute("INSERT INTO submissions VALUES(?,?,?,?)", (*owner, receipt, json.dumps(snapshot)))
        result["receipt"] = receipt
    db.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (*key, payload, json.dumps(result)))
    return result


def valid_answer(value):
    if not isinstance(value, str) or len(value) > 1024:
        return False
    try:
        value.encode()
    except UnicodeError:
        return False
    return True


class Service:
    def __init__(self, store, clock=time.time):
        self.store = store
        self.clock = clock

    def handle(self, msg):
        rid = field(msg, "id")
        op = field(msg, "op")
        deadline = None
        with closing(connect(self.store.path)) as db:
            if op == "LOGIN":
                student = field(msg, "student")
                password = field(msg, "password", 256)
                row = db.execute("SELECT password FROM students WHERE id=?", (student,)).fetchone()
                if not row or not verify(password, row[0]):
                    raise Fault("INVALID_LOGIN")
                token = secrets.token_urlsafe(32)
                self.store.write(lambda w: w.execute("INSERT INTO sessions VALUES(?,?)", (token_hash(token), student)).rowcount)
                data = {"token": token}
            else:
                token = field(msg, "token")
                row = db.execute("SELECT student FROM sessions WHERE token_hash=?", (token_hash(token),)).fetchone()
                if not row:
                    raise Fault("INVALID_TOKEN")
                student = row[0]
                if op == "LIST_EXAMS":
                    rows = db.execute("""SELECT id,title,deadline FROM exams JOIN enrollments ON exams.id=enrollments.exam
                        WHERE student=? ORDER BY id LIMIT 51 OFFSET ?""", (student, offset(msg)))
                    page = [dict(r) for r in rows]
                    data = {"exams": page[:50], "more": len(page) > 50}
                else:
                    owner = (student, field(msg, "exam"))
                    row = db.execute("""SELECT deadline FROM exams JOIN enrollments ON id=exam
                        WHERE student=? AND exam=?""", owner).fetchone()
                    if not row:
                        raise Fault("NOT_ENROLLED")
                    deadline = row[0]
                    admitted = self.clock()
                    if op in ("SAVE", "SUBMIT"):
                        data = self.store.write(lambda w: mutation(w, owner, msg, op, admitted, deadline))
                    elif op == "GET_PAPER":
                        rows = db.execute("SELECT id,prompt FROM questions WHERE exam=? ORDER BY id LIMIT 5 OFFSET ?",
                                          (owner[1], offset(msg)))
                        page = [dict(r) for r in rows]
                        data = {"questions": page[:4], "more": len(page) > 4}
                    elif op == "RESUME":
                        db.execute("BEGIN")
                        final = db.execute("SELECT receipt,snapshot FROM submissions WHERE student=? AND exam=?", owner).fetchone()
                        high = db.execute("SELECT coalesce(max(seq),0) FROM operations WHERE student=? AND exam=?", owner).fetchone()[0]
                        data = {"saved": current(db, owner), "max_seq": high, "receipt": final[0] if final else None,
                                "final_answers": json.loads(final[1]) if final else None}
                    elif op == "HEARTBEAT":
                        data = {}
                    else:
                        raise Fault("UNKNOWN_OP")
        remaining = max(0, math.ceil(deadline - self.clock())) if deadline is not None else None
        return {"id": rid, "ok": True, "remaining": remaining, **data}


def offset(msg):
    n = msg.get("offset", 0)
    if type(n) is not int or not 0 <= n < 2**31:
        raise Fault("INVALID_OFFSET")
    return n

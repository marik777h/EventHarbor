import base64
import json
from itertools import islice
import math
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager

SUMMARY_COLUMNS = ("id,kind,state,priority,created_at,available_at,attempts,max_attempts,"
                   "lease_until,terminal_at")


class LeaseLost(RuntimeError):
    pass


class IdempotencyConflict(ValueError):
    pass


def encoded(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if len(data.encode()) > 1048576:
        raise ValueError("JSON value exceeds 1 MiB")
    return data


def finite(value, label, positive=False):
    try:
        valid = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid or (value <= 0 if positive else value < 0):
        raise ValueError(f"{label} must be finite and {'positive' if positive else 'nonnegative'}")


def timestamp(now, offset=0):
    try:
        if type(now) not in (int, float) or not math.isfinite(now):
            raise ValueError("clock must return a finite timestamp")
        result = now + offset
        if not math.isfinite(result):
            raise ValueError("scheduled time must be finite")
        return float(result)
    except (OverflowError, TypeError):
        raise ValueError("scheduled time must be finite") from None


def names(values):
    if isinstance(values, (str, bytes)):
        raise ValueError("filter must be an iterable of names, not a string")
    try:
        result = tuple(islice(iter(values), 501))
    except TypeError:
        raise ValueError("filter must be an iterable of names") from None
    if not 1 <= len(result) <= 500 or any(
        not isinstance(value, str) or not value.strip() or len(value) > 128 for value in result
    ):
        raise ValueError("filter must contain 1 to 500 valid names")
    return tuple(dict.fromkeys(result))


class Queue:
    def __init__(self, path, clock=time.time):
        self.path = str(path)
        self.clock = clock
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE, state TEXT NOT NULL DEFAULT 'queued',
                    priority INTEGER NOT NULL, created_at REAL NOT NULL, available_at REAL NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
                    lease_token TEXT, lease_until REAL, result TEXT, error TEXT
                );
                CREATE INDEX IF NOT EXISTS jobs_due ON jobs(state, available_at, priority);
                CREATE INDEX IF NOT EXISTS jobs_kind ON jobs(kind);
                CREATE INDEX IF NOT EXISTS jobs_page ON jobs(created_at DESC, id ASC);
                CREATE INDEX IF NOT EXISTS jobs_state_page ON jobs(state, created_at DESC, id ASC);
                CREATE TABLE IF NOT EXISTS attempts (
                    token TEXT PRIMARY KEY, job_id TEXT NOT NULL,
                    started_at REAL NOT NULL, finished_at REAL, outcome TEXT,
                    FOREIGN KEY(job_id) REFERENCES jobs(id)
                );
                CREATE INDEX IF NOT EXISTS attempts_job ON attempts(job_id, started_at);
                CREATE TABLE IF NOT EXISTS retries (
                    id INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                    requested_at REAL NOT NULL, available_at REAL NOT NULL,
                    previous_attempts INTEGER NOT NULL, previous_error TEXT,
                    FOREIGN KEY(job_id) REFERENCES jobs(id)
                );
                CREATE INDEX IF NOT EXISTS retries_job ON retries(job_id, id);
            """)
            db.execute("BEGIN IMMEDIATE")
            if "terminal_at" not in {row[1] for row in db.execute("PRAGMA table_info(jobs)")}:
                db.execute("ALTER TABLE jobs ADD COLUMN terminal_at REAL")
            db.execute("CREATE INDEX IF NOT EXISTS jobs_retention ON jobs(state, terminal_at)")

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        try:
            with db:
                yield db
        finally:
            db.close()

    def enqueue(self, kind, payload, *, key=None, delay=0, priority=0, max_attempts=3):
        if not isinstance(kind, str) or not kind.strip() or len(kind) > 128:
            raise ValueError("kind must contain 1 to 128 characters")
        if key is not None and (not isinstance(key, str) or not 1 <= len(key) <= 128):
            raise ValueError("idempotency key must contain 1 to 128 characters")
        finite(delay, "delay")
        if not isinstance(max_attempts, int) or not 1 <= max_attempts <= 100:
            raise ValueError("max_attempts must be between 1 and 100")
        if not isinstance(priority, int) or not -1000 <= priority <= 1000:
            raise ValueError("priority must be between -1000 and 1000")
        body = encoded(payload)
        now = timestamp(self.clock())
        available_at = timestamp(now, delay)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if key is not None:
                existing = db.execute("SELECT * FROM jobs WHERE idempotency_key=?", (key,)).fetchone()
                if existing:
                    if (existing["kind"], existing["payload"], existing["priority"], existing["max_attempts"]) != (kind, body, priority, max_attempts):
                        raise IdempotencyConflict("idempotency key already has different job parameters")
                    return existing["id"]
            job_id = uuid.uuid4().hex
            db.execute(
                "INSERT INTO jobs(id,kind,payload,idempotency_key,priority,created_at,available_at,max_attempts) "
                "VALUES(?,?,?,?,?,?,?,?)", (job_id, kind, body, key, priority, now, available_at, max_attempts),
            )
            return job_id

    def claim(self, *, lease_seconds=30, kinds=None):
        finite(lease_seconds, "lease_seconds", positive=True)
        if kinds is not None:
            kinds = names(kinds)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = timestamp(self.clock())
            lease_until = timestamp(now, lease_seconds)
            expired = db.execute("SELECT id,lease_token,attempts,max_attempts FROM jobs WHERE state='running' AND lease_until<=?", (now,)).fetchall()
            for old in expired:
                db.execute("UPDATE attempts SET finished_at=?,outcome='expired' WHERE token=?", (now, old["lease_token"]))
                db.execute(
                    "UPDATE jobs SET state=?,lease_token=NULL,lease_until=NULL,error='lease expired',available_at=?,terminal_at=? WHERE id=?",
                    ("dead" if old["attempts"] >= old["max_attempts"] else "queued", now,
                     now if old["attempts"] >= old["max_attempts"] else None, old["id"]),
                )
            sql = "SELECT * FROM jobs WHERE state='queued' AND available_at<=?"
            params = [now]
            if kinds is not None:
                sql += " AND kind IN (" + ",".join("?" for _ in kinds) + ")"
                params.extend(kinds)
            row = db.execute(sql + " ORDER BY priority DESC,available_at,created_at,id LIMIT 1", params).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            db.execute("UPDATE jobs SET state='running',attempts=attempts+1,lease_token=?,lease_until=? WHERE id=?",
                       (token, lease_until, row["id"]))
            db.execute("INSERT INTO attempts(token,job_id,started_at) VALUES(?,?,?)", (token, row["id"], now))
            return self.decode(db.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone())

    def active(self, db, job_id, token, now):
        row = db.execute(
            "SELECT * FROM jobs WHERE id=? AND state='running' AND lease_token=? AND lease_until>?",
            (job_id, token, now),
        ).fetchone()
        if row is None:
            raise LeaseLost("lease expired or belongs to another worker")
        return row

    def renew(self, job_id, token, *, lease_seconds=30):
        finite(lease_seconds, "lease_seconds", positive=True)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = timestamp(self.clock())
            row = self.active(db, job_id, token, now)
            until = max(row["lease_until"], timestamp(now, lease_seconds))
            db.execute("UPDATE jobs SET lease_until=? WHERE id=?", (until, job_id))
            return until

    def complete(self, job_id, token, result=None):
        body = encoded(result)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = timestamp(self.clock())
            self.active(db, job_id, token, now)
            db.execute("UPDATE jobs SET state='succeeded',result=?,error=NULL,lease_token=NULL,lease_until=NULL,terminal_at=? WHERE id=?", (body, now, job_id))
            db.execute("UPDATE attempts SET finished_at=?,outcome='succeeded' WHERE token=?", (now, token))

    def fail(self, job_id, token, error):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = timestamp(self.clock())
            row = self.active(db, job_id, token, now)
            state = "dead" if row["attempts"] >= row["max_attempts"] else "queued"
            available = timestamp(now, min(2 ** (row["attempts"] - 1), 300))
            db.execute("UPDATE jobs SET state=?,available_at=?,error=?,lease_token=NULL,lease_until=NULL,terminal_at=? WHERE id=?",
                       (state, available, str(error)[:2000], now if state == "dead" else None, job_id))
            db.execute("UPDATE attempts SET finished_at=?,outcome='failed' WHERE token=?", (now, token))
            return state

    def cancel(self, job_id):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            return db.execute("UPDATE jobs SET state='cancelled',terminal_at=? WHERE id=? AND state='queued'", (timestamp(self.clock()), job_id)).rowcount == 1

    def retry_dead(self, job_id, *, delay=0):
        finite(delay, "delay")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM jobs WHERE id=? AND state='dead'", (job_id,)).fetchone()
            if row is None:
                raise ValueError("only an existing dead job can be retried")
            now = timestamp(self.clock())
            available_at = timestamp(now, delay)
            db.execute("INSERT INTO retries(job_id,requested_at,available_at,previous_attempts,previous_error) VALUES(?,?,?,?,?)",
                       (job_id, now, available_at, row["attempts"], row["error"]))
            db.execute("UPDATE jobs SET state='queued',attempts=0,available_at=?,error=NULL,result=NULL,"
                       "lease_token=NULL,lease_until=NULL,terminal_at=NULL WHERE id=?", (available_at, job_id))
        return job_id

    def retry_history(self, job_id):
        with self.connect() as db:
            return [dict(row) for row in db.execute("SELECT * FROM retries WHERE job_id=? ORDER BY id", (job_id,))]

    def prune(self, before, *, states=("succeeded", "dead", "cancelled"), batch_size=100, dry_run=True):
        """Preview or delete one bounded batch; never touch queued/running jobs."""
        if type(dry_run) is not bool:
            raise ValueError("dry_run must be a boolean")
        before = timestamp(before)
        states = names(states)
        if any(state not in {"succeeded", "dead", "cancelled"} for state in states):
            raise ValueError("only terminal states can be pruned")
        if type(batch_size) is not int or not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            marks = ",".join("?" for _ in states)
            rows = db.execute(
                f"SELECT id FROM jobs WHERE state IN ({marks}) AND terminal_at < ? "
                "ORDER BY terminal_at,id LIMIT ?", (*states, before, batch_size),
            ).fetchall()
            attempts = 0
            for row in rows:
                attempts += db.execute("SELECT COUNT(*) FROM attempts WHERE job_id=?", (row["id"],)).fetchone()[0]
                if not dry_run:
                    db.execute("DELETE FROM retries WHERE job_id=?", (row["id"],))
                    db.execute("DELETE FROM attempts WHERE job_id=?", (row["id"],))
                    db.execute("DELETE FROM jobs WHERE id=?", (row["id"],))
            return {"jobs": len(rows), "attempts": attempts, "deleted": not dry_run}

    @staticmethod
    def decode(row):
        if row is None:
            return None
        result = dict(row)
        result["payload"] = json.loads(result["payload"])
        result["result"] = json.loads(result["result"]) if result["result"] is not None else None
        return result

    def get(self, job_id):
        with self.connect() as db:
            return self.decode(db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def list(self, state=None, limit=50, *, summary=False):
        if state is not None and state not in {"queued", "running", "succeeded", "dead", "cancelled"}:
            raise ValueError("invalid state")
        if not 1 <= limit <= 200:
            raise ValueError("limit must be between 1 and 200")
        if type(summary) is not bool:
            raise ValueError("summary must be a boolean")
        columns = SUMMARY_COLUMNS if summary else "*"
        with self.connect() as db:
            rows = db.execute(f"SELECT {columns} FROM jobs WHERE (? IS NULL OR state=?) ORDER BY created_at DESC,id LIMIT ?", (state, state, limit))
            return [dict(row) if summary else self.decode(row) for row in rows]

    def page(self, *, state=None, limit=50, cursor=None):
        """Read one metadata-only page; cursors retain their original state filter."""
        if state is not None and (not isinstance(state, str) or state not in {
            "queued", "running", "succeeded", "dead", "cancelled"
        }):
            raise ValueError("invalid state")
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("limit must be between 1 and 200")
        boundary = None
        if cursor is not None:
            try:
                if not isinstance(cursor, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,512}", cursor):
                    raise ValueError()
                boundary = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
                if (not isinstance(boundary, list) or len(boundary) != 4
                        or type(boundary[0]) is not int or boundary[0] != 1
                        or type(boundary[1]) not in (int, float) or not math.isfinite(boundary[1])
                        or not isinstance(boundary[2], str) or not re.fullmatch(r"[0-9a-f]{32}", boundary[2])
                        or boundary[3] != state):
                    raise ValueError()
                boundary[1] = float(boundary[1])
            except (ValueError, TypeError, UnicodeError, OverflowError, RecursionError):
                raise ValueError("invalid job cursor or mismatched state filter") from None
        conditions, params = [], []
        if state is not None:
            conditions.append("state=?")
            params.append(state)
        if boundary is not None:
            conditions.append("(created_at < ? OR (created_at = ? AND id > ?))")
            params.extend((boundary[1], boundary[1], boundary[2]))
        sql = f"SELECT {SUMMARY_COLUMNS} FROM jobs"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        with self.connect() as db:
            rows = db.execute(sql + " ORDER BY created_at DESC,id ASC LIMIT ?", (*params, limit + 1)).fetchall()
        jobs = [dict(row) for row in rows[:limit]]
        next_cursor = None
        if len(rows) > limit:
            last = jobs[-1]
            data = json.dumps([1, last["created_at"], last["id"], state], separators=(",", ":"), allow_nan=False).encode()
            next_cursor = base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")
        return {"jobs": jobs, "next_cursor": next_cursor}

    def stats(self, *, kind=None):
        """Inspect state in one read snapshot without reclaiming expired jobs."""
        if kind is not None and (not isinstance(kind, str) or not kind.strip() or len(kind) > 128):
            raise ValueError("kind must contain 1 to 128 characters")
        now = timestamp(self.clock())
        with self.connect() as db:
            row = db.execute("""
                SELECT COUNT(*) AS total,
                    COUNT(CASE WHEN state='queued' THEN 1 END) AS queued,
                    COUNT(CASE WHEN state='running' THEN 1 END) AS running,
                    COUNT(CASE WHEN state='succeeded' THEN 1 END) AS succeeded,
                    COUNT(CASE WHEN state='dead' THEN 1 END) AS dead,
                    COUNT(CASE WHEN state='cancelled' THEN 1 END) AS cancelled,
                    COUNT(CASE WHEN state='queued' AND available_at<=:now THEN 1 END) AS ready,
                    COUNT(CASE WHEN state='queued' AND available_at>:now THEN 1 END) AS delayed,
                    COUNT(CASE WHEN state='running' AND lease_until<=:now THEN 1 END) AS expired,
                    MIN(CASE WHEN state='queued' THEN available_at END) AS next_available_at,
                    MIN(CASE WHEN state='queued' AND available_at<=:now THEN available_at END) AS oldest_ready_at
                FROM jobs
            """ + (" WHERE kind=:kind" if kind is not None else ""), {"now": now, "kind": kind}).fetchone()
        return {
            "observed_at": now, "total": row["total"],
            "states": {state: row[state] for state in ("queued", "running", "succeeded", "dead", "cancelled")},
            "ready": row["ready"], "delayed": row["delayed"],
            "expired_leases": row["expired"], "next_available_at": row["next_available_at"],
            "oldest_ready_age_seconds": None if row["oldest_ready_at"] is None else max(0, now - row["oldest_ready_at"]),
        }

    def history(self, job_id):
        with self.connect() as db:
            return [dict(row) for row in db.execute("SELECT * FROM attempts WHERE job_id=? ORDER BY started_at,token", (job_id,))]

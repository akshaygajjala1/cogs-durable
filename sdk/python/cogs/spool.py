"""Durable, local job storage. Open a separate Queue per worker."""
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager


class Queue:
    MAX_ATTEMPTS = 5

    def __init__(self, path, clock=time.time):
        self.clock = clock
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'ready'
                    CHECK(state IN ('ready', 'running', 'done', 'dead')),
                due REAL NOT NULL,
                attempt INTEGER NOT NULL DEFAULT 0,
                token TEXT,
                error TEXT,
                UNIQUE(token)
            )
        """)

        self.db.execute("""
            CREATE INDEX IF NOT EXISTS active_due ON jobs(due, id)
            WHERE state IN ('ready', 'running')
        """)
        self.db.execute("""
            CREATE INDEX IF NOT EXISTS expiring ON jobs(due) WHERE state='running'
        """)

    def close(self):
        self.db.close()

    @contextmanager
    def _write(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield self.clock()

    def put(self, payload, delay=0):
        data = json.dumps(payload, allow_nan=False)
        with self._write() as now:
            return self.db.execute(
                "INSERT INTO jobs(payload, due) VALUES (?, ?)", (data, now + delay)
            ).lastrowid

    def get(self, job_id):
        row = self.db.execute(
            "SELECT id, payload, state, due, attempt, error FROM jobs WHERE id=?",
            (job_id,),
        ).fetchone()
        if row is None:
            raise KeyError(job_id)
        return dict(row, payload=json.loads(row["payload"]))

    def claim(self, lease=30):
        if lease <= 0:
            raise ValueError("lease must be positive")
        with self._write() as now:
            self.db.execute("""
                UPDATE jobs SET state='dead', token=NULL, error='lease expired'
                WHERE state='running' AND due<=? AND attempt>=?
            """, (now, self.MAX_ATTEMPTS))
            row = self.db.execute("""
                SELECT id FROM jobs
                WHERE state IN ('ready', 'running') AND due <= ?
                ORDER BY due, id LIMIT 1
            """, (now,)).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            self.db.execute("""
                UPDATE jobs SET state='running', attempt=attempt+1, token=?, due=?
                WHERE id=?
            """, (token, now + lease, row["id"]))
            return dict(self.get(row["id"]), token=token)

    def ack(self, token):
        with self._write() as now:
            return self.db.execute("""
                UPDATE jobs SET state='done', token=NULL, error=NULL, due=?
                WHERE token=? AND due>?
            """, (now, token, now)).rowcount == 1

    def renew(self, token, lease=30):
        if lease <= 0:
            raise ValueError("lease must be positive")
        with self._write() as now:
            return self.db.execute("""
                UPDATE jobs SET due=max(due, ?) WHERE token=? AND due>?
            """, (now + lease, token, now)).rowcount == 1

    def fail(self, token, error):
        with self._write() as now:
            row = self.db.execute(
                "SELECT attempt FROM jobs WHERE token=? AND due>?", (token, now)
            ).fetchone()
            if row is None:
                return False
            dead = row["attempt"] >= self.MAX_ATTEMPTS
            delay = 0 if dead else 2 ** (row["attempt"] - 1)
            self.db.execute("""
                UPDATE jobs SET state=?, token=NULL, error=?, due=?
                WHERE token=?
            """, ("dead" if dead else "ready", str(error)[:1024], now + delay, token))
            return True

    def replay(self, job_id):
        with self._write() as now:
            return self.db.execute("""
                UPDATE jobs SET state='ready', due=?, attempt=0, error=NULL
                WHERE id=? AND state='dead'
            """, (now, job_id)).rowcount == 1

    def prune(self, before):
        """Remove completed receipts older than the supplied Unix timestamp."""
        with self._write():
            return self.db.execute(
                "DELETE FROM jobs WHERE state='done' AND due<?", (before,)
            ).rowcount

    def dead(self):
        return [row["id"] for row in self.db.execute(
            "SELECT id FROM jobs WHERE state='dead' ORDER BY id"
        )]

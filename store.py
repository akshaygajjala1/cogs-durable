"""Durable, local job storage. Open a separate Queue per worker."""
import json
import sqlite3
import time
from contextlib import contextmanager


class Queue:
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

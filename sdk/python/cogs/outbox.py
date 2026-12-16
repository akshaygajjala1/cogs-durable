"""Persist enqueue requests locally before making HTTP calls."""
import uuid
from http.client import HTTPException

from .client import ApiError
from .spool import Queue


class Outbox:
    def __init__(self, path, **options):
        self.spool = Queue(path, **options)

    def stage(self, queue, payload):
        return self.spool.put({
            "queue": queue,
            "payload": payload,
            "idempotency_key": uuid.uuid4().hex,
        })

    def send_one(self, client):
        """Return a processed receipt, or None when nothing is due."""
        # Leave headroom over the client's 60-second HTTP timeout.
        item = self.spool.claim(lease=90)
        if item is None:
            return None
        token = item["token"]
        try:
            result = client.enqueue(**item["payload"])
            if not isinstance(result, dict) or not result.get("id"):
                raise ValueError("missing job ID")
        except (ApiError, OSError, HTTPException, ValueError) as exc:
            self.spool.fail(token, exc)
        else:
            self.spool.ack(token)
        return item["id"]

    def close(self):
        self.spool.close()

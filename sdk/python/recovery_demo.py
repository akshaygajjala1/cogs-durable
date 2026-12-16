"""Run with python3 recovery_demo.py. Uses a temporary DB and a fake server."""
import tempfile
from pathlib import Path

from cogs import Outbox


class LostReply:
    def __init__(self):
        self.accepted = {}

    def enqueue(self, queue, payload, idempotency_key):
        if idempotency_key not in self.accepted:
            self.accepted[idempotency_key] = (queue, payload)
            raise TimeoutError("connection dropped after commit")
        return {"id": "demo", "created": False}


with tempfile.TemporaryDirectory() as folder:
    path = Path(folder) / "demo.sqlite"
    server = LostReply()
    producer = Outbox(path, clock=lambda: 0)
    receipt = producer.stage("resize", {"width": 300})
    producer.send_one(server)
    print("After lost reply:", producer.spool.get(receipt)["state"])
    producer.close()

    restarted = Outbox(path, clock=lambda: 1)
    restarted.send_one(server)
    row = restarted.spool.get(receipt)
    print("After restart:", row["state"])
    print("Attempts:", row["attempt"], "unique remote keys:", len(server.accepted))
    restarted.close()

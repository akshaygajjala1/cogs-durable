import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from cogs import Outbox


class OutboxTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "outbox.sqlite"
        self.now = 0
        self.box = self.open()

    def open(self):
        box = Outbox(self.path, clock=lambda: self.now)
        self.addCleanup(box.close)
        return box

    def test_lost_response(self):
        receipt = self.box.stage("mail", {"to": "test"})
        client = Mock()
        client.enqueue.side_effect = [TimeoutError(), {"id": "same", "created": False}]
        self.assertEqual(self.box.send_one(client), receipt)
        self.box.close()
        other = self.open()
        self.assertIsNone(other.send_one(client))
        self.now += 1
        self.assertEqual(other.send_one(client), receipt)
        first, second = client.enqueue.call_args_list
        self.assertEqual(first, second)
        self.assertTrue(first.kwargs["idempotency_key"])
        self.assertEqual(other.spool.get(receipt)["state"], "done")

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

    def test_process_exit(self):
        import subprocess
        import sys

        code = """
import os, sys
from cogs import Outbox
box = Outbox(sys.argv[1], clock=lambda: 0)
box.stage('resize', 123)
assert box.spool.claim(lease=3)
os._exit(42)
"""
        child = subprocess.run([sys.executable, "-c", code, str(self.path)])
        self.assertEqual(child.returncode, 42)
        client = Mock()
        client.enqueue.return_value = {"id": "abc"}
        self.assertIsNone(self.box.send_one(client))
        self.now = 3
        receipt = self.box.send_one(client)
        self.assertEqual(self.box.spool.get(receipt)["attempt"], 2)
        self.assertEqual(client.enqueue.call_args.kwargs["payload"], 123)

    def test_wire_format(self):
        import io
        import json
        from unittest.mock import patch
        from cogs import Client

        job = self.box.stage("resize", {"width": 100})
        client = Client("http://localhost:8080")
        with patch("cogs.client.urlrequest.urlopen") as send:
            send.return_value = io.BytesIO(b'{"id":"job-123","created":true}')
            self.box.send_one(client)
        req = send.call_args.args[0]
        self.assertEqual(req.full_url, "http://localhost:8080/v1/jobs")
        self.assertEqual(req.get_method(), "POST")
        row = self.box.spool.get(job)
        self.assertEqual(json.loads(req.data), row["payload"])
        self.assertEqual(row["state"], "done")

    def test_invalid_reply_is_replayable(self):
        job = self.box.stage("mail", 42)
        client = Mock()
        client.enqueue.return_value = {}
        for _ in range(5):
            self.box.send_one(client)
            self.now += 10
        self.assertEqual(self.box.spool.dead(), [job])
        self.assertTrue(self.box.spool.replay(job))
        self.assertEqual(self.box.spool.dead(), [])

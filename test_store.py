import tempfile
import unittest
from pathlib import Path

from store import Queue


class StoreTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "jobs.sqlite"
        self.now = 100
        self.q = Queue(self.path, lambda: self.now)
        self.addCleanup(self.q.close)

    def test_reopen(self):
        job = self.q.put({"key": "café"})
        self.q.close()
        other = Queue(self.path)
        self.addCleanup(other.close)
        self.assertEqual(other.get(job)["payload"], {"key": "café"})
        with self.assertRaises(KeyError):
            other.get(job + 1)

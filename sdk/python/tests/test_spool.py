import tempfile
import unittest
from pathlib import Path

from cogs.spool import Queue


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

    def test_order(self):
        later = self.q.put(1, delay=2)
        first = self.q.put(2)
        second = self.q.put(3)
        self.assertEqual(self.q.claim()["id"], first)
        self.assertEqual(self.q.claim()["id"], second)
        self.assertIsNone(self.q.claim())
        self.now += 2
        self.assertEqual(self.q.claim()["id"], later)

    def test_late_ack(self):
        job = self.q.put("refresh")
        old = self.q.claim(1)["token"]
        self.now += 1
        self.assertFalse(self.q.ack(old))
        new = self.q.claim()
        self.assertEqual(new["attempt"], 2)
        self.assertFalse(self.q.ack(old))
        self.assertTrue(self.q.ack(new["token"]))
        self.assertFalse(self.q.ack(new["token"]))
        self.assertEqual(self.q.get(job)["state"], "done")
        self.now += 100
        self.assertIsNone(self.q.claim())

    def test_renew(self):
        self.q.put(0)
        token = self.q.claim(5)["token"]
        self.now += 4
        self.assertTrue(self.q.renew(token, 10))
        self.assertTrue(self.q.renew(token, 1))
        self.now += 9
        self.assertIsNone(self.q.claim())
        self.now += 1
        self.assertFalse(self.q.renew(token))
        self.assertIsNotNone(self.q.claim())

    def test_backoff(self):
        job = self.q.put(None)
        for delay in (1, 2, 4):
            token = self.q.claim()["token"]
            self.assertTrue(self.q.fail(token, "offline"))
            self.assertFalse(self.q.fail(token, "duplicate"))
            self.assertEqual(self.q.get(job)["due"], self.now + delay)
            self.assertIsNone(self.q.claim())
            self.now += delay

    def test_exhaustion(self):
        for crash in (True, False):
            job = self.q.put({})
            for _ in range(5):
                claim = self.q.claim()
                if not crash:
                    self.q.fail(claim["token"], "offline")
                self.now += 60
            self.assertIsNone(self.q.claim())
            self.assertEqual(self.q.get(job)["state"], "dead")
            self.assertTrue(self.q.replay(job))
            self.assertFalse(self.q.replay(job))
            claim = self.q.claim()
            self.assertEqual(claim["attempt"], 1)
            self.q.ack(claim["token"])

    def test_concurrent_dispatchers(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        expected = {self.q.put(i) for i in range(100)}
        barrier = Barrier(4)

        def dispatch(_):
            q = Queue(self.path, lambda: self.now)
            try:
                barrier.wait(timeout=5)
                seen = []
                while (job := q.claim()) is not None:
                    seen.append(job["id"])
                    self.assertTrue(q.ack(job["token"]))
                return seen
            finally:
                q.close()

        with ThreadPoolExecutor(4) as pool:
            seen = sum(pool.map(dispatch, range(4)), [])
        self.assertEqual(len(seen), len(expected))
        self.assertEqual(set(seen), expected)

    def test_retention(self):
        done = self.q.put(1)
        self.q.ack(self.q.claim()["token"])
        pending = self.q.put(2)
        self.assertEqual(self.q.prune(self.now), 0)
        self.assertEqual(self.q.prune(self.now + 1), 1)
        with self.assertRaises(KeyError):
            self.q.get(done)
        self.assertEqual(self.q.claim()["id"], pending)

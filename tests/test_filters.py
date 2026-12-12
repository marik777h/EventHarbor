import itertools
import tempfile
import unittest
from pathlib import Path

from eventharbor import Queue


class FilterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.q = Queue(Path(self.tmp.name) / "jobs.db")

    def test_string_does_not_dispatch_character_named_job(self):
        job_id = self.q.enqueue("m", {})
        for value in ("mail", b"mail", [], iter(()), 7, [None], [" "], ["x" * 129]):
            with self.subTest(value=type(value).__name__), self.assertRaises(ValueError):
                self.q.claim(kinds=value)
        self.assertEqual(self.q.get(job_id)["attempts"], 0)

    def test_generator_and_duplicate_filters_claim_requested_kind(self):
        other = self.q.enqueue("other", {}, priority=100)
        expected = self.q.enqueue("mail", {})
        job = self.q.claim(kinds=(name for name in ["mail", "mail"]))
        self.assertEqual(job["id"], expected)
        self.assertEqual(self.q.get(other)["state"], "queued")

    def test_bounded_filters_and_retention_generator(self):
        with self.assertRaises(ValueError):
            self.q.claim(kinds=itertools.repeat("mail"))
        job_id = self.q.enqueue("mail", {})
        job = self.q.claim(kinds=["mail"] * 500)
        self.q.complete(job_id, job["lease_token"])
        report = self.q.prune(self.q.clock() + 1, states=(s for s in ["succeeded"]), dry_run=False)
        self.assertEqual(report["jobs"], 1)
        self.assertIsNone(self.q.get(job_id))
        with self.assertRaises(ValueError):
            self.q.prune(1000, states="dead")

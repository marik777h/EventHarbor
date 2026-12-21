import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import Queue


class RetentionValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.q = Queue(Path(self.tmp.name) / "jobs.db", clock=lambda: 1000)

    def test_only_explicit_false_can_delete_job_and_audit_history(self):
        job_id = self.q.enqueue("demo", {}, key="retained-key", max_attempts=1)
        job = self.q.claim()
        self.q.fail(job_id, job["lease_token"], "first failure")
        self.q.retry_dead(job_id)
        job = self.q.claim()
        self.q.fail(job_id, job["lease_token"], "second failure")
        original = (self.q.get(job_id), self.q.history(job_id), self.q.retry_history(job_id))

        for flag in (None, 0, 0.0, "", [], {}, 1, "false", "true"):
            with self.subTest(flag=flag):
                with patch.object(self.q, "connect", side_effect=AssertionError("database opened")):
                    with self.assertRaisesRegex(ValueError, "dry_run must be a boolean"):
                        self.q.prune(1001, dry_run=flag)
                self.assertEqual((self.q.get(job_id), self.q.history(job_id),
                                  self.q.retry_history(job_id)), original)

        expected = {"jobs": 1, "attempts": 2, "deleted": False}
        self.assertEqual(self.q.prune(1001), expected)
        self.assertEqual(self.q.prune(1001, dry_run=True), expected)
        self.assertEqual(self.q.prune(1001, dry_run=False), dict(expected, deleted=True))
        self.assertIsNone(self.q.get(job_id))
        self.assertEqual(self.q.history(job_id), [])
        self.assertEqual(self.q.retry_history(job_id), [])

    def test_invalid_cutoffs_fail_before_database_access(self):
        job_id = self.q.enqueue("demo", {})
        self.q.cancel(job_id)
        for before in (None, True, False, "1001", [], float("nan"), float("inf"),
                       -float("inf"), 10 ** 400, -(10 ** 400)):
            with self.subTest(type=type(before).__name__):
                with patch.object(self.q, "connect", side_effect=AssertionError("database opened")):
                    with self.assertRaises(ValueError):
                        self.q.prune(before, dry_run=False)
        self.assertEqual(self.q.get(job_id)["state"], "cancelled")

    def test_finite_negative_and_fractional_cutoffs_keep_strict_boundary(self):
        self.q.clock = lambda: -1.5
        job_id = self.q.enqueue("demo", {})
        self.q.cancel(job_id)
        self.assertEqual(self.q.prune(-2, dry_run=False)["jobs"], 0)
        self.assertEqual(self.q.prune(-1.5, dry_run=False)["jobs"], 0)
        self.assertEqual(self.q.prune(-1.25)["jobs"], 1)
        self.assertIsNotNone(self.q.get(job_id))
        self.assertEqual(self.q.prune(-1.25, dry_run=False)["jobs"], 1)
        self.assertIsNone(self.q.get(job_id))

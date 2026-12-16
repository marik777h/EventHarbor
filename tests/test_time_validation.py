import tempfile
import unittest
from pathlib import Path

from eventharbor import Queue


class TimeValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.now = 1000
        self.q = Queue(Path(self.tmp.name) / "jobs.db", clock=lambda: self.now)

    def test_bad_clocks_cannot_insert_claim_cancel_or_change_stats(self):
        job_id = self.q.enqueue("demo", {})
        for now in (float("nan"), float("inf"), -float("inf"), True, "1000", 10 ** 400):
            self.now = now
            for operation in (lambda: self.q.enqueue("demo", {}), self.q.claim,
                              lambda: self.q.cancel(job_id), self.q.stats):
                with self.subTest(clock=type(now).__name__), self.assertRaises(ValueError):
                    operation()
        self.assertEqual(self.q.get(job_id)["state"], "queued")
        self.assertEqual(self.q.get(job_id)["attempts"], 0)
        self.assertEqual(len(self.q.list()), 1)

    def test_overflow_rejected_without_reclaiming_expired_lease(self):
        job_id = self.q.enqueue("demo", {})
        claimed = self.q.claim(lease_seconds=1)
        before = self.q.get(job_id)
        history = self.q.history(job_id)
        self.now = 1e308
        with self.assertRaises(ValueError):
            self.q.claim(lease_seconds=1e308)
        with self.assertRaises(ValueError):
            self.q.enqueue("demo", {}, delay=1e308)
        self.assertEqual(self.q.get(job_id), before)
        self.assertEqual(self.q.history(job_id), history)

    def test_bad_clock_cannot_complete_fail_or_renew_active_job(self):
        job_id = self.q.enqueue("demo", {})
        job = self.q.claim()
        self.now = float("nan")
        for operation in (lambda: self.q.complete(job_id, job["lease_token"]),
                          lambda: self.q.fail(job_id, job["lease_token"], "fail"),
                          lambda: self.q.renew(job_id, job["lease_token"])):
            with self.assertRaises(ValueError):
                operation()
        self.assertEqual(self.q.get(job_id)["state"], "running")
        self.assertIsNone(self.q.history(job_id)[0]["outcome"])

    def test_invalid_duration_types_return_value_error(self):
        for value in (True, "10", None, 10 ** 400):
            with self.subTest(kind=type(value).__name__), self.assertRaises(ValueError):
                self.q.enqueue("demo", {}, delay=value)

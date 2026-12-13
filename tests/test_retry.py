import concurrent.futures
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from eventharbor import LeaseLost, Queue
from eventharbor.cli import main


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)

    def dead(self):
        job_id = self.q.enqueue("demo", {"x": 1}, key="stable", max_attempts=1)
        job = self.q.claim()
        self.q.fail(job_id, job["lease_token"], "failed once")
        return job_id, job["lease_token"]

    def test_retry_preserves_identity_and_audit_and_fences_old_token(self):
        job_id, old_token = self.dead()
        self.assertEqual(self.q.retry_dead(job_id, delay=10), job_id)
        row = self.q.get(job_id)
        self.assertEqual((row["state"], row["attempts"], row["terminal_at"]), ("queued", 0, None))
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.enqueue("demo", {"x": 1}, key="stable", max_attempts=1), job_id)
        self.assertEqual(len(self.q.history(job_id)), 1)
        audit = Queue(self.path).retry_history(job_id)
        self.assertEqual(audit[0]["previous_error"], "failed once")
        self.assertEqual(audit[0]["previous_attempts"], 1)
        self.now += 10
        job = self.q.claim()
        self.assertEqual(job["attempts"], 1)
        with self.assertRaises(LeaseLost):
            self.q.complete(job_id, old_token)
        self.q.complete(job_id, job["lease_token"])
        self.assertEqual(len(self.q.history(job_id)), 2)

    def test_concurrent_retry_only_one_operator_succeeds(self):
        job_id, _ = self.dead()
        def retry():
            try:
                Queue(self.path).retry_dead(job_id)
                return True
            except ValueError:
                return False
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda _: retry(), range(2)))
        self.assertEqual(results.count(True), 1)
        self.assertEqual(len(self.q.retry_history(job_id)), 1)

    def test_invalid_states_delays_and_cleanup(self):
        job_id, _ = self.dead()
        for delay in (-1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                self.q.retry_dead(job_id, delay=delay)
        self.assertEqual(self.q.retry_history(job_id), [])
        self.q.retry_dead(job_id)
        for target in (job_id, "missing"):
            with self.assertRaises(ValueError):
                self.q.retry_dead(target)
        job = self.q.claim()
        with self.assertRaises(ValueError):
            self.q.retry_dead(job_id)
        self.q.fail(job_id, job["lease_token"], "again")
        self.assertEqual(self.q.prune(1001)["attempts"], 2)
        self.assertEqual(len(self.q.retry_history(job_id)), 1)
        self.q.prune(1001, dry_run=False)
        self.assertEqual(self.q.retry_history(job_id), [])

    def test_cli_retry_is_explicit_and_show_includes_audit(self):
        job_id, _ = self.dead()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            main(["--db", str(self.path), "retry", job_id, "--delay", "60"])
        self.assertEqual(json.loads(output.getvalue())["state"], "queued")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            main(["--db", str(self.path), "show", job_id])
        self.assertEqual(len(json.loads(output.getvalue())["retries"]), 1)

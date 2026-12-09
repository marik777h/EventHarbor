import concurrent.futures
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from eventharbor import Queue
from eventharbor.cli import main


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)

    def finished(self, key=None):
        job_id = self.q.enqueue("demo", {}, key=key)
        job = self.q.claim()
        self.q.complete(job_id, job["lease_token"])
        return job_id

    def test_preview_batches_cleanup_and_idempotency_window(self):
        first = self.finished("one")
        second = self.finished()
        preview = self.q.prune(1001, batch_size=1)
        self.assertEqual(preview, {"jobs": 1, "attempts": 1, "deleted": False})
        self.assertIsNotNone(self.q.get(first))
        self.assertEqual(self.q.prune(1001, batch_size=1)["jobs"], 1)
        self.assertEqual(self.q.prune(1001, batch_size=1, dry_run=False)["jobs"], 1)
        self.assertEqual(self.q.prune(1001, dry_run=False)["jobs"], 1)
        self.assertEqual(self.q.history(first), [])
        self.assertIsNone(self.q.get(second))
        self.assertNotEqual(self.q.enqueue("demo", {}, key="one"), first)

    def test_age_uses_terminal_transition_and_state_filter(self):
        old = self.q.enqueue("demo", {})
        self.now = 5000
        self.q.cancel(old)
        self.assertEqual(self.q.prune(4000)["jobs"], 0)
        self.assertEqual(self.q.prune(5000)["jobs"], 0)
        self.assertEqual(self.q.prune(5001, states=("dead",))["jobs"], 0)
        self.assertEqual(self.q.prune(5001, states=("cancelled",))["jobs"], 1)

    def test_queued_running_retry_and_expired_last_attempt(self):
        job_id = self.q.enqueue("demo", {}, max_attempts=1)
        self.q.claim(lease_seconds=1)
        self.now += 2
        self.assertEqual(self.q.prune(9999)["jobs"], 0)
        self.q.claim()
        self.assertEqual(self.q.get(job_id)["terminal_at"], self.now)
        self.assertEqual(self.q.prune(self.now + 1)["jobs"], 1)
        pending = self.q.enqueue("demo", {})
        self.assertEqual(self.q.prune(9999, dry_run=False)["jobs"], 1)
        self.assertIsNotNone(self.q.get(pending))

    def test_concurrent_claim_and_cleanup_preserve_active_work(self):
        self.finished()
        pending = self.q.enqueue("demo", {})
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            cleanup = pool.submit(self.q.prune, 1001, dry_run=False)
            claim = pool.submit(self.q.claim)
        self.assertEqual(cleanup.result()["jobs"], 1)
        self.assertEqual(claim.result()["id"], pending)
        self.assertEqual(self.q.get(pending)["state"], "running")

    def test_retry_is_preserved_and_final_failure_records_age(self):
        job_id = self.q.enqueue("demo", {}, max_attempts=2)
        job = self.q.claim()
        self.q.fail(job_id, job["lease_token"], "retry")
        self.assertIsNone(self.q.get(job_id)["terminal_at"])
        self.assertEqual(self.q.prune(9999)["jobs"], 0)
        self.now += 2
        job = self.q.claim()
        self.q.fail(job_id, job["lease_token"], "final")
        reopened = Queue(self.path)
        self.assertEqual(reopened.get(job_id)["terminal_at"], self.now)
        self.assertEqual(reopened.prune(self.now + 1, states=("dead",))["attempts"], 2)

    def test_reopen_migrates_legacy_database_without_guessing_terminal_age(self):
        job_id = self.finished()
        with self.q.connect() as db:
            db.execute("DROP INDEX jobs_retention")
            db.execute("ALTER TABLE jobs DROP COLUMN terminal_at")
        reopened = Queue(self.path)
        self.assertIsNone(reopened.get(job_id)["terminal_at"])
        self.assertEqual(reopened.prune(9999)["jobs"], 0)
        self.assertEqual(Queue(self.path).get(job_id)["state"], "succeeded")

    def test_cli_preview_and_invalid_input(self):
        self.finished()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            main(["--db", str(self.path), "prune", "--older-than-hours", "1"])
        self.assertEqual(json.loads(output.getvalue())["deleted"], False)
        self.assertEqual(len(self.q.list()), 1)
        for kwargs in ({"states": ("running",)}, {"batch_size": 0}, {"batch_size": 1001}):
            with self.assertRaises(ValueError):
                self.q.prune(9999, **kwargs)

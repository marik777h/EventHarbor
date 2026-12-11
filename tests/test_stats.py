import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from eventharbor import Queue


class StatsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)

    def test_empty_stats_and_cli_json(self):
        stats = self.q.stats()
        self.assertEqual(stats["total"], 0)
        self.assertIsNone(stats["next_available_at"])
        self.assertIsNone(stats["oldest_ready_age_seconds"])
        result = subprocess.run([sys.executable, "-m", "eventharbor", "--db", str(self.path), "stats"],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["total"], 0)

    def test_all_states_due_boundary_and_no_sensitive_data(self):
        for state in ("succeeded", "dead"):
            job_id = self.q.enqueue("demo", {"secret": "do-not-display"}, max_attempts=1)
            job = self.q.claim()
            if state == "succeeded":
                self.q.complete(job_id, job["lease_token"], "private-result")
            else:
                self.q.fail(job_id, job["lease_token"], "private-error")
        cancelled = self.q.enqueue("demo", {})
        self.q.cancel(cancelled)
        self.q.enqueue("demo", {})
        self.q.claim(lease_seconds=10)
        self.q.enqueue("demo", {})
        self.q.enqueue("demo", {}, delay=20)
        self.now += 10
        stats = self.q.stats()
        self.assertEqual(stats["states"], {"queued": 2, "running": 1, "succeeded": 1, "dead": 1, "cancelled": 1})
        self.assertEqual(stats["total"], 6)
        self.assertEqual((stats["ready"], stats["delayed"], stats["expired_leases"]), (1, 1, 1))
        self.assertEqual(stats["oldest_ready_age_seconds"], 10)
        self.assertEqual(stats["next_available_at"], 1000)
        self.assertNotIn("private", json.dumps(stats))
        self.assertNotIn("secret", json.dumps(stats))
        self.now += 10
        self.assertEqual(self.q.stats()["ready"], 2)

    def test_expired_leases_are_reported_without_reclaiming(self):
        job_id = self.q.enqueue("demo", {}, max_attempts=1)
        self.q.claim(lease_seconds=1)
        before = self.q.get(job_id)
        history = self.q.history(job_id)
        self.now += 2
        self.assertEqual(self.q.stats()["expired_leases"], 1)
        self.assertEqual(self.q.get(job_id), before)
        self.assertEqual(self.q.history(job_id), history)
        self.q.claim()
        self.assertEqual(self.q.stats()["states"]["dead"], 1)
        self.assertEqual(self.q.stats()["expired_leases"], 0)

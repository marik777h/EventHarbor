import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import Queue


class KindStatsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)

    def test_exact_kind_has_independent_counts_and_age(self):
        first = self.q.enqueue("email", {})
        claimed = self.q.claim()
        self.q.complete(first, claimed["lease_token"])
        self.q.enqueue("email", {}, delay=20)
        self.q.enqueue("Email", {})
        self.q.enqueue("invoice", {})
        self.now += 10
        scoped = self.q.stats(kind="email")
        self.assertEqual(scoped["total"], 2)
        self.assertEqual(scoped["states"]["succeeded"], 1)
        self.assertEqual((scoped["ready"], scoped["delayed"]), (0, 1))
        self.assertIsNone(scoped["oldest_ready_age_seconds"])
        self.assertEqual(scoped["next_available_at"], 1020)
        self.assertEqual(self.q.stats()["total"], 4)
        self.assertEqual(self.q.stats(kind="Email")["ready"], 1)
        self.assertEqual(self.q.stats(kind="invoice")["oldest_ready_age_seconds"], 10)

    def test_missing_and_sql_like_kind_are_data_not_query_text(self):
        self.q.enqueue("demo", {})
        for kind in ("missing", "' OR 1=1 --"):
            result = self.q.stats(kind=kind)
            self.assertEqual(result["total"], 0)
            self.assertEqual(sum(result["states"].values()), 0)
            self.assertIsNone(result["next_available_at"])
        self.q.enqueue("' OR 1=1 --", {})
        self.assertEqual(self.q.stats(kind="' OR 1=1 --")["total"], 1)
        for kind in ("", " ", "x" * 129, 1, []):
            with self.subTest(kind=kind), patch.object(self.q, "connect") as connect:
                with self.assertRaises(ValueError):
                    self.q.stats(kind=kind)
                connect.assert_not_called()

    def test_cli_scopes_stats_and_existing_schema_gets_index(self):
        self.q.enqueue("email", {})
        self.q.enqueue("invoice", {})
        with self.q.connect() as db:
            db.execute("DROP INDEX jobs_kind")
        reopened = Queue(self.path)
        with reopened.connect() as db:
            self.assertIn("jobs_kind", {row[1] for row in db.execute("PRAGMA index_list(jobs)")})
        result = subprocess.run([sys.executable, "-m", "eventharbor", "--db", str(self.path),
                                 "stats", "--kind", "email"], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["total"], 1)

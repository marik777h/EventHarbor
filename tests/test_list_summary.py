import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import Queue


class ListSummaryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.q = Queue(self.path)

    def test_summary_excludes_sensitive_fields_without_json_decoding(self):
        job_id = self.q.enqueue("demo", {"private": "payload"}, key="private-key")
        claimed = self.q.claim()
        with patch.object(self.q, "decode", side_effect=AssertionError("full rows decoded")):
            row = self.q.list(summary=True)[0]
        self.assertEqual(row["id"], job_id)
        self.assertEqual(row["lease_until"], claimed["lease_until"])
        self.assertEqual(set(row), {"id", "kind", "state", "priority", "created_at", "available_at",
                                    "attempts", "max_attempts", "lease_until", "terminal_at"})
        self.assertNotIn("private", json.dumps(row))
        self.assertNotIn(claimed["lease_token"], json.dumps(row))
        self.q.complete(job_id, claimed["lease_token"], {"private": "result"})
        self.assertNotIn("private", json.dumps(self.q.list(summary=True)))
        self.assertEqual(self.q.list()[0]["result"], {"private": "result"})

    def test_filter_limit_and_order_match_full_listing(self):
        for i in range(4):
            self.q.enqueue("demo", {"n": i})
        job = self.q.claim()
        self.q.fail(job["id"], job["lease_token"], "private failure")
        full = self.q.list("queued", 2)
        summary = self.q.list("queued", 2, summary=True)
        self.assertEqual([r["id"] for r in summary], [r["id"] for r in full])
        for row, original in zip(summary, full):
            self.assertEqual(row, {k: original[k] for k in row})
        self.assertNotIn("error", summary[0])
        with self.assertRaises(ValueError):
            self.q.list(summary="yes")

    def test_cli_summary_and_empty_array(self):
        def run():
            return subprocess.run([sys.executable, "-m", "eventharbor", "--db", str(self.path),
                                   "list", "--summary", "--state", "queued", "--limit", "1"],
                                  capture_output=True, text=True, timeout=30)
        self.assertEqual(json.loads(run().stdout), [])
        job_id = self.q.enqueue("demo", {"secret": "do-not-display"})
        result = run()
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = json.loads(result.stdout)
        self.assertEqual(rows[0]["id"], job_id)
        self.assertNotIn("secret", result.stdout)
        self.assertNotIn("payload", rows[0])

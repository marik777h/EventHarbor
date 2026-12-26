import base64
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import Queue


class JobPageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "jobs.db"
        self.now = 1000
        self.q = Queue(self.path, clock=lambda: self.now)

    def test_equal_timestamps_traverse_every_job_once_without_decoding_bodies(self):
        ids = sorted(self.q.enqueue("demo", {"private": i}, key=f"private-{i}") for i in range(7))
        job = self.q.claim()
        self.q.complete(job["id"], job["lease_token"], {"private": "result"})
        found, cursor = [], None
        with patch.object(self.q, "decode", side_effect=AssertionError("payload decoded")):
            while True:
                result = self.q.page(limit=2, cursor=cursor)
                self.assertLessEqual(len(result["jobs"]), 2)
                self.assertNotIn("private", json.dumps(result))
                self.assertNotIn("lease_token", json.dumps(result))
                found.extend(row["id"] for row in result["jobs"])
                cursor = result["next_cursor"]
                if cursor is None:
                    break
        self.assertEqual(found, ids)
        self.assertEqual(set(result["jobs"][0]), set(self.q.list(summary=True)[0]))
        self.assertEqual(len(self.q.history(job["id"])), 1)

    def test_filter_and_deleted_boundary_with_concurrent_inserts(self):
        ids = sorted(self.q.enqueue("demo", {}) for _ in range(4))
        first = self.q.page(state="queued", limit=2)
        boundary = first["jobs"][-1]["id"]
        self.q.cancel(boundary)
        self.q.prune(1001, states=("cancelled",), dry_run=False)
        self.now = 1001
        newer = self.q.enqueue("demo", {})
        self.now = 999
        older = self.q.enqueue("demo", {})
        rest = self.q.page(state="queued", limit=200, cursor=first["next_cursor"])
        self.assertEqual([row["id"] for row in rest["jobs"]], ids[2:] + [older])
        self.assertNotIn(newer, [row["id"] for row in rest["jobs"]])
        self.assertIsNone(rest["next_cursor"])
        with self.assertRaises(ValueError):
            self.q.page(cursor=first["next_cursor"])

    def test_validation_precedes_database_access_and_expired_leases_are_not_reclaimed(self):
        encode = lambda value: base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
        invalid = ["", "!", "a" * 513, 7, encode([True, 1, "a" * 32, None]),
                   encode([2, 1, "a" * 32, None]), encode([1, float("inf"), "a" * 32, None]),
                   encode([1, 10 ** 400, "a" * 32, None]), encode([1, 1, "invalid-id", None]),
                   encode([1, 1, "a" * 32, "queued"]), encode({"version": 1})]
        with patch.object(self.q, "connect", side_effect=AssertionError("database opened")):
            for cursor in invalid:
                with self.subTest(cursor_type=type(cursor).__name__), self.assertRaises(ValueError):
                    self.q.page(cursor=cursor)
            for limit in (True, 0, 201, 1.5, None):
                with self.assertRaises(ValueError):
                    self.q.page(limit=limit)
            for state in ("invalid", [], 4):
                with self.assertRaises(ValueError):
                    self.q.page(state=state)
        job_id = self.q.enqueue("demo", {})
        claimed = self.q.claim(lease_seconds=1)
        self.now += 2
        self.assertEqual(self.q.page(state="running")["jobs"][0]["id"], job_id)
        self.assertEqual(self.q.get(job_id)["lease_token"], claimed["lease_token"])
        self.assertIsNone(self.q.history(job_id)[0]["finished_at"])
        large_timestamp_cursor = encode([1, 10 ** 30, "a" * 32, None])
        self.assertEqual(self.q.page(cursor=large_timestamp_cursor)["jobs"][0]["id"], job_id)

    def test_cli_continuation_empty_pages_and_existing_schema_indexes(self):
        def run(*args):
            return subprocess.run([sys.executable, "-m", "eventharbor", "--db", str(self.path),
                                   "page", *args], capture_output=True, text=True, timeout=30)
        self.assertEqual(json.loads(run().stdout), {"jobs": [], "next_cursor": None})
        ids = sorted(self.q.enqueue("demo", {}) for _ in range(3))
        with self.q.connect() as db:
            db.execute("DROP INDEX jobs_page")
            db.execute("DROP INDEX jobs_state_page")
        first = run("--limit", "1", "--state", "queued")
        self.assertEqual(first.returncode, 0, first.stderr)
        first_page = json.loads(first.stdout)
        rest = run("--cursor", first_page["next_cursor"], "--state", "queued", "--limit", "2")
        self.assertEqual(rest.returncode, 0, rest.stderr)
        self.assertEqual([first_page["jobs"][0]["id"]] + [r["id"] for r in json.loads(rest.stdout)["jobs"]], ids)
        invalid = run("--cursor", first_page["next_cursor"])
        self.assertEqual(invalid.returncode, 2)
        self.assertEqual(invalid.stdout, "")
        self.assertNotIn("Traceback", invalid.stderr)
        with self.q.connect() as db:
            indexes = {row[1] for row in db.execute("PRAGMA index_list(jobs)")}
        self.assertTrue({"jobs_page", "jobs_state_page"}.issubset(indexes))

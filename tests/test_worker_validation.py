import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import Queue, Worker


class WorkerValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.queue = Queue(Path(self.tmp.name) / "jobs.db")

    def test_invalid_leases_are_rejected_before_claiming(self):
        job_id = self.queue.enqueue("demo", {})
        for lease in (float("nan"), float("inf"), -1, 0, 0.2,
                      threading.TIMEOUT_MAX * 4, True, "30", None):
            with self.subTest(lease=lease), self.assertRaises(ValueError):
                Worker(self.queue, {"demo": lambda _: None}, lease_seconds=lease)
        self.assertEqual(self.queue.get(job_id)["attempts"], 0)
        self.assertEqual(self.queue.get(job_id)["state"], "queued")

    def test_invalid_registry_cannot_consume_attempts(self):
        job_id = self.queue.enqueue("demo", {}, max_attempts=1)
        for registry in ({}, {"demo": None}, {"demo": 7}, {"": lambda _: None},
                         {" ": lambda _: None}, {"x" * 129: lambda _: None}):
            with self.subTest(keys=list(registry)), self.assertRaises(ValueError):
                Worker(self.queue, registry)
        self.assertEqual(self.queue.get(job_id)["attempts"], 0)
        Worker(self.queue, {"demo": lambda _: "ok"}).run_once()
        self.assertEqual(self.queue.get(job_id)["result"], "ok")

    def test_unserializable_results_do_not_strand_lease(self):
        for result in (object(), float("nan")):
            with self.subTest(result_type=type(result).__name__):
                job_id = self.queue.enqueue("demo", {}, max_attempts=1)
                Worker(self.queue, {"demo": lambda _, value=result: value}).run_once()
                job = self.queue.get(job_id)
                self.assertEqual(job["state"], "dead")
                self.assertIsNone(job["lease_token"])
                self.assertTrue(job["error"].startswith("invalid handler result:"))
                self.assertEqual(self.queue.history(job_id)[0]["outcome"], "failed")

    def test_encoder_recursion_error_uses_failure_transition(self):
        job_id = self.queue.enqueue("demo", {}, max_attempts=1)
        with patch("eventharbor.queue.encoded", side_effect=RecursionError):
            Worker(self.queue, {"demo": lambda _: []}).run_once()
        self.assertEqual(self.queue.get(job_id)["state"], "dead")
        self.assertEqual(self.queue.get(job_id)["error"], "invalid handler result: RecursionError")

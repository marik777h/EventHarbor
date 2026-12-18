import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor import LeaseLost, Queue, Worker


class WorkerLoopTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.q = Queue(Path(self.tmp.name) / "jobs.db")

    def test_preset_stop_does_not_claim(self):
        job_id = self.q.enqueue("demo", {})
        stop = threading.Event()
        stop.set()
        worker = Worker(self.q, {"demo": lambda _: None})
        self.assertEqual(worker.run(stop), 0)
        self.assertEqual(self.q.get(job_id)["attempts"], 0)

    def test_stop_during_handler_drains_it_and_preserves_next_job(self):
        first = self.q.enqueue("demo", {}, priority=10)
        second = self.q.enqueue("demo", {})
        stop, entered, release = threading.Event(), threading.Event(), threading.Event()
        result, errors = [], []
        def handler(_):
            entered.set()
            if not release.wait(20):
                raise RuntimeError("test release timed out")
            return "finished"
        worker = Worker(self.q, {"demo": handler})
        def run():
            try:
                result.append(worker.run(stop))
            except Exception as error:
                errors.append(error)
        thread = threading.Thread(target=run)
        thread.start()
        try:
            self.assertTrue(entered.wait(10))
            stop.set()
        finally:
            release.set()
            thread.join(20)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(result, [1])
        self.assertEqual(self.q.get(first)["result"], "finished")
        self.assertEqual(self.q.get(second)["state"], "queued")
        self.assertEqual(self.q.get(second)["attempts"], 0)

    def test_idle_wait_is_interruptible(self):
        waiting = threading.Event()
        stop = threading.Event()
        class ObservedStop:
            def is_set(self):
                return stop.is_set()
            def wait(self, seconds):
                waiting.set()
                return stop.wait(seconds)
        worker = Worker(self.q, {"demo": lambda _: None})
        result = []
        thread = threading.Thread(target=lambda: result.append(worker.run(ObservedStop(), poll_interval=60)))
        thread.start()
        try:
            self.assertTrue(waiting.wait(10))
        finally:
            stop.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [0])

    def test_invalid_polling_and_lease_errors_do_not_busy_loop(self):
        worker = Worker(self.q, {"demo": lambda _: None})
        for value in (0, -1, True, "1", float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                worker.run(threading.Event(), poll_interval=value)
        with patch.object(worker, "run_once", side_effect=LeaseLost("lost")) as once:
            with self.assertRaises(LeaseLost):
                worker.run(threading.Event())
            once.assert_called_once()

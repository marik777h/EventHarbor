import concurrent.futures
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from eventharbor import IdempotencyConflict, LeaseLost, Queue, Worker


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "queue.db"
        self.now = 1000.0
        self.q = Queue(self.path, clock=lambda: self.now)

    def tearDown(self):
        self.tmp.cleanup()

    def test_priority_delay_and_kind_filter(self):
        low = self.q.enqueue("low", {}, priority=0)
        self.q.enqueue("delayed", {}, priority=100, delay=20)
        high = self.q.enqueue("high", {}, priority=10)
        self.assertEqual(self.q.claim()["id"], high)
        self.assertIsNone(self.q.claim(kinds=["delayed"]))
        self.assertEqual(self.q.claim()["id"], low)
        self.now += 20
        self.assertEqual(self.q.claim()["kind"], "delayed")

    def test_idempotency_and_conflict(self):
        first = self.q.enqueue("mail", {"a": 1, "b": 2}, key="order-1")
        self.assertEqual(first, self.q.enqueue("mail", {"b": 2, "a": 1}, key="order-1"))
        with self.assertRaises(IdempotencyConflict):
            self.q.enqueue("mail", {"a": 2}, key="order-1")
        with self.assertRaises(IdempotencyConflict):
            self.q.enqueue("other", {"a": 1, "b": 2}, key="order-1")

    def test_atomic_claim_across_independent_connections(self):
        ids = {self.q.enqueue("job", {"index": i}) for i in range(12)}
        def claim(_):
            return Queue(self.path, clock=lambda: self.now).claim()
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            claimed = list(pool.map(claim, range(16)))
        actual = [job["id"] for job in claimed if job]
        self.assertEqual(set(actual), ids)
        self.assertEqual(len(actual), 12)

    def test_concurrent_enqueue_deduplicates(self):
        def enqueue(_):
            return Queue(self.path).enqueue("job", {}, key="one")
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            ids = list(pool.map(enqueue, range(12)))
        self.assertEqual(len(set(ids)), 1)

    def test_expired_lease_is_reclaimed_and_old_worker_is_fenced(self):
        job_id = self.q.enqueue("job", {})
        old = self.q.claim(lease_seconds=10)
        self.now += 10
        new = self.q.claim(lease_seconds=10)
        self.assertEqual(new["id"], job_id)
        self.assertNotEqual(old["lease_token"], new["lease_token"])
        for action in (self.q.complete, self.q.fail, self.q.renew):
            with self.subTest(action=action.__name__), self.assertRaises(LeaseLost):
                if action == self.q.fail:
                    action(job_id, old["lease_token"], "old")
                else:
                    action(job_id, old["lease_token"])
        self.q.complete(job_id, new["lease_token"], {"ok": True})
        self.assertEqual(self.q.get(job_id)["result"], {"ok": True})
        self.assertEqual([x["outcome"] for x in self.q.history(job_id)], ["expired", "succeeded"])

    def test_expired_lease_cannot_ack_even_before_reclaim(self):
        job_id = self.q.enqueue("job", {})
        job = self.q.claim(lease_seconds=1)
        self.now += 1
        with self.assertRaises(LeaseLost):
            self.q.complete(job_id, job["lease_token"])

    def test_renewal_extends_but_never_shortens(self):
        job_id = self.q.enqueue("job", {})
        job = self.q.claim(lease_seconds=10)
        self.assertEqual(self.q.renew(job_id, job["lease_token"], lease_seconds=1), 1010)
        self.now += 9
        self.assertEqual(self.q.renew(job_id, job["lease_token"], lease_seconds=10), 1019)
        self.now += 2
        self.assertIsNone(self.q.claim())
        self.q.complete(job_id, job["lease_token"])

    def test_retry_backoff_and_dead_letter(self):
        job_id = self.q.enqueue("job", {}, max_attempts=2)
        first = self.q.claim()
        self.assertEqual(self.q.fail(job_id, first["lease_token"], "first error"), "queued")
        self.assertIsNone(self.q.claim())
        self.now += 1
        second = self.q.claim()
        self.assertEqual(second["attempts"], 2)
        self.assertEqual(self.q.fail(job_id, second["lease_token"], "final error"), "dead")
        self.now += 1000
        self.assertIsNone(self.q.claim())
        self.assertEqual(len(self.q.history(job_id)), 2)

    def test_last_expired_attempt_becomes_dead(self):
        job_id = self.q.enqueue("job", {}, max_attempts=1)
        self.q.claim(lease_seconds=1)
        self.now += 2
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.get(job_id)["state"], "dead")

    def test_reopen_persists_results_and_cancellation(self):
        done = self.q.enqueue("job", {})
        running = self.q.claim()
        self.assertFalse(self.q.cancel(done))
        self.q.complete(done, running["lease_token"], [1, 2])
        cancelled = self.q.enqueue("job", {})
        self.assertTrue(self.q.cancel(cancelled))
        reopened = Queue(self.path)
        self.assertEqual(reopened.get(done)["result"], [1, 2])
        self.assertEqual(reopened.get(cancelled)["state"], "cancelled")
        self.assertEqual(len(reopened.list("succeeded")), 1)

    def test_invalid_parameters_and_json_are_rejected(self):
        for params in ({"delay": -1}, {"delay": float("nan")}, {"max_attempts": 0}, {"priority": 1001}, {"key": ""}):
            with self.subTest(params=params), self.assertRaises(ValueError):
                self.q.enqueue("job", {}, **params)
        for body in ({"n": float("nan")}, {"n": "a" * 1048576}):
            with self.assertRaises(ValueError):
                self.q.enqueue("job", body)
        with self.assertRaises(ValueError):
            self.q.claim(lease_seconds=float("inf"))
        with self.assertRaises(ValueError):
            self.q.list(limit=201)

    def test_worker_success_unknown_kinds_and_error_redaction(self):
        q = Queue(self.path)
        success = q.enqueue("double", {"value": 4})
        other = q.enqueue("unknown", {})
        worker = Worker(q, {"double": lambda payload: payload["value"] * 2})
        self.assertTrue(worker.run_once())
        self.assertEqual(q.get(success)["result"], 8)
        self.assertFalse(worker.run_once())
        self.assertEqual(q.get(other)["state"], "queued")
        def fail(_):
            raise RuntimeError("secret=do-not-store")
        failed = q.enqueue("fail", {}, max_attempts=1)
        self.assertTrue(Worker(q, {"fail": fail}).run_once())
        self.assertEqual(q.get(failed)["error"], "RuntimeError")
        self.assertEqual(q.get(failed)["state"], "dead")

    def test_worker_renews_a_long_handler(self):
        q = Queue(self.path)
        job_id = q.enqueue("slow", {})
        entered = threading.Event()
        release = threading.Event()
        errors = []
        def slow(_):
            entered.set()
            release.wait(5)
            return "done"
        worker = Worker(q, {"slow": slow}, lease_seconds=0.6)
        def run():
            try:
                worker.run_once()
            except Exception as error:
                errors.append(error)
        thread = threading.Thread(target=run)
        thread.start()
        try:
            self.assertTrue(entered.wait(5))
            deadline = time.monotonic() + 5
            while q.get(job_id)["lease_until"] < time.time() + 0.4 and time.monotonic() < deadline:
                time.sleep(0.02)
            time.sleep(0.8)
            self.assertIsNone(q.claim())
        finally:
            release.set()
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(q.get(job_id)["state"], "succeeded")

    def test_cli_round_trip_and_missing_job_error(self):
        def command(*args):
            return subprocess.run([sys.executable, "-m", "eventharbor", "--db", str(self.path), *args], capture_output=True, text=True, timeout=10)
        put = command("enqueue", "demo", '{"value":7}')
        self.assertEqual(put.returncode, 0, put.stderr)
        job_id = json.loads(put.stdout)["id"]
        claimed = json.loads(command("claim").stdout)
        ack = command("ack", job_id, claimed["lease_token"], "--result", '{"done":true}')
        self.assertEqual(ack.returncode, 0, ack.stderr)
        self.assertEqual(json.loads(command("show", job_id).stdout)["state"], "succeeded")
        self.assertEqual(command("show", "missing").returncode, 2)


if __name__ == "__main__":
    unittest.main()

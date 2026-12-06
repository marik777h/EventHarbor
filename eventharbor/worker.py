import threading

from .queue import LeaseLost


class Worker:
    """Run registered Python handlers; never deserialize executable job content."""

    def __init__(self, queue, handlers, lease_seconds=30):
        if not handlers or lease_seconds < 0.3:
            raise ValueError("handlers and a lease of at least 0.3 seconds are required")
        self.queue = queue
        self.handlers = dict(handlers)
        self.lease_seconds = lease_seconds

    def run_once(self):
        job = self.queue.claim(lease_seconds=self.lease_seconds, kinds=list(self.handlers))
        if job is None:
            return False
        stop = threading.Event()
        lost = threading.Event()

        def renew():
            while not stop.wait(self.lease_seconds / 3):
                try:
                    self.queue.renew(job["id"], job["lease_token"], lease_seconds=self.lease_seconds)
                except Exception:
                    lost.set()
                    return

        heartbeat = threading.Thread(target=renew, daemon=True)
        heartbeat.start()
        try:
            try:
                result = self.handlers[job["kind"]](job["payload"])
            except Exception as error:
                if lost.is_set():
                    raise LeaseLost("worker lost its lease during handler execution") from error
                # Persist the exception type only; messages can contain credentials or payloads.
                self.queue.fail(job["id"], job["lease_token"], type(error).__name__)
            else:
                if lost.is_set():
                    raise LeaseLost("worker lost its lease during handler execution")
                try:
                    self.queue.complete(job["id"], job["lease_token"], result)
                except (ValueError, TypeError) as error:
                    self.queue.fail(job["id"], job["lease_token"], "invalid handler result: " + type(error).__name__)
        finally:
            stop.set()
            heartbeat.join()
        return True

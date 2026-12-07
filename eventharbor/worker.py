import math
import threading

from .queue import LeaseLost


class Worker:
    """Run registered Python handlers; never deserialize executable job content."""

    def __init__(self, queue, handlers, lease_seconds=30):
        if (not isinstance(lease_seconds, (int, float)) or isinstance(lease_seconds, bool)
                or not math.isfinite(lease_seconds)
                or not 0.3 <= lease_seconds <= threading.TIMEOUT_MAX):
            raise ValueError("lease must be finite, at least 0.3 seconds, and within the platform timeout limit")
        registered = dict(handlers)
        if not registered or any(
            not isinstance(kind, str) or not kind.strip() or len(kind) > 128
            or not callable(handler) for kind, handler in registered.items()
        ):
            raise ValueError("handlers must map valid job kinds to callable functions")
        self.queue = queue
        self.handlers = registered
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
                except (ValueError, TypeError, RecursionError, UnicodeError) as error:
                    self.queue.fail(job["id"], job["lease_token"], "invalid handler result: " + type(error).__name__)
        finally:
            stop.set()
            heartbeat.join()
        return True

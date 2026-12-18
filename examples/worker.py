"""Install the package, then run: python examples/worker.py"""

import signal
import threading

from eventharbor import Queue, Worker


def summarize(payload):
    values = payload["values"]
    if not isinstance(values, list) or not all(isinstance(v, (int, float)) for v in values):
        raise ValueError("values must be a list of numbers")
    return {"count": len(values), "total": sum(values)}


if __name__ == "__main__":
    worker = Worker(Queue("eventharbor.db"), {"summarize": summarize})
    stop = threading.Event()
    def request_stop(signum, frame):
        stop.set()
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    print("Worker ready; Ctrl+C to finish the current job and stop", flush=True)
    try:
        worker.run(stop)
    except KeyboardInterrupt:
        # A forced interruption can still leave the current lease to expire.
        pass

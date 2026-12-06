"""Install the package, then run: python examples/worker.py"""

import time

from eventharbor import Queue, Worker


def summarize(payload):
    values = payload["values"]
    if not isinstance(values, list) or not all(isinstance(v, (int, float)) for v in values):
        raise ValueError("values must be a list of numbers")
    return {"count": len(values), "total": sum(values)}


if __name__ == "__main__":
    worker = Worker(Queue("eventharbor.db"), {"summarize": summarize})
    print("Worker ready; Ctrl+C to stop", flush=True)
    try:
        while True:
            if not worker.run_once():
                time.sleep(0.5)
    except KeyboardInterrupt:
        pass

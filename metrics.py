import json
import time
from collections import Counter
from threading import Lock


class Metrics:
    def __init__(self):
        self.lock = Lock()
        self.counts = Counter()

    def event(self, event, **fields):
        with self.lock:
            self.counts[event] += 1
            if fields.get("error"):
                self.counts["errors"] += 1
            print(json.dumps({"time": time.time(), "event": event, **self.counts, **fields}), flush=True)

"""Small thread-safe counters with Prometheus text output."""
import threading
from collections import Counter


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self._values = Counter()

    def inc(self, name: str, amount: int = 1):
        with self._lock:
            self._values[name] += amount

    def get(self, name: str) -> int:
        with self._lock:
            return self._values[name]

    def render(self) -> str:
        with self._lock:
            return "".join(f"cursor_sync_{k}_total {v}\n" for k, v in sorted(self._values.items()))

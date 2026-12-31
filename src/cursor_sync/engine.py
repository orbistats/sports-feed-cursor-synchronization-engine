"""The synchronization loop: lease, read checkpoint, pull, commit."""
from __future__ import annotations

import logging
import threading
from dataclasses import asdict, dataclass

from .errors import CheckpointConflict, LeaseLost, TransportError
from .metrics import Metrics
from .models import parse_batch
from .transport import backoff_delay

log = logging.getLogger("cursor_sync")


@dataclass(frozen=True)
class SyncResult:
    from_cursor: str
    to_cursor: str
    received: int
    applied: int
    duplicate: int
    stale: int
    quarantined: int

    @property
    def caught_up(self) -> bool:
        return self.received == 0

    def as_dict(self):
        return asdict(self)


class SyncEngine:
    def __init__(self, settings, transport, store, metrics=None):
        self.settings = settings
        self.transport = transport
        self.store = store
        self.metrics = metrics or Metrics()

    def run_once(self) -> SyncResult:
        s = self.settings
        fence = self.store.acquire_lease(s.consumer, s.owner, s.lease_ttl)
        checkpoint = self.store.checkpoint(s.consumer, s.initial_cursor)
        # The network call happens outside any database transaction.
        batch = parse_batch(self.transport.pull(checkpoint.cursor, s.batch_limit))
        stats = self.store.commit_batch(s.consumer, s.owner, fence, checkpoint, batch)
        for name in ("received", "applied", "duplicate", "stale", "quarantined"):
            self.metrics.inc(name, getattr(stats, name))
        self.metrics.inc("batches")
        return SyncResult(checkpoint.cursor, batch.cursor, stats.received, stats.applied,
                          stats.duplicate, stats.stale, stats.quarantined)

    def catch_up(self, max_batches: int = 1000) -> list:
        results = []
        for _ in range(max_batches):
            result = self.run_once()
            results.append(result)
            if result.caught_up:
                break
        return results

    def run_forever(self, stop: threading.Event | None = None, on_batch=None):
        """Poll until stopped. Temporary errors back off; fatal errors propagate."""
        stop = stop or threading.Event()
        failures = 0
        try:
            while not stop.is_set():
                try:
                    result = self.run_once()
                except (TransportError, LeaseLost, CheckpointConflict) as exc:
                    failures += 1
                    self.metrics.inc("retries")
                    delay = max(0.1, backoff_delay(min(failures, 10)))
                    log.warning("temporary failure (%s); retry in %.1fs", exc, delay)
                    stop.wait(delay)
                    continue
                failures = 0
                if on_batch:
                    on_batch(result)
                if result.caught_up:
                    stop.wait(self.settings.poll_interval)
        finally:
            self.store.release_lease(self.settings.consumer, self.settings.owner)

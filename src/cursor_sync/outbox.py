"""At-least-once delivery of committed changes, ordered per (entity, family)."""
from __future__ import annotations

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Change:
    seq: int  # stable idempotency key for the downstream system
    entity_id: str
    family: str
    version: int | None
    data: dict


class OutboxDispatcher:
    """Run one dispatcher per consumer. A handler may see the same seq twice."""

    def __init__(self, store, consumer, handler, max_attempts=5):
        self.store, self.consumer = store, consumer
        self.handler, self.max_attempts = handler, max_attempts

    def drain(self, limit: int = 100) -> dict:
        rows = self.store.query(
            "SELECT * FROM outbox WHERE consumer=? AND status='pending' ORDER BY seq LIMIT ?",
            (self.consumer, limit))
        result = {"delivered": 0, "failed": 0, "dead": 0, "blocked": 0}
        blocked = set()
        for row in rows:
            key = (row["entity_id"], row["family"])
            if key in blocked:
                result["blocked"] += 1
                continue
            change = Change(row["seq"], row["entity_id"], row["family"], row["version"],
                            json.loads(row["data"]))
            try:
                self.handler(change)
            except Exception as exc:  # handler code is outside our control
                attempts = row["attempts"] + 1
                status = "dead" if attempts >= self.max_attempts else "pending"
                self._mark(row["seq"], status, attempts, type(exc).__name__)
                result["dead" if status == "dead" else "failed"] += 1
                blocked.add(key)
            else:
                self._mark(row["seq"], "done", row["attempts"] + 1, None)
                result["delivered"] += 1
        return result

    def _mark(self, seq, status, attempts, error):
        with self.store.transaction() as db:
            db.execute("UPDATE outbox SET status=?, attempts=?, last_error=? WHERE seq=?",
                       (status, attempts, error, seq))

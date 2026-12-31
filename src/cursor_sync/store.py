"""SQLite persistence: checkpoint, state, dedupe, outbox, quarantine and lease.

The central rule: a batch and the cursor that follows it are committed in ONE
transaction. There is no moment at which one exists without the other.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass

from .errors import CheckpointConflict, CursorStalled, LeaseLost
from .models import canonical

SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoint(
  consumer TEXT PRIMARY KEY, cursor TEXT NOT NULL, revision INTEGER NOT NULL,
  epoch INTEGER NOT NULL, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS lease(
  consumer TEXT PRIMARY KEY, owner TEXT NOT NULL, fence INTEGER NOT NULL,
  expires_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS journal(
  consumer TEXT, revision INTEGER, epoch INTEGER, from_cursor TEXT, to_cursor TEXT,
  received INTEGER, applied INTEGER, duplicate INTEGER, stale INTEGER,
  quarantined INTEGER, committed_at REAL, PRIMARY KEY(consumer, revision));
CREATE INDEX IF NOT EXISTS journal_cursor ON journal(consumer, epoch, to_cursor);
CREATE TABLE IF NOT EXISTS seen(
  consumer TEXT, dedupe_key TEXT, seen_at REAL, PRIMARY KEY(consumer, dedupe_key));
CREATE TABLE IF NOT EXISTS state(
  consumer TEXT, entity_id TEXT, family TEXT, sport TEXT, version INTEGER,
  data TEXT, digest TEXT, updated_at REAL, PRIMARY KEY(consumer, entity_id, family));
CREATE TABLE IF NOT EXISTS outbox(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT, entity_id TEXT, family TEXT,
  version INTEGER, data TEXT, attempts INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'pending', last_error TEXT, created_at REAL);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(consumer, status, seq);
CREATE TABLE IF NOT EXISTS quarantine(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT, reason TEXT, raw TEXT, at REAL);
"""


@dataclass(frozen=True)
class Checkpoint:
    cursor: str
    revision: int
    epoch: int


@dataclass
class CommitStats:
    received: int = 0
    applied: int = 0
    duplicate: int = 0
    stale: int = 0
    quarantined: int = 0


class SQLiteStore:
    def __init__(self, path, clock=time.time):
        self.clock = clock
        self._lock = threading.RLock()
        self.db = sqlite3.connect(path, timeout=30, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.db
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")

    # ---- lease and fencing -------------------------------------------------
    def acquire_lease(self, consumer: str, owner: str, ttl: float) -> int:
        """Return a fencing token. A new owner always gets a larger token."""
        now = self.clock()
        with self.transaction() as db:
            row = db.execute("SELECT * FROM lease WHERE consumer=?", (consumer,)).fetchone()
            if row and row["owner"] != owner and row["expires_at"] > now:
                raise LeaseLost(f"consumer '{consumer}' is held by {row['owner']}")
            same = row and row["owner"] == owner and row["expires_at"] > now
            fence = row["fence"] if same else (row["fence"] + 1 if row else 1)
            db.execute("INSERT OR REPLACE INTO lease VALUES(?,?,?,?)",
                       (consumer, owner, fence, now + ttl))
        return fence

    def release_lease(self, consumer: str, owner: str):
        with self.transaction() as db:
            db.execute("UPDATE lease SET expires_at=0 WHERE consumer=? AND owner=?",
                       (consumer, owner))

    # ---- checkpoint ----------------------------------------------------------
    def checkpoint(self, consumer: str, initial: str = "0") -> Checkpoint:
        with self.transaction() as db:
            db.execute("INSERT OR IGNORE INTO checkpoint VALUES(?,?,0,0,?)",
                       (consumer, initial, self.clock()))
            row = db.execute("SELECT * FROM checkpoint WHERE consumer=?", (consumer,)).fetchone()
        return Checkpoint(row["cursor"], row["revision"], row["epoch"])

    def commit_batch(self, consumer, owner, fence, expected: Checkpoint, batch) -> CommitStats:
        now = self.clock()
        stats = CommitStats(received=batch.size)
        with self.transaction() as db:
            lease = db.execute("SELECT * FROM lease WHERE consumer=?", (consumer,)).fetchone()
            if (not lease or lease["owner"] != owner or lease["fence"] != fence
                    or lease["expires_at"] <= now):
                raise LeaseLost("lease expired or was taken over before commit")
            current = db.execute("SELECT * FROM checkpoint WHERE consumer=?",
                                 (consumer,)).fetchone()
            if current["revision"] != expected.revision:
                raise CheckpointConflict("checkpoint moved while the batch was in flight")
            if batch.cursor != expected.cursor:
                old = db.execute(
                    "SELECT 1 FROM journal WHERE consumer=? AND epoch=? AND from_cursor=?",
                    (consumer, expected.epoch, batch.cursor)).fetchone()
                if old:
                    raise CursorStalled(f"cursor returned to an earlier value {batch.cursor!r}")
            elif batch.size:
                raise CursorStalled("messages arrived but the cursor did not advance")
            else:
                return stats  # caught up: nothing to write

            for bad in batch.rejected:
                self._quarantine(db, consumer, bad.reason, bad.raw, now)
                stats.quarantined += 1
            for record in batch.records:
                self._apply(db, consumer, record, stats, now)

            revision = expected.revision + 1
            db.execute("UPDATE checkpoint SET cursor=?, revision=?, updated_at=? WHERE consumer=?",
                       (batch.cursor, revision, now, consumer))
            db.execute("INSERT INTO journal VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (consumer, revision, expected.epoch, expected.cursor, batch.cursor,
                        stats.received, stats.applied, stats.duplicate, stats.stale,
                        stats.quarantined, now))
        return stats

    def _apply(self, db, consumer, record, stats, now):
        fresh = db.execute("INSERT OR IGNORE INTO seen VALUES(?,?,?)",
                           (consumer, record.dedupe_key, now)).rowcount
        if not fresh:
            stats.duplicate += 1
            return
        row = db.execute("SELECT * FROM state WHERE consumer=? AND entity_id=? AND family=?",
                         (consumer, record.entity_id, record.family)).fetchone()
        merged, version = dict(record.data), record.version
        if row:
            stored = row["version"]
            if record.version is not None and stored is not None:
                if record.version < stored:
                    stats.stale += 1
                    return
                if record.version == stored and record.digest != row["digest"]:
                    self._quarantine(db, consumer, "same version with different content",
                                     record.data, now)
                    stats.quarantined += 1
                    return
            if record.digest == row["digest"]:
                stats.duplicate += 1
                return
            # A missing or null field means "unknown", so keep the last known value.
            merged = json.loads(row["data"])
            merged.update({k: v for k, v in record.data.items() if v is not None})
            version = record.version if record.version is not None else stored
        body = canonical(merged)
        db.execute("INSERT OR REPLACE INTO state VALUES(?,?,?,?,?,?,?,?)",
                   (consumer, record.entity_id, record.family, record.sport, version,
                    body, record.digest, now))
        db.execute("INSERT INTO outbox(consumer,entity_id,family,version,data,created_at) "
                   "VALUES(?,?,?,?,?,?)",
                   (consumer, record.entity_id, record.family, version, body, now))
        stats.applied += 1

    @staticmethod
    def _quarantine(db, consumer, reason, raw, now):
        db.execute("INSERT INTO quarantine(consumer,reason,raw,at) VALUES(?,?,?,?)",
                   (consumer, reason, canonical(raw), now))

    # ---- operations ----------------------------------------------------------
    def rewind(self, consumer: str, cursor: str):
        """Replay from an older cursor. A new epoch keeps loop detection honest."""
        with self.transaction() as db:
            db.execute("UPDATE checkpoint SET cursor=?, revision=revision+1, epoch=epoch+1, "
                       "updated_at=? WHERE consumer=?", (cursor, self.clock(), consumer))

    def get_state(self, consumer, entity_id, family):
        row = self.query("SELECT data, version FROM state WHERE consumer=? AND entity_id=? "
                         "AND family=?", (consumer, entity_id, family))
        return (json.loads(row[0]["data"]), row[0]["version"]) if row else None

    def query(self, sql, params=()):
        with self._lock:
            return self.db.execute(sql, params).fetchall()

    def status(self, consumer: str) -> dict:
        def count(table, extra=""):
            return self.query(f"SELECT COUNT(*) n FROM {table} WHERE consumer=? {extra}",
                              (consumer,))[0]["n"]

        cp = self.query("SELECT * FROM checkpoint WHERE consumer=?", (consumer,))
        return {
            "consumer": consumer,
            "cursor": cp[0]["cursor"] if cp else None,
            "revision": cp[0]["revision"] if cp else 0,
            "checkpoint_age_seconds": round(self.clock() - cp[0]["updated_at"], 1) if cp else None,
            "entities": count("state"),
            "outbox_pending": count("outbox", "AND status='pending'"),
            "outbox_dead": count("outbox", "AND status='dead'"),
            "quarantined": count("quarantine"),
        }

    def prune(self, consumer: str, older_than_seconds: float) -> int:
        """Drop old dedupe keys and delivered events. Keep this longer than any replay."""
        cutoff = self.clock() - older_than_seconds
        with self.transaction() as db:
            a = db.execute("DELETE FROM seen WHERE consumer=? AND seen_at<?",
                           (consumer, cutoff)).rowcount
            b = db.execute("DELETE FROM outbox WHERE consumer=? AND status='done' "
                           "AND created_at<?", (consumer, cutoff)).rowcount
        return a + b

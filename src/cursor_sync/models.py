"""Parsing of the feed envelope into typed records.

The envelope fields (``messages``, ``cursor``, message ``id``, ``data.orbistatsId``,
``version``) follow public Orbistats material. The *family* classification below is
this project's own heuristic; adjust it after checking your live payloads.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .errors import ProtocolError


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def fingerprint(value) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Record:
    message_id: str
    entity_id: str
    family: str
    sport: str | None
    version: int | None
    data: dict
    digest: str

    @property
    def dedupe_key(self) -> str:
        return f"{self.message_id}|{self.version}|{self.digest}"


@dataclass(frozen=True)
class Rejected:
    raw: object
    reason: str


@dataclass(frozen=True)
class Batch:
    cursor: str
    records: tuple
    rejected: tuple

    @property
    def size(self) -> int:
        return len(self.records) + len(self.rejected)


def classify(data: dict) -> str:
    """Group messages so that odds and scores never overwrite each other's version."""
    if data.get("status") == "prematch" and not data.get("live"):
        return "prematch"
    if data.get("markets") is not None:
        return "inplay"
    if isinstance(data.get("score"), dict):
        return "livescore"
    return "other"


def _version(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_message(raw) -> Record | Rejected:
    if not isinstance(raw, dict):
        return Rejected(raw, "message is not an object")
    data = raw.get("data")
    if not isinstance(data, dict):
        return Rejected(raw, "data is missing or not an object")
    message_id = raw.get("id")
    if message_id in (None, ""):
        return Rejected(raw, "id is missing")
    entity_id = data.get("orbistatsId")
    if entity_id in (None, ""):
        return Rejected(raw, "data.orbistatsId is missing")
    return Record(
        message_id=str(message_id),
        entity_id=str(entity_id),
        family=classify(data),
        sport=data.get("sport"),
        version=_version(data.get("version", raw.get("version"))),
        data=data,
        digest=fingerprint(data),
    )


def parse_batch(payload) -> Batch:
    """Envelope problems are fatal; a single bad message is only quarantined."""
    if not isinstance(payload, dict):
        raise ProtocolError("response body is not a JSON object")
    if payload.get("ok") is False:
        raise ProtocolError("feed returned ok=false")
    messages = payload.get("messages")
    if not isinstance(messages, list):
        raise ProtocolError("'messages' is missing or not a list")
    cursor = payload.get("cursor")
    if cursor is None or isinstance(cursor, (bool, dict, list)) or str(cursor) == "":
        raise ProtocolError("'cursor' is missing or not a scalar")
    parsed = [parse_message(m) for m in messages]
    return Batch(
        cursor=str(cursor),  # opaque: stored and returned, never compared or incremented
        records=tuple(p for p in parsed if isinstance(p, Record)),
        rejected=tuple(p for p in parsed if isinstance(p, Rejected)),
    )

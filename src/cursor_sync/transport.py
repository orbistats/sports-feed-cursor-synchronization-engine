"""Feed transports: a real HTTP client and a fixture reader with the same interface."""
from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.parse
import urllib.request

from .errors import AuthError, ProtocolError, TransportError

FEED_PATH = "/api/customer/provider-data"
PING_PATH = "/api/customer/ping"
RETRYABLE = {408, 425, 429, 500, 502, 503, 504}
MAX_BYTES = 20 * 1024 * 1024


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect could carry the customer key to another host, so refuse it."""

    def redirect_request(self, *args, **kwargs):
        return None


def backoff_delay(attempt: int, base=0.5, cap=30.0, rand=random.random) -> float:
    """Full jitter exponential backoff."""
    return rand() * min(cap, base * (2 ** attempt))


class HttpTransport:
    def __init__(self, settings, opener=None, sleep=time.sleep, rand=random.random):
        settings.require_live()
        self.settings = settings
        self._open = opener or urllib.request.build_opener(_NoRedirect).open
        self._sleep = sleep
        self._rand = rand

    def pull(self, since: str, limit: int) -> dict:
        query = {"since": since, "limit": limit}
        if self.settings.source_name:
            query["sourceName"] = self.settings.source_name
        return self._get(f"{FEED_PATH}?{urllib.parse.urlencode(query)}")

    def ping(self) -> dict:
        return self._get(PING_PATH)

    def _get(self, path: str) -> dict:
        last = None
        for attempt in range(self.settings.max_retries + 1):
            try:
                return self._once(path)
            except TransportError as exc:
                last = exc
                if attempt == self.settings.max_retries:
                    break
                delay = backoff_delay(attempt, rand=self._rand)
                if exc.retry_after is not None:
                    delay = max(delay, min(exc.retry_after, 60.0))
                self._sleep(delay)
        raise last

    def _once(self, path: str) -> dict:
        request = urllib.request.Request(
            self.settings.base_url + path,
            headers={"X-Customer-Key": self.settings.customer_key, "Accept": "application/json"},
        )
        try:
            with self._open(request, timeout=self.settings.timeout_seconds) as response:
                body = response.read(MAX_BYTES + 1)
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403):
                raise AuthError(f"feed rejected the customer key (HTTP {exc.code})") from exc
            if exc.code in RETRYABLE:
                raw = exc.headers.get("Retry-After") if exc.headers else None
                raise TransportError(
                    f"HTTP {exc.code}", float(raw) if raw and raw.isdigit() else None
                ) from exc
            raise ProtocolError(f"unexpected HTTP {exc.code}") from exc
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            raise TransportError(f"network failure: {type(exc).__name__}") from exc
        if len(body) > MAX_BYTES:
            raise ProtocolError("response is too large; lower SYNC_BATCH_LIMIT")
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise TransportError("response was not valid JSON") from exc


class FixtureTransport:
    """Serves synthetic batches from a file, keyed by the ``since`` value."""

    def __init__(self, path):
        with open(path, encoding="utf-8") as handle:
            self.batches = json.load(handle)["batches"]

    def pull(self, since: str, limit: int) -> dict:
        batch = self.batches.get(str(since))
        if batch is None:
            return {"ok": True, "messages": [], "cursor": since}
        return batch

    def ping(self) -> dict:
        return {"ok": True}

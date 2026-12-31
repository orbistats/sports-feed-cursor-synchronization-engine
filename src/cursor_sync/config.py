"""Configuration from environment variables, validated once at start."""
from __future__ import annotations

import os
import socket
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlparse

from .errors import ConfigError

LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


def _default_owner() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"


@dataclass(frozen=True)
class Settings:
    base_url: str = ""
    customer_key: str = field(default="", repr=False)  # never printed in logs
    consumer: str = "default"
    db_path: str = "cursor-sync.db"
    batch_limit: int = 50
    source_name: str | None = None
    initial_cursor: str = "0"
    timeout_seconds: float = 10.0
    max_retries: int = 4
    poll_interval: float = 2.0
    lease_ttl: float = 60.0
    owner: str = field(default_factory=_default_owner)

    def __post_init__(self):
        if not 1 <= self.batch_limit <= 1000:
            raise ConfigError("batch_limit must be between 1 and 1000")
        if not self.consumer.strip():
            raise ConfigError("consumer name is required")
        if self.timeout_seconds <= 0 or self.poll_interval < 0 or self.max_retries < 0:
            raise ConfigError("timeout, poll interval and retries must not be negative")
        if self.lease_ttl <= self.timeout_seconds:
            raise ConfigError("lease_ttl must be longer than the HTTP timeout")

    def require_live(self) -> None:
        """Extra checks that apply only when talking to a real server."""
        parsed = urlparse(self.base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ConfigError("ORBISTATS_BASE_URL must be an http(s) URL")
        if parsed.scheme == "http" and parsed.hostname not in LOCAL_HOSTS:
            raise ConfigError("plain http is allowed only for localhost")
        if not self.customer_key:
            raise ConfigError("ORBISTATS_CUSTOMER_KEY is not set")

    @classmethod
    def from_env(cls, env=None) -> "Settings":
        env = os.environ if env is None else env
        try:
            return cls(
                base_url=env.get("ORBISTATS_BASE_URL", "").rstrip("/"),
                customer_key=env.get("ORBISTATS_CUSTOMER_KEY", ""),
                consumer=env.get("SYNC_CONSUMER", "default"),
                db_path=env.get("SYNC_DB_PATH", "cursor-sync.db"),
                batch_limit=int(env.get("SYNC_BATCH_LIMIT", "50")),
                source_name=env.get("SYNC_SOURCE_NAME") or None,
                initial_cursor=env.get("SYNC_INITIAL_CURSOR", "0"),
                timeout_seconds=float(env.get("SYNC_TIMEOUT", "10")),
                max_retries=int(env.get("SYNC_MAX_RETRIES", "4")),
                poll_interval=float(env.get("SYNC_POLL_INTERVAL", "2")),
                lease_ttl=float(env.get("SYNC_LEASE_TTL", "60")),
            )
        except ValueError as exc:
            if isinstance(exc, ConfigError):
                raise
            raise ConfigError(f"invalid number in environment: {exc}") from exc

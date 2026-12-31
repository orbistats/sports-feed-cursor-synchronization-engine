# Extending
- **New transport:** implement `pull(since, limit) -> dict` and `ping()`.
- **SSE or WebSocket:** treat stream messages as low-latency hints and keep the pull cursor as the recovery path. Streams resume by their own version value.
- **New store:** keep the commit protocol in [architecture.md](architecture.md).
- **New classification:** edit `models.classify` and add a fixture.

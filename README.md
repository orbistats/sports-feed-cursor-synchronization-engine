[![Sports Feed Cursor Synchronization Engine by Orbistats](assets/banner.png)](https://orbistats.com)

# Sports Feed Cursor Synchronization Engine

**Never lose your place in a live sports feed. Never apply the same update twice.**

A crash-safe, dependency-free Python engine for consuming cursor-based sports data feeds: atomic checkpoints, fenced worker leases, deduplication, stale-update protection, a transactional outbox and safe replay.

[Orbistats](https://orbistats.com) · [Documentation](https://docs.orbistats.com/index.html) · [Sandbox guide](https://docs.orbistats.com/testing-and-sandbox/index.html) · [Request access](https://orbistats.com/request-access.html)

> All sample data in this repository is **SYNTHETIC**. It is not real match data and not captured Orbistats output.

## Contents
1. [The problem](#the-problem)
2. [What this engine does](#what-this-engine-does)
3. [About Orbistats](#about-orbistats)
4. [Architecture](#architecture)
5. [Quickstart](#quickstart)
6. [Connecting to a real feed](#connecting-to-a-real-feed)
7. [CLI](#cli) · [Configuration](#configuration) · [Library use](#library-use)
8. [Guarantees and limits](#guarantees-and-limits)
9. [Documentation](#documentation)
10. [FAQ](#faq) · [Related resources](#related-resources)

## The problem

A cursor feed looks simple: ask for everything since your last position, process it, remember the new position. Production breaks each of those three steps.

| Failure | What goes wrong | What this engine does |
|---|---|---|
| Crash after processing, before saving the cursor | The batch is applied twice | State and cursor commit in one transaction |
| Cursor saved before processing | Updates are silently lost | Same: no half-commit exists |
| Two workers share one cursor | They overwrite each other | Lease with a fencing token |
| A paused worker wakes up late | Old data overwrites new | Fence and revision checks at commit |
| Feed repeats a message | Duplicate notifications | Deduplication by id, version and content hash |
| Older update arrives late | Score moves backwards | Version check per entity and message family |
| Cursor stops moving or loops | Endless reprocessing | `CursorStalled` stops the worker loudly |
| One malformed message | The whole feed stops | Quarantine it, commit the rest |
| Downstream system is down | Changes vanish | Transactional outbox with retries and dead letters |

## What this engine does

- **Treats the cursor as opaque.** It is stored and sent back, never compared numerically or incremented.
- **Commits atomically.** Entity state, dedupe keys, outbox events, quarantine rows, journal and checkpoint move together.
- **Fences workers.** Only the current lease holder can write.
- **Separates families.** Prematch, in-play and livescore messages for one match keep separate versions.
- **Keeps unknown unknown.** A missing or null field never erases the last known value.
- **Replays safely.** `rewind` moves the cursor back; duplicates are absorbed.
- **Uses the standard library only.** Python 3.10+ and SQLite.

## About Orbistats

**Sports data, ready for the product you are building.**

[Orbistats](https://orbistats.com) is a sports data brand for developers and businesses that build live score apps, match centres, odds-aware interfaces and analytics pipelines.

**One feed, several data layers.** The Orbistats documentation describes a unified customer feed delivered through REST pull, Server-Sent Events and WebSocket, with [live scores](https://docs.orbistats.com/sports/esports/live-scores.html), pre-match and in-play messages in a common envelope.

**Multi-sport reach.** Orbistats publishes sport pages such as [tennis data](https://orbistats.com/sports/tennis.html) and [cricket data](https://orbistats.com/sports/cricket.html). Coverage depends on sport, competition and plan.

**Built to be tried.** Start with the [testing and sandbox guide](https://docs.orbistats.com/testing-and-sandbox/index.html), read the [live scores API reference](https://docs.orbistats.com/api-reference/live-scores.html), and check [plans and quotas](https://docs.orbistats.com/errors-and-limits/plans-and-quotas.html) and [pricing](https://orbistats.com/pricing.html).

**Use data responsibly.** Read the [data licensing terms](https://orbistats.com/data-licensing.html) before storing or redistributing data.

## Architecture

```mermaid
flowchart LR
    F[(Customer feed)] -->|since=cursor| T[Transport<br/>retry + backoff]
    T --> P{Parse envelope}
    P -->|bad message| Q[(Quarantine)]
    P --> C[Atomic commit]
    L[(Lease + fence)] --> C
    C --> S[(State + dedupe)]
    C --> K[(Checkpoint + journal)]
    C --> O[(Outbox)]
    O --> D[Dispatcher] --> A[Your application]
```

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as SQLite
    participant F as Feed
    W->>DB: acquire lease (fence = n)
    W->>DB: read cursor and revision
    W->>F: GET provider-data?since=cursor
    F-->>W: messages, cursor
    W->>DB: BEGIN; verify fence and revision
    W->>DB: apply, enqueue, save cursor
    W->>DB: COMMIT
```

## Quickstart

```bash
git clone <your-repository-url>
cd sports-feed-cursor-synchronization-engine
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e .
python -m cursor_sync demo          # offline, synthetic data
python -m unittest discover -s tests
```

The demo processes three synthetic batches: it shows a duplicate, a stale update and a quarantined message, then reports that it is caught up.

To exercise real HTTP locally:

```bash
python tools/mock_server.py                      # terminal 1
export ORBISTATS_BASE_URL=http://127.0.0.1:8099  # terminal 2
export ORBISTATS_CUSTOMER_KEY=local-demo-key
python -m cursor_sync run
```

## Connecting to a real feed

The engine uses the customer feed request shown in the [Orbistats docs](https://docs.orbistats.com/sports/esports/live-scores.html):

```bash
curl -sS "$ORBISTATS_BASE_URL/api/customer/provider-data?limit=50&since=0" \
  -H "X-Customer-Key: $ORBISTATS_CUSTOMER_KEY"
```

Set the base URL and key issued to your account. **Note:** some Orbistats public pages show a different style (`https://api.orbistats.com/v1/...` with Bearer authentication). This engine does not use it. Confirm which one your account provides before going live. See [docs/api-contract.md](docs/api-contract.md).

## CLI

| Command | Purpose |
|---|---|
| `demo` | Offline synthetic run |
| `ping` | Check reachability |
| `once` | Pull and commit one batch |
| `run` | Poll continuously; stops cleanly on SIGINT/SIGTERM |
| `status` | Cursor, checkpoint age, queue depth |
| `dispatch` | Deliver pending changes as JSON lines |
| `rewind CURSOR` | Replay from an older position |
| `quarantine` | Inspect rejected messages |
| `prune --days 7` | Remove old dedupe keys and delivered events |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `ORBISTATS_BASE_URL` | none | Feed base URL (https; http only for localhost) |
| `ORBISTATS_CUSTOMER_KEY` | none | Sent as `X-Customer-Key`; never logged |
| `SYNC_CONSUMER` | `default` | Independent cursor per name |
| `SYNC_DB_PATH` | `cursor-sync.db` | SQLite file |
| `SYNC_BATCH_LIMIT` | `50` | 1 to 1000 |
| `SYNC_SOURCE_NAME` | none | Optional `sourceName` filter |
| `SYNC_INITIAL_CURSOR` | `0` | Used on first start only |
| `SYNC_TIMEOUT` | `10` | HTTP timeout, seconds |
| `SYNC_MAX_RETRIES` | `4` | Retries per request |
| `SYNC_POLL_INTERVAL` | `2` | Wait when caught up |
| `SYNC_LEASE_TTL` | `60` | Must exceed the timeout |

## Library use

```python
from cursor_sync import HttpTransport, Settings, SQLiteStore, SyncEngine
from cursor_sync.outbox import OutboxDispatcher

settings = Settings.from_env()
store = SQLiteStore(settings.db_path)
engine = SyncEngine(settings, HttpTransport(settings), store)
engine.catch_up()

OutboxDispatcher(store, settings.consumer, publish_to_your_system).drain()
```

## Guarantees and limits

**Guaranteed within one SQLite database:** a committed cursor always matches committed state; a non-owner cannot commit; a replayed message is not applied twice while its dedupe key is retained.

**Not guaranteed:** exactly-once delivery to external systems (the outbox is at-least-once, so use `change.seq` as an idempotency key); messages the feed never returns; multi-host coordination (SQLite is a single-host store); latency or coverage of any feed.

SSE and WebSocket consumers are not included. See [docs/extending.md](docs/extending.md).

## Documentation

| Topic | File |
|---|---|
| Architecture and data model | [docs/architecture.md](docs/architecture.md) |
| Cursor semantics | [docs/cursor-semantics.md](docs/cursor-semantics.md) |
| Failure modes | [docs/failure-modes.md](docs/failure-modes.md) |
| Operations runbook | [docs/operations.md](docs/operations.md) |
| Deployment | [docs/deployment.md](docs/deployment.md) |
| API contract and assumptions | [docs/api-contract.md](docs/api-contract.md) |
| Testing | [docs/testing.md](docs/testing.md) |
| Security | [SECURITY.md](SECURITY.md) |
| Extending | [docs/extending.md](docs/extending.md) |
| Image prompts | [docs/image-prompts.md](docs/image-prompts.md) |
| Backlink plan | [docs/backlink-plan.md](docs/backlink-plan.md) |

## FAQ

**Why not keep the cursor in memory?** A restart would replay from the start or skip data.

**Why is one match stored more than once?** Each message family has its own version line.

**Can I run two workers for high availability?** Yes on one host with a shared database: the second waits until the lease expires.

**What should I do on `CursorStalled`?** Stop, inspect the journal, then follow the [runbook](docs/operations.md). Do not edit the cursor by guesswork.

## Related resources

- [Orbistats live feed starter](https://github.com/orbistats/orbistats-live-feed-starter): smaller REST and WebSocket examples.
- [Sports data consistency engine](https://github.com/orbistats/sports-data-consistency-engine): state reconciliation for scores and odds. This repository focuses on cursor ownership, fencing, loop detection and outbox delivery.
- [Orbistats documentation](https://docs.orbistats.com/index.html) and [status page](https://docs.orbistats.com/status.html).

## License

[MIT](LICENSE) for the code. The license does not grant rights to any sports data.

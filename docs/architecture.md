# Architecture

## Layers
| Module | Responsibility | Knows about |
|---|---|---|
| `transport` | HTTP, retries, auth errors | Route and headers |
| `models` | Envelope validation, classification | Payload shape |
| `engine` | Order of operations | Interfaces only |
| `store` | Atomicity, fencing, versions | SQL |
| `outbox` | Downstream delivery | Your handler |

The network call is made outside database transactions, so a slow feed never holds a write lock.

## Data model
| Table | Key | Purpose |
|---|---|---|
| checkpoint | consumer | cursor, revision, epoch |
| lease | consumer | owner, fence, expiry |
| journal | consumer, revision | audit trail and loop detection |
| seen | consumer, dedupe key | idempotency |
| state | consumer, entity, family | latest merged view |
| outbox | seq | changes awaiting delivery |
| quarantine | seq | rejected input |

## Commit protocol
1. Begin an immediate transaction.
2. Verify lease owner, fence and expiry.
3. Verify the checkpoint revision is the one that was read.
4. Reject a stalled or looping cursor.
5. Apply records, write outbox and quarantine rows.
6. Save cursor and journal entry; commit.

Any exception rolls back all of it.

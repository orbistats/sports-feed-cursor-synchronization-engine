# ADR 0003: Transactional outbox
**Decision:** store changes, deliver later. **Why:** a network call cannot join a database transaction. **Cost:** at-least-once delivery; consumers must be idempotent.

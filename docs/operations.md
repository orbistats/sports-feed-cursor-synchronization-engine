# Operations runbook
## Watch
- `checkpoint_age_seconds`: rises when progress stops. A quiet feed also ages it, so combine with process logs.
- `outbox_pending` and `outbox_dead`
- `quarantined`

## Stalled cursor
1. Stop the worker.
2. `SELECT * FROM journal ORDER BY revision DESC LIMIT 20;`
3. Pull the current cursor manually with curl and compare.
4. Rewind to a journalled `from_cursor` if required: `python -m cursor_sync rewind <cursor>`.
5. Contact your data provider with timestamps and cursor values, never the key.

## Replay safety
Replays are absorbed only while dedupe keys exist. Do not rewind further back than your `prune` retention. Version checks still block older versions, but messages without a version could be re-applied.

## Backup
Use `sqlite3 cursor-sync.db ".backup backup.db"`. Restoring a backup is a rewind: expect outbox events to be sent again.

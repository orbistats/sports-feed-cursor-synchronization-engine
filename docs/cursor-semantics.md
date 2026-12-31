# Cursor semantics
- The cursor is **opaque**. Do not sort, subtract or increment it.
- The value in a response is what you send as `since` next time.
- It is saved only together with the data it covers.
- Each `SYNC_CONSUMER` name has its own cursor.

## Terms
- **revision**: increases at each commit; detects concurrent writers.
- **epoch**: increases at each rewind; lets a deliberate replay revisit old cursors.

## Detection rules
| Response | Result |
|---|---|
| New cursor | Commit and advance |
| Same cursor, no messages | Caught up; nothing written |
| Same cursor, with messages | `CursorStalled` |
| Cursor already used in this epoch | `CursorStalled` |

These rules are defensive assumptions of this engine, not a documented feed contract. If your feed legitimately behaves otherwise, change `store.commit_batch` and its tests together.

The WebSocket channel is documented to resume by version, which is a separate value. Do not mix it with the pull cursor.

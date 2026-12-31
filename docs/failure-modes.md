# Failure modes
| Event | Behaviour | Your action |
|---|---|---|
| Timeout, 429, 5xx | Retry with jittered backoff, same cursor | Watch retry rate |
| 401 or 403 | `AuthError`, process exits | Check or rotate the key |
| Redirect or other status | `ProtocolError` | Check the base URL |
| Invalid envelope | `ProtocolError`, nothing committed | Compare with current docs |
| Bad message | Quarantined, batch commits | Review `quarantine` |
| Same version, different content | Quarantined | Investigate the source |
| Crash mid-commit | Rolled back | Restart |
| Lease held elsewhere | Back off and wait | Check for a duplicate deployment |
| Handler exception | Retried, then dead-lettered | Fix and requeue |

## Ordering after a dead letter
While an event is failing, later events for the same entity and family wait. After it is dead-lettered they continue, so decide whether your consumer needs a resync.

Requeue: `UPDATE outbox SET status='pending', attempts=0 WHERE status='dead';`

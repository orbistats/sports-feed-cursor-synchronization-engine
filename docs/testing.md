# Testing
`python -m unittest discover -s tests`

Covered: replay, stale and conflicting versions, partial updates, stalled and looping cursors, rollback on crash, lease expiry, zombie writers, outbox ordering and dead letters, envelope validation, request shape, retry limits.

Not covered: live service behaviour, load, disk-full conditions, multi-process stress.

All fixtures are SYNTHETIC.

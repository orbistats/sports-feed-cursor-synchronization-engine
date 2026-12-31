# Deployment
- One writer per consumer name; keep the database on a local disk, not NFS.
- Put secrets in your secret manager and inject them as environment variables.
- Run `dispatch` from your scheduler, or embed `OutboxDispatcher` with your handler. The CLI `dispatch` marks events delivered once printed.

```bash
docker build -t cursor-sync .
docker run --rm -e ORBISTATS_BASE_URL -e ORBISTATS_CUSTOMER_KEY -v sync-data:/data cursor-sync
```

## Scaling
Split load with separate consumer names and `SYNC_SOURCE_NAME` filters if your account supports them. For multi-host failover, port `store.py` to PostgreSQL using row locks and keep the fence and revision checks.

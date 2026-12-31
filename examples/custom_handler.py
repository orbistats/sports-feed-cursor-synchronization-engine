"""Embed the engine in your service and deliver changes to your own code."""
from cursor_sync import FixtureTransport, Settings, SQLiteStore, SyncEngine
from cursor_sync.outbox import OutboxDispatcher


def publish(change):
    # Use change.seq as the idempotency key in your queue or database.
    print(f"#{change.seq} {change.entity_id}/{change.family} v{change.version}")


settings = Settings(consumer="example", db_path=":memory:")
store = SQLiteStore(settings.db_path)
engine = SyncEngine(settings, FixtureTransport("samples/synthetic_batches.json"), store)
engine.catch_up()
print(OutboxDispatcher(store, settings.consumer, publish).drain())

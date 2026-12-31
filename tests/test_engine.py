"""Behaviour tests. All data here is SYNTHETIC."""
import io
import sys
import unittest
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from cursor_sync import FixtureTransport, HttpTransport, Settings, SQLiteStore, SyncEngine
from cursor_sync.errors import (AuthError, ConfigError, CursorStalled, LeaseLost,
                                ProtocolError, TransportError)
from cursor_sync.models import parse_batch
from cursor_sync.outbox import OutboxDispatcher


def msg(mid, version, entity="SYN-1", **data):
    data.setdefault("score", {"totalHomeScore": version})
    return {"id": mid, "data": {"orbistatsId": entity, "version": version, **data}}


class Scripted:
    def __init__(self, batches):
        self.batches = batches

    def pull(self, since, limit):
        return self.batches.get(since, {"messages": [], "cursor": since})


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


class Base(unittest.TestCase):
    def make(self, batches, owner="w1"):
        self.clock = Clock()
        self.store = SQLiteStore(":memory:", clock=self.clock)
        self.settings = Settings(consumer="t", owner=owner)
        self.addCleanup(self.store.close)
        return SyncEngine(self.settings, Scripted(batches), self.store)

    def cursor(self):
        return self.store.status("t")["cursor"]


class EngineTests(Base):
    def test_demo_fixture_converges(self):
        engine = self.make({})
        engine.transport = FixtureTransport(ROOT / "samples/synthetic_batches.json")
        engine.catch_up()
        state, version = self.store.get_state("t", "SYN-100", "livescore")
        self.assertEqual((version, state["score"]["totalHomeScore"]), (4, 3))
        self.assertEqual(self.cursor(), "260")
        self.assertEqual(self.store.status("t")["quarantined"], 1)

    def test_replay_after_rewind_changes_nothing(self):
        engine = self.make({"0": {"messages": [msg("a", 1)], "cursor": "x"}})
        engine.catch_up()
        self.store.rewind("t", "0")
        self.assertEqual(engine.run_once().duplicate, 1)
        self.assertEqual(self.store.status("t")["outbox_pending"], 1)

    def test_stale_version_is_ignored(self):
        engine = self.make({"0": {"messages": [msg("a", 5), msg("b", 4)], "cursor": "1"}})
        self.assertEqual(engine.run_once().stale, 1)
        self.assertEqual(self.store.get_state("t", "SYN-1", "livescore")[1], 5)

    def test_conflicting_same_version_is_quarantined(self):
        engine = self.make({"0": {"messages": [
            msg("a", 1), msg("b", 1, score={"totalHomeScore": 9})], "cursor": "1"}})
        self.assertEqual(engine.run_once().quarantined, 1)

    def test_missing_field_keeps_last_value(self):
        engine = self.make({"0": {"messages": [msg("a", 1, name="SYN"), msg("b", 2)],
                                  "cursor": "1"}})
        engine.run_once()
        self.assertEqual(self.store.get_state("t", "SYN-1", "livescore")[0]["name"], "SYN")

    def test_stalled_cursor_does_not_commit(self):
        engine = self.make({"0": {"messages": [msg("a", 1)], "cursor": "0"}})
        with self.assertRaises(CursorStalled):
            engine.run_once()
        self.assertEqual(self.store.status("t")["entities"], 0)

    def test_cursor_loop_is_detected(self):
        engine = self.make({"0": {"messages": [msg("a", 1)], "cursor": "1"},
                            "1": {"messages": [msg("b", 2)], "cursor": "0"}})
        engine.run_once()
        with self.assertRaises(CursorStalled):
            engine.run_once()
        self.assertEqual(self.cursor(), "1")

    def test_crash_during_commit_rolls_back_everything(self):
        engine = self.make({"0": {"messages": [msg("a", 1), msg("b", 2)], "cursor": "1"}})
        original = self.store._apply

        def boom(db, consumer, record, stats, now):
            if record.message_id == "b":
                raise RuntimeError("simulated crash")
            original(db, consumer, record, stats, now)

        self.store._apply = boom
        with self.assertRaises(RuntimeError):
            engine.run_once()
        self.assertEqual((self.cursor(), self.store.status("t")["entities"]), ("0", 0))
        self.store._apply = original
        self.assertEqual(engine.run_once().applied, 2)

    def test_second_worker_is_locked_out_until_expiry(self):
        engine = self.make({})
        engine.run_once()
        with self.assertRaises(LeaseLost):
            self.store.acquire_lease("t", "w2", 60)
        self.clock.now += 61
        self.assertEqual(self.store.acquire_lease("t", "w2", 60), 2)

    def test_zombie_worker_cannot_commit(self):
        self.make({})
        old = self.store.acquire_lease("t", "w1", 60)
        checkpoint = self.store.checkpoint("t")
        self.clock.now += 61
        self.store.acquire_lease("t", "w2", 60)
        with self.assertRaises(LeaseLost):
            self.store.commit_batch("t", "w1", old, checkpoint,
                                    parse_batch({"messages": [msg("a", 1)], "cursor": "9"}))


class OutboxTests(Base):
    def test_failure_blocks_only_that_entity_then_dead_letters(self):
        engine = self.make({"0": {"messages": [
            msg("a", 1), msg("b", 2), msg("c", 1, entity="SYN-2")], "cursor": "1"}})
        engine.run_once()

        def handler(change):
            if change.entity_id == "SYN-1" and change.version == 1:
                raise ValueError("nope")

        dispatcher = OutboxDispatcher(self.store, "t", handler, max_attempts=2)
        self.assertEqual(dispatcher.drain(),
                         {"delivered": 1, "failed": 1, "dead": 0, "blocked": 1})
        self.assertEqual(dispatcher.drain()["dead"], 1)
        self.assertEqual(dispatcher.drain()["delivered"], 1)


class BoundaryTests(unittest.TestCase):
    live = dict(base_url="https://feed.example", customer_key="secret-value")

    def test_bad_envelopes(self):
        for payload in (None, {}, {"messages": []}, {"messages": {}, "cursor": 1},
                        {"ok": False, "messages": [], "cursor": 1}):
            with self.assertRaises(ProtocolError):
                parse_batch(payload)

    def test_settings_guards(self):
        with self.assertRaises(ConfigError):
            Settings(batch_limit=1001)
        with self.assertRaises(ConfigError):
            Settings(base_url="http://feed.example", customer_key="k").require_live()
        self.assertNotIn("secret-value", repr(Settings(**self.live)))

    def test_request_shape_and_retry(self):
        seen = []

        def opener(request, timeout):
            seen.append(request)
            if len(seen) == 1:
                raise urllib.error.HTTPError(request.full_url, 503, "x", None, None)
            return io.BytesIO(b'{"messages": [], "cursor": "7"}')

        transport = HttpTransport(Settings(**self.live), opener, sleep=lambda _: None)
        self.assertEqual(transport.pull("7", 50)["cursor"], "7")
        self.assertIn("/api/customer/provider-data?since=7&limit=50", seen[0].full_url)
        self.assertEqual(seen[0].get_header("X-customer-key"), "secret-value")

    def test_auth_is_not_retried_and_retries_are_bounded(self):
        calls = []

        def failing(code):
            def opener(request, timeout):
                calls.append(1)
                raise urllib.error.HTTPError(request.full_url, code, "x", None, None)
            return opener

        for code, error, count in ((401, AuthError, 1), (500, TransportError, 3)):
            calls.clear()
            settings = Settings(max_retries=2, **self.live)
            with self.assertRaises(error):
                HttpTransport(settings, failing(code), sleep=lambda _: None).ping()
            self.assertEqual(len(calls), count)


if __name__ == "__main__":
    unittest.main()

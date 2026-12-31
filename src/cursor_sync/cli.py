"""Command line interface: ``python -m cursor_sync <command>``."""
from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
from pathlib import Path

from .config import Settings
from .engine import SyncEngine
from .errors import SyncError
from .outbox import OutboxDispatcher
from .store import SQLiteStore
from .transport import FixtureTransport, HttpTransport

SAMPLE = Path(__file__).resolve().parents[2] / "samples" / "synthetic_batches.json"


def emit(value):
    print(json.dumps(value, ensure_ascii=False))


def build_parser():
    parser = argparse.ArgumentParser(prog="cursor-sync", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run the offline synthetic demo")
    demo.add_argument("--fixture", default=str(SAMPLE))
    sub.add_parser("ping", help="check the feed is reachable")
    sub.add_parser("once", help="pull and commit one batch")
    sub.add_parser("run", help="poll continuously")
    sub.add_parser("status", help="show checkpoint and queue depth")
    sub.add_parser("dispatch", help="print pending changes as JSON lines")
    rewind = sub.add_parser("rewind", help="replay from an older cursor")
    rewind.add_argument("cursor")
    quarantine = sub.add_parser("quarantine", help="list rejected messages")
    quarantine.add_argument("--limit", type=int, default=20)
    prune = sub.add_parser("prune", help="delete old dedupe keys and delivered events")
    prune.add_argument("--days", type=float, default=7)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "demo":
            settings = Settings(consumer="demo", db_path=":memory:")
            store = SQLiteStore(settings.db_path)
            engine = SyncEngine(settings, FixtureTransport(args.fixture), store)
            print("SYNTHETIC DATA: not real matches or Orbistats output")
            for result in engine.catch_up():
                emit(result.as_dict())
            emit(store.status(settings.consumer))
            return 0

        settings = Settings.from_env()
        store = SQLiteStore(settings.db_path)
        if args.command == "status":
            emit(store.status(settings.consumer))
        elif args.command == "rewind":
            store.rewind(settings.consumer, args.cursor)
            emit(store.status(settings.consumer))
        elif args.command == "quarantine":
            for row in store.query("SELECT seq, reason, raw FROM quarantine WHERE consumer=? "
                                   "ORDER BY seq DESC LIMIT ?", (settings.consumer, args.limit)):
                emit(dict(row))
        elif args.command == "dispatch":
            dispatcher = OutboxDispatcher(store, settings.consumer, lambda c: emit(vars(c)))
            logging.info("dispatch: %s", dispatcher.drain())
        elif args.command == "prune":
            emit({"deleted": store.prune(settings.consumer, args.days * 86400)})
        else:
            transport = HttpTransport(settings)
            engine = SyncEngine(settings, transport, store)
            if args.command == "ping":
                emit(transport.ping())
            elif args.command == "once":
                emit(engine.run_once().as_dict())
                store.release_lease(settings.consumer, settings.owner)
            else:
                stop = threading.Event()
                for sig in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(sig, lambda *_: stop.set())
                engine.run_forever(stop, on_batch=lambda r: r.received and emit(r.as_dict()))
        return 0
    except SyncError as exc:
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

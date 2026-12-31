"""Sports Feed Cursor Synchronization Engine: crash-safe cursor sync for sports data feeds."""
from .config import Settings
from .engine import SyncEngine, SyncResult
from .store import SQLiteStore
from .transport import FixtureTransport, HttpTransport

__version__ = "1.0.0"
__all__ = ["Settings", "SyncEngine", "SyncResult", "SQLiteStore", "FixtureTransport", "HttpTransport"]

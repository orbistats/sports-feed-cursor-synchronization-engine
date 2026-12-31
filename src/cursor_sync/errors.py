"""Error hierarchy. The split between retryable and fatal drives the engine's run loop."""


class SyncError(Exception):
    """Base class for every engine error."""


class ConfigError(SyncError):
    """Settings are missing or unsafe."""


class TransportError(SyncError):
    """A temporary transport failure. Safe to retry with the same cursor."""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class AuthError(SyncError):
    """The feed rejected the key. Retrying cannot help."""


class ProtocolError(SyncError):
    """The response does not match the envelope this engine understands."""


class CursorStalled(ProtocolError):
    """Messages arrived but the cursor did not move, or it jumped back to an old value."""


class LeaseLost(SyncError):
    """Another worker owns the consumer now. This worker must not write."""


class CheckpointConflict(SyncError):
    """The checkpoint changed between read and commit."""

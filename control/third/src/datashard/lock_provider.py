"""
Abstract lock provider and implementations for Local/S3.

Locking model
-------------
- LocalLockProvider: kernel flock on a persistent inode. Real mutual exclusion
  on one host; the kernel releases the lock if the holder dies.
- S3LockProvider (conditional writes): every mutation of the lock object is a
  conditional PUT (If-None-Match on create, If-Match on renewal/takeover), so
  create, renewal, and stale-lock takeover are all atomic compare-and-swap
  operations - two processes can never both believe they won.
- S3PollingLockProvider (no conditional writes): check-then-write with
  read-back verification. BEST-EFFORT ONLY - there are interleavings where two
  processes both acquire. Callers on such providers must rely on the CAS-less
  commit protocol's double-checks and accept residual risk (documented).

The lock only reduces contention. A paused holder can resume after its lease was
broken, so the commit point is the exclusive create of a metadata version and does
not depend on the lock. The hint is written with a conditional PUT on S3.
"""

import logging
from abc import ABC, abstractmethod
from typing import Any

from .file_lock import FileLock

logger = logging.getLogger(__name__)

__all__ = ["LockProvider", "LocalLockProvider"]


class LockProvider(ABC):
    """Abstract base class for distributed locks."""

    @abstractmethod
    def acquire(self) -> bool:
        """Acquire the lock, waiting until the provider's timeout.

        Raises:
            LockTimeoutError: another holder kept the lock for the whole time.
        """
        pass

    def try_acquire(self) -> bool:
        """Acquire the lock if it is free now. Providers without that ability return False."""
        return False

    @abstractmethod
    def release(self) -> None:
        """Release the lock. Does nothing when this instance does not hold it."""
        pass

    @abstractmethod
    def is_held(self) -> bool:
        """Best-effort check that this instance still holds the lock.

        May perform I/O. Must return False if ownership was lost or is unknown.
        """
        pass


class LocalLockProvider(LockProvider):
    """Local filesystem lock using flock/msvcrt."""

    def __init__(self, lock_path: str, timeout: float = 30.0):
        self.lock = FileLock(lock_path, timeout)

    def acquire(self) -> bool:
        return self.lock.acquire()

    def try_acquire(self) -> bool:
        return self.lock.acquire(blocking=False)

    def release(self) -> None:
        self.lock.release()

    def is_held(self) -> bool:
        # flock cannot be stolen while the fd is open; local flag is authoritative.
        return self.lock.is_held()


_MOVED = {
    "S3LockProviderBase": "lock_provider_s3",
    "S3LockProvider": "lock_provider_s3",
    "S3PollingLockProvider": "lock_provider_polling",
}


def __getattr__(name: str) -> Any:
    """The S3 providers have their own modules (#71, #113); the old import path keeps working."""
    if name in _MOVED:
        from importlib import import_module

        return getattr(import_module(f".{_MOVED[name]}", __package__), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

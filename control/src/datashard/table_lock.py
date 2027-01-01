"""
The one way to take the table lock (#108).
"""

import os
from typing import TYPE_CHECKING, Callable, Optional, TypeVar
from weakref import WeakKeyDictionary

from .logging_config import get_logger

if TYPE_CHECKING:
    from .lock_provider import LockProvider

logger = get_logger(__name__)

T = TypeVar("T")

# Lock provider -> token of the call that uses it. A provider does not count how often it was
# acquired, so the release of an inner call would free the lock of the outer one.
_users: "WeakKeyDictionary[LockProvider, object]" = WeakKeyDictionary()

if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_users.clear)


class TableLockInUse(RuntimeError):
    """Raised when code that already holds the lock of a table needs it again through the
    same Table object, for example in a signal handler or a logging handler."""


def run_locked(provider: "LockProvider", action: Callable[[], T]) -> T:
    """Run `action` while `provider` holds the lock, and release the lock in every case.

    Raises:
        LockTimeoutError: the lock was not acquired in time; `action` did not run.
        TableLockInUse: called inside another `action` of this provider.
    """

    def locked() -> T:
        provider.acquire()
        return action()

    return _and_release(provider, locked)


def run_if_free(provider: "LockProvider", action: Callable[[], T]) -> Optional[T]:
    """Like run_locked(), but return None without waiting when the lock is taken."""
    if provider in _users:
        return None
    return _and_release(provider, lambda: action() if provider.try_acquire() else None)


def _and_release(provider: "LockProvider", locked: Callable[[], T]) -> T:
    """Run `locked`, which takes the lock, and release it.

    A signal can arrive when the lock is taken and acquire() has not returned yet, and also
    at the first instruction of the release. The acquire and the release are therefore
    inside the `try`, and each `except` releases again. Releasing a lock that is not held
    does nothing. The second level covers a signal that arrives while an error is handled.
    """
    token = object()
    try:
        try:
            if _users.setdefault(provider, token) is not token:
                raise TableLockInUse(
                    "This Table object is in the middle of a commit, and the code that runs now was called "
                    "from there. Use another Table object, or do the work after the commit."
                )
            result = locked()
            _release(provider, token)
            return result
        except BaseException:
            _release(provider, token)
            raise
    except BaseException:
        _release(provider, token)
        raise


def _release(provider: "LockProvider", token: object) -> None:
    """Release without raising an error of the storage. An interrupt is passed on."""
    if _users.get(provider) is not token:
        return
    try:
        provider.release()
    except Exception as e:  # noqa: BLE001 - the work is done; the lock ends with its lease
        logger.warning(f"Failed to release the table lock: {e}")
    _users.pop(provider, None)

"""
Locks and lock files after os.fork() (#116).

The child gets a copy of every lock in the state it had at that moment. A lock that
another thread of the parent was holding stays locked in the child for ever, because that
thread does not exist there. Objects with such state register here and are reset in the
child before any other code runs.
"""

import os
import weakref
from typing import Protocol

from .logging_config import get_logger

logger = get_logger(__name__)

_MAX_DESCRIPTORS = 65536


class ForkAware(Protocol):
    def _after_fork_in_child(self) -> None:
        """Replace locks and drop state that belongs to the parent, without any I/O that
        the parent could notice."""


_objects: "weakref.WeakSet[ForkAware]" = weakref.WeakSet()


def reset_after_fork(instance: ForkAware) -> None:
    """Call `instance._after_fork_in_child()` in every process forked from this one."""
    _objects.add(instance)


def _reset_all() -> None:
    for instance in list(_objects):
        try:
            instance._after_fork_in_child()
        except Exception as e:  # noqa: BLE001 - the other objects still need their reset
            logger.warning(f"Could not reset {type(instance).__name__} after a fork: {e}")


def detach_inherited(path: str) -> None:
    """Point every descriptor that this process has for the file `path` to the null device.

    For a forked child: another thread of the parent was opening the file, so no object of
    the child knows the descriptor. An inherited descriptor keeps a lock on the file alive
    when the parent is killed. The numbers stay in use, so a late close() of an object of
    the lost thread cannot close a file that the child opens afterwards.
    """
    try:
        target = os.stat(path)
        last = min(os.sysconf("SC_OPEN_MAX"), _MAX_DESCRIPTORS)
    except (OSError, ValueError, AttributeError):
        return
    null = os.open(os.devnull, os.O_RDWR)
    try:
        for descriptor in range(3, last):
            try:
                found = os.fstat(descriptor)
            except OSError:
                continue
            if (found.st_dev, found.st_ino) == (target.st_dev, target.st_ino):
                os.dup2(null, descriptor, inheritable=False)
    finally:
        os.close(null)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_all)

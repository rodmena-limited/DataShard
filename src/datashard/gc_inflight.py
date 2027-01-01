"""
In-flight markers as the garbage collector reads them (split out of garbage_collector.py
for the 500-line file cap, #104).

A marker that cannot be listed or read makes the protected set unknown, so these errors
abort the collection. A marker that disappeared belongs to a transaction that has ended:
its files are referenced by the metadata, which is read afterwards, or they are orphans.
"""

import json
import re
from dataclasses import dataclass, field
from typing import Optional, Set

from .exceptions import GarbageCollectionAborted
from .logging_config import get_logger
from .storage_backend import StorageBackend

logger = get_logger(__name__)

INFLIGHT_PATH = "metadata/inflight"
MARKER_SUFFIX = ".inflight"
TEMP_PREFIX = ".tmp."

_UNIQUE_SUFFIX_RE = re.compile(r"\.[0-9a-f]{8}(?:[0-9a-f]{24})?$")


@dataclass
class Protection:
    """Files the collector must keep: exact paths, and names to keep in any directory."""

    paths: Set[str] = field(default_factory=set)
    names: Set[str] = field(default_factory=set)

    def __len__(self) -> int:
        return len(self.paths) + len(self.names)

    def covers(self, path: str) -> bool:
        return path in self.paths or path.rsplit("/", 1)[-1] in self.names

    def add_name_of(self, marker_name: str) -> None:
        name = marker_name[: -len(MARKER_SUFFIX)]
        self.names.update((name, _UNIQUE_SUFFIX_RE.sub("", name)))


def load_protection(storage: StorageBackend, timeout_ms: int, now_ms: float) -> Protection:
    """The files protected by markers younger than `timeout_ms`; older markers are removed.

    Raises:
        GarbageCollectionAborted: a marker could not be listed or read.
    """
    protection = Protection()
    cutoff_ms = now_ms - timeout_ms
    try:
        markers = storage.list_files_with_mtime(INFLIGHT_PATH)
    except Exception as e:
        raise GarbageCollectionAborted(
            f"Aborting GC: cannot list the in-flight markers under {INFLIGHT_PATH}: {e}. Nothing was deleted."
        ) from e

    for path, mtime in markers:
        path = path.replace("\\", "/").lstrip("/")
        name = path.rsplit("/", 1)[-1]
        if not name.endswith(MARKER_SUFFIX):
            continue
        if mtime * 1000 < cutoff_ms:
            _remove_abandoned(storage, path, name, timeout_ms, protection)
        elif not name.startswith(TEMP_PREFIX):
            _protect(storage, path, name, protection)
    return protection


def _protect(storage: StorageBackend, path: str, name: str, protection: Protection) -> None:
    try:
        content = storage.read_file(path)
    except FileNotFoundError:
        return
    except Exception as e:
        raise GarbageCollectionAborted(
            f"Aborting GC: cannot read the in-flight marker {path}: {e}. Nothing was deleted."
        ) from e
    target = _target(content)
    if target is None:
        logger.warning(f"In-flight marker {path} names no file; keeping every file with its name")
        protection.add_name_of(name)
    else:
        protection.paths.add(target)


def _target(content: bytes) -> Optional[str]:
    try:
        target = json.loads(content.decode("utf-8")).get("file_path")
    except (ValueError, AttributeError):
        return None
    if not isinstance(target, str) or not target:
        return None
    return target.replace("\\", "/").lstrip("/")


def _remove_abandoned(
    storage: StorageBackend, path: str, name: str, timeout_ms: int, protection: Protection
) -> None:
    logger.warning(f"Removing abandoned in-flight marker {path} (older than {timeout_ms}ms)")
    try:
        storage.delete_file(path)
    except Exception as e:
        logger.warning(f"Failed to delete stale marker {path}: {e}")
        if not name.startswith(TEMP_PREFIX):
            _protect(storage, path, name, protection)

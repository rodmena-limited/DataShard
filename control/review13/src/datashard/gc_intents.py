"""
Deletion intents of the garbage collector (#109).

Before the collector deletes data files or manifests it writes their paths to an intent,
and then reads the in-flight markers and the metadata again. A writer writes its marker
first and then reads the intents. Each side announces before it looks, so at least one
sees the other.

A collector may delete the files of an intent for a short time only, counted from before
the intent was written, and checks that time before every request. An intent that is much
older than that therefore announces nothing any more: writers ignore it, and the next
collection removes it.
"""

import json
import time
import uuid
from dataclasses import dataclass
from typing import Collection, FrozenSet, Iterable, List, Optional, Set

from .elapsed import Stopwatch
from .exceptions import GarbageCollectionConflict
from .logging_config import get_logger
from .storage_backend import TEMP_PREFIX, StorageBackend

logger = get_logger(__name__)

INTENT_PATH = "metadata/gc-intents"
INTENT_SUFFIX = ".json"
MAX_PATHS_PER_INTENT = 1000

DELETE_WINDOW_SECONDS = 600.0
# A file is deleted right after the collector has checked the window.
DELETIONS_END_AFTER_SECONDS = DELETE_WINDOW_SECONDS + 60.0
# Leaves a request that was sent at the end of the window most of an hour to arrive.
INTENT_LIFETIME_SECONDS = 3600.0

# How long a writer waits for a collector that is about to delete one of its files.
WRITER_WAIT_SECONDS = 30.0
_POLL_SECONDS = 0.5


class DeletionWindowClosed(Exception):
    """The collection was suspended or is too slow. Writers may use the announced names again."""


@dataclass(frozen=True)
class DeletionWindow:
    """The time in which a collector may delete what it has announced. Call it before every
    request."""

    opened: Stopwatch

    def __call__(self) -> None:
        if self.opened.seconds() > DELETE_WINDOW_SECONDS:
            raise DeletionWindowClosed()


@dataclass(frozen=True)
class Intent:
    """An announced deletion. `files` is None when the document cannot be understood."""

    path: str
    mtime: float
    files: Optional[FrozenSet[str]]

    def names_any(self, paths: Collection[str]) -> bool:
        return self.files is None or any(path in self.files for path in paths)


def write_intent(storage: StorageBackend, files: Iterable[str]) -> str:
    """Announce the deletion of `files` and return the path of the intent."""
    path = f"{INTENT_PATH}/{uuid.uuid4().hex}{INTENT_SUFFIX}"
    storage.write_control_file(path, json.dumps({"files": sorted(files)}).encode("utf-8"))
    return path


def read_intents(storage: StorageBackend) -> List[Intent]:
    """Every intent in the table. An error of the storage is raised."""
    intents: List[Intent] = []
    for listed, mtime in storage.list_files_with_mtime(INTENT_PATH):
        path = listed.replace("\\", "/").lstrip("/")
        name = path.rsplit("/", 1)[-1]
        if not name.endswith(INTENT_SUFFIX) or name.startswith(TEMP_PREFIX):
            continue
        try:
            content = storage.read_file(path)
        except FileNotFoundError:
            continue
        intents.append(Intent(path, mtime, _files_of(content)))
    return intents


def _files_of(content: bytes) -> Optional[FrozenSet[str]]:
    try:
        files = json.loads(content.decode("utf-8"))["files"]
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(files, list) or not all(isinstance(f, str) for f in files):
        return None
    return frozenset(files)


def wait_until_unannounced(storage: StorageBackend, paths: Set[str]) -> None:
    """Return when no intent names one of `paths`, which the caller has already marked.

    Raises:
        GarbageCollectionConflict: an intent still names one after WRITER_WAIT_SECONDS.
    """
    deadline = time.monotonic() + WRITER_WAIT_SECONDS
    expired_before: Optional[float] = None
    while True:
        named = [intent for intent in read_intents(storage) if intent.names_any(paths)]
        if named and expired_before is None:
            expired_before = storage.clock_ms() / 1000 - INTENT_LIFETIME_SECONDS
        blocking = next((i for i in named if expired_before is None or i.mtime >= expired_before), None)
        if blocking is None:
            return
        expires = f"expires {INTENT_LIFETIME_SECONDS / 60:.0f} minutes after it was written"
        if blocking.files is None:
            raise GarbageCollectionConflict(
                f"The deletion intent {blocking.path} cannot be understood, so the files of this "
                f"transaction may be about to be deleted. Nothing was committed. The intent {expires}."
            )
        if time.monotonic() >= deadline:
            files = sorted(path for path in paths if path in blocking.files)
            raise GarbageCollectionConflict(
                f"Garbage collection has announced that it deletes {files[:3]} ({len(files)} file(s) of "
                f"this transaction, {blocking.path}). Nothing was committed. The files were not part of "
                f"the table and older than the grace period. Write them again under a new name and "
                f"append them soon after. If the collection was killed, its announcement {expires}."
            )
        logger.info(f"Waiting for garbage collection to finish {blocking.path}")
        time.sleep(_POLL_SECONDS)


def deletion_is_pending(storage: StorageBackend, paths: Set[str], wait: bool) -> bool:
    """Whether a collector can still delete one of `paths`, because an intent names it.

    With `wait`, the answer comes when the intent is gone, or DELETIONS_END_AFTER_SECONDS after it
    was written. Its collector was stopped then, and its last request can still have an effect until
    the intent expires.
    """
    started = Stopwatch.start(storage.known_clock_ms)
    while True:
        named = [intent for intent in read_intents(storage) if intent.names_any(paths)]
        if not named:
            return False
        now = storage.clock_ms() / 1000
        written = [intent.mtime for intent in named if intent.mtime >= now - INTENT_LIFETIME_SECONDS]
        if not written:
            return False
        if not wait or max(written) < now - DELETIONS_END_AFTER_SECONDS:
            return True
        if started.seconds() > DELETIONS_END_AFTER_SECONDS:
            return True
        logger.info(f"Waiting for garbage collection to finish {named[0].path}")
        time.sleep(_POLL_SECONDS)

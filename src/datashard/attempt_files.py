"""
The new files that a commit attempt names, and their protection from garbage collection
when the attempt takes long (#107, #109).
"""

import time
from typing import Callable, List, Optional, Set

from .data_structures import TableMetadata
from .exceptions import (
    AmbiguousCommitError,
    ConcurrentModificationException,
    GarbageCollectionAborted,
    GarbageCollectionConflict,
)
from .gc_intents import deletion_is_pending
from .gc_reachability import Reachability, reader_at
from .inflight_markers import CLAIM_AGAIN_AFTER_SECONDS, _InflightMixin, _relative

MAX_READ_ATTEMPTS = 3


class AttemptFiles:
    def __init__(self, owner: _InflightMixin, data_files: List[str], manifests: Callable[[], List[str]]):
        self._owner = owner
        self._data_files = [_relative(path) for path in data_files]
        self._manifests = manifests

    def _all(self) -> List[str]:
        return [*self._data_files, *map(_relative, self._manifests())]

    def need_protection(self) -> bool:
        """Whether a collector may already ignore a marker, or will do so soon.

        Collectors respect a marker for at least twice CLAIM_AGAIN_AFTER_SECONDS.
        """
        return self._owner._oldest_marker_seconds(self._all()) > CLAIM_AGAIN_AFTER_SECONDS

    def protect_again(self) -> None:
        """Mark all files again, before the version is created.

        Raises:
            FileNotFoundError, GarbageCollectionConflict: a data file is gone or about to go.
            ConcurrentModificationException: that is the case for a manifest; another attempt
                writes new ones.
        """
        self._owner._claim_files(self._data_files)
        try:
            self._owner._claim_files(self._manifests())
        except (FileNotFoundError, GarbageCollectionConflict) as e:
            raise ConcurrentModificationException(
                f"Garbage collection deletes manifests of this commit, which took a long pause: {e}"
            ) from e

    def named_in(self, metadata: TableMetadata) -> List[str]:
        """The files of the attempt that a snapshot of `metadata` names. All files of the attempt if
        one of its manifests is missing.

        A commit can write a manifest and replace it before the version is stored, and that
        manifest does not matter any more.
        """
        resolve = self._owner.file_manager.storage.path_resolver()
        named = self._files_of(metadata)
        return [p for p in self._all() if named is None or p in named or resolve(p) in named]

    def can_be_deleted(self, paths: List[str], wait: bool) -> bool:
        """Whether a collector that has not seen the stored version can still delete one of `paths`.
        With `wait`, after the time in which a running collector finishes."""
        storage = self._owner.file_manager.storage
        resolve = storage.path_resolver()
        return bool(paths) and deletion_is_pending(storage, {n for p in paths for n in (p, resolve(p))}, wait)

    def missing(self, paths: List[str]) -> Set[str]:
        return set(self._owner.file_manager.storage.missing_files(paths)) if paths else set()

    def are_named(self, paths: Set[str], metadata: TableMetadata) -> bool:
        """Whether a snapshot of `metadata` names one of `paths`. True if a manifest is missing."""
        named = self._files_of(metadata)
        resolve = self._owner.file_manager.storage.path_resolver()
        return named is None or any(name in named for path in paths for name in (path, resolve(path)))

    def claim(self, metadata: TableMetadata) -> bool:
        """Protect all files of the snapshots of `metadata` from garbage collection. False if one
        is missing or about to be deleted."""
        named = self._files_of(metadata)
        if named is None:
            return False
        try:
            self._owner._claim_files(sorted(named))
        except (FileNotFoundError, GarbageCollectionConflict):
            return False
        return True

    def _files_of(self, metadata: TableMetadata) -> Optional[Set[str]]:
        """All files that the snapshots of `metadata` need. None if a manifest is missing.

        Raises:
            AmbiguousCommitError: a manifest cannot be read for another reason.
        """
        error: Optional[GarbageCollectionAborted] = None
        for attempt in range(1, MAX_READ_ATTEMPTS + 1):
            reachable = Reachability(reader_at(self._owner.file_manager, metadata.location))
            try:
                reachable.add_current(metadata)
            except GarbageCollectionAborted as e:
                if isinstance(e.__cause__, FileNotFoundError):
                    return None
                error = e
                time.sleep(0.2 * attempt)
            else:
                return reachable.manifest_lists | reachable.manifests | reachable.data_files
        raise AmbiguousCommitError(
            f"The manifests of the commit cannot be read, which would show whether its files exist: {error}"
        ) from error

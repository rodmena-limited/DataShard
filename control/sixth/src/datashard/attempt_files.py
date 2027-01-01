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
from .gc_intents import wait_until_deletions_end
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

    def gone(self, metadata: TableMetadata) -> Set[str]:
        """The files that a snapshot of `metadata` names and that are missing.

        For a version that is stored already: a collector that has not read the metadata
        since then has announced the files that it deletes, so the answer waits for it. The
        other files of the attempt do not matter. A commit can write a manifest and replace it
        before the version is stored.

        Raises:
            AmbiguousCommitError: no file is missing, but a request to delete one can still be
                on its way to S3.
        """
        storage = self._owner.file_manager.storage
        resolve, named = storage.path_resolver(), self._files_of(metadata)
        paths = [p for p in self._all() if named is None or p in named or resolve(p) in named]
        if not paths:
            return set()
        announced = wait_until_deletions_end(storage, {name for p in paths for name in (p, resolve(p))})
        missing = set(storage.missing_files(paths))
        if announced and not missing and not storage.atomic_write_failures:
            raise AmbiguousCommitError(
                "The commit is stored and its files exist. A garbage collection that was stopped has announced "
                "that it deletes one of them, and its last request can still arrive"
            )
        return missing

    def are_named(self, paths: Set[str], metadata: TableMetadata) -> bool:
        """Whether a snapshot of `metadata` names one of `paths`. True if that is not readable."""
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
        """All files that the snapshots of `metadata` need. None if they cannot be read."""
        for attempt in range(1, MAX_READ_ATTEMPTS + 1):
            reachable = Reachability(reader_at(self._owner.file_manager, metadata.location))
            try:
                reachable.add_current(metadata)
            except GarbageCollectionAborted as e:
                if isinstance(e.__cause__, FileNotFoundError):
                    return None
                time.sleep(0.2 * attempt)
            else:
                return reachable.manifest_lists | reachable.manifests | reachable.data_files
        return None

"""
The new files that a commit attempt names, and their protection from garbage collection
when the attempt takes long (#107, #109).
"""

from typing import Callable, List, Optional, Set

from .data_structures import TableMetadata
from .exceptions import (
    ConcurrentModificationException,
    GarbageCollectionAborted,
    GarbageCollectionConflict,
)
from .gc_intents import wait_until_unannounced
from .gc_reachability import Reachability
from .inflight_markers import CLAIM_AGAIN_AFTER_SECONDS, _InflightMixin, _relative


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

    def gone(self) -> Set[str]:
        """The files that are missing. All of them if a collector is about to delete one.

        For a version that is stored already: a collector that has not read the metadata
        since then has announced the files that it deletes.
        """
        paths = self._all()
        if not paths:
            return set()
        storage = self._owner.file_manager.storage
        resolve = storage.path_resolver()
        try:
            wait_until_unannounced(storage, {name for p in paths for name in (p, resolve(p))})
        except GarbageCollectionConflict:
            return set(paths)
        return set(storage.missing_files(paths))

    def are_named(self, paths: Set[str], metadata: TableMetadata) -> bool:
        """Whether a snapshot of `metadata` names one of `paths`. True if that is not readable."""
        named = self._files_of(metadata)
        resolve = self._owner.file_manager.storage.path_resolver()
        return named is None or any(name in named for path in paths for name in (path, resolve(path)))

    def exist_for(self, metadata: TableMetadata) -> bool:
        """Whether all files that the snapshots of `metadata` need exist."""
        named = self._files_of(metadata)
        return named is not None and not self._owner.file_manager.storage.missing_files(sorted(named))

    def _files_of(self, metadata: TableMetadata) -> Optional[Set[str]]:
        reachable = Reachability(self._owner.file_manager)
        try:
            reachable.add_current(metadata)
        except GarbageCollectionAborted:
            return None
        return reachable.manifest_lists | reachable.manifests | reachable.data_files

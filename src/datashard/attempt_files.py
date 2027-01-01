"""
The new files that a commit attempt names, and their protection from garbage collection
when the attempt takes long (#107, #109).
"""

from typing import Callable, List

from .exceptions import ConcurrentModificationException, GarbageCollectionConflict
from .gc_intents import wait_until_unannounced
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

    def are_complete(self) -> bool:
        """Whether all files exist and no collector is about to delete one.

        For a version that is stored already: a collector that has not read the metadata
        since then has announced the files that it deletes.
        """
        paths = self._all()
        if not paths:
            return True
        storage = self._owner.file_manager.storage
        resolve = storage.path_resolver()
        try:
            wait_until_unannounced(storage, {name for p in paths for name in (p, resolve(p))})
        except GarbageCollectionConflict:
            return False
        return not storage.missing_files(paths)

"""
The new files that a commit attempt names, and their protection from garbage collection
when the attempt takes long (#107, #109).
"""

from typing import Callable, List

from .elapsed import Stopwatch
from .exceptions import ConcurrentModificationException, GarbageCollectionConflict
from .gc_intents import wait_until_unannounced
from .inflight_markers import CLAIM_AGAIN_AFTER_SECONDS, _InflightMixin, _relative


class AttemptFiles:
    """Create it before the first look at the markers of the files.

    The markers of an attempt are at most CLAIM_AGAIN_AFTER_SECONDS old when it starts, and
    collectors respect them for twice that time.
    """

    def __init__(self, owner: _InflightMixin, data_files: List[str], manifests: Callable[[], List[str]]):
        self._owner = owner
        self._data_files = [_relative(path) for path in data_files]
        self._manifests = manifests
        self._protected = Stopwatch.start()

    def need_protection(self) -> bool:
        """Whether a collector may already ignore the markers."""
        return self._protected.seconds() > CLAIM_AGAIN_AFTER_SECONDS

    def protect_again(self) -> None:
        """Mark all files again, before the version is created.

        Raises:
            FileNotFoundError, GarbageCollectionConflict: a data file is gone or about to go.
            ConcurrentModificationException: a manifest is gone; another attempt writes new ones.
        """
        started = Stopwatch.start()
        self._owner._claim_files(self._data_files)
        try:
            self._owner._claim_files(self._manifests())
        except FileNotFoundError as e:
            raise ConcurrentModificationException(
                f"Garbage collection deleted manifests of this commit during a long pause: {e}"
            ) from e
        self._protected = started

    def are_complete(self) -> bool:
        """Whether all files exist and no collector is about to delete one.

        For a version that is stored already: a collector that has not read the metadata
        since then has announced the data files that it deletes.
        """
        storage = self._owner.file_manager.storage
        if self._data_files:
            resolve = storage.path_resolver()
            try:
                wait_until_unannounced(storage, {name for p in self._data_files for name in (p, resolve(p))})
            except GarbageCollectionConflict:
                return False
        return not storage.missing_files([*self._data_files, *map(_relative, self._manifests())])

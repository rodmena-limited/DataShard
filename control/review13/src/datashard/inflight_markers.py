"""
GC-protection markers for files a transaction has written but no snapshot references
yet (mixed into Transaction; split out of transaction.py for the 500-line cap).

A marker under metadata/inflight/ names the protected path; the garbage collector
loads markers before it reads metadata and never deletes a marked file (#57).

A file that a collector may already have on its list needs more than a marker: it is
claimed, which means marked, checked against the deletion intents, and checked to exist
(#109). That is the case for a file the caller supplies, and for a file whose marker is old.
"""

import json
import math
import uuid
from typing import Dict, Iterable, List, Tuple

from .elapsed import Stopwatch
from .file_manager import FileManager
from .gc_inflight import INFLIGHT_PATH, MARKER_SUFFIX
from .gc_intents import wait_until_unannounced
from .logging_config import get_logger

logger = get_logger(__name__)

_INFLIGHT_PATH = INFLIGHT_PATH

# A marker older than this is written again before the commit. Collectors ignore markers
# older than 24 hours.
CLAIM_AGAIN_AFTER_SECONDS = 3600.0


class _InflightMixin:
    file_manager: FileManager
    _inflight_markers: List[str]
    _marked_paths: Dict[str, Stopwatch]
    _attempt_files: List[str]
    _written_files: List[str]

    def _register_inflight(self, file_path: str) -> None:
        """Write a GC-protection marker for a file this transaction is about to
        write but that no snapshot references yet.

        Used for data files AND for the manifests / manifest lists of a commit
        in progress: without a marker, a concurrent garbage collection running
        with a short grace period can delete a file between its write and the
        metadata commit that makes it reachable. Marker write failures
        propagate - a file is never written unprotected (fail closed).
        """
        self._register_inflight_many([file_path])

    def _register_inflight_many(self, file_paths: Iterable[str]) -> None:
        """Write GC-protection markers for several paths in one concurrent batch (#80):
        a commit's manifest and manifest-list markers no longer cost two sequential
        round trips. Same guarantees as _register_inflight; idempotent per path.

        These file names are generated and unique, so the marker is named after the file,
        which a collector up to 0.11.2 falls back to when it cannot read the marker. They
        are recorded before they exist, so a rollback also finds a file whose write was
        interrupted.
        """
        paths = [p for p in map(_relative, file_paths) if p not in self._marked_paths]
        for path in paths:
            is_manifest = path.startswith(self.file_manager.metadata_path + "/")
            (self._attempt_files if is_manifest else self._written_files).append(path)
        self._write_markers([(p.rsplit("/", 1)[-1], p) for p in paths])

    def _claim_files(self, file_paths: Iterable[str]) -> None:
        """Make files that are not new safe from a collector, or fail before the commit.

        Each claim writes a marker with a new name. A caller's file name can be in use by
        another transaction (#103), and a collector may be removing the old marker of a
        long transaction at this moment.

        Raises:
            GarbageCollectionConflict: a collector has announced that it deletes a file.
            FileNotFoundError: a file does not exist.
        """
        paths = list(dict.fromkeys(map(_relative, file_paths)))
        if not paths:
            return
        self._write_markers([(f"{p.rsplit('/', 1)[-1]}.{uuid.uuid4().hex}", p) for p in paths])
        storage = self.file_manager.storage
        resolve = storage.path_resolver()
        wait_until_unannounced(storage, {name for p in paths for name in (p, resolve(p))})
        missing = storage.missing_files(paths)
        if missing:
            raise FileNotFoundError(f"Data file does not exist: {missing[:5]} ({len(missing)} of {len(paths)} files)")

    def _claim_old_files(self, file_paths: Iterable[str]) -> None:
        """Claim again the files whose marker is older than CLAIM_AGAIN_AFTER_SECONDS."""
        self._claim_files(
            p for p in map(_relative, file_paths)
            if p not in self._marked_paths or self._marked_paths[p].seconds() > CLAIM_AGAIN_AFTER_SECONDS
        )

    def _write_markers(self, named: List[Tuple[str, str]]) -> None:
        """Write one marker per (marker name, protected path).

        If this raises, no path was recorded as protected, so no file gets written
        without a marker (fail closed); markers that did land are swept by GC.
        """
        if not named:
            return
        storage = self.file_manager.storage
        started = Stopwatch.start(storage.known_clock_ms)
        markers = [f"{INFLIGHT_PATH}/{name}{MARKER_SUFFIX}" for name, _path in named]
        self._inflight_markers.extend(markers)
        storage.write_markers([
            (marker, json.dumps({"file_path": path}).encode("utf-8"))
            for marker, (_name, path) in zip(markers, named, strict=True)
        ])
        started = started.corrected()
        for _name, path in named:
            self._marked_paths[path] = started

    def _oldest_marker_seconds(self, paths: Iterable[str]) -> float:
        """Age of the oldest marker of `paths`. Infinite if one of them has no marker."""
        marks = [self._marked_paths.get(_relative(path)) for path in paths]
        return max((mark.seconds() if mark is not None else math.inf for mark in marks), default=0.0)

    def _delete_markers(self) -> None:
        """Best-effort bulk removal of this transaction's GC-protection markers (#67)."""
        if self._inflight_markers:
            try:
                self.file_manager.storage.delete_files(list(self._inflight_markers))
            except Exception as e:
                logger.debug(f"Marker cleanup failed (GC sweeps leftovers): {e}")
        self._inflight_markers = []


def _relative(path: str) -> str:
    return path.replace("\\", "/").lstrip("/")

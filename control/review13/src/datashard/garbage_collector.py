"""
Garbage collection for orphaned data and metadata files.

Safety model (fail closed):
- If a file that decides what is reachable cannot be listed, read or verified against the
  length / sha256 recorded at commit time (#58), the collection aborts.
- Ages are measured against the moment the collection started, on the clock of the storage
  (S3: the server's Date header), because that clock dates the files (#57, #77).
- In-flight markers are read before the table metadata: a transaction that commits after
  the metadata was read was in flight, and marked, when the markers were read (#57).
- The grace period counts from the moment a file became unreachable, so a reader that
  started before a snapshot expired can finish (#110, gc_reachability.py).
- Data files and manifests are announced in an intent before they are deleted, and markers
  and metadata are read again in between. Writers check the intents before they commit
  files that a collector may have on its list (#109, gc_intents.py).
- A file is deleted only for a short time after that second look. A collection that was
  suspended for longer leaves the rest to the next one.
"""

import logging
import time
from typing import Callable, Dict, List, Optional, Set, Tuple

from .data_structures import TableMetadata
from .disk_utils import STORAGE_FULL
from .elapsed import Stopwatch
from .exceptions import GarbageCollectionAborted
from .file_manager import FileManager
from .gc_inflight import INFLIGHT_PATH, Protection, load_protection
from .gc_intents import (
    INTENT_LIFETIME_SECONDS,
    INTENT_PATH,
    MAX_PATHS_PER_INTENT,
    DeletionWindow,
    DeletionWindowClosed,
    write_intent,
)
from .gc_reachability import Reachability, normalize_path
from .inflight_markers import CLAIM_AGAIN_AFTER_SECONDS
from .metadata_manager import MetadataManager
from .s3_consistency import is_permanent_s3_error
from .storage_backend import TEMP_PREFIX
from .version_hint import _METADATA_FILE_RE, LEGACY_HINT_PATH, previous_versions_max

# Client/server clock difference above which GC warns (age decisions still use the
# storage clock; the warning is for the operator).
CLOCK_SKEW_WARN_MS = 60 * 1000

logger = logging.getLogger(__name__)

# Markers older than this are considered abandoned transactions; their files
# become normal GC candidates. Must comfortably exceed any legitimate
# transaction duration.
DEFAULT_INFLIGHT_TIMEOUT_MS = 24 * 3600 * 1000

# Writers renew markers older than CLAIM_AGAIN_AFTER_SECONDS when they commit.
MIN_INFLIGHT_TIMEOUT_MS = int(2 * CLAIM_AGAIN_AFTER_SECONDS * 1000)

# Shortest grace period accepted without an explicit opt-in (#57).
MIN_GRACE_PERIOD_MS = 5 * 60 * 1000


__all__ = ["INFLIGHT_PATH", "GarbageCollectionAborted", "GarbageCollector"]


class GarbageCollector:
    """Identifies and removes orphaned files."""

    def __init__(
        self,
        table_path: str,
        metadata_manager: MetadataManager,
        file_manager: FileManager
    ):
        self.table_path = table_path
        self.metadata_manager = metadata_manager
        self.file_manager = file_manager
        self.storage = file_manager.storage

    def collect(
        self,
        grace_period_ms: int = 3600000,
        inflight_timeout_ms: int = DEFAULT_INFLIGHT_TIMEOUT_MS,
        allow_short_grace: bool = False,
    ) -> Dict[str, int]:
        """
        Delete files that no snapshot has referenced for grace_period_ms, measured from
        the instant this call started.

        Args:
            grace_period_ms: How long a file stays after its last snapshot expired, and
                the minimum age of any file to delete (milliseconds). Default: 1 hour.
                Must exceed the longest scan and the longest GC run on this table. With 0
                only the files of the current version are kept.
            inflight_timeout_ms: Age after which an in-flight transaction marker
                is considered abandoned. Default: 24 hours.
            allow_short_grace: Accept a grace period below MIN_GRACE_PERIOD_MS or a marker
                timeout below MIN_INFLIGHT_TIMEOUT_MS. Only safe on a table with no
                concurrent readers and writers (tests).

        Returns:
            Dict with counts of deleted files by type.

        Raises:
            ValueError: grace_period_ms negative, or a limit too short without opt-in.
            GarbageCollectionAborted: If any reachable manifest (list) could not
                be read or verified - nothing is deleted in that case (fail closed).
        """
        if grace_period_ms < 0:
            raise ValueError("grace_period_ms must be >= 0")
        if grace_period_ms < MIN_GRACE_PERIOD_MS and not allow_short_grace:
            raise ValueError(
                f"grace_period_ms={grace_period_ms} is below the minimum {MIN_GRACE_PERIOD_MS} ms. "
                f"A grace period shorter than the longest transaction plus the longest GC run can "
                f"delete live data (#57). Pass allow_short_grace=True only on a table with no "
                f"concurrent writers."
            )
        if inflight_timeout_ms < MIN_INFLIGHT_TIMEOUT_MS and not allow_short_grace:
            raise ValueError(
                f"inflight_timeout_ms={inflight_timeout_ms} is below the minimum {MIN_INFLIGHT_TIMEOUT_MS} ms. "
                f"Writers renew their markers only after {CLAIM_AGAIN_AFTER_SECONDS:.0f} s (#109)."
            )

        stats = {"data_files": 0, "manifest_files": 0, "manifest_lists": 0, "metadata_files": 0}

        gc_start_ms = self.storage.clock_ms()
        skew_ms = gc_start_ms - time.time() * 1000
        if abs(skew_ms) > CLOCK_SKEW_WARN_MS:
            logger.warning(
                f"Clock skew of {skew_ms / 1000:+.0f} s between the storage server and this host; "
                f"GC age decisions use the server clock"
            )
        cutoff_ms = gc_start_ms - grace_period_ms

        run = _Run(self, gc_start_ms, inflight_timeout_ms)
        metadata = self.metadata_manager.refresh()
        if not metadata:
            return stats
        if self.storage.exists(LEGACY_HINT_PATH):
            raise GarbageCollectionAborted(
                f"Aborting GC: {LEGACY_HINT_PATH} is still there, so the migration of this table was interrupted "
                f"and clients older than 0.10 can have added files that only they know. Run 'datashard migrate "
                f"{self.table_path}' again. Nothing was deleted."
            )
        logger.info(f"Starting garbage collection for {self.table_path}")
        run.reachable.add_current(run.same_table(metadata))

        meta_dir = self.metadata_manager.metadata_path
        oldest_needed = None
        if grace_period_ms > 0:
            oldest_needed = run.reachable.add_grace_period(
                self.metadata_manager, lambda: self._list(meta_dir), cutoff_ms
            )
        logger.info(
            f"Found reachable: {len(run.reachable.manifest_lists)} manifest lists, "
            f"{len(run.reachable.manifests)} manifests, {len(run.reachable.data_files)} data files; "
            f"{len(run.protection)} in flight"
        )

        # Old versions first: they need no intent, and they make room for one on a full disk.
        stats["metadata_files"] = self._delete_metadata_files(run, oldest_needed, cutoff_ms)
        stats["manifest_files"] = run.delete_manifests(self._list(meta_dir), cutoff_ms)
        stats["data_files"] = run.delete_data_files(self._list("data"), cutoff_ms)
        run.remove_expired_intents()

        logger.info(f"Garbage collection complete. Deleted: {stats}")
        return stats

    def _list(self, prefix: str) -> List[Tuple[str, float]]:
        """(path, modification time) of the files under `prefix`.

        A path outside the table matches no reachable file, so all of them would look
        like orphans (#45). That aborts the collection, as an error of the listing does.
        """
        try:
            listed = self.storage.list_files_with_mtime(prefix)
        except Exception as e:
            raise GarbageCollectionAborted(
                f"Aborting GC: cannot list files under {prefix}: {e}"
            ) from e
        result = []
        for listed_path, mtime in listed:
            path = normalize_path(listed_path)
            if not path or path == ".." or path.startswith("../") or "/../" in path:
                raise GarbageCollectionAborted(
                    f"Aborting GC: storage listing under '{prefix}' returned a path outside "
                    f"the table root ({listed_path!r}). Reachability cannot be determined."
                )
            result.append((path, mtime))
        return result

    def is_manifest_candidate(self, path: str) -> bool:
        """True only for OUR manifest / manifest-list objects.

        Since 0.10 they sit DIRECTLY under metadata/ (Iceberg layout); tables
        written before that keep them under metadata/manifests/. Everything else
        below metadata/ - the version hint, metadata versions, inflight markers,
        and anything an operator parked there such as metadata/manifests_archive/
        - is not a candidate. Sweeping the whole metadata/ subtree by suffix once
        deleted a sibling directory's archive (#63 class).
        """
        if not path.endswith(".avro"):
            return False
        parent = path.rpartition("/")[0]
        return parent in (self.file_manager.metadata_path, self.file_manager.legacy_manifests_path)

    def _delete_metadata_files(self, run: "_Run", oldest_needed: Optional[str], cutoff_ms: float) -> int:
        """Delete superseded metadata versions and temporary files older than the cutoff (#68).

        Kept are the versions within write.metadata.previous-versions-max of the current
        one, every version the current log names, and the version `oldest_needed` of the
        grace period. The current version is read again here, because commits may have
        landed since the collection started (#76).

        Versions are deleted from the lowest upwards, and the sweep stops at the first one
        that is kept or cannot be deleted. The versions on the storage therefore have no
        gap, which readers rely on when they look for a newer version (#112).
        """
        meta_dir = self.metadata_manager.metadata_path
        found = self.metadata_manager.refresh_with_version()
        metadata = run.same_table(found[0] if found else None)
        current_version = found[1] if found else 0
        oldest_kept_version = current_version - previous_versions_max(metadata.properties)

        keep: Set[str] = {oldest_needed} if oldest_needed else set()
        for entry in metadata.metadata_log:
            named = entry.get("metadata-file") if isinstance(entry, dict) else None
            if named:
                try:
                    keep.add(normalize_path(self.file_manager.to_relative(named)))
                except ValueError:
                    continue  # a foreign writer's file elsewhere: not under our metadata/

        versions: List[Tuple[int, str, float]] = []
        leftovers: List[str] = []
        for path, mtime in self._list(meta_dir):
            parent, _, base = path.rpartition("/")
            match = _METADATA_FILE_RE.match(base)
            if match and parent == meta_dir:
                versions.append((int(match.group(1)), path, mtime * 1000))
            elif base.startswith(TEMP_PREFIX) and parent in (meta_dir, INTENT_PATH) and mtime * 1000 < cutoff_ms:
                leftovers.append(path)

        deleted = 0
        for version, path, mtime_ms in sorted(versions):
            if path in keep or version >= oldest_kept_version or mtime_ms >= cutoff_ms:
                break
            if not self._is_still_old(path, cutoff_ms) or not self._delete(path):
                break
            deleted += 1
        deleted += sum(self._delete(path) for path in leftovers)
        if deleted:
            logger.info(f"Deleted {deleted} superseded metadata file(s) under {meta_dir}")
        return deleted

    def _is_still_old(self, path: str, cutoff_ms: float) -> bool:
        """Whether `path` is not a file of a table that was created here since the listing."""
        try:
            return self.storage.get_modified_time(path) * 1000 < cutoff_ms
        except FileNotFoundError:
            return True
        except Exception as e:  # noqa: BLE001 - the next collection tries again
            logger.warning(f"Cannot read the age of {path}: {e}")
            return False

    def _delete(self, path: str) -> bool:
        try:
            self.storage.delete_file(path)
            return True
        except Exception as e:  # noqa: BLE001 - the next collection tries again
            logger.warning(f"Failed to delete {path}: {e}")
            return False


class _Run:
    """What one collection knows about the table: markers, intents and reachable files."""

    def __init__(self, collector: GarbageCollector, gc_start_ms: float, inflight_timeout_ms: int):
        self.collector = collector
        self.storage = collector.storage
        self.gc_start_ms = gc_start_ms
        self.inflight_timeout_ms = inflight_timeout_ms
        self.resolve = self.storage.path_resolver()
        self.reachable = Reachability(collector.file_manager)
        self.protection = Protection()
        self.table_uuid: Optional[str] = None
        self._read_markers()

    def _read_markers(self) -> None:
        found = load_protection(self.storage, self.inflight_timeout_ms, self.gc_start_ms)
        self.protection.names |= found.names
        self.protection.paths |= found.paths | {self.resolve(path) for path in found.paths}

    def look_again(self) -> None:
        """Read the markers, and then the metadata if there is a newer version."""
        self._read_markers()
        self.reachable.add_current(self.same_table(self.collector.metadata_manager.refresh()))

    def same_table(self, metadata: Optional[TableMetadata]) -> TableMetadata:
        """`metadata`, if it still belongs to the table that this collection started on."""
        if metadata is None:
            raise GarbageCollectionAborted("Aborting GC: the table metadata has disappeared")
        if self.table_uuid is None:
            self.table_uuid = metadata.table_uuid
        if metadata.table_uuid != self.table_uuid:
            raise GarbageCollectionAborted("Aborting GC: the table was removed and created again meanwhile")
        return metadata

    def _kept(self, path: str) -> bool:
        """Whether `path`, or the file a symbolic link at `path` resolves to, is kept."""
        return any(
            name in self.reachable.data_files or self.protection.covers(name)
            for name in (path, self.resolve(path))
        )

    def delete_data_files(self, listing: List[Tuple[str, float]], cutoff_ms: float) -> int:
        """Delete the data files that nobody needs. Returns how many were deleted."""
        candidates = [path for path, mtime in listing if mtime * 1000 < cutoff_ms and not self._kept(path)]
        deleted = self._announce_and_delete(candidates, self._kept)
        if deleted:
            logger.info(f"Deleted {deleted} orphan file(s) under data")
        return deleted

    def delete_manifests(self, listing: List[Tuple[str, float]], cutoff_ms: float) -> int:
        """Delete the manifests and manifest lists that nobody needs."""
        candidates = [
            path for path, mtime in listing
            if mtime * 1000 < cutoff_ms and self.collector.is_manifest_candidate(path)
            and not self._kept_manifest(path)
        ]
        deleted = self._announce_and_delete(candidates, self._kept_manifest)
        if deleted:
            logger.info(f"Deleted {deleted} orphan manifest(s)")
        return deleted

    def _announce_and_delete(self, candidates: List[str], kept: Callable[[str], bool]) -> int:
        deleted = 0
        remaining, size = candidates, MAX_PATHS_PER_INTENT
        while remaining:
            batch = remaining[:size]
            window = DeletionWindow(Stopwatch.start(self.storage.known_clock_ms))
            try:
                intent = write_intent(
                    self.storage, {name for path in batch for name in (path, self.resolve(path))}
                )
            except Exception as e:
                if size > 1 and isinstance(e, OSError) and e.errno in STORAGE_FULL:
                    size = max(size // 10, 1)
                    continue
                raise GarbageCollectionAborted(
                    f"Aborting GC: cannot write a deletion intent under {INTENT_PATH}: {e}. "
                    f"{len(remaining)} or more orphan files were not deleted."
                ) from e
            try:
                self.look_again()
            except BaseException:
                self.collector._delete(intent)
                raise
            gone, settled = self._delete_within(window, [path for path in batch if not kept(path)])
            deleted += gone
            if settled:
                self.collector._delete(intent)
            remaining, size = remaining[size:], MAX_PATHS_PER_INTENT
        return deleted

    def _delete_within(self, window: DeletionWindow, paths: List[str]) -> Tuple[int, bool]:
        """Delete `paths` while `window` is open. Returns how many are gone, and whether no
        request can still be on its way."""
        if not paths:
            return 0, True
        self.storage.clock_ms()  # shows the window a pause of this host
        settled = True
        try:
            settled = self.storage.delete_files(paths, guard=window)
            return len(paths), settled
        except DeletionWindowClosed:
            return self._stop_deleting(paths)
        except Exception as e:  # noqa: BLE001 - one file must not keep the others
            settled = self._is_answered(e)
            logger.warning(f"Could not delete {len(paths)} files at once, deleting one by one: {e}")
        gone = 0
        for path in paths:
            try:
                settled = self.storage.delete_files([path], guard=window) and settled
                gone += 1
            except DeletionWindowClosed:
                return self._stop_deleting(paths)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"Failed to delete orphan {path}: {e}")
                settled = settled and self._is_answered(e)
        return gone, settled

    def _is_answered(self, error: Exception) -> bool:
        return self.storage.atomic_write_failures or is_permanent_s3_error(error)

    def _stop_deleting(self, paths: List[str]) -> Tuple[int, bool]:
        logger.warning("This collection was suspended or takes too long; the next one deletes the other files")
        return len(self.storage.missing_files(paths)), self.storage.atomic_write_failures

    def remove_expired_intents(self) -> None:
        """Remove the intents of collections that were killed (#109)."""
        for path, mtime in self.collector._list(INTENT_PATH):
            if mtime * 1000 < self.gc_start_ms - INTENT_LIFETIME_SECONDS * 1000:
                self.collector._delete(path)

    def _kept_manifest(self, path: str) -> bool:
        return any(
            name in self.reachable.manifests or name in self.reachable.manifest_lists or self.protection.covers(name)
            for name in (path, self.resolve(path))
        )

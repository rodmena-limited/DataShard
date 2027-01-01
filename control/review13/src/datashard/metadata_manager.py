"""
Table metadata persistence and the commit protocol (#86).

Layout (Iceberg v2, readable by DuckDB / pyiceberg / Spark / Trino):

    <table>/metadata/v{N}.metadata.json   the commit point: created exclusively
    <table>/metadata/version-hint.text    "N" - a pointer readers start from
    <table>/metadata/snap-*.avro          manifest lists
    <table>/metadata/*-m0.avro            manifests
    <table>/data/                         parquet files

A commit is the exclusive creation of v{N+1}.metadata.json: S3 If-None-Match:*,
local temp+fsync+os.link. Two committers racing for N+1 cannot both succeed, so
the version number is the commit identity; the lock is only a contention reducer.
The hint is written afterwards with only-if-greater semantics and healed by readers
that find a newer version (version_hint.py).
"""

import json
import threading
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, TypeVar

from .commit_outcome import CommitOutcome, publish_version
from .data_structures import HistoryEntry, Snapshot, TableMetadata
from .elapsed import Stopwatch
from .exceptions import (
    AmbiguousCommitError,
    AmbiguousMetadataError,
    ConcurrentModificationException,
    LegacyLayoutError,
    SchemaMismatchError,
    TableExistsError,
)
from .fork_safety import reset_after_fork
from .logging_config import get_logger
from .metadata_serde import dict_to_metadata, is_legacy_document, metadata_to_dict
from .table_lock import run_locked
from .table_paths import location_uri
from .version_hint import (
    _METADATA_FILE_RE,
    DEFAULT_PREVIOUS_VERSIONS_MAX,
    PREVIOUS_VERSIONS_MAX_PROPERTY,
    TABLE_LOCK_PATH,
    _VersionHintMixin,
    metadata_file_name,
    previous_versions_max,
)

if TYPE_CHECKING:
    from .storage_backend import StorageBackend

logger = get_logger(__name__)

T = TypeVar("T")

__all__ = [
    "MetadataManager",
    "AmbiguousCommitError",
    "AmbiguousMetadataError",
    "ConcurrentModificationException",
    "LegacyLayoutError",
    "SchemaMismatchError",
    "TableExistsError",
    "_METADATA_FILE_RE",
    "_VersionHintMixin",
]


class MetadataManager(_VersionHintMixin):
    """Manages table metadata persistence and updates"""

    HINT_PATH = "metadata/version-hint.text"

    PREVIOUS_VERSIONS_MAX_PROPERTY = PREVIOUS_VERSIONS_MAX_PROPERTY
    DEFAULT_PREVIOUS_VERSIONS_MAX = DEFAULT_PREVIOUS_VERSIONS_MAX

    # Every commit rewrites the WHOLE metadata document, and that document lists every
    # snapshot - so a table's total metadata bytes grow with the SQUARE of its commit
    # count. One production lake reached 3.47 GB of metadata carrying 9.5 MB of data
    # (365:1) at 3,027 single-row commits, with nothing in the library saying so (#94).
    # The warning fires on the document actually written, which is the cost as it is
    # paid, and then only once per doubling so a busy table is not spammed.
    METADATA_WARN_BYTES_PROPERTY = "datashard.metadata.warn-bytes"
    DEFAULT_METADATA_WARN_BYTES = 1 << 20  # 1 MiB

    def __init__(self, table_path: str, storage: "StorageBackend"):
        self.table_path = table_path
        self.storage = storage
        self.metadata_path = "metadata"  # Relative to table_path
        self.current_version = 0
        # Guards current_version. No I/O happens while it is held.
        self._lock = threading.RLock()
        # One thread at a time commits through this object. Readers do not take this lock.
        self._commit_lock = threading.RLock()
        # The thread that holds the table lock through this object.
        self._committing_thread: Optional[int] = None
        # URI of the root this table is opened at (what foreign readers see, #87)
        self.location_uri = location_uri(storage, table_path)
        # Location recorded in the last metadata read: differs from location_uri
        # only for a moved table (paths under either resolve).
        self.recorded_location: Optional[str] = None
        self._warned_moved = False
        # Size of the metadata document at the last size warning (0 = never warned)
        self._warned_metadata_bytes = 0
        # Distributed lock (flock locally, CAS lease on S3): contention reducer
        # only - correctness rests on the exclusive create of v{N}.metadata.json.
        self.lock_provider = self.storage.create_lock(TABLE_LOCK_PATH, timeout=30.0)
        # Directories are created by initialize_table(), not here (#72).
        reset_after_fork(self)

    def _after_fork_in_child(self) -> None:
        self._lock = threading.RLock()
        self._commit_lock = threading.RLock()
        self._committing_thread = None

    def run_exclusively(self, action: Callable[[], T]) -> T:
        """Run `action` while this thread holds the table lock.

        Other threads that commit through this object wait for it. Readers do not.

        Raises:
            LockTimeoutError: the lock was not free in time; `action` did not run.
            TableLockInUse: called from inside another `action`.
        """
        def owned() -> T:
            try:
                self._committing_thread = threading.get_ident()
                return action()
            finally:
                self._committing_thread = None

        with self._commit_lock:
            return run_locked(self.lock_provider, owned)

    def _holds_table_lock(self) -> bool:
        return self._committing_thread == threading.get_ident() and self.lock_provider.is_held()

    # ------------------------------------------------------------ lifecycle

    def initialize_table(self, metadata: TableMetadata) -> TableMetadata:
        """Create v1.metadata.json exclusively; a racing creator loses loudly.

        Raises:
            TableExistsError: the table already has metadata.
            LegacyLayoutError: a pre-0.10 table lives here (migrate it instead).
            AmbiguousCommitError: the write failed and may still have been stored.
        """
        return self.run_exclusively(lambda: self._initialize_locked(metadata))

    def _initialize_locked(self, metadata: TableMetadata) -> TableMetadata:
        started = Stopwatch.start(self.storage.known_clock_ms)
        if self._current_version_info() is not None:  # raises LegacyLayoutError itself
            raise TableExistsError(
                f"Table at {self.table_path} is already initialized; refusing to overwrite its metadata"
            )
        for directory in (self.metadata_path, "data"):
            self.storage.makedirs(directory, exist_ok=True)

        metadata.location = self.location_uri
        if metadata.current_snapshot_id is None:
            metadata.current_snapshot_id = -1
        metadata.last_updated_ms = self.storage.now_ms()
        try:
            publish_version(self, 1, metadata, metadata, (None, None), started, CommitOutcome())
        except ConcurrentModificationException as e:
            raise TableExistsError(f"Table at {self.table_path} was concurrently initialized") from e
        self.current_version = 1
        self.recorded_location = metadata.location
        return metadata

    def refresh(self, probe: bool = True) -> Optional[TableMetadata]:
        """The current metadata, or None when no table exists here. If this object has read
        metadata before, its absence is an error (#124).

        Readers probe past the hint so a lagging hint never hides a committed
        version; probe=False (the write path) skips that round trip because a
        commit conflict reveals the same thing (see version_hint).
        """
        found = self.refresh_with_version(probe)
        return found[0] if found else None

    def refresh_with_version(self, probe: bool = True) -> Optional[Tuple[TableMetadata, int]]:
        """Like refresh(), with the version that was read.

        Raises:
            FileNotFoundError: this object has read metadata before, and now there is none.
        """
        info = self._current_version_info(probe=probe)
        if info is None:
            if self.current_version > 0:
                raise FileNotFoundError(
                    f"The metadata of the table {self.table_path} has disappeared. The table was removed, or "
                    f"its storage is not available at the moment."
                )
            return None
        metadata, version = self._read_version_or_newer(*info)
        self._saw_version(version)
        return metadata, version

    def _saw_version(self, version: int) -> None:
        """Threads can finish their reads in another order than the versions have."""
        with self._lock:
            self.current_version = max(self.current_version, version)

    def _read_version_or_newer(self, version: int, metadata_file: str) -> Tuple[TableMetadata, int]:
        """The metadata of `version`, or of the newest version if its file is gone.

        A reader that stalled can find the version it resolved already collected (#112).
        """
        for _ in range(5):
            try:
                return self._read_metadata_file(f"{self.metadata_path}/{metadata_file}"), version
            except FileNotFoundError:
                version = self._newest_version_after(version)
                metadata_file = metadata_file_name(version)
        return self._read_metadata_file(f"{self.metadata_path}/{metadata_file}"), version

    def commit(
        self,
        base_metadata: TableMetadata,
        new_metadata: TableMetadata,
        relocate: bool = False,
        outcome: Optional[CommitOutcome] = None,
    ) -> TableMetadata:
        """Commit `new_metadata` on top of `base_metadata` (optimistic concurrency).

        1. Lock (contention reducer), re-read the current version and validate the
           base against it - a stale base is a clean ConcurrentModificationException.
        2. Write v{N+1}.metadata.json EXCLUSIVELY - the commit point. A refused or failed
           write is settled by reading the version back (commit_outcome.py).
        3. Advance the hint (best effort, only-if-greater).

        `outcome` tells the caller what happened when this method raises: files written
        for the commit may be deleted only if it is not in doubt and not committed. With
        `outcome.lock_held` the caller runs inside run_exclusively().

        Raises:
            ConcurrentModificationException: clean conflict - safe to retry.
            AmbiguousCommitError: the write may still have landed. Callers must NOT delete
                data files; a retry could otherwise duplicate the commit.
            LockTimeoutError: the lock was not free in time; nothing was written.
        """
        settled = outcome if outcome is not None else CommitOutcome()

        def locked() -> TableMetadata:
            return self._commit_locked(base_metadata, new_metadata, relocate, settled)

        return locked() if settled.lock_held else self.run_exclusively(locked)

    def _commit_locked(
        self, base_metadata: TableMetadata, new_metadata: TableMetadata, relocate: bool, outcome: CommitOutcome
    ) -> TableMetadata:
        started = Stopwatch.start(self.storage.known_clock_ms)
        current, version, hint_state = self._read_current_for_commit()
        if current is None or version is None:
            raise RuntimeError(f"Cannot commit: table {self.table_path} has no metadata")
        if current.table_uuid != base_metadata.table_uuid:
            raise ValueError("Table UUID mismatch - concurrent modification detected")
        for field in ("current_snapshot_id", "last_updated_ms"):
            expected, found = getattr(base_metadata, field), getattr(current, field)
            if expected != found:
                self._heal_after_conflict(version)
                raise ConcurrentModificationException(
                    f"Cannot commit metadata: concurrent modification detected. Expected "
                    f"{field}: {expected}, but found: {found}"
                )

        if not relocate:
            new_metadata.location = current.location  # writers never mix prefixes (#87)
        new_metadata.last_updated_ms = self.storage.now_ms()
        if new_metadata.last_updated_ms <= base_metadata.last_updated_ms:
            new_metadata.last_updated_ms = base_metadata.last_updated_ms + 1
        next_version = version + 1
        self._append_metadata_log(new_metadata, base_metadata, metadata_file_name(version))
        try:
            publish_version(self, next_version, new_metadata, current, hint_state, started, outcome)
        except ConcurrentModificationException:
            self._heal_after_conflict(version)
            raise
        self._saw_version(next_version)
        return new_metadata

    # ------------------------------------------------------------ helpers

    def _heal_after_conflict(self, version: int) -> None:
        """Move the hint to the latest version, so that a retry starts from it.

        A conflict means that another writer has committed, or that the hint lags behind a
        durable commit. A retry with a stale hint would meet the same conflict again.
        """
        try:
            self.heal_hint(version)
        except Exception as e:  # noqa: BLE001 - the conflict is what the caller handles
            logger.warning(f"Could not look for versions after {version}: {e}")

    def _append_metadata_log(
        self, new_metadata: TableMetadata, base_metadata: TableMetadata, previous_metadata_file: str
    ) -> None:
        """Record the superseded metadata file (Iceberg's metadata-log), trimmed to
        write.metadata.previous-versions-max entries (oldest first)."""
        entry_path = f"{self.metadata_path}/{previous_metadata_file}"
        log = [e for e in new_metadata.metadata_log if isinstance(e, dict) and e.get("metadata-file")]
        if log and log[-1].get("metadata-file") == entry_path:
            new_metadata.metadata_log = log
            return
        log.append({"timestamp-ms": base_metadata.last_updated_ms, "metadata-file": entry_path})
        max_entries = previous_versions_max(new_metadata.properties)
        if max_entries >= 1 and len(log) > max_entries:
            log = log[-max_entries:]
        new_metadata.metadata_log = log

    def _read_current_for_commit(
        self,
    ) -> Tuple[Optional[TableMetadata], Optional[int], Optional[Tuple[Optional[int], Optional[str]]]]:
        """(current metadata, its version, the hint's (version, etag) as just read).

        The hint is read ONCE per commit - with its ETag on CAS backends, so the
        post-commit hint advance is a conditional PUT needing no second read - and
        without probing ahead: a lagging hint surfaces as a conflict at the commit
        point, which heals it (#86).
        """
        hint_state: Optional[Tuple[Optional[int], Optional[str]]] = None
        hinted: Optional[int] = None
        try:
            if self.storage.supports_cas:
                raw, etag = self.storage.read_file_with_etag(self.HINT_PATH)
                hinted = self._parse_hint_content(raw)
                hint_state = (hinted, etag)
            else:
                hinted = self._parse_hint_content(self.storage.read_file(self.HINT_PATH))
                hint_state = (hinted, None)
        except FileNotFoundError:
            hint_state = (None, None)
        if hinted is None or self._is_reserved(hinted):
            info = self._current_version_info(probe=False)
            if info is None:
                return None, None, None
            version, metadata_file = info
            hint_state = None  # the hint was rewritten while resolving; do not reuse it
        else:
            version, metadata_file = hinted, metadata_file_name(hinted)
        metadata, version = self._read_version_or_newer(version, metadata_file)
        return metadata, version, hint_state

    # ------------------------------------------------------------ snapshots

    def get_snapshot_by_id(self, snapshot_id: int) -> Optional[Snapshot]:
        metadata = self.refresh()
        if not metadata:
            return None
        return next((s for s in metadata.snapshots if s.snapshot_id == snapshot_id), None)

    def get_current_snapshot(self) -> Optional[Snapshot]:
        metadata = self.refresh()
        if not metadata or metadata.current_snapshot_id is None:
            return None
        return next((s for s in metadata.snapshots if s.snapshot_id == metadata.current_snapshot_id), None)

    def get_all_snapshots(self) -> List[Snapshot]:
        metadata = self.refresh()
        return metadata.snapshots if metadata else []

    def get_snapshot_history(self) -> List[HistoryEntry]:
        metadata = self.refresh()
        return metadata.snapshot_log if metadata else []

    # ------------------------------------------------------------ file I/O

    def encode_metadata(self, metadata: TableMetadata) -> bytes:
        """The bytes of a metadata version, with the size warning that belongs to them."""
        content = json.dumps(self._metadata_to_dict(metadata), indent=2).encode("utf-8")
        self._warn_if_metadata_is_expensive(content, metadata)
        return content

    def _warn_if_metadata_is_expensive(self, content: bytes, metadata: TableMetadata) -> None:
        """Say out loud what a large metadata document costs, and how to stop paying it.

        Silent until the document passes datashard.metadata.warn-bytes (1 MiB by
        default; 0 disables), then again only when it has DOUBLED, so a table that
        commits every few seconds gets a handful of lines rather than a flood.
        """
        raw = metadata.properties.get(self.METADATA_WARN_BYTES_PROPERTY)
        try:
            threshold = int(raw) if raw is not None else self.DEFAULT_METADATA_WARN_BYTES
        except (TypeError, ValueError):
            threshold = self.DEFAULT_METADATA_WARN_BYTES
        size = len(content)
        if threshold <= 0 or size < threshold or size < self._warned_metadata_bytes * 2:
            return
        self._warned_metadata_bytes = size
        readable = (
            f"{size / (1 << 20):.1f} MiB" if size >= (1 << 20) else f"{size / 1024:.0f} KiB"
        )
        logger.warning(
            f"{self.table_path}: the table metadata document is now {readable} across "
            f"{len(metadata.snapshots)} snapshots, and EVERY commit writes a fresh copy of it - so the "
            f"metadata this table accumulates grows with the SQUARE of the number of commits. "
            f"Batch rows into one transaction (`with table.new_transaction() as tx: tx.append_data(...)`) "
            f"instead of one commit per row, and run "
            f"`table.expire_snapshots(retain_last=N)` then `table.garbage_collect()` to prune the chain "
            f"and reclaim the superseded files. Set the {self.METADATA_WARN_BYTES_PROPERTY!r} table "
            f"property to change or silence this threshold."
        )

    def _write_metadata_file(self, path: str, metadata: TableMetadata) -> None:
        """Unconditional write (tests / tooling); commits use the exclusive form."""
        self.storage.write_json(path, self._metadata_to_dict(metadata))

    def _read_metadata_file(self, path: str) -> TableMetadata:
        try:
            doc = self.storage.read_json(path)
        except ValueError as e:
            raise ValueError(
                f"{self.table_path}/{path} is damaged: {e}. Restore this file from a backup, or see "
                f"'A damaged metadata version' in docs/operating.rst"
            ) from e
        if is_legacy_document(doc):
            self._raise_legacy(f"snake_case document {path}")
        metadata = self._dict_to_metadata(doc)
        if metadata.location != self.location_uri:
            self.recorded_location = metadata.location
            if not self._warned_moved:
                self._warned_moved = True
                logger.warning(
                    f"Table {self.table_path} records location {metadata.location} but is opened at "
                    f"{self.location_uri}. datashard resolves both; foreign readers need "
                    f"allow_moved_paths (DuckDB) until 'datashard relocate' rewrites the metadata."
                )
        else:
            self.recorded_location = metadata.location
        return metadata

    def _metadata_to_dict(self, metadata: TableMetadata) -> Dict[str, Any]:
        return metadata_to_dict(metadata)

    def _dict_to_metadata(self, metadata_dict: Dict[str, Any]) -> TableMetadata:
        return dict_to_metadata(metadata_dict, actual_location=self.location_uri)

    def known_locations(self) -> List[Optional[str]]:
        """URIs paths in manifests may be relative to (recorded and actual root)."""
        return [self.recorded_location, self.location_uri]

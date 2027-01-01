"""
ACID transaction implementation for the Python Iceberg implementation
"""

import copy
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set

from .attempt_files import AttemptFiles
from .caller_files import _CallerFilesMixin
from .commit_outcome import COMMITTED, IN_DOUBT, PREPARING, CommitOutcome
from .data_structures import (
    DataFile,
    Schema,
    TableMetadata,
)
from .elapsed import Stopwatch
from .file_manager import FileManager
from .fork_safety import reset_after_fork
from .inflight_markers import _INFLIGHT_PATH, _InflightMixin  # noqa: F401 - re-exported
from .logging_config import get_logger
from .metadata_manager import (
    AmbiguousCommitError,
    ConcurrentModificationException,
    MetadataManager,
)
from .schema_adoption import adopt_schema_mutator, with_adopted_schema
from .snapshot_manager import SnapshotManager
from .transaction_append import _AppendMixin
from .transaction_commit import _CommitOpsMixin

logger = get_logger(__name__)

_BUSY = "A commit() or rollback() of this transaction is running, and its result decides what happens to it"

MAX_COMMIT_ATTEMPTS = 50


@dataclass
class _Plan:
    """Queued operations of one transaction, partitioned for commit."""

    append_files: List[DataFile] = field(default_factory=list)
    deleted_paths: Set[str] = field(default_factory=set)
    expire_cutoff: Optional[int] = None
    retain_last: Optional[int] = None
    properties: Dict[str, Optional[str]] = field(default_factory=dict)
    compact: bool = False
    replace: bool = False


class Transaction(_InflightMixin, _CallerFilesMixin, _AppendMixin, _CommitOpsMixin):
    """Represents a database transaction with ACID properties"""

    def __init__(
        self,
        metadata_manager: MetadataManager,
        snapshot_manager: SnapshotManager,
        file_manager: FileManager,
    ):
        self.metadata_manager = metadata_manager
        self.snapshot_manager = snapshot_manager
        self.file_manager = file_manager
        self.table_path = metadata_manager.table_path

        # Transaction state
        self._is_active = False
        self._is_committed = False
        self._is_rolled_back = False

        # Operations queue
        self._operations: List[Dict[str, Any]] = []
        # True after commit() when a NEW snapshot was created (metadata-only
        # commits and no-op compactions leave it False).
        self.did_commit_snapshot = False

        # Track files written during transaction for cleanup on rollback
        self._written_files: List[str] = []
        # GC-protection markers written for those files
        self._inflight_markers: List[str] = []
        # Table-relative paths protected by a marker, and when each marker was written
        self._marked_paths: Dict[str, Stopwatch] = {}
        # Manifests / manifest lists written by the CURRENT commit attempt: a lost
        # OCC race means they were never referenced, so the retry removes them
        # instead of leaving one orphan pair per attempt for GC (#74).
        self._attempt_files: List[str] = []
        # The table schema is read once per transaction (no schema evolution): every
        # append_* used to re-read the metadata - 2-4 S3 round trips each (#67).
        self._schema_cache: Optional[Schema] = None
        self._schema_cache_set = False
        # Metadata read while resolving the schema doubles as the first commit
        # attempt's OCC base; a stale base just retries with a fresh read (#67).
        self._base_metadata_cache: Optional[TableMetadata] = None
        # Files given to append_files(), and the manifests known not to name them (#118)
        self._caller_paths: Set[str] = set()
        self._manifests_without_caller_paths: Set[str] = set()
        # Schema a schema-less table adopts with this transaction's first append
        self._adopted_schema: Optional[Schema] = None
        # What became of the current commit attempt (#107)
        self._outcome = CommitOutcome()
        # {"by": token} while a commit() or rollback() runs
        self._ending: Dict[str, object] = {}

        self._lock = threading.RLock()
        reset_after_fork(self)

    def _after_fork_in_child(self) -> None:
        """End the child's copy without touching the files, which are the parent's (#116)."""
        self._lock = threading.RLock()
        self._ending = {}
        if self.is_active():
            self._is_active = False
            self._is_rolled_back = True
            self._written_files, self._attempt_files, self._inflight_markers = [], [], []

    def begin(self) -> "Transaction":
        """Start a new transaction"""
        with self._lock:
            if self._is_active:
                raise RuntimeError("Transaction already active")

            self._is_active = True
            self._is_committed = False
            self._is_rolled_back = False
            # Reset ALL per-transaction state. Leaving _operations populated
            # would silently re-apply a previous transaction's operations when
            # a Transaction object is reused.
            self._operations = []
            self._written_files = []
            self._inflight_markers = []
            self._marked_paths = {}
            self._attempt_files = []
            self._outcome = CommitOutcome()
            self._ending = {}
            self._caller_paths = set()
            self._manifests_without_caller_paths = set()
            self._schema_cache = None
            self._schema_cache_set = False
            self._base_metadata_cache = None
            self._adopted_schema = None

            return self

    def is_active(self) -> bool:
        """Check if transaction is active"""
        return self._is_active and not self._is_committed and not self._is_rolled_back

    def _require_active(self) -> None:
        if not self.is_active():
            raise RuntimeError("Transaction is not active")

    def _require_open(self) -> None:
        """Raise unless operations can still be added."""
        self._require_active()
        if self._ending:
            raise RuntimeError(_BUSY)

    def _queue(self, operation: Dict[str, Any]) -> "Transaction":
        with self._lock:
            self._require_open()
            self._operations.append(operation)
        return self

    def _start_ending(self, token: object) -> None:
        """Reserve the transaction for one commit() or rollback(). A signal handler or another
        thread that calls one of them meanwhile would change what the first one reports."""
        if self._ending.setdefault("by", token) is not token:
            raise RuntimeError(_BUSY)

    def _stop_ending(self, token: object) -> None:
        if self._ending.get("by") is token:
            del self._ending["by"]

    def delete_files(self, file_paths: List[str]) -> "Transaction":
        """Queue files to delete from the table"""
        return self._queue({"type": "delete_files", "file_paths": file_paths})

    def overwrite_by_filter(self, filter_func: Callable[[Any], bool]) -> "Transaction":
        """NOT IMPLEMENTED - raises instead of silently doing nothing.

        Earlier versions queued this operation, committed "successfully", and
        changed nothing. An overwrite API that reports success without
        overwriting is a data-integrity hazard, so until row-level overwrite is
        actually implemented this raises loudly.
        """
        raise NotImplementedError(
            "overwrite_by_filter is not implemented. Use delete_files() + append_data() "
            "to replace whole files. (Previous versions accepted this call and silently "
            "did nothing.)"
        )

    def expire_snapshots(
        self, older_than_ms: Optional[int] = None, retain_last: Optional[int] = None
    ) -> "Transaction":
        """Queue snapshot expiration, applied at commit.

        Snapshots with timestamp_ms below `older_than_ms` are removed, except the
        `retain_last` most recent ones and the current snapshot, which are always
        kept. At least one criterion is required. Physical file cleanup is done by
        garbage_collect() once the snapshots are unreachable."""
        self._require_open()
        if older_than_ms is None and retain_last is None:
            raise ValueError("expire_snapshots needs older_than_ms and/or retain_last")
        if retain_last is not None and retain_last < 1:
            raise ValueError("retain_last must be >= 1")

        return self._queue({
            "type": "expire_snapshots", "older_than_ms": older_than_ms, "retain_last": retain_last,
        })

    def set_properties(self, properties: Dict[str, Optional[str]]) -> "Transaction":
        """Queue table-property changes (value None removes a property). Properties
        drive retention and compaction policies - e.g. write.metadata.previous-versions-max,
        datashard.manifest.compaction-threshold, datashard.snapshot.retention-count (#68)."""
        self._require_open()
        for k, v in properties.items():
            if not isinstance(k, str) or not k:
                raise ValueError(f"property names must be non-empty strings, got {k!r}")
            if v is not None and not isinstance(v, str):
                raise ValueError(f"property values must be strings or None, got {v!r} for {k}")
        return self._queue({"type": "set_properties", "properties": dict(properties)})

    def mark_replace(self) -> "Transaction":
        """Label this commit's snapshot `replace` rather than `append`.

        A data-file rewrite adds and removes files without changing the table's rows, and
        Iceberg readers treat that differently from an append - a consumer following the
        snapshot log must be able to tell "these rows are new" from "these rows moved".
        """
        return self._queue({"type": "mark_replace"})

    def compact_manifests(self) -> "Transaction":
        """Queue a rewrite of the active manifests into one (no-op below 2 manifests)."""
        return self._queue({"type": "compact_manifests"})

    def _plan_operations(self) -> _Plan:
        plan = _Plan()
        for operation in self._operations:
            kind = operation["type"]
            if kind == "append_files":
                plan.append_files.extend(operation["files"])
            elif kind == "delete_files":
                plan.deleted_paths.update(operation["file_paths"])
            elif kind == "expire_snapshots":
                cutoff = operation.get("older_than_ms")
                if cutoff is not None:
                    cutoff = int(cutoff)
                    plan.expire_cutoff = cutoff if plan.expire_cutoff is None else max(plan.expire_cutoff, cutoff)
                keep = operation.get("retain_last")
                if keep is not None:
                    plan.retain_last = int(keep) if plan.retain_last is None else min(plan.retain_last, int(keep))
            elif kind == "set_properties":
                plan.properties.update(operation["properties"])
            elif kind == "compact_manifests":
                plan.compact = True
            elif kind == "mark_replace":
                plan.replace = True
            else:
                raise RuntimeError(f"Unknown queued operation type {kind!r}")
        return plan

    def commit(self) -> bool:
        """Commit the transaction with ACID properties using Optimistic Concurrency Control.

        - A conflict (ConcurrentModificationException) is retried with backoff on a fresh
          base; nothing of the lost attempt is referenced.
        - AmbiguousCommitError: the commit may have succeeded. The files are kept, because
          a durable snapshot may reference them; garbage collection removes true orphans.
        - Any other exception, including an interrupt, ends the transaction by what really
          happened: committed files stay, files of a commit that did not happen go (#107).

        Every exception raised here carries `commit_outcome`: `committed`, `not_committed`
        or `unknown`.

        Raises:
            RuntimeError: the transaction is not active, or another call of commit() or
                rollback() is running, which then decides what happens to it.
        """
        self._require_active()
        token = object()
        try:
            self._start_ending(token)
            self._require_active()
            with self._lock:
                if not self._operations:
                    # Empty transaction: nothing to persist - do NOT create a snapshot.
                    self._finish_committed()
                    return True
            return self._commit_with_retries()
        except BaseException as e:
            if self._ending.get("by") is token:
                if isinstance(e, AmbiguousCommitError) and self._outcome.state == PREPARING:
                    self._outcome.state = IN_DOUBT
                reported = self._outcome.reported
                self._end_by_outcome()
                e.commit_outcome = reported  # type: ignore[attr-defined]
            raise
        finally:
            self._stop_ending(token)

    def _commit_with_retries(self) -> bool:
        for attempt in range(1, MAX_COMMIT_ATTEMPTS + 1):
            try:
                with self._lock:
                    self._outcome = CommitOutcome()
                    self._commit_once(first=attempt == 1)
                    self._finish_committed()
                return True
            except ConcurrentModificationException:
                # Nothing this attempt wrote is referenced by any snapshot. Drop its
                # manifests now rather than leaving a pair of orphans per retry (#74).
                self._discard_attempt_files()
                if attempt == MAX_COMMIT_ATTEMPTS:
                    raise
            delay = min(0.010 * (2 ** attempt), 2.0)
            time.sleep(delay + random.uniform(0, delay * 0.5))
        raise AssertionError("unreachable")

    def _commit_once(self, first: bool) -> None:
        """One attempt: build on the current metadata and pass the commit point."""
        # The first attempt reuses the metadata this transaction read while resolving the
        # schema; a stale base fails the OCC check and the retry reads a fresh one (#67).
        base_metadata = self._base_metadata_cache if first else None
        if base_metadata is None:
            base_metadata = self.metadata_manager.refresh()
        self._base_metadata_cache = None
        if base_metadata is None:
            raise RuntimeError("No current metadata - table is not initialized")

        plan = self._plan_operations()
        new_files = [data_file.file_path for data_file in plan.append_files]
        self._outcome.files = AttemptFiles(self, new_files, lambda: self._attempt_files)
        mutators: List[Callable[[TableMetadata], None]] = []
        if plan.expire_cutoff is not None or plan.retain_last is not None:
            mutators.append(self._make_expire_mutator(plan.expire_cutoff, plan.retain_last))
        if plan.properties:
            mutators.append(self._make_properties_mutator(plan.properties))
        if self._adopted_schema is not None and plan.append_files:
            base_metadata = with_adopted_schema(base_metadata, self._adopted_schema)
            mutators.append(adopt_schema_mutator(self._adopted_schema))
        mutator = self._chain_mutators(mutators)

        committed = False
        self._claim_old_files(new_files)
        if plan.append_files or plan.deleted_paths or plan.compact:
            committed = self._commit_file_ops(
                base_metadata, plan.append_files, plan.deleted_paths, mutator,
                compact=plan.compact, replace=plan.replace,
            )
        if not committed and mutator is not None:
            # Metadata-only transaction (expire / properties): commit the
            # metadata change directly without fabricating a snapshot.
            new_metadata = copy.deepcopy(base_metadata)
            mutator(new_metadata)
            self.metadata_manager.commit(base_metadata, new_metadata, outcome=self._outcome)
        self.did_commit_snapshot = committed

    def _end_by_outcome(self) -> bool:
        """End the transaction: what was committed stays, what was not is removed."""
        self._outcome.files = None
        if self._outcome.state == COMMITTED:
            self._finish_committed()
            return False
        return self._rollback(delete_files=self._outcome.state != IN_DOUBT)

    def _finish_committed(self) -> None:
        """Mark the transaction committed. Infallible by design (only local
        state changes and best-effort marker cleanup) - runs after the commit
        point, where an exception must never cascade into a rollback."""
        self._is_active = False
        self._is_committed = True
        self._outcome.files = None

        # Best-effort removal of GC-protection markers; a leftover marker only
        # extends protection and is swept by GC after the abandonment window.
        self._delete_markers()
        self._written_files = []
        self._attempt_files = []
        self._marked_paths = {}

    def rollback(self) -> bool:
        """Rollback the transaction. Returns False when there is nothing to roll back.

        Raises:
            RuntimeError: a commit() of this transaction is running, in another thread or
                below a signal handler. Its result tells whether the files were committed.
        """
        if not self.is_active():
            return False
        token = object()
        try:
            self._start_ending(token)
            with self._lock:
                return self.is_active() and self._end_by_outcome()
        finally:
            self._stop_ending(token)

    def _rollback(self, delete_files: bool = True) -> bool:
        """Internal method to perform rollback.

        Args:
            delete_files: When True (the commit did not happen), files written by
                this transaction are deleted. When False (the outcome is unknown),
                files AND their protection markers are kept - a durable snapshot
                may reference them; GC handles true orphans.
        """
        self._is_active = False
        self._is_rolled_back = True

        if not delete_files:
            logger.warning(
                "Transaction outcome ambiguous: keeping %d written file(s) - the commit "
                "may be durable. Orphans (if any) will be garbage-collected.",
                len(self._written_files),
            )
            return True

        # Clean up files written during this transaction (best-effort)
        for file_path in self._written_files:
            try:
                if self.file_manager.storage.exists(file_path):
                    self.file_manager.storage.delete_file(file_path)
            except Exception as e:
                logger.warning(f"Failed to clean up file {file_path} during rollback: {e}")

        self._discard_attempt_files()
        self._delete_markers()

        self._written_files = []
        self._marked_paths = {}

        return True

    def _discard_attempt_files(self) -> None:
        """Best-effort removal of manifests written by a commit attempt that lost its race."""
        if self._attempt_files:
            try:
                self.file_manager.storage.delete_files(list(self._attempt_files))
            except Exception as e:
                logger.debug(f"Could not remove attempt manifests (GC will): {e}")
        self._attempt_files = []

    def __enter__(self) -> "Transaction":
        """Context manager entry"""
        return self.begin()

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Commit, or roll back after an error. An error leaves with a `commit_outcome`."""
        try:
            if exc_type is None:
                if self.is_active():
                    self.commit()
                return
            try:
                self.rollback()
            except RuntimeError as e:
                logger.warning(f"The transaction is not rolled back: {e}")
        except BaseException as e:
            self._add_outcome(e)
            raise
        self._add_outcome(exc_val)

    def _add_outcome(self, error: Optional[BaseException]) -> None:
        if error is not None and not hasattr(error, "commit_outcome"):
            running = self.is_active() and bool(self._ending)
            error.commit_outcome = "unknown" if running else self._outcome.reported  # type: ignore[attr-defined]


def __getattr__(name: str) -> Any:
    """`Table` moved to datashard.table and TransactionManager to transaction_manager
    (#71, #86); both stay importable from here."""
    if name == "Table":
        from .table import Table

        return Table
    if name == "TransactionManager":
        from .transaction_manager import TransactionManager

        return TransactionManager
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

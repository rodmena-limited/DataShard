"""
Outcome of a commit attempt (#107).

The exclusive create of v{N}.metadata.json is the commit point, and its answer can be
lost. The metadata document holds a random snapshot id, so reading the version back
shows whether the stored document is the one this attempt wrote.

A process can also be suspended in an attempt, for hours. Other writers and garbage
collection go on meanwhile, so an attempt that took long checks more before it reports
a commit.
"""

import json
import time
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, List, Optional, Tuple, Union

from .elapsed import Stopwatch
from .exceptions import AmbiguousCommitError, ConcurrentModificationException
from .logging_config import get_logger
from .storage_backend import CASConflictError
from .version_hint import metadata_file_name, previous_versions_max

if TYPE_CHECKING:
    from .attempt_files import AttemptFiles
    from .data_structures import Snapshot, TableMetadata
    from .metadata_manager import MetadataManager

logger = get_logger(__name__)

PREPARING = "preparing"
IN_DOUBT = "in_doubt"
COMMITTED = "committed"
LOST = "lost"

MAX_CREATE_ATTEMPTS = 3
# Garbage collection needs at least this long to delete a version that another writer
# committed. After a shorter attempt, a create that succeeded was the first one.
STALL_SECONDS = 300.0

# What a commit of rows changes in the metadata document.
_FIELDS_OF_ROWS = frozenset({
    "snapshots", "snapshot-log", "current-snapshot-id", "refs", "last-sequence-number", "last-updated-ms",
    "metadata-log",
})

_REPORTED = {
    PREPARING: "not_committed",
    LOST: "not_committed",
    IN_DOUBT: "unknown",
    COMMITTED: "committed",
}


@dataclass
class CommitOutcome:
    """State of one commit attempt. Its files may be deleted only in PREPARING or LOST.

    With `lock_held` the caller holds the table lock for the whole attempt.
    """

    state: str = PREPARING
    files: Optional["AttemptFiles"] = None
    lock_held: bool = False

    @property
    def reported(self) -> str:
        """`committed`, `not_committed` or `unknown`, as attached to a raised exception."""
        return _REPORTED[self.state]


class _Attempt:
    def __init__(
        self,
        manager: "MetadataManager",
        version: int,
        metadata: "TableMetadata",
        base: "TableMetadata",
        hint_state: Optional[Tuple[Optional[int], Optional[str]]],
        started: Stopwatch,
        outcome: CommitOutcome,
        advance_hint: bool,
    ):
        self.manager = manager
        self.storage = manager.storage
        self.version = version
        self.metadata = metadata
        self.base = base
        self.hint_state = hint_state
        self.started = started
        self.outcome = outcome
        self.advance_hint = advance_hint
        self.path = self.path_of(version)
        self.content = manager.encode_metadata(metadata)
        # Path and content of the version that reverts this one, and the changes of this one
        # that it keeps. Set before it is created.
        self.undone: Optional[Tuple[str, bytes]] = None
        self.kept_changes: List[str] = []

    def path_of(self, version: int) -> str:
        return f"{self.manager.metadata_path}/{metadata_file_name(version)}"

    def lose(self, reason: str) -> ConcurrentModificationException:
        self.outcome.state = LOST
        return ConcurrentModificationException(reason)

    def create(self) -> None:
        """Store the document, or find out who did. Returns only when it is stored."""
        from .s3_consistency import is_permanent_s3_error

        for attempt in range(1, MAX_CREATE_ATTEMPTS + 1):
            error: Exception
            try:
                self.storage.create_exclusive(self.path, self.content)
                return
            except Exception as e:  # noqa: BLE001 - classified by what is stored
                error = e
            conflict = isinstance(error, CASConflictError)
            stored = self.read_back(error)
            if stored == self.content:
                if not conflict:
                    self.make_durable(error)
                logger.warning(
                    f"{self.manager.table_path}: version {self.version} is stored although its write "
                    f"reported {type(error).__name__}; the commit is complete"
                )
                return
            if stored is not None:
                raise self.lose(f"Version {self.version} was committed by another writer") from error
            if self.storage.atomic_write_failures or (attempt == 1 and is_permanent_s3_error(error)):
                if conflict:
                    raise self.lose(f"Version {self.version} is being written by another writer") from error
                if self.is_superseded():
                    return
                self.outcome.state = LOST
                raise error
            time.sleep(0.2 * attempt)
        raise AmbiguousCommitError(
            f"Version {self.version} is not stored after {MAX_CREATE_ATTEMPTS} writes that failed "
            f"({type(error).__name__}: {error}); a delayed write can still store it"
        ) from error

    def make_durable(self, cause: Exception) -> None:
        """Repeat the last step of a create that stored the version and then raised `cause`."""
        try:
            if self.storage.atomic_write_failures and isinstance(cause, OSError):
                raise cause
            self.storage.sync_parent(self.path)
        except OSError as e:
            raise AmbiguousCommitError(
                f"Version {self.version} is stored, but the storage failed to make it durable: {e}"
            ) from e

    def read_back(self, cause: BaseException) -> Optional[bytes]:
        try:
            return self.storage.read_file(self.path)
        except FileNotFoundError:
            return None
        except Exception as e:
            raise AmbiguousCommitError(
                f"The write of version {self.version} failed ({type(cause).__name__}: {cause}) and the "
                f"version cannot be read back: {e}"
            ) from e

    def is_superseded(self) -> bool:
        """Whether the version, which is missing, was this commit and has been collected since.
        False if it was never stored.

        Garbage collection deletes only versions that a newer one has replaced, and needs at
        least STALL_SECONDS for that.

        Raises:
            ConcurrentModificationException: another writer had committed the version.
            AmbiguousCommitError: the newest version does not show who did.
        """
        try:
            head = self.newest_version()
        except AmbiguousCommitError:
            if self.started.seconds() <= STALL_SECONDS:
                return False
            raise
        if head == self.version:
            return False
        try:
            current, head = self.manager._read_version_or_newer(head, metadata_file_name(head))
        except Exception as e:
            raise AmbiguousCommitError(
                f"Version {self.version} is missing, and version {head} cannot be read: {e}"
            ) from e
        own = self.is_named_in(current)
        if own is None:
            raise AmbiguousCommitError(
                f"Version {self.version} is missing, and version {head} does not show who committed it"
            )
        if not own:
            raise self.lose(f"Version {self.version} was committed by another writer and deleted since")
        logger.warning(
            f"{self.manager.table_path}: version {self.version} was committed, and deleted after other writers "
            f"had built version {head} on it"
        )
        return True

    def settle(self) -> None:
        """Decide whether the stored document is a commit. Returns only if it is.

        The create also succeeds when garbage collection has deleted a version that another
        writer committed under this number, or files that this document names. Both need a
        long attempt. The newest version is read after the files were looked for, so it shows
        what has replaced them.
        """
        if self.is_reverted():
            raise self.reverted()
        files = self.outcome.files
        late = self.started.seconds() > STALL_SECONDS
        unprotected = files is not None and files.need_protection()
        if late or unprotected:
            gone = files.gone() if files is not None and unprotected else set()
            head = self.newest_version()
            current = self.check_owner(head, late) if head > self.version else None
            if files is not None and gone:
                if current is None or files.are_named(gone, current):
                    self.revert()
                elif not self.was_built_on(head):
                    raise AmbiguousCommitError(
                        f"Garbage collection deleted files of version {self.version}, and no snapshot names them "
                        f"any more. The versions up to {head} do not show that another commit replaced the rows"
                    )
        if self.advance_hint:
            hinted = self.manager._advance_hint(self.version, known=self.hint_state)
            if hinted is not None and hinted > self.version:
                self.check_owner(hinted, late)
        self.outcome.state = COMMITTED

    def newest_version(self) -> int:
        try:
            return self.manager._newest_version_after(self.version)
        except FileNotFoundError:
            return self.version
        except Exception as e:
            raise AmbiguousCommitError(
                f"The versions of the table cannot be listed, which would show whether version {self.version} "
                f"is a commit: {e}"
            ) from e

    def check_owner(self, head: int, late: bool) -> Optional["TableMetadata"]:
        """Ask the newer version `head` who committed this version. Returns the newest metadata,
        or None if that is this version or cannot be read.

        Without an answer it was this attempt, as long as garbage collection cannot have
        deleted a version with this number: in a short attempt, and while the version is
        among the previous ones that the table keeps.
        """
        kept = previous_versions_max(self.metadata.properties)
        try:
            current, head = self.manager._read_version_or_newer(head, metadata_file_name(head))
        except Exception as e:
            if not late and head - self.version <= kept:
                return None
            raise AmbiguousCommitError(
                f"Version {self.version} was stored when the table was at version {head}, which cannot be read: {e}"
            ) from e
        if head == self.version:
            return None
        own = self.is_named_in(current)
        if own is False:
            self.discard()
            raise self.lose(
                f"Version {self.version} was committed by another writer and deleted since; "
                f"the table is at version {head}"
            )
        kept = min(kept, previous_versions_max(current.properties))
        if own is None and (late or head - self.version > kept):
            raise AmbiguousCommitError(
                f"Version {self.version} was stored when the table was at version {head}, and version {head} "
                f"does not show who committed it"
            )
        return current

    def own_snapshot(self) -> Optional["Snapshot"]:
        known = {s.snapshot_id for s in self.base.snapshots}
        return next((s for s in self.metadata.snapshots if s.snapshot_id not in known), None)

    def is_named_in(self, current: "TableMetadata") -> Optional[bool]:
        """Whether `current` was built on this document. None if it does not show that."""
        if current.table_uuid != self.metadata.table_uuid:
            return False
        if self.base is self.metadata:
            return True
        own = self.own_snapshot()
        if own is not None:
            if any(s.snapshot_id == own.snapshot_id for s in current.snapshots):
                return True
            if any(s.sequence_number == own.sequence_number for s in current.snapshots):
                return False
        name = metadata_file_name(self.version)
        for entry in current.metadata_log:
            if str(entry.get("metadata-file", "")).rsplit("/", 1)[-1] == name:
                return bool(entry.get("timestamp-ms") == self.metadata.last_updated_ms)
        return None

    def was_built_on(self, head: int) -> bool:
        """Whether the snapshot that followed this commit's was a new one, added on top of it.
        False if it was an earlier one, or if a version up to `head` cannot be read."""
        own = self.own_snapshot()
        if own is None:
            return False
        for version in range(self.version + 1, head + 1):
            try:
                later = self.manager._read_metadata_file(self.path_of(version))
            except Exception as e:  # noqa: BLE001 - reported as unknown by the caller
                logger.warning(f"{self.manager.table_path}: version {version} cannot be read: {e}")
                return False
            if later.current_snapshot_id != own.snapshot_id:
                number = own.sequence_number or 0
                current = (s for s in later.snapshots if s.snapshot_id == later.current_snapshot_id)
                return any((s.sequence_number or 0) > number for s in current)
        return False

    def discard(self) -> None:
        try:
            self.storage.delete_file(self.path)
        except Exception as e:  # noqa: BLE001 - garbage collection deletes old versions too
            logger.warning(f"Could not delete the superseded {self.path}: {e}")

    def revert(self) -> None:
        """Take the snapshot of this version, whose files are gone, out of the table again.

        Deleting the version instead could leave a version hint that names nothing. If other
        writers have added files since, their snapshots are built on the missing ones.
        """
        for _ in range(MAX_CREATE_ATTEMPTS):
            head = self.newest_version()
            path = self.path_of(head + 1)
            self.undone = (path, self.manager.encode_metadata(self.without_own_snapshot(head)))
            self.kept_changes = self.changes_besides_rows() if head > self.version else []
            try:
                self.storage.create_exclusive(*self.undone)
            except Exception as e:
                if not self.is_reverted():
                    if isinstance(e, CASConflictError):
                        continue
                    raise self.incomplete(f"it could not be reverted: {e}") from e
            self.manager._advance_hint(head + 1)
            raise self.reverted()
        raise self.incomplete("it could not be reverted, because other writers committed each time")

    def reverted(self) -> Union[AmbiguousCommitError, ConcurrentModificationException]:
        """The error of this attempt after its snapshot was taken out of the table again."""
        reason = f"Garbage collection deleted files of version {self.version} during a long pause"
        if self.kept_changes:
            return AmbiguousCommitError(
                f"{reason}. Its rows are not in the table. Its other changes are, because other writers have "
                f"built on them: {', '.join(self.kept_changes)}"
            )
        return self.lose(f"{reason}; a newer version reverts it")

    def changes_besides_rows(self) -> List[str]:
        """The metadata fields that this commit changed, apart from the rows it added."""
        before, after = json.loads(self.manager.encode_metadata(self.base)), json.loads(self.content)
        changed = {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}
        kept = {s.snapshot_id for s in self.metadata.snapshots}
        expired = ["expired snapshots"] if any(s.snapshot_id not in kept for s in self.base.snapshots) else []
        return sorted(changed - _FIELDS_OF_ROWS) + expired

    def incomplete(self, reason: str) -> AmbiguousCommitError:
        return AmbiguousCommitError(
            f"Version {self.version} was stored after a long pause, garbage collection has deleted files "
            f"that it names or is about to, and {reason}. Table.verify() shows whether files are missing"
        )

    def without_own_snapshot(self, head: int) -> "TableMetadata":
        """The document that follows version `head` and no longer has the snapshot of this attempt."""
        from .snapshot_manager import repoint_parents_to_surviving_ancestors

        if head == self.version:
            latest = self.metadata
            undone = deepcopy(self.base)
        else:
            latest = self.manager._read_metadata_file(self.path_of(head))
            own, before = self.own_snapshot(), self.base.current_snapshot_id
            if own is None or latest.current_snapshot_id != own.snapshot_id:
                raise self.incomplete(f"other writers have built version {head} on it")
            undone = deepcopy(latest)
            undone.snapshots = [s for s in latest.snapshots if s.snapshot_id != own.snapshot_id]
            undone.snapshot_log = [e for e in latest.snapshot_log if e.snapshot_id != own.snapshot_id]
            if before not in (None, -1) and all(s.snapshot_id != before for s in undone.snapshots):
                undone.snapshots[:0] = self.expired_snapshot(before)
                undone.snapshot_log.extend(e for e in self.base.snapshot_log if e.snapshot_id == before)
            undone.current_snapshot_id = before
            known = [*self.base.snapshots, own, *undone.snapshots]
            repoint_parents_to_surviving_ancestors(known, undone.snapshots)
        undone.last_sequence_number = max(undone.last_sequence_number, latest.last_sequence_number)
        undone.last_updated_ms = max(self.storage.now_ms(), latest.last_updated_ms + 1)
        undone.metadata_log = list(latest.metadata_log)
        self.manager._append_metadata_log(undone, latest, metadata_file_name(head))
        return undone

    def expired_snapshot(self, snapshot_id: Optional[int]) -> List["Snapshot"]:
        """The snapshot this commit was built on, which another writer has expired since.

        Garbage collection keeps its files for the grace period.
        """
        found = [s for s in self.base.snapshots if s.snapshot_id == snapshot_id]
        files = self.outcome.files
        if not found or files is None or not files.exist_for(replace(self.base, snapshots=found)):
            raise self.incomplete("the snapshot before it has expired")
        return deepcopy(found)

    def is_reverted(self) -> bool:
        if self.undone is None:
            return False
        path, content = self.undone
        try:
            return self.storage.read_file(path) == content
        except FileNotFoundError:
            return False

    def settle_after_interrupt(self) -> None:
        """Find the outcome after an interrupt. It stays IN_DOUBT if that is not possible."""
        try:
            try:
                stored = self.storage.read_file(self.path)
            except FileNotFoundError:
                if self.is_superseded():
                    self.settle()
                elif self.storage.atomic_write_failures:
                    self.outcome.state = LOST
                return
            if stored != self.content:
                self.outcome.state = LOST
                return
            self.storage.sync_parent(self.path)
            self.settle()
        except ConcurrentModificationException as e:
            logger.warning(f"The interrupted commit did not happen: {e}")
        except BaseException as e:  # noqa: BLE001 - the interrupt is raised by the caller
            logger.warning(f"The outcome of version {self.version} is unknown after an interrupt: {e!r}")


def publish_version(
    manager: "MetadataManager",
    version: int,
    metadata: "TableMetadata",
    base: "TableMetadata",
    hint_state: Optional[Tuple[Optional[int], Optional[str]]],
    started: Stopwatch,
    outcome: CommitOutcome,
    advance_hint: bool = True,
) -> None:
    """Create version `version`, advance the hint and settle `outcome`.

    Args:
        hint_state: the hint's (version, etag) the base was read from.
        started: started before that hint was read.
        advance_hint: False leaves the hint to the caller.

    Raises:
        ConcurrentModificationException: another writer owns the version; `outcome` is LOST.
        AmbiguousCommitError: the outcome could not be determined; `outcome` is IN_DOUBT.
    """
    attempt = _Attempt(manager, version, metadata, base, hint_state, started, outcome, advance_hint)
    try:
        if outcome.files is not None and outcome.files.need_protection():
            outcome.files.protect_again()
        outcome.state = IN_DOUBT
        attempt.create()
        attempt.settle()
    except (ConcurrentModificationException, AmbiguousCommitError):
        raise
    except BaseException:
        if outcome.state == IN_DOUBT:
            attempt.settle_after_interrupt()
        raise

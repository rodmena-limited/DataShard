"""
Outcome of a commit attempt (#107).

The exclusive create of v{N}.metadata.json is the commit point, and its answer can be
lost. The metadata document holds a random snapshot id, so reading the version back
shows whether the stored document is the one this attempt wrote.

A process can also be suspended in an attempt, for hours. Other writers and garbage
collection go on meanwhile, so an attempt that took long checks more before it reports
a commit.
"""

import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, List, Optional, Tuple

from .commit_revert import STALL_SECONDS, _RevertMixin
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
MAX_LISTING_ATTEMPTS = 3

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


class _Attempt(_RevertMixin):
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
        self.undone: Optional[Tuple[int, bytes]] = None
        self.kept_changes: List[str] = []
        self.reverting: Optional[Stopwatch] = None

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

    def settle(self, wait: bool = True) -> None:
        """Decide whether the stored document is a commit. Returns only if it is.

        The create also succeeds when garbage collection has deleted a version that another
        writer committed under this number, or files that this document names. Both need a
        long attempt. `wait` allows to wait for a collector that is deleting.
        """
        if self.is_reverted():
            raise self.reverted()
        files = self.outcome.files
        late = self.started.seconds() > STALL_SECONDS
        if files is not None and files.need_protection():
            self.settle_files(files, late, wait)
        elif late:
            self.check_newest(late)
        if self.advance_hint:
            hinted = self.manager._advance_hint(self.version, known=self.hint_state)
            if hinted is not None and hinted > self.version:
                self.check_owner(hinted, late)
        self.outcome.state = COMMITTED

    def settle_files(self, files: "AttemptFiles", late: bool, wait: bool) -> None:
        """Find out whether the files that this version names exist and stay. Returns only if they
        do, or if later commits have replaced them.

        The newest version is read after the files were looked for, so it shows what has
        replaced them. A missing file is noticed before the wait, because readers fail until
        the version is taken back.
        """
        own = files.named_in(self.with_own_snapshot_only())
        for waited in (False, True):
            pending = files.can_be_deleted(own, wait=waited)
            missing = files.missing(own)
            head, current = self.check_newest(late)
            if missing and (current is None or files.are_named(missing, current)):
                self.revert()
            if not pending or not wait:
                break
        if missing and not self.was_kept(head):
            raise AmbiguousCommitError(
                f"Garbage collection deleted files of version {self.version}, and no snapshot names them "
                f"any more. The versions up to {head} do not show that another commit replaced the rows"
            )
        if pending:
            raise AmbiguousCommitError(
                f"Version {self.version} is stored. A garbage collection that did not finish has announced that it "
                f"deletes files of this version, and its last request can still have an effect"
            )

    def check_newest(self, late: bool) -> Tuple[int, Optional["TableMetadata"]]:
        """The newest version and, if it is newer than this one and readable, its metadata."""
        head = self.newest_version()
        return head, self.check_owner(head, late) if head > self.version else None

    def newest_version(self) -> int:
        error: Optional[Exception] = None
        for attempt in range(1, MAX_LISTING_ATTEMPTS + 1):
            try:
                return self.manager._newest_version_after(self.version)
            except FileNotFoundError:
                return self.version
            except Exception as e:  # noqa: BLE001 - raised below if it stays
                error = e
                time.sleep(0.2 * attempt)
        raise AmbiguousCommitError(
            f"The versions of the table cannot be listed, which would show whether version {self.version} "
            f"is a commit: {error}"
        ) from error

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
            self.discard(self.version)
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

    def with_own_snapshot_only(self) -> "TableMetadata":
        """This version without the snapshots that existed before it. All of them if it added
        none: a relocation writes the manifests of each snapshot again."""
        own = self.own_snapshot()
        return self.metadata if own is None else replace(self.metadata, snapshots=[own])

    def was_kept(self, head: int) -> bool:
        """Whether each version up to `head` still has the snapshot that this one made current, or
        a newer one, as its current snapshot. False if one of them cannot be read."""
        current = self.metadata.current_snapshot_id
        number = next((s.sequence_number or 0 for s in self.metadata.snapshots if s.snapshot_id == current), None)
        if number is None:
            return False
        for version in range(self.version + 1, head + 1):
            try:
                later = self.manager._read_metadata_file(self.path_of(version))
            except Exception as e:  # noqa: BLE001 - reported as unknown by the caller
                logger.warning(f"{self.manager.table_path}: version {version} cannot be read: {e}")
                return False
            if later.current_snapshot_id != current and not any(
                s.snapshot_id == later.current_snapshot_id and (s.sequence_number or 0) > number
                for s in later.snapshots
            ):
                return False
        return True

    def discard(self, version: int) -> None:
        try:
            self.storage.delete_file(self.path_of(version))
        except Exception as e:  # noqa: BLE001 - garbage collection deletes old versions too
            logger.warning(f"Could not delete the superseded {self.path_of(version)}: {e}")

    def settle_after_interrupt(self) -> None:
        """Find the outcome after an interrupt. It stays IN_DOUBT if that is not possible, or would
        need a long wait."""
        try:
            try:
                stored = self.storage.read_file(self.path)
            except FileNotFoundError:
                if self.is_superseded():
                    self.settle(wait=False)
                elif self.storage.atomic_write_failures:
                    self.outcome.state = LOST
                return
            if stored != self.content:
                self.outcome.state = LOST
                return
            self.storage.sync_parent(self.path)
            self.settle(wait=False)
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

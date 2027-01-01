"""
Taking a commit back whose files were deleted while the process was suspended (#107).

The version stays, because a version hint may name it. The next version has the table as it
was before, with the changes of other writers. It names only files that the newest version
still protects from garbage collection, or files that this process has claimed.

This happens only after a file was found missing, when nobody can read the version anyway.
"""

import json
import time
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, List, Optional, Tuple, Union

from .elapsed import Stopwatch
from .exceptions import AmbiguousCommitError, ConcurrentModificationException
from .version_hint import metadata_file_name

if TYPE_CHECKING:
    from .commit_outcome import CommitOutcome
    from .data_structures import Snapshot, TableMetadata
    from .metadata_manager import MetadataManager
    from .storage_backend import StorageBackend

MAX_REVERT_ATTEMPTS = 3
# Garbage collection needs at least this long to delete a version that another writer
# committed. After a shorter attempt, a create that succeeded was the first one.
STALL_SECONDS = 300.0

# What a commit of rows changes in the metadata document.
_FIELDS_OF_ROWS = frozenset({
    "snapshots", "snapshot-log", "current-snapshot-id", "refs", "last-sequence-number", "last-updated-ms",
    "metadata-log",
})


class _RevertMixin:
    manager: "MetadataManager"
    storage: "StorageBackend"
    version: int
    metadata: "TableMetadata"
    base: "TableMetadata"
    content: bytes
    outcome: "CommitOutcome"
    # Number and content of the version that takes this one back, the changes of this one that
    # it keeps, and the time since the newest version was read for it.
    undone: Optional[Tuple[int, bytes]]
    kept_changes: List[str]
    reverting: Optional[Stopwatch]

    if TYPE_CHECKING:  # provided by _Attempt

        def path_of(self, version: int) -> str: ...
        def lose(self, reason: str) -> ConcurrentModificationException: ...
        def newest_version(self) -> int: ...
        def own_snapshot(self) -> Optional["Snapshot"]: ...
        def discard(self, version: int) -> None: ...

    def revert(self) -> None:
        """Take the snapshot of this version, whose files are gone, out of the table again.

        Deleting the version instead could leave a version hint that names nothing. If other
        writers have added files since, their snapshots are built on the missing ones.
        """
        failure: Optional[Exception] = None
        for attempt in range(1, MAX_REVERT_ATTEMPTS + 1):
            try:
                self.create_next_version()
            except AmbiguousCommitError:
                raise
            except Exception as e:  # noqa: BLE001 - classified by what is stored
                if not self.is_reverted():
                    failure = e
                    time.sleep(0.2 * attempt)
                    continue
            raise self.reverted()
        raise self.incomplete(f"it could not be reverted: {failure}") from failure

    def create_next_version(self) -> None:
        """Store the version that takes this one back. An earlier request for it can arrive late, so
        the same document is sent again as long as the newest version is the same."""
        started = Stopwatch.start(self.storage.known_clock_ms)
        head = self.newest_version()
        if self.is_reverted():
            return
        if self.undone is None or self.undone[0] != head + 1:
            content = self.manager.encode_metadata(self.without_own_snapshot(head))
            kept_changes = self.changes_besides_rows() if head > self.version else []
            self.undone, self.kept_changes, self.reverting = (head + 1, content), kept_changes, started
        version, content = self.undone
        self.storage.create_exclusive(self.path_of(version), content)

    def reverted(self) -> Union[AmbiguousCommitError, ConcurrentModificationException]:
        """The error of this attempt after its snapshot was taken out of the table again.

        After another long pause, other writers can have taken the number of that version, and
        garbage collection can have deleted theirs or the files that were claimed. A version
        below a gap is no predecessor of the newest one.
        """
        assert self.undone is not None and self.reverting is not None
        version = self.undone[0]
        self.storage.clock_ms()  # shows a pause of this host
        if self.reverting.seconds() > STALL_SECONDS:
            if self.newest_version() > version and not self.storage.has_content(self.path_of(version + 1)):
                self.discard(version)
            return self.incomplete("another long pause followed while it was being reverted")
        self.manager._advance_hint(version)
        reason = f"Garbage collection deleted files of version {self.version} during a long pause"
        if self.kept_changes:
            return AmbiguousCommitError(
                f"{reason}. Its rows are not in the table. Its other changes are, because other writers have "
                f"built on them: {', '.join(self.kept_changes)}"
            )
        return self.lose(f"{reason}; a newer version reverts it")

    def is_reverted(self) -> bool:
        if self.undone is None:
            return False
        version, content = self.undone
        try:
            return self.storage.read_file(self.path_of(version)) == content
        except FileNotFoundError:
            return False

    def changes_besides_rows(self) -> List[str]:
        """The metadata fields that this commit changed, apart from its snapshots."""
        before, after = json.loads(self.manager.encode_metadata(self.base)), json.loads(self.content)
        changed = {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}
        return sorted(changed - _FIELDS_OF_ROWS)

    def incomplete(self, reason: str) -> AmbiguousCommitError:
        return AmbiguousCommitError(
            f"Version {self.version} was stored after a long pause, garbage collection has deleted files "
            f"that it names, and {reason}. Table.verify() shows which files are missing"
        )

    def without_own_snapshot(self, head: int) -> "TableMetadata":
        """The document that follows version `head` and no longer has the snapshot of this attempt.

        What this commit or a later one has expired stays expired, because garbage collection
        may have deleted its files. Only the snapshot before this commit is needed again.
        """
        from .snapshot_manager import repoint_parents_to_surviving_ancestors

        own, before = self.own_snapshot(), self.base.current_snapshot_id
        if head == self.version:
            latest, undone = self.metadata, deepcopy(self.base)
        else:
            latest = self.manager._read_metadata_file(self.path_of(head))
            undone = deepcopy(latest)
            if own is None or latest.current_snapshot_id != own.snapshot_id:
                raise self.incomplete(f"other writers have built version {head} on it")
        if own is None:
            undone.snapshots = self.claimed(self.base.snapshots)
        else:
            undone.snapshots = [deepcopy(s) for s in latest.snapshots if s.snapshot_id != own.snapshot_id]
            undone.snapshot_log = [e for e in latest.snapshot_log if e.snapshot_id != own.snapshot_id]
            if before not in (None, -1) and all(s.snapshot_id != before for s in undone.snapshots):
                undone.snapshots[:0] = self.claimed([s for s in self.base.snapshots if s.snapshot_id == before])
                undone.snapshot_log.extend(e for e in self.base.snapshot_log if e.snapshot_id == before)
            undone.current_snapshot_id = before
            known = [*self.base.snapshots, own, *undone.snapshots]
            repoint_parents_to_surviving_ancestors(known, undone.snapshots)
        undone.last_sequence_number = max(undone.last_sequence_number, latest.last_sequence_number)
        undone.last_updated_ms = max(self.storage.now_ms(), latest.last_updated_ms + 1)
        undone.metadata_log = list(latest.metadata_log)
        self.manager._append_metadata_log(undone, latest, metadata_file_name(head))
        return undone

    def claimed(self, snapshots: List["Snapshot"]) -> List["Snapshot"]:
        """Copies of `snapshots`, which the newest version does not have, after their files were
        marked and found."""
        files = self.outcome.files
        if not snapshots or files is None or not files.claim(replace(self.base, snapshots=snapshots)):
            raise self.incomplete("files of the snapshot before it are missing too")
        return deepcopy(snapshots)

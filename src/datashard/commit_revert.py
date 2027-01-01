"""
Taking a commit back whose files were deleted while the process was suspended (#107).

The version stays, because a version hint may name it. The next version has the table as it
was before, with the changes of other writers. It names only files that the newest version
still protects from garbage collection, or files that this process has claimed.
"""

import json
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, List, Optional, Tuple, Union

from .exceptions import AmbiguousCommitError, ConcurrentModificationException
from .storage_backend import CASConflictError
from .version_hint import metadata_file_name

if TYPE_CHECKING:
    from .commit_outcome import CommitOutcome
    from .data_structures import Snapshot, TableMetadata
    from .metadata_manager import MetadataManager
    from .storage_backend import StorageBackend

MAX_REVERT_ATTEMPTS = 3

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
    undone: Optional[Tuple[str, bytes]]
    kept_changes: List[str]

    if TYPE_CHECKING:  # provided by _Attempt

        def path_of(self, version: int) -> str: ...
        def lose(self, reason: str) -> ConcurrentModificationException: ...
        def newest_version(self) -> int: ...
        def own_snapshot(self) -> Optional["Snapshot"]: ...

    def revert(self) -> None:
        """Take the snapshot of this version, whose files are gone, out of the table again.

        Deleting the version instead could leave a version hint that names nothing. If other
        writers have added files since, their snapshots are built on the missing ones.
        """
        for _ in range(MAX_REVERT_ATTEMPTS):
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

    def is_reverted(self) -> bool:
        if self.undone is None:
            return False
        path, content = self.undone
        try:
            return self.storage.read_file(path) == content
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
            f"that it names or is about to, and {reason}. Table.verify() shows whether files are missing"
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

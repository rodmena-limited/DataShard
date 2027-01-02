"""
Commit half of Transaction: manifest building, compaction and metadata mutators
(mixed into Transaction; split out of transaction.py for the 500-line file cap, #71).
"""

import uuid
from typing import TYPE_CHECKING, Callable, Dict, Iterable, List, Optional, Set

from .commit_outcome import CommitOutcome
from .data_structures import DataFile, ManifestContent, ManifestFile, TableMetadata
from .exceptions import ConcurrentModificationException
from .file_manager import FileManager
from .logging_config import get_logger
from .metadata_manager import MetadataManager
from .snapshot_manager import (
    SnapshotManager,
    commit_order,
    repoint_parents_to_surviving_ancestors,
)
from .transaction_plan import groups_to_merge

logger = get_logger(__name__)

# Table property: rewrite the active manifests into one when their count reaches
# this value (0 disables). One manifest per commit, never merged, made scan I/O
# grow with the number of commits ever made (#68).
MANIFEST_COMPACTION_THRESHOLD_PROPERTY = "datashard.manifest.compaction-threshold"
DEFAULT_MANIFEST_COMPACTION_THRESHOLD = 64
# An attempt that holds the table lock compacts only at this multiple of the threshold.
LOCKED_COMPACTION_FACTOR = 4
# Automatic compaction leaves larger manifests alone. Iceberg's commit.manifest.target-size-bytes
# has the same default.
SMALL_MANIFEST_BYTES = 8 * 1024 * 1024


class _CommitOpsMixin:
    """Turns a transaction's queued file operations into manifests and a snapshot."""

    file_manager: FileManager
    metadata_manager: MetadataManager
    snapshot_manager: SnapshotManager
    _outcome: CommitOutcome

    if TYPE_CHECKING:  # provided by Transaction

        def _register_inflight(self, file_path: str) -> None: ...

        def _register_inflight_many(self, file_paths: Iterable[str]) -> None: ...

        def _refuse_files_of_the_table(self, manifests: List[ManifestFile], base_metadata: TableMetadata) -> None: ...

    def _commit_file_ops(
        self,
        base_metadata: TableMetadata,
        append_files: List[DataFile],
        deleted_paths: Set[str],
        mutator: Optional[Callable[[TableMetadata], None]],
        compact: bool = False,
        replace: bool = False,
    ) -> bool:
        """Build manifests for file-level operations and commit the snapshot.

        Returns False when there was nothing to commit (an explicit compaction on a
        table with fewer than two manifests and no other file operation).
        """
        # One snapshot id for EVERYTHING this commit writes: manifest entries,
        # manifest-list filename, and the Snapshot itself must agree, or
        # lineage joins dangle.
        snapshot_id = (uuid.uuid4().int & ((1 << 63) - 1))
        # Same for the Iceberg v2 sequence number: derived from the SAME base
        # metadata the OCC commit will be validated against, so a lost race
        # re-derives it from the fresh base on retry.
        sequence_number = base_metadata.last_sequence_number + 1

        # 1. Read existing manifests from the base snapshot. Failure ABORTS the
        # commit: falling back to an empty manifest set would silently drop
        # every pre-existing file from the new snapshot (and GC would then
        # delete them permanently).
        existing_manifests = self._base_manifests(base_metadata)

        # 2. Process deletes (rewrite affected manifests). Paths are matched in
        # table-relative form on both sides, and every requested path must be
        # found: a delete that matches nothing must not commit a no-op
        # snapshot and report success (#61).
        final_manifests: List[ManifestFile] = []
        if deleted_paths:
            resolve = self.file_manager.storage.path_resolver()
            wanted = {resolve(p) for p in deleted_paths}
            matched: Set[str] = set()
            for manifest in existing_manifests:
                manifest_path = manifest.manifest_path
                if manifest_path.startswith("/"):
                    manifest_path = manifest_path.lstrip("/")

                try:
                    data_files = self.file_manager.read_manifest_file(
                        manifest_path,
                        expected_length=manifest.manifest_length,
                        expected_checksum=manifest.checksum,
                    )
                except Exception as e:
                    self._raise_if_base_was_removed(base_metadata, e)
                    # If we can't read a manifest, we can't safely filter it.
                    raise RuntimeError(
                        f"Failed to read manifest {manifest.manifest_path} during delete operation"
                    ) from e

                surviving_files = []
                for f in data_files:
                    rel = resolve(f.file_path)
                    if rel in wanted:
                        matched.add(rel)
                    else:
                        surviving_files.append(f)

                if len(surviving_files) == len(data_files):
                    # No changes, keep manifest
                    final_manifests.append(manifest)
                elif len(surviving_files) > 0:
                    # Partial delete: rewrite. Survivors keep status EXISTING and
                    # their original added_snapshot_id (no falsified history).
                    new_manifest = self.file_manager.create_manifest_file(
                        [],
                        ManifestContent.DATA,
                        snapshot_id,
                        existing_files=surviving_files,
                        sequence_number=sequence_number,
                        pre_write_hook=self._register_inflight,
                        table_metadata=base_metadata,
                    )
                    new_manifest.partition_spec_id = manifest.partition_spec_id
                    final_manifests.append(new_manifest)
                # else: all files deleted -> drop this manifest
            missing = wanted - matched
            if missing:
                raise FileNotFoundError(
                    f"delete_files: {sorted(missing)} are not part of the current snapshot "
                    f"(paths are matched table-relative, with or without a leading '/'). "
                    f"Nothing was deleted and no snapshot was created."
                )
        else:
            final_manifests = list(existing_manifests)
        self._refuse_files_of_the_table(final_manifests, base_metadata)

        # 2b. Manifest compaction (#68). Small manifests that are neighbours are rewritten
        # into one, which keeps the order of the rows, once the list gets as much shorter as
        # the threshold asks for (#123). An explicit compact_manifests() rewrites all
        # manifests into one. Entries keep their original snapshot and sequence
        # numbers (status EXISTING), so history is not falsified. The superseded
        # manifests become unreachable and GC reclaims them. With the table lock held,
        # all other writers wait, so the threshold is higher.
        threshold = self._compaction_threshold(base_metadata)
        if self._outcome.lock_held:
            threshold *= LOCKED_COMPACTION_FACTOR
        if compact and len(final_manifests) < 2 and not append_files and not deleted_paths:
            return False  # nothing to compact, nothing else to commit
        groups = [final_manifests] if compact else groups_to_merge(final_manifests, SMALL_MANIFEST_BYTES)
        if compact or (threshold and len(final_manifests) - len(groups) >= threshold - 1):
            final_manifests = [
                group[0] if len(group) == 1
                else self._compact_manifests(group, snapshot_id, sequence_number, base_metadata)
                for group in groups if group
            ]

        # 3. Process appends (create new manifest). Existence was checked when the
        # files were queued; a second HEAD per file here bought nothing (#67). The
        # manifest's and the manifest list's GC markers are registered together in
        # one concurrent batch before either file is written (#80).
        list_path = self.file_manager.new_manifest_list_path(snapshot_id)
        append_manifest_path = self.file_manager.new_manifest_path() if append_files else None
        self._register_inflight_many(
            [p for p in (append_manifest_path, list_path) if p is not None]
        )
        if append_files:
            new_append_manifest = self.file_manager.create_manifest_file(
                append_files,
                ManifestContent.DATA,
                snapshot_id,
                sequence_number=sequence_number,
                manifest_path=append_manifest_path,
                table_metadata=base_metadata,
            )
            final_manifests.append(new_append_manifest)

        # 4. Create the manifest list (ALL active manifests for the table). Its
        # length and sha256 go into the snapshot summary so a damaged list is
        # rejected on read instead of yielding a partial file set (#58).
        parent_id = base_metadata.current_snapshot_id
        list_info = self.file_manager.create_manifest_list(
            final_manifests,
            snapshot_id,
            list_path=list_path,
            parent_snapshot_id=parent_id if parent_id not in (None, -1) else None,
            sequence_number=sequence_number,
            location=base_metadata.location,
        )

        # 5. Commit the snapshot - with the SAME id stamped into the manifests. The
        # summary carries Iceberg's standard counters plus datashard's list integrity.
        # A rewrite adds AND removes files without changing the rows, which Iceberg calls
        # `replace`; a consumer following the snapshot log must be able to tell that from
        # an append (#98).
        if replace:
            operation = "replace"
        else:
            operation = "append" if append_files else ("delete" if deleted_paths else "replace")
        summary = list_info.summary()
        summary["added-data-files"] = str(len(append_files))
        summary["added-records"] = str(sum(df.record_count for df in append_files))
        summary["added-files-size"] = str(sum(df.file_size_in_bytes for df in append_files))
        summary["total-data-files"] = str(sum(m.added_data_files_count + m.existing_data_files_count for m in final_manifests))
        summary["total-records"] = str(sum((m.added_rows_count or 0) + (m.existing_rows_count or 0) for m in final_manifests))
        self.snapshot_manager.create_snapshot(
            manifest_list_path=list_info.path,
            summary=summary,
            operation=operation,
            parent_snapshot_id=(
                base_metadata.current_snapshot_id
                if base_metadata.current_snapshot_id is not None
                else -1
            ),
            base_metadata=base_metadata,  # Fresh base for OCC
            snapshot_id=snapshot_id,
            metadata_mutator=mutator,
            sequence_number=sequence_number,
            outcome=self._outcome,
        )
        return True

    def _base_manifests(self, base_metadata: TableMetadata) -> List[ManifestFile]:
        """The manifests of the snapshot this commit builds on."""
        current_id = base_metadata.current_snapshot_id
        if current_id is None or current_id == -1:
            return []
        base_snapshot = next((s for s in base_metadata.snapshots if s.snapshot_id == current_id), None)
        if base_snapshot is None:
            # Dangling current_snapshot_id: the metadata is inconsistent, so
            # the base file set is UNKNOWN. Continuing with an empty base
            # would write a snapshot that silently omits every pre-existing
            # file (and GC would then delete them). Fail closed.
            raise RuntimeError(
                f"Table metadata is inconsistent: current_snapshot_id "
                f"{current_id} does not match any snapshot in "
                f"metadata.snapshots ({[s.snapshot_id for s in base_metadata.snapshots]}). "
                f"Aborting commit: proceeding would silently drop all prior table data "
                f"from the new snapshot."
            )
        exp_len, exp_sum = FileManager.snapshot_list_integrity(base_snapshot)
        try:
            return self.file_manager.read_manifest_list_file(
                base_snapshot.manifest_list.lstrip("/"), expected_length=exp_len, expected_checksum=exp_sum
            )
        except Exception as e:
            self._raise_if_base_was_removed(base_metadata, e)
            raise RuntimeError(
                f"Cannot read base snapshot manifest list "
                f"'{base_snapshot.manifest_list}'. Aborting commit: proceeding "
                f"would silently drop all prior table data from the new snapshot."
            ) from e

    def _raise_if_base_was_removed(self, base_metadata: TableMetadata, error: Exception) -> None:
        """Turn a missing base file into a conflict if the table has moved on (#111).

        Another writer expired the base snapshot and garbage collection removed its files.
        A file that the current metadata still names is a damaged table, which no retry
        repairs, so the caller raises its own error.
        """
        if not isinstance(error, FileNotFoundError):
            return
        current = self.metadata_manager.refresh()
        if current is None or any(
            s.snapshot_id == base_metadata.current_snapshot_id for s in current.snapshots
        ):
            return
        raise ConcurrentModificationException(
            f"Snapshot {base_metadata.current_snapshot_id}, which this commit was built on, has been "
            f"expired and its files are gone"
        ) from error

    @staticmethod
    def _compaction_threshold(metadata: TableMetadata) -> int:
        raw = metadata.properties.get(MANIFEST_COMPACTION_THRESHOLD_PROPERTY)
        if raw is None:
            return DEFAULT_MANIFEST_COMPACTION_THRESHOLD
        try:
            return max(0, int(raw))
        except (TypeError, ValueError):
            logger.warning(f"Ignoring invalid {MANIFEST_COMPACTION_THRESHOLD_PROPERTY}={raw!r}")
            return DEFAULT_MANIFEST_COMPACTION_THRESHOLD

    def _compact_manifests(
        self,
        manifests: List[ManifestFile],
        snapshot_id: int,
        sequence_number: int,
        base_metadata: Optional[TableMetadata] = None,
    ) -> ManifestFile:
        """Rewrite `manifests` into one manifest of EXISTING entries."""
        entries: List[DataFile] = []
        for manifest in manifests:
            manifest_path = manifest.manifest_path.lstrip("/")
            try:
                entries.extend(self.file_manager.read_manifest_file(
                    manifest_path,
                    expected_length=manifest.manifest_length,
                    expected_checksum=manifest.checksum,
                ))
            except Exception as e:
                if base_metadata is not None:
                    self._raise_if_base_was_removed(base_metadata, e)
                raise RuntimeError(
                    f"Failed to read manifest {manifest.manifest_path} during compaction"
                ) from e
        merged = self.file_manager.create_manifest_file(
            [],
            ManifestContent.DATA,
            snapshot_id,
            existing_files=entries,
            sequence_number=sequence_number,
            pre_write_hook=self._register_inflight,
            table_metadata=base_metadata,
        )
        logger.info(f"Compacted {len(manifests)} manifests ({len(entries)} files) into {merged.manifest_path}")
        return merged

    @staticmethod
    def _chain_mutators(
        mutators: List[Callable[[TableMetadata], None]]
    ) -> Optional[Callable[[TableMetadata], None]]:
        if not mutators:
            return None
        if len(mutators) == 1:
            return mutators[0]

        def chained(metadata: TableMetadata) -> None:
            for m in mutators:
                m(metadata)

        return chained

    @staticmethod
    def _make_properties_mutator(
        properties: Dict[str, Optional[str]]
    ) -> Callable[[TableMetadata], None]:
        def mutator(metadata: TableMetadata) -> None:
            for k, v in properties.items():
                if v is None:
                    metadata.properties.pop(k, None)
                else:
                    metadata.properties[k] = v

        return mutator

    @staticmethod
    def _make_expire_mutator(
        cutoff_ms: Optional[int], retain_last: Optional[int] = None
    ) -> Callable[[TableMetadata], None]:
        """Mutator removing snapshots older than cutoff, always keeping the current
        snapshot and the `retain_last` most recent ones."""

        def mutator(metadata: TableMetadata) -> None:
            protected = {metadata.current_snapshot_id}
            if retain_last:
                by_commit = sorted(metadata.snapshots, key=commit_order)
                protected.update(s.snapshot_id for s in by_commit[-retain_last:])
            kept = [
                s for s in metadata.snapshots
                if s.snapshot_id in protected
                or (cutoff_ms is not None and s.timestamp_ms >= cutoff_ms)
            ]
            kept_ids = {s.snapshot_id for s in kept}
            # Survivors must not keep parent links to expired snapshots.
            repoint_parents_to_surviving_ancestors(metadata.snapshots, kept)
            metadata.snapshots = kept
            metadata.snapshot_log = [
                e for e in metadata.snapshot_log if e.snapshot_id in kept_ids
            ]

        return mutator


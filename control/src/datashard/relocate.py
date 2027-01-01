"""
Relocation of a moved table (#87), and the rewrite of manifests that it shares with
migration (#89).

A rewrite keeps snapshot ids, sequence numbers and timestamps, and does not touch data
files. It writes new manifests beside the old ones, and one new metadata version makes
them part of the table.
"""

from copy import deepcopy
from functools import partial
from typing import TYPE_CHECKING, Callable, Dict, List, Optional, Set

from .attempt_files import AttemptFiles
from .commit_outcome import IN_DOUBT, LOST, PREPARING, CommitOutcome
from .data_structures import ManifestFile, Snapshot, TableMetadata
from .elapsed import Stopwatch
from .exceptions import ConcurrentModificationException
from .file_manager import (
    ENTRY_STATUS_ADDED,
    ENTRY_STATUS_EXISTING,
    FileManager,
    ManifestListInfo,
)
from .inflight_markers import _InflightMixin
from .logging_config import get_logger
from .manifest_writer import ManifestEntry, encode_manifest, encode_manifest_list
from .metadata_serde import LEGACY_SUMMARY_LIST_LENGTH, LEGACY_SUMMARY_LIST_SHA256

if TYPE_CHECKING:
    from .storage_backend import StorageBackend
    from .table import Table

logger = get_logger(__name__)

MAX_RELOCATE_ATTEMPTS = 5


def _ordered_snapshots(metadata: TableMetadata) -> List[Snapshot]:
    order = {e.snapshot_id: i for i, e in enumerate(metadata.snapshot_log)}
    return sorted(metadata.snapshots, key=lambda s: (order.get(s.snapshot_id, len(order)), s.timestamp_ms))


def _sequence_numbers(snapshots: List[Snapshot]) -> Dict[int, int]:
    """Snapshot id -> sequence number; snapshots written before sequence numbers
    existed are numbered in commit order (strictly increasing, never reused)."""
    seqs: Dict[int, int] = {}
    last = 0
    for s in snapshots:
        seq = s.sequence_number if s.sequence_number is not None and s.sequence_number > last else last + 1
        seqs[s.snapshot_id] = seq
        last = seq
    return seqs


class SnapshotRewriter:
    """Rewrites manifests and manifest lists under `location`.

    Results are remembered, so a second call after a conflict rewrites only what the other
    writer added. Manifests shared by several snapshots are rewritten once.

    `counts` holds what was rewritten, and `metadata_bytes_added` is the exact size of it.
    On a dry run nothing is written, but the same bytes are encoded in memory and measured
    (#94 - the new metadata is written beside the old, so a table needs that headroom).
    """

    def __init__(
        self,
        file_manager: FileManager,
        location: str,
        dry_run: bool = False,
        before_write: Optional[Callable[[List[str]], None]] = None,
    ):
        self.fm = file_manager
        self.location = location
        self.dry_run = dry_run
        self.before_write = before_write
        self.written: List[str] = []
        self.counts = {"snapshots": 0, "manifests": 0, "data_files": 0, "metadata_bytes_added": 0}
        self._manifests: Dict[str, ManifestFile] = {}
        self._manifest_paths: Dict[str, str] = {}
        self._lists: Dict[str, Optional[ManifestListInfo]] = {}
        self._files_of_snapshot: Dict[int, List[str]] = {}

    def rewrite(self, metadata: TableMetadata) -> List[Snapshot]:
        """The snapshots of `metadata`, pointing at manifests under the new location."""
        ordered = _ordered_snapshots(metadata)
        seqs = _sequence_numbers(ordered)
        stamped = deepcopy(metadata)
        stamped.location = self.location
        return [self._rewrite_snapshot(snapshot, stamped, seqs) for snapshot in ordered]

    def files_of(self, snapshots: List[Snapshot]) -> List[str]:
        """The manifest lists and manifests that this rewriter wrote for `snapshots`."""
        return list(dict.fromkeys(p for s in snapshots for p in self._files_of_snapshot[s.snapshot_id]))

    def _rewrite_snapshot(
        self, snap: Snapshot, stamped: TableMetadata, seqs: Dict[int, int]
    ) -> Snapshot:
        parent = snap.parent_snapshot_id if snap.parent_snapshot_id not in (None, -1) else None
        key = self.fm.to_relative(snap.manifest_list)
        if key not in self._lists:
            self._lists[key] = self._rewrite_list(snap, parent, stamped, seqs)
            self.counts["snapshots"] += 1
        info = self._lists[key]
        summary = {
            k: v for k, v in (snap.summary or {}).items()
            if k not in (LEGACY_SUMMARY_LIST_LENGTH, LEGACY_SUMMARY_LIST_SHA256)
        }
        if info is not None:
            summary.update(info.summary())
        return Snapshot(
            snapshot_id=snap.snapshot_id, timestamp_ms=snap.timestamp_ms,
            manifest_list=info.path if info is not None else snap.manifest_list,
            parent_snapshot_id=parent, operation=snap.operation or "append", summary=summary,
            schema_id=snap.schema_id if snap.schema_id is not None else stamped.current_schema_id,
            sequence_number=seqs[snap.snapshot_id],
        )

    def _rewrite_list(
        self, snap: Snapshot, parent: Optional[int], stamped: TableMetadata, seqs: Dict[int, int]
    ) -> Optional[ManifestListInfo]:
        length, checksum = FileManager.snapshot_list_integrity(snap)
        old = self.fm.read_manifest_list_file(snap.manifest_list, expected_length=length, expected_checksum=checksum)
        keys = [self.fm.to_relative(manifest.manifest_path) for manifest in old]
        new_paths = {key: self.fm.new_manifest_path() for key in keys if key not in self._manifests}
        list_path = self.fm.new_manifest_list_path(snap.snapshot_id)
        self._manifest_paths.update(new_paths)
        self._files_of_snapshot[snap.snapshot_id] = [list_path, *(self._manifest_paths[key] for key in keys)]
        if not self.dry_run:
            self._announce([*new_paths.values(), list_path])
        for key, manifest in zip(keys, old, strict=True):
            if key not in self._manifests:
                self._manifests[key] = self._rewrite_manifest(manifest, new_paths[key], snap, stamped, seqs)
        manifests = [self._manifests[key] for key in keys]
        seq = seqs[snap.snapshot_id]
        if self.dry_run:
            content = encode_manifest_list(manifests, snap.snapshot_id, parent, seq, self.location)
            self.counts["metadata_bytes_added"] += len(content)
            return None
        info = self.fm.create_manifest_list(
            manifests, snap.snapshot_id, list_path=list_path, parent_snapshot_id=parent,
            sequence_number=seq, location=self.location,
        )
        self.counts["metadata_bytes_added"] += info.length
        return info

    def _rewrite_manifest(
        self, old: ManifestFile, new_path: str, snap: Snapshot, stamped: TableMetadata, seqs: Dict[int, int]
    ) -> ManifestFile:
        files = self.fm.read_manifest_file(
            old.manifest_path, expected_length=old.manifest_length, expected_checksum=old.checksum
        )
        entries: List[ManifestEntry] = []
        for f in files:
            added_by = f.added_snapshot_id if f.added_snapshot_id is not None else old.added_snapshot_id
            status = ENTRY_STATUS_ADDED if added_by == old.added_snapshot_id else ENTRY_STATUS_EXISTING
            seq = f.sequence_number if f.sequence_number is not None else seqs.get(added_by, seqs[snap.snapshot_id])
            entries.append((status, added_by, seq, f))
        self.counts["manifests"] += 1
        self.counts["data_files"] += len(entries)
        if self.dry_run:
            schema, spec = self.fm._current_schema_and_spec(stamped)
            self.counts["metadata_bytes_added"] += len(encode_manifest(entries, schema, spec, self.location))
            return old
        new = self.fm.write_manifest(
            entries, new_path, old.added_snapshot_id,
            old.sequence_number if old.sequence_number is not None else seqs[snap.snapshot_id],
            table_metadata=stamped, location=self.location,
        )
        self.counts["metadata_bytes_added"] += new.manifest_length
        return new

    def _announce(self, paths: List[str]) -> None:
        if self.before_write is not None:
            self.before_write(paths)
        self.written.extend(paths)

    def discard(self) -> None:
        """Delete what was written. Only for a rewrite that is not part of the table."""
        try:
            self.fm.storage.delete_files(self.written)
        except Exception as e:  # noqa: BLE001 - garbage collection removes them later
            logger.warning(f"Could not remove {len(self.written)} unused manifests: {e}")
        self.written = []


class _Markers(_InflightMixin):
    """GC markers for a writer that is not a transaction."""

    def __init__(self, file_manager: FileManager):
        self.file_manager = file_manager
        self._inflight_markers: List[str] = []
        self._marked_paths: Dict[str, Stopwatch] = {}
        self._attempt_files: List[str] = []
        self._written_files: List[str] = []


def _missing_from(storage: "StorageBackend", paths: List[str]) -> Set[str]:
    present = {path.replace("\\", "/").lstrip("/") for path in storage.list_files("metadata")}
    return {path for path in paths if path not in present}


def relocate_table(table: "Table") -> Dict[str, int]:
    """Rewrite the table's metadata so every path is under the location the table
    is opened at now. A no-op when the recorded location already matches.

    The new manifests are marked while they are written, because garbage collection could
    take them for orphans (#114). If another writer commits in the meantime, the rewrite
    continues on the new version, up to MAX_RELOCATE_ATTEMPTS times.

    Raises:
        ConcurrentModificationException: other writers committed during every attempt.
        RuntimeError: a manifest that was written is missing. The table is unchanged.
    """
    mm, fm = table.metadata_manager, table.file_manager
    markers = _Markers(fm)
    rewriter = SnapshotRewriter(fm, mm.location_uri, before_write=markers._register_inflight_many)
    outcome = CommitOutcome()
    try:
        for attempt in range(1, MAX_RELOCATE_ATTEMPTS + 1):
            outcome = CommitOutcome()
            base = mm.refresh()
            if base is None:
                raise ValueError(f"No table at {table.table_path}")
            if base.location == mm.location_uri:
                return {"snapshots": 0, "manifests": 0, "data_files": 0}
            try:
                new_md = deepcopy(base)
                new_md.snapshots = rewriter.rewrite(base)
                new_md.location = mm.location_uri
                needed = rewriter.files_of(new_md.snapshots)
                outcome.files = AttemptFiles(markers, [], partial(list, needed))
                markers._claim_old_files(needed)
                missing = _missing_from(fm.storage, needed)
                if missing:
                    raise RuntimeError(
                        f"relocate: {len(missing)} manifest(s) that this run wrote are gone, for example "
                        f"{min(missing)}. The table was not changed; run it again."
                    )
                mm.commit(base, new_md, relocate=True, outcome=outcome)
                return rewriter.counts
            except (ConcurrentModificationException, FileNotFoundError) as e:
                latest = mm.refresh()
                moved_on = latest is not None and latest.last_updated_ms != base.last_updated_ms
                if attempt == MAX_RELOCATE_ATTEMPTS or not moved_on:
                    raise
                logger.info(f"relocate: another writer committed, continuing on the new version ({e})")
        raise AssertionError("unreachable")
    finally:
        if outcome.state in (PREPARING, LOST):
            rewriter.discard()
        if outcome.state != IN_DOUBT:
            markers._delete_markers()

"""
Migration of pre-0.10 tables to the Iceberg v2 layout (#89).

Rewrites every snapshot's manifest list and manifests (relocate.py) and commits one new
metadata version. Then it retires the legacy root version hint, so 0.9.x and earlier fail
closed on the table instead of committing a divergent lineage. There is no downgrade.
"""

from copy import deepcopy
from typing import Any, Dict, List, Optional, Tuple

from .commit_outcome import LOST, PREPARING, CommitOutcome, publish_version
from .data_structures import PartitionSpec, Snapshot, TableMetadata
from .elapsed import Stopwatch
from .exceptions import AmbiguousMetadataError, ConcurrentModificationException
from .file_manager import FileManager
from .logging_config import get_logger
from .metadata_manager import MetadataManager
from .metadata_serde import (
    NAME_MAPPING_PROPERTY,
    is_legacy_document,
    legacy_unreadable_fields,
    name_mapping_json,
)
from .metadata_serde_legacy import legacy_dict_to_metadata
from .relocate import SnapshotRewriter
from .table_lock import run_locked
from .version_hint import (
    LEGACY_HINT_PATH,
    LEGACY_METADATA_FILE_RE,
    METADATA_FILE_RE,
    MIGRATED_HINT_PATH,
)

logger = get_logger(__name__)


# Left in the table ROOT by a migration. A pre-0.10 client reading a migrated table dies
# with a bare KeyError deep in metadata parsing, which reads as "my lake is corrupt"
# rather than "my library is too old" - and that client is already released, so the only
# place left to say so is the directory the operator will look at next (#97).
MIGRATION_NOTICE_PATH = "DATASHARD-MIGRATED-TO-ICEBERG-V2.txt"

_MIGRATION_NOTICE = """This table was migrated to the Apache Iceberg v2 layout by datashard {version}
on {when}.

IF A CLIENT FAILS ON THIS TABLE WITH A BARE KeyError (for example KeyError: 'schema_id'),
THE DATA IS FINE AND THE CLIENT IS TOO OLD. datashard 0.9.x and earlier cannot parse
Iceberg metadata; they read the snake_case format this table no longer uses.

    pip install --upgrade 'datashard>={version}'

There is no downgrade. The pre-0.10 metadata is preserved beside the new metadata until
garbage_collect() reclaims it, and the previous version hint was renamed to
metadata.version-hint.text.migrated.

This table is now readable by any Iceberg engine - DuckDB's iceberg extension, pyiceberg,
Spark, Trino - directly from this directory. datashard must remain its only WRITER until
the REST catalog client in 1.0.

This file is a note for humans. Nothing reads it, and deleting it changes nothing.
"""


def write_migration_notice(storage: Any) -> None:
    """Leave the human-readable breadcrumb described above. Never fails a migration."""
    from datetime import datetime, timezone

    from . import __version__

    try:
        storage.write_file(
            MIGRATION_NOTICE_PATH,
            _MIGRATION_NOTICE.format(
                version=__version__, when=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            ).encode("utf-8"),
        )
    except Exception as e:  # noqa: BLE001 - a note must never fail the operation it describes
        logger.warning(f"Could not write {MIGRATION_NOTICE_PATH}: {e}")


def _metadata_bytes(storage: Any) -> int:
    """Bytes currently under metadata/ - what migration adds to, before GC reclaims it."""
    try:
        return sum(size for _p, size in _sizes(storage, "metadata"))
    except Exception:  # noqa: BLE001 - a size estimate must never fail a migration
        return 0


def _sizes(storage: Any, prefix: str) -> List[Tuple[str, int]]:
    out: List[Tuple[str, int]] = []
    for rel in storage.list_files(prefix):
        try:
            out.append((rel, storage.get_size(rel)))
        except Exception:  # noqa: BLE001
            continue
    return out


# ------------------------------------------------------------------ migration

def _legacy_current(mm: MetadataManager, metadata_file: Optional[str]) -> Tuple[int, str]:
    """(version, filename) of the legacy table's committed metadata."""
    storage = mm.storage
    if metadata_file is not None:
        m = LEGACY_METADATA_FILE_RE.match(metadata_file) or METADATA_FILE_RE.match(metadata_file)
        if not m:
            raise ValueError(f"{metadata_file!r} is not a metadata file name")
        return int(m.group(1)), metadata_file
    try:
        text = storage.read_file(LEGACY_HINT_PATH).decode("utf-8").strip()
    except FileNotFoundError:
        text = ""
    if text.isdigit():
        return int(text), f"v{text}.metadata.json"
    m = LEGACY_METADATA_FILE_RE.match(text) or METADATA_FILE_RE.match(text)
    if m and storage.exists(f"metadata/{text}"):
        return int(m.group(1)), text
    # No usable hint: scan, refusing to guess between several files at one version (#60)
    candidates: Dict[int, List[str]] = {}
    for rel in storage.list_files("metadata"):
        base = rel.replace("\\", "/").rsplit("/", 1)[-1]
        parent = rel.replace("\\", "/").rsplit("/", 1)[0] if "/" in rel else ""
        if parent not in ("", "metadata"):
            continue
        mm_ = LEGACY_METADATA_FILE_RE.match(base) or METADATA_FILE_RE.match(base)
        if mm_ and is_legacy_document(storage.read_json(f"metadata/{base}")):
            candidates.setdefault(int(mm_.group(1)), []).append(base)
    if not candidates:
        raise ValueError(f"No pre-0.10 datashard table found at {mm.table_path}")
    top = max(candidates)
    names = sorted(candidates[top])
    if len(names) > 1:
        raise AmbiguousMetadataError(
            f"{len(names)} legacy metadata files share version {top}: {names}. One was committed, "
            f"the others were left by failed commits. Pass metadata_file=<the committed one>."
        )
    return top, names[0]


def migrate_table(table_path: str, dry_run: bool = False, metadata_file: Optional[str] = None) -> Dict[str, Any]:
    """Migrate the pre-0.10 table at `table_path` to the Iceberg v2 layout.

    Data files are never rewritten or moved; only metadata is. Idempotent: a table
    that already carries an Iceberg metadata version is left alone.

    **Migration needs headroom.** The new metadata is written ALONGSIDE the old, which
    is only reclaimed by a later ``garbage_collect()``, so the table peaks at roughly
    its current size plus ``metadata_bytes_added`` before it shrinks. On one production
    table that peak was +46 %. Run with ``dry_run=True`` first: it measures the exact
    figure by encoding the new metadata in memory without writing it.

    Args:
        table_path: the table to migrate.
        dry_run: report what would be written and change nothing.
        metadata_file: the committed legacy metadata file, for the rare table whose
            version hint is missing AND whose highest version is ambiguous.

    Returns:
        A report dict:

        ``status``
            ``"migrated"``, ``"dry-run"``, or ``"already-migrated"``.
        ``table`` / ``location``
            the path migrated, and the URI foreign readers should be pointed at.
        ``from`` / ``to``
            the legacy metadata file read, and the Iceberg version written.
        ``snapshots`` / ``manifests`` / ``data_files``
            how many of each the migration rewrote or re-listed. `data_files` counts
            manifest ENTRIES rewritten, not parquet files touched - none are.
        ``metadata_bytes_now`` / ``metadata_bytes_added`` / ``peak_bytes``
            the metadata size before migration, the size migration adds, and the sum -
            the headroom the volume needs before the next ``garbage_collect()``
            reclaims the old metadata. All three are measured, not estimated: a dry
            run encodes the very bytes it would write. All three are absent from an
            ``already-migrated`` report.
        ``dropped_partition_fields``
            partition-spec fields discarded because pre-0.10 data was never
            partitioned by them (empty for almost every table).
        ``columns_foreign_readers_may_reject``
            columns whose EXISTING data files a foreign reader will refuse: a bare
            ``fixed``, and a ``uuid`` column, which this table stores as a parquet
            string (pyiceberg: "Cannot promote an string to uuid"). Migration does not
            rewrite data files, so the value says what will; datashard reads them either
            way. Empty for almost every table.
    """
    from .storage_backend import create_storage_backend

    mm = MetadataManager(table_path, create_storage_backend(table_path))
    versions, legacy = mm._metadata_versions_on_disk()
    if not (versions or legacy or mm.storage.exists(LEGACY_HINT_PATH)):
        raise ValueError(f"No pre-0.10 datashard table found at {table_path}")
    with mm._lock:
        return run_locked(mm.lock_provider, lambda: _migrate_locked(mm, dry_run, metadata_file))


def _migrate_locked(mm: MetadataManager, dry_run: bool, metadata_file: Optional[str]) -> Dict[str, Any]:
    started = Stopwatch.start()
    storage, table_path = mm.storage, mm.table_path
    versions, _legacy_names = mm._metadata_versions_on_disk()
    for v in sorted(versions, reverse=True):
        if not storage.has_content(f"metadata/{versions[v]}"):
            continue
        document = storage.read_json(f"metadata/{versions[v]}")
        if is_legacy_document(document):
            continue
        if _is_unfinished(storage, document):
            logger.warning(f"{table_path}: an interrupted migration left v{v}, which no client has used; migrating again")
            if not dry_run:
                storage.delete_file(f"metadata/{versions[v]}")
            break
        if not dry_run and (storage.exists(LEGACY_HINT_PATH) or storage.exists(MIGRATED_HINT_PATH)):
            finish_migration(mm, v, mm._dict_to_metadata(document))
        return {"status": "already-migrated", "version": v, "table": table_path}
    legacy_version, legacy_file = _legacy_current(mm, metadata_file)
    legacy_doc = storage.read_json(f"metadata/{legacy_file}")
    if not is_legacy_document(legacy_doc):
        return {"status": "already-migrated", "version": legacy_version, "table": table_path}
    legacy_md = legacy_dict_to_metadata(legacy_doc)
    mm.recorded_location = None  # legacy paths are table-relative
    location = mm.location_uri

    # Pre-0.10 partition specs were never applied to data files (files were not
    # split by partition; `partition_values` were free-form labels). Carrying one
    # into Iceberg metadata would promise a layout the data does not have, so it
    # is dropped - reported, never silently - and dropped BEFORE the manifests are
    # written, since they are stamped with the spec.
    dropped_spec = [pf.name for spec in legacy_md.partition_specs for pf in spec.fields]
    if dropped_spec:
        logger.warning(
            f"{table_path}: dropping the decorative partition spec {dropped_spec} - pre-0.10 "
            f"data files were never partitioned by it. Partitioning by value ships in 0.11."
        )
    legacy_md.partition_specs = [PartitionSpec(spec_id=0, fields=[])]
    legacy_md.default_spec_id = 0

    # Measured BEFORE anything is written, so the figure means the same thing
    # on a dry run and on the real one.
    metadata_bytes_now = _metadata_bytes(storage)
    rewriter = SnapshotRewriter(FileManager(table_path, mm, storage), location, dry_run=dry_run)
    outcome = CommitOutcome()
    try:
        new_md, unreadable = _migrated_metadata(legacy_md, rewriter.rewrite(legacy_md), location, table_path)
        new_version = legacy_version + 1
        report: Dict[str, Any] = {
            "status": "dry-run" if dry_run else "migrated", "table": table_path, "location": location,
            "from": legacy_file, "to": f"v{new_version}.metadata.json",
            "dropped_partition_fields": dropped_spec,
            "columns_foreign_readers_may_reject": sorted(unreadable),
            "metadata_bytes_now": metadata_bytes_now,
            "peak_bytes": metadata_bytes_now + rewriter.counts["metadata_bytes_added"],
            **rewriter.counts,
        }
        if dry_run:
            return report
        try:
            publish_version(mm, new_version, new_md, legacy_md, None, started, outcome, advance_hint=False)
        except ConcurrentModificationException as e:
            raise RuntimeError(f"metadata/v{new_version}.metadata.json already exists; refusing to overwrite") from e
    except BaseException:
        if outcome.state in (PREPARING, LOST):
            rewriter.discard()
        raise
    finish_migration(mm, new_version, new_md)
    mm.current_version = new_version
    logger.warning(f"Migrated {table_path} to Iceberg v2 (v{new_version}); there is no downgrade")
    return report


def _migrated_metadata(
    legacy_md: TableMetadata, snapshots: List[Snapshot], location: str, table_path: str
) -> Tuple[TableMetadata, Dict[str, str]]:
    """The Iceberg metadata, and the columns that Iceberg engines may refuse (#84)."""
    new_md = deepcopy(legacy_md)
    new_md.location = location
    new_md.snapshots = snapshots
    new_md.metadata_log = []
    new_md.last_commit_id = ""
    new_md.last_sequence_number = max(
        (s.sequence_number or 0 for s in snapshots), default=legacy_md.last_sequence_number
    )
    current = next((s for s in new_md.schemas if s.schema_id == new_md.current_schema_id), None)
    unreadable: Dict[str, str] = {}
    if current is not None and current.fields:
        new_md.properties[NAME_MAPPING_PROPERTY] = name_mapping_json(current)
        new_md.last_column_id = max(new_md.last_column_id, max(int(f["id"]) for f in current.fields))
        unreadable = legacy_unreadable_fields(current)
        if unreadable:
            logger.warning(
                f"{table_path}: columns {sorted(unreadable)} use types no Iceberg engine reads "
                f"reliably; datashard reads them, foreign readers may not. Suggested types: {unreadable}"
            )
    return new_md, unreadable


def _is_unfinished(storage: Any, document: Dict[str, Any]) -> bool:
    """Whether a migration was interrupted before any client could use the new version.

    Clients refuse the table while it has the old hint and no new one (version_hint.py), so
    the new version is the first of its history. Older clients can have committed since, or
    deleted its manifests as orphans, so it is not worth keeping.
    """
    return (
        storage.exists(LEGACY_HINT_PATH)
        and not storage.exists(MetadataManager.HINT_PATH)
        and not document.get("metadata-log")
    )


def finish_migration(mm: MetadataManager, version: int, metadata: TableMetadata) -> None:
    """The steps after the commit point. A second run completes them after a crash (#114).

    The old hint is renamed first. From then on, pre-0.10 clients find no table that they can
    write to. The new hint follows, which opens the table for the others.

    Raises:
        AmbiguousMetadataError: a pre-0.10 client has committed after the migration.
    """
    storage = mm.storage
    _refuse_diverged_history(mm, metadata)
    try:
        storage.write_file(MIGRATED_HINT_PATH, storage.read_file(LEGACY_HINT_PATH))
        storage.delete_file(LEGACY_HINT_PATH)
    except FileNotFoundError:
        pass
    mm._advance_hint(version)
    if not storage.exists(MIGRATION_NOTICE_PATH):
        write_migration_notice(storage)


def _refuse_diverged_history(mm: MetadataManager, metadata: TableMetadata) -> None:
    """Raise if the old hint names a snapshot that was committed beside the new history."""
    storage = mm.storage
    try:
        version, name = _named_by_legacy_hint(storage.read_file(LEGACY_HINT_PATH))
        document = storage.read_json(f"metadata/{name}")
    except FileNotFoundError:
        return
    if not is_legacy_document(document):
        return
    legacy = legacy_dict_to_metadata(document)
    last = next((s for s in legacy.snapshots if s.snapshot_id == legacy.current_snapshot_id), None)
    if last is None or any(s.snapshot_id == last.snapshot_id for s in metadata.snapshots):
        return
    versions, _legacy_names = mm._metadata_versions_on_disk()
    expired = (
        version < min(versions)
        and bool(metadata.snapshots)
        and last.timestamp_ms < min(s.timestamp_ms for s in metadata.snapshots)
    )
    if expired:
        return
    raise AmbiguousMetadataError(
        f"{mm.table_path}: metadata/{name}, which the old hint {LEGACY_HINT_PATH} names, has the snapshot "
        f"{last.snapshot_id} that the migrated table does not know. A datashard client older than 0.10 "
        f"probably committed to this table after its migration. Nothing was changed. Stop the old "
        f"clients and append the rows of that snapshot to the migrated table. Then rename "
        f"{LEGACY_HINT_PATH} to {MIGRATED_HINT_PATH}."
    )


def _named_by_legacy_hint(content: bytes) -> Tuple[int, str]:
    """(version, metadata file name) in the content of a pre-0.10 hint."""
    text = content.decode("utf-8", "replace").strip()
    if text.isdigit():
        return int(text), f"v{text}.metadata.json"
    match = LEGACY_METADATA_FILE_RE.match(text) or METADATA_FILE_RE.match(text)
    if match is None:
        raise FileNotFoundError(f"The old version hint names no metadata file: {text[:80]!r}")
    return int(match.group(1)), text


def __getattr__(name: str) -> Any:
    """`relocate_table` moved to datashard.relocate (#114); the old import path keeps working."""
    if name == "relocate_table":
        from .relocate import relocate_table

        return relocate_table
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

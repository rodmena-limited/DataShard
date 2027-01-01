"""
Migration and relocation that are interrupted or that meet another writer (#114).
"""
import glob
import json
import os
import shutil
import time

import pytest

from datashard import (
    AmbiguousMetadataError,
    ConcurrentModificationException,
    GarbageCollectionAborted,
    LegacyLayoutError,
    Schema,
    create_table,
    load_table,
    migrate as migrate_module,
    migrate_table,
)
from datashard.version_hint import LEGACY_HINT_PATH, MIGRATED_HINT_PATH

from .legacy_table import commit_with_the_old_client, make_legacy_table

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


IDS = [10, 11, 12, 20, 21, 22, 30, 31, 32, 99]


@pytest.fixture
def legacy(tmp_path):
    path, ids = make_legacy_table(str(tmp_path / "old"))
    assert ids == IDS
    return path


def _rows(path):
    return sorted(r["id"] for r in load_table(path).scan())


def _has(path, name):
    return os.path.exists(os.path.join(path, name))


# ------------------------------------------------------------------ migrate

def test_migrate_retires_the_old_hint(legacy):
    assert migrate_table(legacy)["status"] == "migrated"
    assert not _has(legacy, LEGACY_HINT_PATH) and _has(legacy, MIGRATED_HINT_PATH)
    assert _rows(legacy) == IDS
    assert migrate_table(legacy)["status"] == "already-migrated"


def _interrupt_migration(legacy, monkeypatch, target, name):
    def interrupted(*_args, **_kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(target, name, interrupted)
        with pytest.raises(KeyboardInterrupt):
            migrate_table(legacy)


def _migrate_with_both_hints(legacy, monkeypatch):
    """What 0.11 left when it was killed: the new hint is written, the old one is still there."""
    with monkeypatch.context() as patch:
        patch.setattr(migrate_module, "finish_migration", lambda mm, version, _metadata: mm._advance_hint(version))
        migrate_table(legacy)
    assert _has(legacy, LEGACY_HINT_PATH) and _has(legacy, "metadata/version-hint.text")


def test_a_migration_that_was_interrupted_before_the_old_hint_was_retired_starts_again(legacy, monkeypatch):
    _interrupt_migration(legacy, monkeypatch, migrate_module, "finish_migration")
    assert _has(legacy, LEGACY_HINT_PATH) and not _has(legacy, "metadata/version-hint.text")
    with pytest.raises(LegacyLayoutError, match="interrupted"):
        load_table(legacy)
    assert not _has(legacy, "metadata/version-hint.text")
    assert migrate_table(legacy, dry_run=True)["status"] == "dry-run"
    assert migrate_table(legacy)["status"] == "migrated"
    assert not _has(legacy, LEGACY_HINT_PATH) and _has(legacy, MIGRATED_HINT_PATH)
    assert _rows(legacy) == IDS


def test_a_migration_that_was_interrupted_before_the_new_hint_was_written_is_finished(legacy, monkeypatch):
    _interrupt_migration(legacy, monkeypatch, migrate_module.MetadataManager, "_advance_hint")
    assert not _has(legacy, LEGACY_HINT_PATH) and not _has(legacy, "metadata/version-hint.text")
    assert migrate_table(legacy)["status"] == "already-migrated"
    assert _has(legacy, "metadata/version-hint.text") and _has(legacy, migrate_module.MIGRATION_NOTICE_PATH)
    assert _rows(legacy) == IDS


def test_rows_that_an_old_client_adds_to_an_interrupted_migration_are_migrated(legacy, monkeypatch):
    _interrupt_migration(legacy, monkeypatch, migrate_module, "finish_migration")
    commit_with_the_old_client(legacy)
    for path in glob.glob(legacy + "/metadata/*-m0.avro"):
        os.remove(path)
    assert migrate_table(legacy)["status"] == "migrated"
    assert len(_rows(legacy)) > len(IDS) and load_table(legacy).verify(deep=True)["ok"]


def test_nothing_is_collected_while_the_old_hint_exists(legacy, monkeypatch):
    _migrate_with_both_hints(legacy, monkeypatch)
    commit_with_the_old_client(legacy)
    with pytest.raises(GarbageCollectionAborted, match="Run 'datashard migrate"):
        load_table(legacy).garbage_collect()
    os.remove(os.path.join(legacy, LEGACY_HINT_PATH))
    load_table(legacy).garbage_collect()


def test_a_table_that_was_never_old_gets_no_notice(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    assert migrate_table(table.table_path)["status"] == "already-migrated"
    assert not _has(table.table_path, migrate_module.MIGRATION_NOTICE_PATH)


def test_a_path_without_a_table_is_left_alone(tmp_path):
    with pytest.raises(ValueError, match="No pre-0.10 datashard table"):
        migrate_table(str(tmp_path / "typo" / "path"))
    assert os.listdir(tmp_path) == []


def test_a_dry_run_leaves_the_old_hint(legacy, monkeypatch):
    _migrate_with_both_hints(legacy, monkeypatch)
    migrate_table(legacy, dry_run=True)
    assert _has(legacy, LEGACY_HINT_PATH)


def test_a_commit_of_an_old_client_after_the_migration_is_reported(legacy, monkeypatch):
    _migrate_with_both_hints(legacy, monkeypatch)
    commit_with_the_old_client(legacy)
    hint = open(os.path.join(legacy, LEGACY_HINT_PATH)).read()
    with pytest.raises(AmbiguousMetadataError, match="older than 0.10"):
        migrate_table(legacy)
    assert open(os.path.join(legacy, LEGACY_HINT_PATH)).read() == hint
    assert not _has(legacy, MIGRATED_HINT_PATH)
    os.rename(os.path.join(legacy, LEGACY_HINT_PATH), os.path.join(legacy, MIGRATED_HINT_PATH))
    assert migrate_table(legacy)["status"] == "already-migrated"


def test_an_expired_snapshot_is_no_second_history(legacy, monkeypatch):
    _migrate_with_both_hints(legacy, monkeypatch)
    table = load_table(legacy)
    for i in range(14):
        table.append_records([{"id": 10 + i}])
    table.expire_snapshots(retain_last=1)
    old = time.time() - 7200
    for path in glob.glob(legacy + "/metadata/v*.metadata.json"):
        if "-" not in os.path.basename(path):
            os.utime(path, (old, old))
    hidden = os.path.join(legacy, "hidden")
    os.rename(os.path.join(legacy, LEGACY_HINT_PATH), hidden)
    table.garbage_collect()
    os.rename(hidden, os.path.join(legacy, LEGACY_HINT_PATH))
    assert migrate_table(legacy)["status"] == "already-migrated"
    assert not _has(legacy, LEGACY_HINT_PATH)


def test_a_failed_migration_leaves_the_table_as_it_was(legacy, monkeypatch):
    before = {p: os.path.getsize(p) for p in glob.glob(legacy + "/**", recursive=True) if os.path.isfile(p)}

    def fail(*_args, **_kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("datashard.local_backend.LocalStorageBackend.create_exclusive", fail)
    with pytest.raises(OSError, match="No space"):
        migrate_table(legacy)
    after = {p: os.path.getsize(p) for p in glob.glob(legacy + "/**", recursive=True) if os.path.isfile(p)}
    assert {p for p in after if ".locks" not in p} == {p for p in before if ".locks" not in p}


# ------------------------------------------------------------------ relocate

@pytest.fixture
def moved(tmp_path):
    table = create_table(str(tmp_path / "before"), SCHEMA)
    for i in range(3):
        table.append_records([{"id": i}])
    path = str(tmp_path / "after")
    shutil.move(table.table_path, path)
    return path


def _markers(path):
    return [json.load(open(p))["file_path"] for p in glob.glob(path + "/metadata/inflight/*")]


def test_relocate_marks_every_manifest_it_writes(moved, monkeypatch):
    table = load_table(moved)
    seen = {}
    real = table.metadata_manager.commit

    def commit(base, new, **kwargs):
        seen["markers"] = set(_markers(moved))
        seen["lists"] = {s.manifest_list for s in new.snapshots}
        seen["new"] = {
            os.path.relpath(p, moved) for p in glob.glob(moved + "/metadata/*.avro")
            if os.path.getmtime(p) > started
        }
        return real(base, new, **kwargs)

    for path in glob.glob(moved + "/metadata/*.avro"):
        os.utime(path, (1, 1))
    started = time.time() - 60
    monkeypatch.setattr(table.metadata_manager, "commit", commit)
    counts = table.relocate()
    assert counts["snapshots"] == counts["manifests"] == 3
    assert seen["new"] == seen["markers"] and seen["lists"] <= seen["markers"] and len(seen["new"]) == 6
    assert _markers(moved) == []
    assert load_table(moved).relocate() == {"snapshots": 0, "manifests": 0, "data_files": 0}


def test_a_collection_during_a_long_relocation_keeps_the_new_manifests(moved, monkeypatch):
    table = load_table(moved)
    real = table.metadata_manager.commit

    def commit(base, new, **kwargs):
        for path in glob.glob(moved + "/metadata/*.avro"):
            os.utime(path, (time.time() - 7200,) * 2)
        load_table(moved).garbage_collect()
        return real(base, new, **kwargs)

    monkeypatch.setattr(table.metadata_manager, "commit", commit)
    table.relocate()
    assert _rows(moved) == [0, 1, 2]
    assert load_table(moved).verify(deep=True)["ok"]


def test_a_missing_manifest_stops_the_relocation(moved, monkeypatch):
    table = load_table(moved)
    before = set(glob.glob(moved + "/metadata/*"))
    real = table.storage.list_files

    def list_files(prefix):
        for path in set(glob.glob(moved + "/metadata/*-m0.avro")) - before:
            os.remove(path)
        return real(prefix)

    monkeypatch.setattr(table.storage, "list_files", list_files)
    with pytest.raises(RuntimeError, match="are gone"):
        table.relocate()
    assert {p for p in glob.glob(moved + "/metadata/*") if os.path.isfile(p)} == {p for p in before if os.path.isfile(p)}
    assert _rows(moved) == [0, 1, 2]


def test_a_missing_manifest_of_an_expired_snapshot_does_not_stop_the_relocation(moved, monkeypatch):
    """Another writer expires a snapshot after its manifests were rewritten."""
    table = load_table(moved)
    real, fired = table.metadata_manager.commit, []

    def commit(base, new, **kwargs):
        if not fired:
            first = min(new.snapshots, key=lambda s: s.sequence_number)
            fired.append(first.manifest_list)
            load_table(moved).expire_snapshots(retain_last=2)
            os.remove(os.path.join(moved, first.manifest_list.lstrip("/")))
        return real(base, new, **kwargs)

    monkeypatch.setattr(table.metadata_manager, "commit", commit)
    table.relocate()
    assert fired and _rows(moved) == [0, 1, 2]
    assert len(load_table(moved).snapshots()) == 2


def _commit_before_the_create(table, moved, monkeypatch, times):
    real, count = table.metadata_manager.commit, []

    def commit(base, new, **kwargs):
        if len(count) < times:
            count.append(1)
            load_table(moved).append_records([{"id": 10 + len(count)}])
        return real(base, new, **kwargs)

    monkeypatch.setattr(table.metadata_manager, "commit", commit)


def test_relocate_continues_after_commits_of_others(moved, monkeypatch):
    table = load_table(moved)
    _commit_before_the_create(table, moved, monkeypatch, times=4)
    counts = table.relocate()
    assert counts["manifests"] == 7
    assert _rows(moved) == [0, 1, 2, 11, 12, 13, 14]
    assert load_table(moved).location == "file://" + os.path.realpath(moved)
    assert _markers(moved) == []


def test_relocate_gives_up_after_five_conflicts(moved, monkeypatch):
    table = load_table(moved)
    _commit_before_the_create(table, moved, monkeypatch, times=5)
    with pytest.raises(ConcurrentModificationException):
        table.relocate()
    assert _rows(moved) == [0, 1, 2, 11, 12, 13, 14, 15]
    assert _markers(moved) == []


def test_a_relocated_table_reads_the_same_in_duckdb(moved):
    duckdb = pytest.importorskip("duckdb")
    load_table(moved).relocate()
    con = duckdb.connect()
    try:
        con.execute("INSTALL iceberg; LOAD iceberg")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"DuckDB's iceberg extension is not available: {e}")
    rows = con.execute(f"SELECT id FROM iceberg_scan('{moved}') ORDER BY id").fetchall()
    assert rows == [(0,), (1,), (2,)]

"""
What a suspended writer reports after others have repaired or rewritten its commit, and what the
version that takes its snapshot back contains (#107).
"""
import errno
import glob
import json
import os
import shutil

import pytest

from datashard import (
    AmbiguousCommitError,
    Schema,
    attempt_files,
    create_table,
    load_table,
)
from datashard.snapshot_manager import SnapshotManager

from .commit_helpers import (
    NoLock,
    collect_after,
    files_of,
    lose_a_data_file_in_the_create,
    rows_of,
    suspend_until,
)


def _schema(name="id", kind="long"):
    return Schema(schema_id=1, fields=[{"id": 1, "name": name, "type": kind, "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), _schema())
    table.append_records([{"id": 1}])
    return table


def _newest_version(table):
    manager = load_table(table.table_path).metadata_manager
    manager.refresh()
    return manager.current_version


def _pause_after_the_create(table, monkeypatch, meanwhile):
    """`meanwhile` runs right after this table's next version is stored. Then 30 hours have passed
    for the writer."""
    table.metadata_manager.lock_provider = NoLock()
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        real(path, content)
        if not fired:
            fired.append(path)
            meanwhile()
            suspend_until(monkeypatch, 30)

    monkeypatch.setattr(table.storage, "create_exclusive", create)


def _rewrite_expire_and_collect(table):
    other = load_table(table.table_path)
    other.rewrite_data_files(min_input_files=2)
    other.expire_snapshots(retain_last=1, compact_manifests=False)
    return collect_after(table, 30)["data_files"]


@pytest.mark.parametrize("before, added", [([], []), ([], [9]), ([8], []), ([8], [9])])
def test_a_snapshot_without_files_that_an_operator_deleted(table, monkeypatch, before, added):
    """The rows are not in the table, and no snapshot names their file any more. Others append
    `before` and after the operator deletes the snapshots back to the last readable one."""
    def then():
        other = load_table(table.table_path)
        for number in before:
            other.append_records([{"id": number}])
        manager = SnapshotManager(other.metadata_manager)
        for _ in range(1 + len(before)):
            assert manager.delete_snapshot(manager.get_current_snapshot().snapshot_id)
        for number in added:
            other.append_records([{"id": number}])

    lose_a_data_file_in_the_create(table, monkeypatch, then)
    with pytest.raises(AmbiguousCommitError, match="do not show that another commit replaced the rows") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert rows_of(table) == [1, *added]


@pytest.mark.parametrize("next_version", ["kept", "missing"])
def test_the_version_that_replaced_the_rows_decides(table, monkeypatch, next_version):
    collected = []

    def meanwhile():
        collected.append(_rewrite_expire_and_collect(table))
        if next_version == "missing":
            os.remove(table.table_path + "/metadata/v4.metadata.json")

    _pause_after_the_create(table, monkeypatch, meanwhile)
    if next_version == "kept":
        assert table.append_records([{"id": 2}]) is True
    else:
        with pytest.raises(AmbiguousCommitError) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "unknown"
    assert collected == [2]
    assert rows_of(table) == [1, 2]


def test_a_writer_that_is_suspended_while_it_looks_for_its_files(table, monkeypatch):
    """The maintenance runs between the create and the look at the newest version."""
    real_create, real_missing, collected = table.storage.create_exclusive, attempt_files.AttemptFiles.missing, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real_create(path, content)
        suspend_until(monkeypatch, 2)

    def missing(self, paths):
        collected.append(_rewrite_expire_and_collect(table))
        return real_missing(self, paths)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    monkeypatch.setattr(attempt_files.AttemptFiles, "missing", missing)
    assert table.append_records([{"id": 2}]) is True
    assert collected == [2]
    assert rows_of(table) == [1, 2]


@pytest.mark.parametrize("built_on", [False, True])
def test_the_schema_of_a_first_append_that_is_taken_back(tmp_path, monkeypatch, built_on):
    table = create_table(str(tmp_path / "new"))

    def then():
        if built_on:
            load_table(table.table_path).set_properties({"owner": "other"})

    lose_a_data_file_in_the_create(table, monkeypatch, then)
    with pytest.raises(AmbiguousCommitError if built_on else FileNotFoundError) as caught:
        table.append_records([{"id": 2}], schema=_schema())
    assert caught.value.commit_outcome == ("unknown" if built_on else "not_committed")
    metadata = load_table(table.table_path).metadata_manager.refresh()
    assert any(schema.fields for schema in metadata.schemas) is built_on
    if built_on:
        assert "schemas" in str(caught.value)
        return
    load_table(table.table_path).append_records([{"name": "a"}], schema=_schema("name", "string"))
    assert [row["name"] for row in load_table(table.table_path).scan()] == ["a"]


def test_a_restored_snapshot_names_no_missing_parent(table, monkeypatch):
    table.append_records([{"id": 10}])
    lose_a_data_file_in_the_create(
        table, monkeypatch,
        lambda: load_table(table.table_path).expire_snapshots(retain_last=1, compact_manifests=False),
    )
    with pytest.raises(FileNotFoundError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, 10]
    snapshots = load_table(table.table_path).metadata_manager.refresh().snapshots
    assert [s.parent_snapshot_id for s in snapshots] == [None]


@pytest.mark.parametrize("hours, failures, outcome", [
    (0, 99, "not_committed"), (2, 99, "unknown"), (2, 1, "not_committed"),
])
def test_a_failed_create_when_the_versions_cannot_be_listed(table, monkeypatch, hours, failures, outcome):
    """Garbage collection cannot have deleted the version in a short attempt."""
    before, listed = files_of(table), []
    list_files = table.storage.list_files

    def failing(prefix):
        listed.append(prefix)
        if len(listed) <= failures:
            raise OSError(errno.EIO, "no listing")
        return list_files(prefix)

    def create(path, content):
        suspend_until(monkeypatch, hours)
        monkeypatch.setattr(table.storage, "list_files", failing)
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    with pytest.raises(AmbiguousCommitError if outcome == "unknown" else OSError) as caught:
        table.append_records([{"id": 2}])
    assert listed == ["metadata"] * min(failures + 1, 3)
    assert caught.value.commit_outcome == outcome
    assert (files_of(table) == before) is (outcome == "not_committed")
    assert rows_of(table) == [1]


# ------------------------------------------------------------------ files that may be gone

@pytest.mark.parametrize("another_commit", [False, True])
@pytest.mark.parametrize("expire", [False, True])
def test_a_manifest_that_the_commit_itself_replaced_may_be_gone(table, monkeypatch, expire, another_commit):
    """The commit writes a manifest again without the deleted file, and then merges all manifests.
    No snapshot names the manifest in between."""
    table.set_properties({"datashard.manifest.compaction-threshold": "2"})
    with table.new_transaction() as tx:
        tx.append_data([{"id": 10}])
        tx.append_data([{"id": 11}])
        written = list(tx._written_files)
    version, collected = _newest_version(table), []

    def meanwhile():
        if another_commit:
            load_table(table.table_path).set_properties({"owner": "other"})
        collected.append(collect_after(table, 30)["manifest_files"])

    _pause_after_the_create(table, monkeypatch, meanwhile)
    with table.new_transaction() as tx:
        tx.delete_files([written[0]])
        if expire:
            tx.expire_snapshots(retain_last=1)
    assert collected[0] >= 1
    assert rows_of(table) == [1, 11]
    assert _newest_version(table) == version + 1 + another_commit
    load_table(table.table_path).garbage_collect()
    assert rows_of(table) == [1, 11]


def test_a_commit_is_not_taken_back_to_a_snapshot_without_files(table, monkeypatch):
    """The commit had expired the snapshot before it, and a collection has deleted the files of that
    one. Then the data file of the commit is lost."""
    table.append_records([{"id": 10}])
    earlier, collected = {f.file_path for f in table._get_all_data_files()}, []

    def meanwhile():
        collected.append(collect_after(table, 30)["manifest_files"])
        for path in {f.file_path for f in load_table(table.table_path)._get_all_data_files()} - earlier:
            os.remove(f"{table.table_path}/{path.lstrip('/')}")
            collected.append(path)

    _pause_after_the_create(table, monkeypatch, meanwhile)
    version = _newest_version(table)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    tx.expire_snapshots(retain_last=1)
    with pytest.raises(AmbiguousCommitError, match="files of the snapshot before it are missing too") as caught:
        tx.commit()
    assert caught.value.commit_outcome == "unknown"
    assert collected[0] >= 1 and len(collected) == 2
    assert _newest_version(table) == version + 1
    assert {f.file_path for f in load_table(table.table_path)._get_all_data_files()} == {*earlier, collected[1]}


def test_the_snapshot_that_is_needed_again_is_protected(table, monkeypatch):
    """The commit had expired it, so a collection that starts now does not find it in the table."""
    table.append_records([{"id": 10}])
    needed = {f.file_path.lstrip("/") for f in table._get_all_data_files()}
    lose_a_data_file_in_the_create(table, monkeypatch)
    create, marked = table.storage.create_exclusive, []

    def watch(path, content):
        for marker in glob.glob(table.table_path + "/metadata/inflight/*"):
            with open(marker) as f:
                marked.append((path, json.load(f)["file_path"]))
        create(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", watch)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    tx.expire_snapshots(retain_last=1)
    with pytest.raises(FileNotFoundError) as caught:
        tx.commit()
    assert caught.value.commit_outcome == "not_committed"
    assert needed <= {path for version, path in marked if version.endswith("v5.metadata.json")}
    assert not needed & {path for version, path in marked if version.endswith("v4.metadata.json")}
    assert rows_of(table) == [1, 10]
    assert len(load_table(table.table_path).snapshots()) == 1
    load_table(table.table_path).garbage_collect()
    assert rows_of(table) == [1, 10]


# ------------------------------------------------------------------ relocation

@pytest.fixture
def moved(table, tmp_path):
    for number in (2, 3):
        table.append_records([{"id": number}])
    shutil.move(table.table_path, str(tmp_path / "moved"))
    return load_table(str(tmp_path / "moved"))


def test_a_relocation_that_is_suspended_during_maintenance(moved, monkeypatch):
    collected = []

    def meanwhile():
        load_table(moved.table_path).expire_snapshots(retain_last=1, compact_manifests=False)
        collected.append(collect_after(moved, 30)["manifest_files"])

    _pause_after_the_create(moved, monkeypatch, meanwhile)
    assert moved.relocate()["snapshots"] == 3
    assert collected[0] >= 1
    assert load_table(moved.table_path).location.endswith("moved")
    assert rows_of(moved) == [1, 2, 3]


def test_a_relocation_without_its_manifests_is_taken_back(moved, monkeypatch):
    before = files_of(moved)
    old_location = moved.location
    moved.metadata_manager.lock_provider = NoLock()
    real, fired = moved.storage.create_exclusive, []

    def create(path, content):
        if not fired:
            fired.append(path)
            for name in files_of(moved) - before:
                if name.endswith(".avro"):
                    os.remove(f"{moved.table_path}/{name}")
            suspend_until(monkeypatch, 30)
        real(path, content)

    monkeypatch.setattr(moved.storage, "create_exclusive", create)
    with pytest.raises((FileNotFoundError, RuntimeError)):
        moved.relocate()
    fresh = load_table(moved.table_path)
    assert fresh.location == old_location
    assert rows_of(moved) == [1, 2, 3]
    assert len(fresh.snapshots()) == 3
    fresh.garbage_collect()
    assert fresh.relocate()["snapshots"] == 3
    assert rows_of(moved) == [1, 2, 3]

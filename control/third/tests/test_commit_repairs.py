"""
What a suspended writer reports after others have repaired or rewritten its commit, and what the
version that takes its snapshot back contains (#107).
"""
import errno
import os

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
    raise_on,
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


def _rewrite_expire_and_collect(table):
    other = load_table(table.table_path)
    other.rewrite_data_files(min_input_files=2)
    other.expire_snapshots(retain_last=1, compact_manifests=False)
    return collect_after(table, 30)["data_files"]


@pytest.mark.parametrize("added", [[], [9]])
def test_a_snapshot_without_files_that_an_operator_deleted(table, monkeypatch, added):
    """The rows are not in the table, and no snapshot names their file any more."""
    def then():
        manager = SnapshotManager(load_table(table.table_path).metadata_manager)
        assert manager.delete_snapshot(manager.get_current_snapshot().snapshot_id)
        for number in added:
            load_table(table.table_path).append_records([{"id": number}])

    lose_a_data_file_in_the_create(table, monkeypatch, then)
    with pytest.raises(AmbiguousCommitError, match="do not show that another commit replaced the rows") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert rows_of(table) == [1, *added]


@pytest.mark.parametrize("next_version", ["kept", "missing"])
def test_the_version_that_replaced_the_rows_decides(table, monkeypatch, next_version):
    real, collected = table.storage.create_exclusive, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real(path, content)
        collected.append(_rewrite_expire_and_collect(table))
        if next_version == "missing":
            os.remove(table.table_path + "/metadata/v4.metadata.json")
        suspend_until(monkeypatch, 30)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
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
    real_create, real_gone, collected = table.storage.create_exclusive, attempt_files.AttemptFiles.gone, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real_create(path, content)
        suspend_until(monkeypatch, 2)

    def gone(self):
        collected.append(_rewrite_expire_and_collect(table))
        return real_gone(self)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    monkeypatch.setattr(attempt_files.AttemptFiles, "gone", gone)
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


@pytest.mark.parametrize("hours", [0, 2])
def test_a_failed_create_when_the_versions_cannot_be_listed(table, monkeypatch, hours):
    """Garbage collection cannot have deleted the version in a short attempt."""
    before, fired = files_of(table), []

    def create(path, content):
        suspend_until(monkeypatch, hours)
        no_listing = OSError(errno.EIO, "no listing")
        fired.append(raise_on(table.storage, monkeypatch, "list_files", lambda p: p == "metadata", no_listing))
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    with pytest.raises(AmbiguousCommitError if hours else OSError) as caught:
        table.append_records([{"id": 2}])
    assert fired == [["metadata"]]
    assert caught.value.commit_outcome == ("unknown" if hours else "not_committed")
    assert (files_of(table) == before) is (hours == 0)
    assert rows_of(table) == [1]

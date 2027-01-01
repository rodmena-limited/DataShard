"""
A writer that is suspended for hours inside a commit, while other writers commit and garbage
collection runs (#107, #109).
"""
import glob
import os
import time

import pytest

from datashard import AmbiguousCommitError, Schema, create_table, load_table

from .commit_helpers import NoLock, others_commit_and_collect, raise_on, rows_of, stall

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _suspend_until(monkeypatch, hours):
    """Let `hours` pass for this process, while its CLOCK_MONOTONIC stood still."""
    real = time.time
    monkeypatch.setattr("datashard.elapsed.time.time", lambda: real() + hours * 3600)


@pytest.mark.parametrize("kind", ["rows", "metadata"])
def test_a_stalled_writer_notices_that_fewer_versions_are_kept_now(table, monkeypatch, kind):
    """Version 3 is collected after two commits, because another writer has lowered the limit."""
    def meanwhile():
        load_table(table.table_path).set_properties({"write.metadata.previous-versions-max": "1"})
        others_commit_and_collect(table, 4)

    fired = stall(table, monkeypatch, meanwhile)
    if kind == "rows":
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2, 100, 101, 102, 103]
    else:
        with pytest.raises(AmbiguousCommitError):
            table.set_properties({"owner": "me"})
        assert rows_of(table) == [1, 100, 101, 102, 103]
    assert fired == ["metadata/v3.metadata.json"]


def _collect_after(table, hours):
    for path in glob.glob(table.table_path + "/**", recursive=True):
        if os.path.isfile(path):
            then = os.path.getmtime(path) - hours * 3600
            os.utime(path, (then, then))
    return load_table(table.table_path).garbage_collect()


@pytest.mark.parametrize("hours, collected", [(20, 0), (25, 1)])
def test_a_writer_that_was_suspended_before_the_create(table, monkeypatch, hours, collected):
    """Collectors ignore markers after 24 hours."""
    real, deleted = table.metadata_manager.encode_metadata, []

    def encode(metadata):
        if not deleted:
            deleted.append(_collect_after(table, hours)["data_files"])
            _suspend_until(monkeypatch, hours)
        return real(metadata)

    monkeypatch.setattr(table.metadata_manager, "encode_metadata", encode)
    if collected:
        with pytest.raises(FileNotFoundError) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1]
        assert not os.path.exists(table.table_path + "/metadata/v3.metadata.json")
    else:
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2]
    assert deleted == [collected]
    load_table(table.table_path).append_records([{"id": 3}])
    assert 3 in rows_of(table)


@pytest.mark.parametrize("hours, collected", [(20, 0), (25, 1)])
def test_a_writer_that_was_suspended_inside_the_create(table, monkeypatch, hours, collected):
    """The version is stored after its files were deleted: the next version takes it back."""
    real, deleted = table.storage.create_exclusive, []

    def create(path, content):
        if not deleted:
            deleted.append(_collect_after(table, hours)["data_files"])
            _suspend_until(monkeypatch, hours)
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    if collected:
        with pytest.raises(FileNotFoundError) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1]
        assert load_table(table.table_path).metadata_manager.refresh().last_sequence_number == 2
    else:
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2]
    assert deleted == [collected]
    load_table(table.table_path).append_records([{"id": 3}])
    assert 3 in rows_of(table)


def test_a_version_without_files_that_others_built_on_is_reported_as_unknown(table, monkeypatch):
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if not fired:
            fired.append(path)
            _collect_after(table, 25)
            _suspend_until(monkeypatch, 25)
        if path.endswith("v4.metadata.json"):
            raise OSError("injected")
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    with pytest.raises(AmbiguousCommitError, match="could not be reverted") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"


def test_an_unreadable_hint_after_a_stall(table, monkeypatch):
    """Others took version 3, and it was collected. The hint can be neither read nor written."""
    added = []

    def meanwhile():
        added.extend(others_commit_and_collect(table, 14))
        _suspend_until(monkeypatch, 2)
        for method in ("read_file", "write_file"):
            _break_hint(table, monkeypatch, method)

    fired = stall(table, monkeypatch, meanwhile)
    with pytest.raises(OSError, match="network is down") as caught:
        table.append_records([{"id": 2}])
    assert fired == ["metadata/v3.metadata.json"]
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, *added]
    assert not os.path.exists(table.table_path + "/metadata/v3.metadata.json")


def _break_hint(table, monkeypatch, method):
    real = getattr(table.storage, method)

    def call(path, *args):
        if path.endswith("version-hint.text"):
            raise OSError("network is down")
        return real(path, *args)

    monkeypatch.setattr(table.storage, method, call)


def test_an_interrupted_stalled_writer_does_not_claim_the_version_of_another(table, monkeypatch):
    """The interrupt arrives right after the create of a version that had been collected."""
    added = []
    stall(table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)))
    raise_on(table.storage, monkeypatch, "create_exclusive", lambda p: True, KeyboardInterrupt(), after=True)
    with pytest.raises(KeyboardInterrupt) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, *added]


@pytest.mark.parametrize("kind", ["rows", "metadata"])
def test_a_commit_that_others_built_on_is_recognised(table, monkeypatch, kind):
    """Twelve versions follow before this writer looks at the hint. The newest one names its
    snapshot, or its version and time in the metadata log."""
    others = 12 if kind == "rows" else 9
    real, fired = table.storage.create_exclusive, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real(path, content)
        if not fired:
            fired.append(path)
            other = load_table(table.table_path)
            for i in range(others):
                other.append_records([{"id": 100 + i}])
            _suspend_until(monkeypatch, 2)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    if kind == "rows":
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2, *range(100, 112)]
        assert len(load_table(table.table_path).snapshots()) == 14
    else:
        table.set_properties({"owner": "me"})
        assert load_table(table.table_path).metadata_manager.refresh().properties["owner"] == "me"

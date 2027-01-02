"""
What a transaction does with its files when the commit is interrupted or its answer is
unclear (#107), and when the base it was built on is gone (#111). S3 cases are in
test_s3_faults.py.
"""
import glob
import os

import pytest

from datashard import (
    AmbiguousCommitError,
    ConcurrentModificationException,
    LockTimeoutError,
    Schema,
    create_table,
    load_table,
)

from .commit_helpers import (
    NoLock,
    files_of,
    others_commit_and_collect,
    raise_on,
    rows_of,
    stall,
)

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


# ------------------------------------------------------------------ after the commit point

@pytest.mark.parametrize("error", [KeyboardInterrupt(), SystemExit(1), MemoryError()])
@pytest.mark.parametrize("method, matches, after", [
    ("create_exclusive", lambda p: True, True),
    ("write_file", lambda p: p.endswith("version-hint.text"), False),
    ("write_file", lambda p: p.endswith("version-hint.text"), True),
    ("delete_files", lambda p: True, False),
])
def test_an_interrupt_after_the_commit_point_keeps_the_rows(table, monkeypatch, method, matches, after, error):
    fired = raise_on(table.storage, monkeypatch, method, matches, error, after)
    with pytest.raises(type(error)) if not isinstance(error, MemoryError) else _either(MemoryError) as caught:
        table.append_records([{"id": 2}])
    assert fired
    if caught.value is not None:
        assert caught.value.commit_outcome == "committed"
    assert rows_of(table) == [1, 2]
    table.append_records([{"id": 3}])
    assert rows_of(table) == [1, 2, 3]


class _either:
    """Like pytest.raises, but the call may also succeed: an Exception after the commit
    point is not the caller's problem."""

    def __init__(self, kind):
        self.kind, self.value = kind, None

    def __enter__(self):
        return self

    def __exit__(self, kind, value, _traceback):
        self.value = value
        return kind is None or issubclass(kind, self.kind)


def test_rollback_after_a_commit_changes_nothing(table):
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    assert tx.commit()
    assert tx.rollback() is False
    assert rows_of(table) == [1, 2]


def test_a_second_interrupt_while_the_first_is_handled_keeps_the_rows(table, monkeypatch):
    raise_on(table.storage, monkeypatch, "write_file", lambda p: p.endswith("hint.text"), KeyboardInterrupt())
    raise_on(table.storage, monkeypatch, "delete_files", lambda p: True, KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        table.append_records([{"id": 2}])
    assert rows_of(table) == [1, 2]


# ------------------------------------------------------------------ before the commit point

@pytest.mark.parametrize("error", [KeyboardInterrupt(), OSError(28, "No space left on device")])
@pytest.mark.parametrize("method, matches", [
    ("write_markers", lambda items: any("snap-" in path for path, _content in items)),
    ("write_file", lambda p: "-m0.avro" in p),
    ("write_file", lambda p: "snap-" in p),
    ("create_exclusive", lambda p: True),
])
def test_a_failure_before_the_commit_point_leaves_no_files(table, monkeypatch, method, matches, error):
    before = files_of(table)
    fired = raise_on(table.storage, monkeypatch, method, matches, error)
    with pytest.raises(type(error)) as caught:
        table.append_records([{"id": 2}])
    assert fired
    assert caught.value.commit_outcome == "not_committed"
    assert files_of(table) == before
    assert rows_of(table) == [1]


def test_an_interrupted_data_write_leaves_no_file(table, monkeypatch):
    before = files_of(table)
    dfm = table.file_manager.data_file_manager
    real = dfm.write_data_file

    def interrupted(**kwargs):
        real(**kwargs)
        raise KeyboardInterrupt

    monkeypatch.setattr(dfm, "write_data_file", interrupted)
    with pytest.raises(KeyboardInterrupt):
        table.append_records([{"id": 2}])
    assert files_of(table) == before


def test_a_lock_timeout_is_reported_as_not_committed(table, monkeypatch):
    holder = load_table(table.table_path).metadata_manager.lock_provider
    holder.acquire()
    table.metadata_manager.lock_provider.lock.timeout = 0.05
    monkeypatch.setattr("datashard.transaction.COMMIT_TIMEOUT_SECONDS", 0.5)
    try:
        with pytest.raises(LockTimeoutError) as caught:
            table.append_records([{"id": 2}])
        assert isinstance(caught.value, TimeoutError)
        assert caught.value.commit_outcome == "not_committed"
    finally:
        holder.release()
    table.append_records([{"id": 3}])
    assert rows_of(table) == [1, 3]


def test_an_ambiguous_commit_keeps_files_and_markers(table, monkeypatch):
    def ambiguous(*_args, **_kwargs):
        raise AmbiguousCommitError("injected")

    before = files_of(table)
    monkeypatch.setattr(table.metadata_manager, "commit", ambiguous)
    with pytest.raises(AmbiguousCommitError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    new = files_of(table) - before
    assert sum(path.startswith("data/") for path in new) == 1
    assert any(path.startswith("metadata/inflight/") for path in new)


# ------------------------------------------------------------------ a writer that stalled

def test_a_stalled_writer_that_recreates_a_collected_version_commits_again(table, monkeypatch):
    added = []
    fired = stall(table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)))
    table.append_records([{"id": 2}])
    assert fired == ["metadata/v3.metadata.json"]
    assert rows_of(table) == [1, 2, *added]
    assert not os.path.exists(table.table_path + "/metadata/v3.metadata.json")


def test_a_stalled_metadata_change_reports_an_unknown_outcome(table, monkeypatch):
    added = []
    stall(table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)))
    with pytest.raises(AmbiguousCommitError) as caught:
        table.set_properties({"owner": "me"})
    assert caught.value.commit_outcome == "unknown"
    assert rows_of(table) == [1, *added]


def test_a_writer_that_is_only_a_few_versions_behind_gets_a_conflict(table, monkeypatch):
    other = load_table(table.table_path)
    stall(table, monkeypatch, lambda: [other.append_records([{"id": 50 + i}]) for i in range(3)])
    table.append_records([{"id": 2}])
    assert rows_of(table) == [1, 2, 50, 51, 52]


def test_a_hint_that_moved_on_within_the_kept_versions_is_still_a_commit(table, monkeypatch):
    """Another writer commits between this writer's create and its hint update."""
    other = load_table(table.table_path)
    table.metadata_manager.lock_provider = NoLock()
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        real(path, content)
        if not fired:
            fired.append(path)
            other.append_records([{"id": 3}])

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    table.append_records([{"id": 2}])
    assert rows_of(table) == [1, 2, 3]
    assert len(load_table(table.table_path).snapshots()) == 3


# ------------------------------------------------------------------ #111 a removed base

def _expire_and_collect(path):
    other = load_table(path)
    other.append_records([{"id": 10}])
    other.expire_snapshots(retain_last=1)
    other.garbage_collect(grace_period_ms=0, allow_short_grace=True)


@pytest.mark.parametrize("kind", ["append", "delete", "compact"])
def test_a_transaction_whose_base_expired_is_built_again(table, kind):
    table.append_records([{"id": 2}])
    first = table._get_all_data_files()[0].file_path
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 3}])
    if kind == "delete":
        tx.delete_files([first])
    if kind == "compact":
        tx.compact_manifests()
    _expire_and_collect(table.table_path)
    assert tx.commit()
    rows = [1, 2, 3, 10]
    if kind == "delete":
        rows = [r for r in rows if r in rows_of(table)]
        assert len(rows) == 3
    assert rows_of(table) == rows


def test_a_missing_manifest_list_of_the_current_snapshot_is_an_error(table):
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    (manifest_list,) = glob.glob(table.table_path + "/metadata/snap-*.avro")
    os.rename(manifest_list, manifest_list + ".gone")
    with pytest.raises(RuntimeError, match="Cannot read base snapshot manifest list") as caught:
        tx.commit()
    assert not isinstance(caught.value, ConcurrentModificationException)


def test_a_damaged_manifest_list_is_an_error(table):
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    (manifest_list,) = glob.glob(table.table_path + "/metadata/snap-*.avro")
    with open(manifest_list, "r+b") as f:
        f.truncate(20)
    with pytest.raises(RuntimeError, match="Cannot read base snapshot manifest list"):
        tx.commit()

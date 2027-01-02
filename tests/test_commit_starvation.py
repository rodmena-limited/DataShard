"""
A writer that keeps losing commit races takes the table lock for a whole attempt (#121).
"""
import os
import threading
import time

import pytest

from datashard import LockTimeoutError, Schema, create_table, load_table
from datashard.version_hint import TABLE_LOCK_PATH

from .commit_helpers import files_of, rows_of

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
THRESHOLD = "datashard.manifest.compaction-threshold"


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _rival(table, monkeypatch):
    """Another writer that commits in the middle of each attempt, if it gets the lock."""
    other, seen = load_table(table.table_path), []
    real = table.file_manager.create_manifest_list

    def create(*args, **kwargs):
        lock = table.storage.create_lock(TABLE_LOCK_PATH)
        free = lock.try_acquire()
        lock.release()
        seen.append("free" if free else "held")
        if free:
            other.append_records([{"id": 100 + len(seen)}])
        return real(*args, **kwargs)

    monkeypatch.setattr(table.file_manager, "create_manifest_list", create)
    return seen


def test_an_append_wins_after_three_lost_attempts(table, monkeypatch):
    seen = _rival(table, monkeypatch)
    table.append_records([{"id": 2}])
    assert seen == ["free"] * 3 + ["held"]
    assert rows_of(table) == [1, 2, 101, 102, 103]
    assert table.storage.create_lock(TABLE_LOCK_PATH).try_acquire()


def test_a_rewrite_wins_after_three_lost_attempts(table, monkeypatch):
    table.append_records([{"id": 2}])
    seen = _rival(table, monkeypatch)
    assert table.rewrite_data_files(min_input_files=2)["rewritten_files"] == 2
    assert seen == ["free"] * 3 + ["held"]
    assert rows_of(table) == [1, 2, 101, 102, 103]


def test_the_attempt_with_the_lock_is_made_when_the_time_is_over(table, monkeypatch):
    monkeypatch.setattr("datashard.transaction.COMMIT_TIMEOUT_SECONDS", 0.0)
    seen = _rival(table, monkeypatch)
    table.append_records([{"id": 2}])
    assert seen[-1] == "held"
    assert rows_of(table) == [1, 2, 101, 102, 103]


@pytest.mark.parametrize("before, after", [(3, 4), (8, 2)])
def test_an_attempt_with_the_lock_compacts_manifests_later(table, monkeypatch, before, after):
    """The threshold is 2, so the other attempts compact, and this one does it from 8 on."""
    table.set_properties({THRESHOLD: "0"})
    for i in range(2, before + 1):
        table.append_records([{"id": i}])
    table.set_properties({THRESHOLD: "2"})
    monkeypatch.setattr("datashard.transaction.OPTIMISTIC_ATTEMPTS", 0)
    table.append_records([{"id": 50}])
    metadata = table.metadata_manager.refresh()
    manifests = table.file_manager.read_manifest_list_file(metadata.snapshots[-1].manifest_list)
    assert len(manifests) == after
    assert rows_of(table) == [*range(1, before + 1), 50]


def _hold(table, seconds=None):
    """Hold the table lock in another object, for `seconds` or until the result is set."""
    release, taken = threading.Event(), threading.Event()

    def hold():
        lock = table.storage.create_lock(TABLE_LOCK_PATH)
        lock.acquire()
        taken.set()
        release.wait(seconds if seconds is not None else 60)
        lock.release()

    thread = threading.Thread(target=hold)
    thread.start()
    assert taken.wait(10)
    return release, thread


def test_an_append_outlasts_a_lock_that_is_held_longer_than_its_timeout(table):
    table.metadata_manager.lock_provider.lock.timeout = 0.1
    _release, thread = _hold(table, seconds=1.5)
    table.append_records([{"id": 2}])
    thread.join()
    assert rows_of(table) == [1, 2]


def test_an_append_gives_up_when_the_lock_is_never_free(table, monkeypatch):
    table.metadata_manager.lock_provider.lock.timeout = 0.05
    monkeypatch.setattr("datashard.transaction.COMMIT_TIMEOUT_SECONDS", 0.5)
    before = files_of(table)
    release, thread = _hold(table)
    started = time.monotonic()
    try:
        with pytest.raises(LockTimeoutError) as caught:
            table.append_records([{"id": 2}])
    finally:
        release.set()
        thread.join()
    assert caught.value.commit_outcome == "not_committed"
    assert 0.5 <= time.monotonic() - started < 20
    assert files_of(table) == before
    table.append_records([{"id": 3}])
    assert rows_of(table) == [1, 3]


def test_an_interrupt_in_an_attempt_with_the_lock_releases_it(table, monkeypatch):
    monkeypatch.setattr("datashard.transaction.OPTIMISTIC_ATTEMPTS", 0)
    before = files_of(table)

    def interrupted(*_args, **_kwargs):
        assert table.metadata_manager.lock_provider.is_held()
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(table.file_manager, "create_manifest_list", interrupted)
        with pytest.raises(KeyboardInterrupt) as caught:
            table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert files_of(table) == before
    assert not table.metadata_manager.lock_provider.is_held()
    table.append_records([{"id": 3}])
    assert rows_of(table) == [1, 3]
    assert not os.listdir(table.table_path + "/metadata/inflight")

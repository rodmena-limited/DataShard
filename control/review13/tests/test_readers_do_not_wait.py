"""
Threads that read through a Table object while another thread commits through it (#120).
"""
import threading
import time

import pytest

from datashard import Schema, create_table, load_table
from datashard.version_hint import TABLE_LOCK_PATH

from .commit_helpers import rows_of

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


class _Waiting:
    """Another process has the table lock, and a thread of this one waits for it."""

    def __init__(self, table, ids):
        self.lock = table.storage.create_lock(TABLE_LOCK_PATH)
        self.threads = [threading.Thread(target=table.append_records, args=([{"id": i}],)) for i in ids]
        self.manager = table.metadata_manager

    def __enter__(self):
        self.lock.acquire()
        for thread in self.threads:
            thread.start()
        deadline = time.monotonic() + 10
        while self.manager._commit_lock.acquire(blocking=False):
            self.manager._commit_lock.release()
            assert time.monotonic() < deadline
            time.sleep(0.01)
        return self

    def __exit__(self, *_exc):
        self.lock.release()
        for thread in self.threads:
            thread.join(60)


def test_a_reader_does_not_wait_for_a_writer_that_waits(table):
    with _Waiting(table, [2]) as waiting:
        started = time.monotonic()
        assert [r["id"] for r in table.scan()] == [1]
        assert table.row_count() == 1
        assert len(table.snapshots()) == 1
        assert time.monotonic() - started < 5
        assert waiting.threads[0].is_alive()
    assert rows_of(table) == [1, 2]


def test_a_reader_does_not_wait_for_an_attempt_with_the_lock(table, monkeypatch):
    monkeypatch.setattr("datashard.transaction.OPTIMISTIC_ATTEMPTS", 0)
    with _Waiting(table, [2]) as waiting:
        assert [r["id"] for r in table.scan()] == [1]
        assert waiting.threads[0].is_alive()
    assert rows_of(table) == [1, 2]


def test_commits_of_several_threads_wait_for_each_other(table):
    with _Waiting(table, range(2, 8)):
        pass
    assert rows_of(table) == list(range(1, 8))


def test_a_reader_repairs_the_hint_only_when_no_writer_has_the_lock(table):
    other = load_table(table.table_path)
    hint = table.table_path + "/metadata/version-hint.text"
    other.append_records([{"id": 2}])
    with open(hint, "w") as f:
        f.write("2")
    with _Waiting(other, [3]):
        assert sorted(r["id"] for r in other.scan()) == [1, 2]
        with open(hint) as f:
            assert f.read() == "2"
    assert rows_of(table) == [1, 2, 3]
    with open(hint) as f:
        assert f.read() == "4"


def test_the_known_version_does_not_move_back(table, monkeypatch):
    """A refresh reads version 2, and another thread reads version 3 before it returns."""
    manager, real = table.metadata_manager, table.metadata_manager._read_metadata_file
    fired = []

    def slow(path):
        document = real(path)
        if not fired:
            fired.append(path)
            load_table(table.table_path).append_records([{"id": 2}])
            thread = threading.Thread(target=manager.refresh)
            thread.start()
            thread.join(60)
            assert manager.current_version == 3
        return document

    monkeypatch.setattr(manager, "_read_metadata_file", slow)
    manager.refresh()
    assert fired == ["metadata/v2.metadata.json"]
    assert manager.current_version == 3


def test_a_reader_does_not_warn_between_the_two_writes_of_a_commit(table, monkeypatch, caplog):
    manager = table.metadata_manager
    real, seen = manager._advance_hint, []

    def advance(*args, **kwargs):
        if threading.current_thread() is threading.main_thread():
            reader = threading.Thread(target=lambda: seen.append(len(table.scan())))
            reader.start()
            reader.join(10)
        return real(*args, **kwargs)

    before = len(table.scan())
    monkeypatch.setattr(manager, "_advance_hint", advance)
    with caplog.at_level("INFO"):
        table.append_records([{"id": 77}])
    assert seen == [before + 1]
    lagged = [record.levelname for record in caplog.records if "lagged" in record.getMessage()]
    assert lagged and set(lagged) == {"INFO"}

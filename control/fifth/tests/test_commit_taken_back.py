"""
When a suspended writer takes its commit back, and what stops it (#107, #109).

It does so only if a file is missing. A collector that was killed leaves an announcement behind,
the process can be suspended once more, and the storage can fail.
"""
import errno
import os
import re
import time

import pytest

from datashard import AmbiguousCommitError, Schema, create_table, gc_intents, load_table
from datashard.local_backend import LocalStorageBackend

from .commit_helpers import (
    NoLock,
    collect_after,
    lose_a_data_file_in_the_create,
    rows_of,
    suspend_until,
)

STORAGE_CALLS = (
    "read_file", "write_file", "write_files", "write_control_file", "create_exclusive", "list_files",
    "list_files_with_mtime", "missing_files", "delete_file", "delete_files", "exists", "has_content",
    "get_modified_time", "sync_parent", "clock_ms",
)


def _new_table(path):
    table = create_table(
        str(path), Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
    )
    table.append_records([{"id": 1}])
    return table


@pytest.fixture
def table(tmp_path):
    return _new_table(tmp_path / "t")


def _versions(table):
    names = os.listdir(f"{table.table_path}/metadata")
    return sorted(int(name[1:].split(".")[0]) for name in names if re.match(r"v\d+\.metadata\.json$", name))


# ------------------------------------------------------------------ an announcement that was left

def _announce_after_the_create(table, monkeypatch, age):
    """A collector announces the files of this table's next version and is killed. The writer
    resumes `age` seconds later, after a pause of 30 hours."""
    table.metadata_manager.lock_provider = NoLock()
    real, intents = table.storage.create_exclusive, []

    def create(path, content):
        real(path, content)
        if intents:
            return
        other = load_table(table.table_path)
        files = [f.file_path.lstrip("/") for f in other._get_all_data_files()]
        intents.append(f"{table.table_path}/{gc_intents.write_intent(other.storage, files)}")
        then = os.path.getmtime(intents[0]) - age
        os.utime(intents[0], (then, then))
        suspend_until(monkeypatch, 30)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    return intents


@pytest.mark.parametrize("storage", ["local", "S3"])
def test_a_commit_whose_files_exist_is_not_taken_back(table, monkeypatch, storage):
    """A request to S3 that was sent before the collector was killed can arrive later."""
    monkeypatch.setattr(LocalStorageBackend, "atomic_write_failures", storage == "local")
    intents = _announce_after_the_create(table, monkeypatch, age=1800)
    if storage == "local":
        assert table.append_records([{"id": 2}]) is True
    else:
        with pytest.raises(AmbiguousCommitError, match="its last request can still arrive") as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "unknown"
    assert _versions(table) == [1, 2, 3]
    assert rows_of(table) == [1, 2]
    collect_after(table, 2)
    assert not os.path.exists(intents[0])
    assert rows_of(table) == [1, 2]


def test_a_writer_waits_until_the_announced_deletions_have_ended(table, monkeypatch):
    monkeypatch.setattr(gc_intents, "DELETIONS_END_AFTER_SECONDS", 1.5)
    monkeypatch.setattr(gc_intents, "_POLL_SECONDS", 0.05)
    intents = _announce_after_the_create(table, monkeypatch, age=0)
    started = time.monotonic()
    assert table.append_records([{"id": 2}]) is True
    assert time.monotonic() - started > 1.4
    assert os.path.exists(intents[0])
    assert _versions(table) == [1, 2, 3]
    assert rows_of(table) == [1, 2]


# ------------------------------------------------------------------ another pause

@pytest.mark.parametrize("others", ["append", "set properties", "do nothing"])
def test_another_long_pause_before_the_version_that_takes_it_back(table, monkeypatch, others):
    """Others commit versions 4 to 17 meanwhile, and version 4 is collected. The writer then creates
    a version 4 that no reader needs."""
    lose_a_data_file_in_the_create(table, monkeypatch)
    create, paused = table.storage.create_exclusive, []
    commits = 0 if others == "do nothing" else 14

    def pausing(path, content):
        if path.endswith("/v4.metadata.json") and not paused:
            paused.append(path)
            for number in range(commits):
                other = load_table(table.table_path)
                if others == "append":
                    other.append_records([{"id": 100 + number}])
                else:
                    other.set_properties({f"p{number}": "1"})
            if commits:
                collect_after(table, 2)
            assert not os.path.exists(f"{table.table_path}/{path}")
            suspend_until(monkeypatch, 2)
        create(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", pausing)
    with pytest.raises(AmbiguousCommitError, match="another long pause followed") as caught:
        table.append_records([{"id": 2}])
    assert paused and caught.value.commit_outcome == "unknown"
    if others == "do nothing":
        assert _versions(table) == [1, 2, 3, 4]
        assert rows_of(table) == [1]
        return
    assert _versions(table)[-1] == 17 and 4 not in _versions(table)
    with open(f"{table.table_path}/metadata/version-hint.text") as f:
        assert f.read() == "17"
    metadata = load_table(table.table_path).metadata_manager.refresh()
    assert len(metadata.snapshots) == (16 if others == "append" else 2)
    assert metadata.properties.get("p13") == (None if others == "append" else "1")


# ------------------------------------------------------------------ an error of the storage

@pytest.mark.parametrize("moment", ["before", "after"])
def test_one_error_of_the_storage_while_a_commit_is_taken_back(tmp_path, monkeypatch, moment):
    """The error occurs before or after the n-th call has done its work, for each n."""
    last = 0
    for n in range(1, 300):
        table = _new_table(tmp_path / str(n))
        table.append_records([{"id": 10}])
        with monkeypatch.context() as patch:
            patch.setattr("time.sleep", lambda seconds: None)
            failed = _fail_once(table, patch, n, moment)
            tx = table.new_transaction().begin()
            tx.append_data([{"id": 2}])
            tx.expire_snapshots(retain_last=1)
            with pytest.raises(OSError) as caught:
                tx.commit()
        assert (n, failed, caught.value.commit_outcome) == (n, failed, "not_committed")
        assert (n, failed, rows_of(table)) == (n, failed, [1, 10])
        if not failed:
            break
        last = n
    assert not failed and last > 15


def _fail_once(table, patch, n, moment):
    """The n-th call to the storage after the version without its data file was stored fails."""
    counting, calls, failed = [], [], []
    lose_a_data_file_in_the_create(table, patch, lambda: counting.append(True))

    def wrap(name):
        real = getattr(table.storage, name)

        def call(*args, **kwargs):
            if counting:
                calls.append(name)
            fails = bool(counting) and len(calls) == n and not failed
            if fails:
                failed.append(name)
            if not fails or moment == "after":
                result = real(*args, **kwargs)
            if fails:
                raise OSError(errno.EIO, "injected")
            return result

        patch.setattr(table.storage, name, call)

    for name in STORAGE_CALLS:
        wrap(name)
    return failed

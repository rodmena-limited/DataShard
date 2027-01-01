"""
When a suspended writer takes its commit back, and what stops it (#107, #109).

It does so only if a file is missing. A collector that was killed leaves an announcement behind,
the process can be suspended once more, and the storage can fail.
"""
import errno
import os
import re
import threading
import time

import pytest

from datashard import (
    AmbiguousCommitError,
    GarbageCollectionConflict,
    Schema,
    create_table,
    gc_intents,
    load_table,
)
from datashard.local_backend import LocalStorageBackend

from .commit_helpers import (
    NoLock,
    collect_after,
    lose_a_data_file_in_the_create,
    others_commit_and_collect,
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


def _new_data_files(table):
    known = {f.file_path.lstrip("/") for f in load_table(table.table_path)._get_all_data_files()}
    return [f"data/{name}" for name in os.listdir(f"{table.table_path}/data") if f"data/{name}" not in known]


def _announce(table, files, age):
    """A collector announced `files` `age` seconds ago and was killed. Returns the intent."""
    path = f"{table.table_path}/{gc_intents.write_intent(load_table(table.table_path).storage, files)}"
    then = os.path.getmtime(path) - age
    os.utime(path, (then, then))
    return path


# ------------------------------------------------------------------ an announcement that was left

def _announce_after_the_create(table, monkeypatch, age, then=lambda intent: None):
    """The data file of this table's next version is announced. The writer resumes `age` seconds
    later, after a pause of 30 hours."""
    table.metadata_manager.lock_provider = NoLock()
    real, intents = table.storage.create_exclusive, []

    def create(path, content):
        own = _new_data_files(table)
        real(path, content)
        if not intents:
            intents.append(_announce(table, own, age))
            suspend_until(monkeypatch, 30)
            then(intents[0])

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    return intents


@pytest.mark.parametrize("storage", ["local", "S3"])
@pytest.mark.parametrize("age, outcome", [(1800, "unknown"), (7200, "committed")])
def test_a_commit_whose_files_exist_is_not_taken_back(table, monkeypatch, storage, age, outcome):
    """The last request of the collector can have an effect until the announcement is an hour old."""
    monkeypatch.setattr(LocalStorageBackend, "atomic_write_failures", storage == "local")
    intents = _announce_after_the_create(table, monkeypatch, age)
    if outcome == "committed":
        assert table.append_records([{"id": 2}]) is True
    else:
        with pytest.raises(AmbiguousCommitError, match="its last request can still have an effect") as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == outcome
    assert _versions(table) == [1, 2, 3]
    assert rows_of(table) == [1, 2]
    collect_after(table, 2)
    assert not os.path.exists(intents[0])
    assert rows_of(table) == [1, 2]


def test_a_writer_waits_for_a_collector_that_is_deleting(table, monkeypatch):
    monkeypatch.setattr(gc_intents, "_POLL_SECONDS", 0.05)
    _announce_after_the_create(
        table, monkeypatch, age=0, then=lambda intent: threading.Timer(1.5, os.remove, [intent]).start()
    )
    started = time.monotonic()
    assert table.append_records([{"id": 2}]) is True
    assert time.monotonic() - started > 1.4
    assert _versions(table) == [1, 2, 3]
    assert rows_of(table) == [1, 2]


@pytest.mark.parametrize("age", [0, -7200])
def test_a_writer_does_not_wait_longer_than_a_collector_deletes(table, monkeypatch, age):
    """An announcement with a time in the future comes from a clock that was set back."""
    monkeypatch.setattr(gc_intents, "DELETIONS_END_AFTER_SECONDS", 1.5)
    monkeypatch.setattr(gc_intents, "_POLL_SECONDS", 0.05)
    _announce_after_the_create(table, monkeypatch, age)
    started = time.monotonic()
    with pytest.raises(AmbiguousCommitError, match="its last request can still have an effect"):
        table.append_records([{"id": 2}])
    assert time.monotonic() - started > 1.4
    assert rows_of(table) == [1, 2]


def test_an_interrupt_ends_the_wait(table, monkeypatch):
    monkeypatch.setattr(gc_intents, "DELETIONS_END_AFTER_SECONDS", 20.0)
    _announce_after_the_create(table, monkeypatch, age=0)
    sleep, interrupted = time.sleep, []

    def sleeping(seconds):
        if not interrupted:
            interrupted.append(time.monotonic())
            raise KeyboardInterrupt
        sleep(seconds)

    monkeypatch.setattr("time.sleep", sleeping)
    with pytest.raises(KeyboardInterrupt) as caught:
        table.append_records([{"id": 2}])
    assert time.monotonic() - interrupted[0] < 10
    assert caught.value.commit_outcome == "unknown"
    assert rows_of(table) == [1, 2]


def test_a_missing_file_is_noticed_before_the_wait(table, monkeypatch):
    """The collector deleted a file and was killed before it removed its announcement."""
    monkeypatch.setattr(gc_intents, "WRITER_WAIT_SECONDS", 0.2)
    monkeypatch.setattr(gc_intents, "DELETIONS_END_AFTER_SECONDS", 20.0)
    lose_a_data_file_in_the_create(table, monkeypatch)
    create, lost = table.storage.create_exclusive, []

    def announcing(path, content):
        if not lost:
            lost.extend(_new_data_files(table))
            _announce(table, lost, age=0)
        create(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", announcing)
    started = time.monotonic()
    with pytest.raises(GarbageCollectionConflict) as caught:
        table.append_records([{"id": 2}])
    assert time.monotonic() - started < 10
    assert len(lost) == 1 and caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1]


@pytest.mark.parametrize("storage", ["local", "S3"])
def test_an_announcement_does_not_hide_the_owner_of_the_version(table, monkeypatch, storage):
    """Others committed versions 3 to 16, and version 3 was collected. The create of the suspended
    writer succeeds, because the name is free again."""
    monkeypatch.setattr(LocalStorageBackend, "atomic_write_failures", storage == "local")
    monkeypatch.setattr(gc_intents, "WRITER_WAIT_SECONDS", 0.2)
    table.metadata_manager.lock_provider = NoLock()
    create, others = table.storage.create_exclusive, []

    def late(path, content):
        if not others:
            own = _new_data_files(table)
            others.extend(others_commit_and_collect(table, 14))
            assert own and not os.path.exists(f"{table.table_path}/{path}")
            _announce(table, own, age=1800)
            suspend_until(monkeypatch, 30)
        create(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", late)
    with pytest.raises(GarbageCollectionConflict) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, *others]
    assert 3 not in _versions(table)


@pytest.mark.parametrize("replaced_a_manifest", [False, True])
def test_manifests_that_cannot_be_read_do_not_start_it(table, monkeypatch, replaced_a_manifest):
    """The commit can have written a manifest and replaced it. That one is collected, and only the
    other manifests show that it does not matter."""
    with table.new_transaction() as tx:
        tx.append_data([{"id": 10}])
        tx.append_data([{"id": 11}])
        written = list(tx._written_files)
    table.set_properties({"datashard.manifest.compaction-threshold": "2"})
    table.metadata_manager.lock_provider = NoLock()
    create, read = table.storage.create_exclusive, table.storage.read_file
    failed, collected, versions = [], [], _versions(table)

    def failing(path):
        if path.endswith(".avro"):
            failed.append(path)
            raise OSError(errno.EIO, "injected")
        return read(path)

    def late(path, content):
        create(path, content)
        collected.append(collect_after(table, 30)["manifest_files"])
        suspend_until(monkeypatch, 30)
        monkeypatch.setattr(table.storage, "read_file", failing)

    monkeypatch.setattr(table.storage, "create_exclusive", late)
    tx = table.new_transaction().begin()
    if replaced_a_manifest:
        tx.delete_files([written[0]])
    else:
        tx.append_data([{"id": 2}])
    with pytest.raises(AmbiguousCommitError, match="manifests of the commit cannot be read") as caught:
        tx.commit()
    assert len(failed) >= 3 and caught.value.commit_outcome == "unknown"
    assert collected == [1 if replaced_a_manifest else 0]
    assert _versions(table) == [*versions, versions[-1] + 1]
    assert rows_of(table) == ([1, 11] if replaced_a_manifest else [1, 2, 10, 11])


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


def test_a_version_that_others_built_on_is_not_deleted(table, monkeypatch):
    """Version 4 takes the commit back. During another pause a writer builds version 5 on it and is
    killed before it moves the hint."""
    lose_a_data_file_in_the_create(table, monkeypatch)
    create, paused = table.storage.create_exclusive, []

    def pausing(path, content):
        create(path, content)
        if path.endswith("/v4.metadata.json") and not paused:
            paused.append(path)
            other = load_table(table.table_path)
            assert other.metadata_manager.refresh() is not None
            monkeypatch.setattr(other.metadata_manager, "_advance_hint", lambda *args, **kwargs: None)
            other.append_records([{"id": 3}])
            suspend_until(monkeypatch, 2)

    monkeypatch.setattr(table.storage, "create_exclusive", pausing)
    with pytest.raises(AmbiguousCommitError, match="another long pause followed") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert _versions(table) == [1, 2, 3, 4, 5]
    assert rows_of(table) == [1, 3]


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


def test_a_late_first_write_is_recognised(table, monkeypatch):
    """S3. The first write of version 4 is not answered. It arrives after the writer has looked for it."""
    monkeypatch.setattr(LocalStorageBackend, "atomic_write_failures", False)
    lose_a_data_file_in_the_create(table, monkeypatch)
    create, sent = table.storage.create_exclusive, []

    def losing(path, content):
        if path.endswith("/v4.metadata.json"):
            sent.append(content)
            if len(sent) == 1:
                raise TimeoutError("no answer")
            create(path, sent[0])
        create(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", losing)
    with pytest.raises(FileNotFoundError) as caught:
        table.append_records([{"id": 2}])
    assert len(sent) == 2 and sent[0] == sent[1]
    assert caught.value.commit_outcome == "not_committed"
    assert _versions(table) == [1, 2, 3, 4]
    assert rows_of(table) == [1]

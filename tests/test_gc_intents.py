"""
Deletion intents: garbage collection and writers that commit existing files at the same time
(#109). Their interleavings are in test_gc_interleavings.py.
"""
import errno
import glob
import json
import os
import shutil
import time
from dataclasses import replace

import pytest

from datashard import (
    GarbageCollectionAborted,
    GarbageCollectionConflict,
    Schema,
    create_table,
    garbage_collector as gc_module,
    gc_intents,
    inflight_markers,
    load_table,
)
from datashard.elapsed import Stopwatch

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
HOUR = 3600


@pytest.fixture(autouse=True)
def fast_disk(monkeypatch):
    monkeypatch.setattr(os, "fsync", lambda fd: None)


def _age(path, hours):
    then = time.time() - hours * HOUR
    os.utime(path, (then, then))


@pytest.fixture
def base(tmp_path):
    """A table with one row, and a valid parquet file that no snapshot names."""
    root = tmp_path / "base"
    table = create_table(str(root), SCHEMA)
    table.append_records([{"id": 1}])
    donor = create_table(str(tmp_path / "donor"), SCHEMA)
    donor.append_records([{"id": 2}])
    data_file = donor._get_all_data_files()[0]
    shutil.copy(str(tmp_path / "donor" / data_file.file_path.lstrip("/")), root / "data" / "old.parquet")
    _age(root / "data" / "old.parquet", 2)
    return root, replace(data_file, file_path="data/old.parquet")


def _rows(root):
    return sorted(r["id"] for r in load_table(str(root)).scan())


def _intents(root):
    return glob.glob(str(root / "metadata" / "gc-intents" / "*"))


def _markers(root):
    return glob.glob(str(root / "metadata" / "inflight" / "*"))


# ------------------------------------------------------------------ one actor

def test_an_orphan_is_deleted_and_the_intent_is_removed(base):
    root, _data_file = base
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert not (root / "data" / "old.parquet").exists()
    assert _intents(root) == []
    assert _rows(root) == [1]


def test_an_old_file_can_be_appended_when_no_collection_runs(base):
    root, data_file = base
    with load_table(str(root)).new_transaction() as tx:
        tx.append_files([data_file])
    assert load_table(str(root)).garbage_collect()["data_files"] == 0
    assert _rows(root) == [1, 2]
    assert _markers(root) == []


def test_the_intent_exists_before_the_first_delete(base, monkeypatch):
    root, _data_file = base
    table = load_table(str(root))
    seen = []
    real = table.storage.delete_files

    def delete_files(paths, guard=None):
        seen.append((paths, _intents(root)))
        real(paths, guard=guard)

    monkeypatch.setattr(table.storage, "delete_files", delete_files)
    table.garbage_collect()
    (paths, intents), = [call for call in seen if "data/old.parquet" in call[0]]
    assert len(intents) == 1


def test_an_intent_holds_at_most_1000_paths(base, monkeypatch):
    root, _data_file = base
    for i in range(1, 1501):
        path = root / "data" / f"orphan{i}.parquet"
        path.write_bytes(b"")
        _age(path, 2)
    sizes = []
    real = gc_module.write_intent
    monkeypatch.setattr(gc_module, "write_intent", lambda storage, files: (sizes.append(len(files)), real(storage, files))[1])
    assert load_table(str(root)).garbage_collect()["data_files"] == 1501
    assert sizes == [1000, 501]
    assert _rows(root) == [1]


def test_a_collection_runs_on_a_disk_below_the_free_space_floor(base, monkeypatch):
    root, _data_file = base
    monkeypatch.setenv("DATASHARD_MIN_FREE_BYTES", str(1 << 60))
    table = load_table(str(root))
    with pytest.raises(OSError, match="Insufficient disk space"):
        table.append_records([{"id": 9}])
    assert table.garbage_collect()["data_files"] == 1


def test_a_collection_that_cannot_announce_deletes_no_data_file(base, monkeypatch):
    root, _data_file = base
    table = load_table(str(root))

    def full(path, content):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(table.storage, "write_control_file", full)
    with pytest.raises(GarbageCollectionAborted, match="intent"):
        table.garbage_collect()
    assert (root / "data" / "old.parquet").exists()


def test_a_full_disk_has_room_for_a_shorter_announcement(base, monkeypatch):
    """There is room for 1,000 bytes. 151 paths need about 4,000."""
    root, _data_file = base
    for i in range(150):
        path = root / "data" / f"orphan{i}.parquet"
        path.write_bytes(b"")
        _age(path, 2)
    table = load_table(str(root))
    real, sizes = table.storage.write_control_file, []

    def nearly_full(path, content):
        if len(content) > 1000:
            raise OSError(errno.ENOSPC, "No space left on device")
        sizes.append(len(json.loads(content)["files"]))
        return real(path, content)

    monkeypatch.setattr(table.storage, "write_control_file", nearly_full)
    assert table.garbage_collect()["data_files"] == 151
    assert sum(sizes) == 151 and sizes[0] == 10
    assert _intents(root) == []
    assert _rows(root) == [1]


def test_manifests_are_announced_before_they_are_deleted(base, monkeypatch):
    root, _data_file = base
    orphan = root / "metadata" / "orphan-m0.avro"
    orphan.write_bytes(b"x")
    _age(orphan, 2)
    table = load_table(str(root))
    real, seen = table.storage.delete_files, []

    def delete_files(paths, guard=None):
        if "metadata/orphan-m0.avro" in paths:
            seen.extend(json.loads(open(intent).read())["files"] for intent in _intents(root))
        return real(paths, guard=guard)

    monkeypatch.setattr(table.storage, "delete_files", delete_files)
    assert table.garbage_collect()["manifest_files"] == 1
    assert len(seen) == 1 and "metadata/orphan-m0.avro" in seen[0]
    assert not orphan.exists() and _intents(root) == []


@pytest.mark.parametrize("method", ["get_modified_time", "write_control_file"])
def test_a_collection_keeps_the_files_of_a_table_that_was_created_again(base, monkeypatch, method):
    """An operator removes the directory and creates a new table while the collection deletes
    old versions, or while it announces manifests."""
    root, _data_file = base
    for i in range(12):
        load_table(str(root)).append_records([{"id": 100 + i}])
    orphan = root / "metadata" / "orphan-m0.avro"
    orphan.write_bytes(b"x")
    for path in glob.glob(str(root / "metadata" / "*")):
        _age(path, 5)
    table = load_table(str(root))

    real, calls = getattr(table.storage, method), []

    def created_again(path, *args):
        if not calls:
            calls.append(path)
            shutil.rmtree(root)
            create_table(str(root), SCHEMA).append_records([{"id": 1000}])
        return real(path, *args)

    monkeypatch.setattr(table.storage, method, created_again)
    if method == "get_modified_time":
        assert set(table.garbage_collect().values()) == {0}
        assert calls == ["metadata/v1.metadata.json"]
    else:
        with pytest.raises(GarbageCollectionAborted, match="created again"):
            table.garbage_collect()
        assert calls
    assert _rows(root) == [1000]
    assert load_table(str(root)).append_records([{"id": 1001}])
    assert _rows(root) == [1000, 1001]


def test_a_collection_that_was_suspended_after_its_last_look_deletes_nothing(base, monkeypatch):
    root, _data_file = base
    monkeypatch.setattr(Stopwatch, "seconds", lambda self: 601.0)
    assert load_table(str(root)).garbage_collect()["data_files"] == 0
    assert (root / "data" / "old.parquet").exists()
    assert _intents(root) == []
    monkeypatch.undo()
    assert load_table(str(root)).garbage_collect()["data_files"] == 1


def test_a_failed_second_look_removes_the_intent(base, monkeypatch):
    root, _data_file = base
    table = load_table(str(root))
    real = gc_module.load_protection
    calls = []

    def failing(*args):
        calls.append(1)
        if len(calls) > 1:
            raise GarbageCollectionAborted("injected")
        return real(*args)

    monkeypatch.setattr(gc_module, "load_protection", failing)
    with pytest.raises(GarbageCollectionAborted, match="injected"):
        table.garbage_collect()
    assert (root / "data" / "old.parquet").exists()
    assert _intents(root) == []


# ------------------------------------------------------------------ writers and intents

def _leave_intent(root, files, hours=0.0):
    path = root / "metadata" / "gc-intents" / "dead.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps({"files": files}) if files is not None else "{ not json")
    _age(path, hours)
    return path


def test_a_writer_fails_before_the_commit_when_its_file_is_announced(base, monkeypatch):
    root, data_file = base
    monkeypatch.setattr(gc_intents, "WRITER_WAIT_SECONDS", 0.2)
    monkeypatch.setattr(gc_intents, "_POLL_SECONDS", 0.05)
    _leave_intent(root, ["data/old.parquet"])
    with pytest.raises(GarbageCollectionConflict, match="old.parquet"):
        with load_table(str(root)).new_transaction() as tx:
            tx.append_files([data_file])
    assert _rows(root) == [1]
    assert _markers(root) == []


def test_a_writer_continues_when_the_intent_is_removed(base, monkeypatch):
    root, data_file = base
    intent = _leave_intent(root, ["data/old.parquet"])
    waits = []

    def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 3:
            intent.unlink()

    monkeypatch.setattr(gc_intents.time, "sleep", sleep)
    with load_table(str(root)).new_transaction() as tx:
        tx.append_files([data_file])
    assert len(waits) == 3
    assert _rows(root) == [1, 2]


def test_an_intent_for_other_files_does_not_block(base):
    root, data_file = base
    _leave_intent(root, ["data/other.parquet"])
    with load_table(str(root)).new_transaction() as tx:
        tx.append_files([data_file])
    assert _rows(root) == [1, 2]


def test_an_intent_does_not_block_rows_written_by_the_transaction(base):
    root, _data_file = base
    _leave_intent(root, None)
    load_table(str(root)).append_records([{"id": 3}])
    assert _rows(root) == [1, 3]


def test_an_unreadable_intent_blocks_existing_files_until_it_expires(base):
    root, data_file = base
    path = _leave_intent(root, None, hours=0.9)
    with pytest.raises(GarbageCollectionConflict, match="cannot be understood"):
        with load_table(str(root)).new_transaction() as tx:
            tx.append_files([data_file])
    _age(root / "data" / "old.parquet", 0)
    load_table(str(root)).garbage_collect()
    assert path.exists()
    _age(path, 1.1)
    with load_table(str(root)).new_transaction() as tx:
        tx.append_files([data_file])
    assert _rows(root) == [1, 2]
    load_table(str(root)).garbage_collect()
    assert not path.exists()


def test_a_missing_file_is_refused_before_the_commit(base):
    root, data_file = base
    with pytest.raises(FileNotFoundError, match="does not exist"):
        with load_table(str(root)).new_transaction() as tx:
            tx.append_files([replace(data_file, file_path="data/none.parquet")])
    assert _rows(root) == [1]


# ------------------------------------------------------------------ leftover intents

def test_the_next_collection_finishes_a_killed_one(base):
    root, _data_file = base
    path = _leave_intent(root, ["data/old.parquet", "data/gone.parquet"], hours=2)
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert not path.exists()
    assert not (root / "data" / "old.parquet").exists()


@pytest.mark.parametrize("hours", [0.5, 2])
def test_a_young_file_with_an_announced_name_is_kept(base, hours):
    """A job wrote the file again after the collection that announced it was killed."""
    root, _data_file = base
    _age(root / "data" / "old.parquet", 0)
    _leave_intent(root, ["data/old.parquet"], hours=hours)
    assert load_table(str(root)).garbage_collect()["data_files"] == 0
    assert (root / "data" / "old.parquet").exists()


def test_a_killed_collection_blocks_its_files_for_an_hour(base, monkeypatch):
    root, data_file = base
    monkeypatch.setattr(gc_intents, "WRITER_WAIT_SECONDS", 0.1)
    path = _leave_intent(root, ["data/old.parquet"], hours=0.9)
    with pytest.raises(GarbageCollectionConflict, match="expires 60 minutes"):
        with load_table(str(root)).new_transaction() as tx:
            tx.append_files([data_file])
    _age(path, 1.1)
    with load_table(str(root)).new_transaction() as tx:
        tx.append_files([data_file])
    assert _rows(root) == [1, 2]


@pytest.mark.parametrize("clocks", ["of this host", "of the file server"])
def test_a_collection_that_is_suspended_between_two_deletes_stops(base, monkeypatch, clocks):
    """Meanwhile its intent has expired, and a job has used the names again. The clocks of a
    paused virtual machine stand still, and only the file server shows the time."""
    root, data_file = base
    source = (root / "data" / "old.parquet").read_bytes()
    names = ["old", "b", "c"]
    for name in names:
        (root / "data" / f"{name}.parquet").write_bytes(source)
        _age(root / "data" / f"{name}.parquet", 2)
    table = load_table(str(root))
    real, deleted = table.storage.delete_file, []

    def suspended_after_one(path):
        real(path)
        if path.startswith("data/") and not deleted:
            deleted.append(path)
            for intent in _intents(root):
                _age(intent, 2)
            for name in names:
                (root / "data" / f"{name}.parquet").write_bytes(source)
            with load_table(str(root)).new_transaction() as tx:
                tx.append_files([replace(data_file, file_path=f"data/{name}.parquet") for name in names])
            if clocks == "of this host":
                _passed(monkeypatch, 2)
            else:
                later = time.time() + 2 * HOUR
                os.utime(root / "data", (later, later))

    monkeypatch.setattr(table.storage, "delete_file", suspended_after_one)
    table.garbage_collect()
    assert deleted
    assert _rows(root) == [1, 2, 2, 2]


def test_a_file_that_is_gone_already_does_not_move_the_clock(base):
    """The time of the directory is then an old one, possibly of a clock that was ahead."""
    root, _data_file = base
    storage = load_table(str(root)).storage
    later = time.time() + 3 * HOUR
    os.utime(root / "data", (later, later))
    storage.delete_files(["data/gone.parquet"], guard=lambda: None)
    assert abs(storage.known_clock_ms() / 1000 - time.time()) < 5


def test_the_intent_of_a_running_collection_stays(base):
    root, _data_file = base
    path = _leave_intent(root, ["data/gone.parquet"], hours=0.5)
    load_table(str(root)).garbage_collect()
    assert path.exists()
    _age(path, 2)
    load_table(str(root)).garbage_collect()
    assert not path.exists()


def test_an_intent_stays_when_the_answer_to_a_delete_is_unknown(base, monkeypatch):
    root, _data_file = base
    table = load_table(str(root))

    def lost(*_args, **_kwargs):
        raise OSError("connection reset")

    real_delete = table.storage.delete_file
    monkeypatch.setattr(table.storage, "delete_files", lost)
    monkeypatch.setattr(table.storage, "delete_file", lambda p: lost() if p.startswith("data/") else real_delete(p))
    monkeypatch.setattr(type(table.storage), "atomic_write_failures", property(lambda self: False))
    assert table.garbage_collect()["data_files"] == 0
    assert len(_intents(root)) == 1


def test_an_intent_stays_when_a_delete_was_sent_twice(base, monkeypatch):
    """The first request had no answer, and can still be on its way."""
    root, _data_file = base
    table = load_table(str(root))
    real = table.storage.delete_files

    def sent_twice(paths, guard=None):
        real(paths, guard=guard)
        return not any(path.startswith("data/") for path in paths)

    monkeypatch.setattr(table.storage, "delete_files", sent_twice)
    assert table.garbage_collect()["data_files"] == 1
    assert len(_intents(root)) == 1


# ------------------------------------------------------------------ old transactions

def _old_transaction(root, hours):
    """An open transaction whose file and marker are `hours` old."""
    tx = load_table(str(root)).new_transaction().begin()
    tx.append_data([{"id": 2}])
    path = str(root) + "/" + tx._written_files[0]
    _age(path, hours)
    for marker in _markers(root):
        _age(marker, hours)
    return tx, path


def _passed(monkeypatch, hours):
    real = time.time
    monkeypatch.setattr("datashard.elapsed.time.time", lambda: real() + hours * HOUR)


def test_a_transaction_open_for_25_hours_fails_if_its_file_was_collected(base, monkeypatch):
    root, _data_file = base
    tx, path = _old_transaction(root, 25)
    load_table(str(root)).garbage_collect()
    assert not os.path.exists(path)
    _passed(monkeypatch, 25)
    with pytest.raises(FileNotFoundError):
        tx.commit()
    assert _rows(root) == [1]


def test_a_transaction_open_for_25_hours_commits_if_its_file_is_there(base, monkeypatch):
    root, _data_file = base
    tx, _path = _old_transaction(root, 25)
    _passed(monkeypatch, 25)
    assert tx.commit()
    assert _rows(root) == [1, 2]
    assert _markers(root) == []


def test_a_short_transaction_reads_no_intents(base, monkeypatch):
    root, _data_file = base
    monkeypatch.setattr(inflight_markers, "wait_until_unannounced", lambda *a: pytest.fail("not needed"))
    load_table(str(root)).append_records([{"id": 2}])
    assert _rows(root) == [1, 2]

"""Regression tests for #102, #103 and #104: what garbage collection must keep, and when it must stop."""

import errno
import json
import os
import shutil
import time
from dataclasses import replace

import pytest

from datashard import (
    GarbageCollectionAborted,
    PartitionField,
    PartitionSpec,
    Schema,
    create_table,
    load_table,
)

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": False}])
DAY_MS = 24 * 3600 * 1000


def _age(path, hours=2.0):
    then = time.time() - hours * 3600
    os.utime(path, (then, then))


def _ids(root):
    return sorted(r["id"] for r in load_table(str(root)).scan())


def _table(root, spec=None):
    table = create_table(str(root), SCHEMA, partition_spec=spec)
    table.append_records([{"id": 1}])
    return table


def _external_file(root, relative):
    """A copy of the table's first data file at `relative`, two hours old, and its entry."""
    entry = load_table(str(root))._get_all_data_files()[0]
    target = os.path.join(str(root), relative)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    shutil.copy(str(root) + "/" + entry.file_path.lstrip("/"), target)
    _age(target)
    return replace(entry, file_path=relative)


def _fail(monkeypatch, name, suffix, error=errno.EIO):
    original = getattr(os, name)

    def failing(path, *args, **kwargs):
        if str(path).endswith(suffix):
            raise OSError(error, os.strerror(error), str(path))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, name, failing)


# ------------------------------------------------------------------ #102 paths

@pytest.mark.parametrize("spelling", [
    "data//in.parquet", "data/./in.parquet", "data/x/../in.parquet", "./data/in.parquet", "data/in.parquet", "/data/in.parquet",
])
def test_gc_keeps_a_file_however_its_path_was_spelled(tmp_path, spelling):
    root = tmp_path / "t"
    table = _table(root)
    entry = _external_file(root, "data/in.parquet")
    os.makedirs(root / "data" / "x")
    table.append_data([replace(entry, file_path=spelling)])
    assert load_table(str(root)).garbage_collect()["data_files"] == 0
    assert _ids(root) == [1, 1]


@pytest.mark.parametrize("link,target,relative", [
    ("data/link", "real", "data/link/in.parquet"), ("data/alias.parquet", "real/in.parquet", "data/alias.parquet"),
])
def test_gc_keeps_a_file_reached_through_a_symbolic_link(tmp_path, link, target, relative):
    root = tmp_path / "t"
    table = _table(root)
    entry = _external_file(root, "data/real/in.parquet")
    os.symlink(target, root / link)
    table.append_data([replace(entry, file_path=relative)])
    load_table(str(root)).garbage_collect()
    assert _ids(root) == [1, 1]


def test_gc_keeps_a_file_committed_by_0_11_2_under_another_spelling(tmp_path, monkeypatch):
    root = tmp_path / "t"
    table = _table(root)
    entry = _external_file(root, "data/in.parquet")
    backend = type(table.file_manager.storage)
    with monkeypatch.context() as old:
        old.setattr(backend, "path_resolver", lambda self: lambda path: path.lstrip("/"))
        table.append_data([replace(entry, file_path="data//in.parquet")])
    assert any("//" in f.file_path[1:] for f in load_table(str(root))._get_all_data_files())
    assert load_table(str(root)).garbage_collect()["data_files"] == 0
    assert _ids(root) == [1, 1]


def test_a_path_outside_the_table_is_refused_before_anything_is_queued(tmp_path):
    root = tmp_path / "t"
    table = _table(root)
    entry = _external_file(root, "data/in.parquet")
    (tmp_path / "other").mkdir()
    shutil.copy(root / "data" / "in.parquet", tmp_path / "other" / "in.parquet")
    with pytest.raises(ValueError):
        table.append_data([replace(entry, file_path="../other/in.parquet")])
    assert _ids(root) == [1]


def test_a_file_can_be_deleted_by_the_spelling_it_was_added_with(tmp_path):
    root = tmp_path / "t"
    table = _table(root)
    entry = _external_file(root, "data/in.parquet")
    table.append_data([replace(entry, file_path="data//in.parquet")])
    with table.new_transaction() as tx:
        tx.delete_files(["data//in.parquet"])
    assert _ids(root) == [1]


def test_gc_still_deletes_an_old_orphan_and_keeps_a_young_one(tmp_path):
    root = tmp_path / "t"
    _table(root)
    _external_file(root, "data/old.parquet")
    _external_file(root, "data/young.parquet")
    _age(root / "data" / "young.parquet", hours=0.1)
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert not (root / "data" / "old.parquet").exists()
    assert (root / "data" / "young.parquet").exists()


# ---------------------------------------------------------------- #103 markers

def _markers(root):
    return sorted(os.listdir(root / "metadata" / "inflight"))


def test_two_open_transactions_with_one_file_name_both_keep_their_file(tmp_path):
    root = tmp_path / "t"
    _table(root)
    transactions = []
    for day in ("day=1", "day=2"):
        entry = _external_file(root, f"data/{day}/part-0.parquet")
        transactions.append(load_table(str(root)).new_transaction().begin())
        transactions[-1].append_files([entry])
    assert len(_markers(root)) == 2
    load_table(str(root)).garbage_collect()
    for tx in transactions:
        assert tx.commit()
    assert _ids(root) == [1, 1, 1]
    assert _markers(root) == []


def test_a_finished_transaction_leaves_the_marker_of_another_in_place(tmp_path):
    root = tmp_path / "t"
    _table(root)
    first = _external_file(root, "data/h=1/part-0.parquet")
    second = _external_file(root, "data/h=2/part-0.parquet")
    waiting = load_table(str(root)).new_transaction().begin()
    waiting.append_files([second])
    load_table(str(root)).append_data([first])
    load_table(str(root)).garbage_collect()
    assert waiting.commit()
    assert _ids(root) == [1, 1, 1]


def test_a_generated_file_keeps_the_marker_name_an_older_collector_expects(tmp_path):
    root = tmp_path / "t"
    table = _table(root)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    (marker,) = _markers(root)
    target = json.loads((root / "metadata" / "inflight" / marker).read_text())["file_path"]
    assert marker == os.path.basename(target) + ".inflight"
    tx.rollback()


# ------------------------------------------------------------- #104 fail closed

def _open_old_transaction(root, spec=None):
    """A table with an open transaction whose data file is past the grace period."""
    table = _table(root, spec)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    path = str(root) + "/" + tx._written_files[0]
    _age(path)
    return tx, path


@pytest.mark.parametrize("call", ["stat", "scandir"])
def test_gc_aborts_when_the_markers_cannot_be_listed(tmp_path, monkeypatch, call):
    root = tmp_path / "t"
    tx, path = _open_old_transaction(root)
    with monkeypatch.context() as fault:
        _fail(fault, call, "/metadata/inflight")
        with pytest.raises(GarbageCollectionAborted, match="Nothing was deleted"):
            load_table(str(root)).garbage_collect()
    assert os.path.exists(path)
    assert tx.commit()
    assert _ids(root) == [1, 2]


def test_gc_aborts_when_a_marker_cannot_be_read(tmp_path, monkeypatch):
    import builtins

    root = tmp_path / "t"
    spec = PartitionSpec(0, [PartitionField(source_id=1, field_id=1000, name="id", transform="identity")])
    tx, path = _open_old_transaction(root, spec)
    original = builtins.open

    def failing(file, *args, **kwargs):
        if str(file).endswith(".inflight"):
            raise OSError(errno.EIO, os.strerror(errno.EIO), str(file))
        return original(file, *args, **kwargs)

    with monkeypatch.context() as fault:
        fault.setattr(builtins, "open", failing)
        with pytest.raises(GarbageCollectionAborted, match="Nothing was deleted"):
            load_table(str(root)).garbage_collect()
    assert os.path.exists(path)
    assert tx.commit()
    assert _ids(root) == [1, 2]


def test_gc_continues_when_a_marker_disappears(tmp_path, monkeypatch):
    root = tmp_path / "t"
    table = _table(root)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    collector = load_table(str(root))
    storage = collector.file_manager.storage
    original = storage.list_files_with_mtime

    def committing(prefix):
        listed = original(prefix)
        if prefix.endswith("inflight") and tx.is_active():
            assert tx.commit()
        return listed

    monkeypatch.setattr(storage, "list_files_with_mtime", committing)
    collector.garbage_collect()
    assert _ids(root) == [1, 2]


@pytest.mark.parametrize("content", [b"", b"{", b"[]", b'{"file_path": 7}', b"\xff\xfe"])
def test_a_marker_without_a_usable_payload_protects_its_file_name(tmp_path, content):
    root = tmp_path / "t"
    spec = PartitionSpec(0, [PartitionField(source_id=1, field_id=1000, name="id", transform="identity")])
    tx, path = _open_old_transaction(root, spec)
    (marker,) = [m for m in _markers(root) if os.path.basename(path) in m]
    (root / "metadata" / "inflight" / marker).write_bytes(content)
    _external_file(root, "data/orphan.parquet")
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert os.path.exists(path)
    assert tx.commit()
    assert _ids(root) == [1, 2]


def test_a_marker_left_by_a_killed_process_does_not_stop_gc(tmp_path):
    root = tmp_path / "t"
    tx, path = _open_old_transaction(root)
    inflight = root / "metadata" / "inflight"
    (inflight / ".tmp.abc.auto_1.parquet.inflight").write_bytes(b"")
    (inflight / "auto_2.parquet.inflight").write_bytes(b"")
    for name in os.listdir(inflight):
        _age(inflight / name, hours=25)
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert _markers(root) == []
    assert not os.path.exists(path)
    assert _ids(root) == [1]


def test_a_young_temporary_marker_protects_nothing_and_stays(tmp_path):
    root = tmp_path / "t"
    _table(root)
    _external_file(root, "data/orphan.parquet")
    name = ".tmp.abc.orphan.parquet.inflight"
    (root / "metadata" / "inflight" / name).write_bytes(b"")
    assert load_table(str(root)).garbage_collect()["data_files"] == 1
    assert _markers(root) == [name]


@pytest.mark.parametrize("call", ["stat", "scandir"])
def test_create_table_does_not_replace_a_table_it_cannot_list(tmp_path, monkeypatch, call):
    root = tmp_path / "t"
    _table(root)
    os.remove(root / "metadata" / "version-hint.text")
    os.remove(root / "metadata" / "v1.metadata.json")
    with monkeypatch.context() as fault:
        _fail(fault, call, "/t/metadata")
        with pytest.raises(OSError, match=os.strerror(errno.EIO)):
            create_table(str(root), SCHEMA)
    assert _ids(root) == [1]


def test_a_missing_directory_lists_as_empty(tmp_path):
    storage = _table(tmp_path / "t").file_manager.storage
    assert storage.list_files("metadata/nothing-here") == []
    assert storage.list_files_with_mtime("metadata/nothing-here") == []

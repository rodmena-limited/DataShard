"""
Costs of scans, appends and rewrites (#126).
"""
import concurrent.futures
import errno
import logging
import os
import time
from datetime import date, timedelta

import pytest

from datashard import (
    PartitionField,
    PartitionSpec,
    Schema,
    compaction,
    create_table,
    load_table,
    table_scan,
)
from datashard.file_lock import FileLock
from datashard.partitioning import MAX_SEGMENT_BYTES, path_segment

SCHEMA = Schema(schema_id=1, fields=[
    {"id": 1, "name": "id", "type": "long", "required": True},
    {"id": 2, "name": "k", "type": "string", "required": False},
    {"id": 3, "name": "day", "type": "date", "required": False},
])


def _spec(source_id, transform="identity"):
    return PartitionSpec(spec_id=0, fields=[
        PartitionField(source_id=source_id, field_id=1000, name="p", transform=transform)
    ])


def _ids(rows):
    return sorted(r["id"] for r in rows)


# ------------------------------------------------------------------ scans

@pytest.mark.parametrize("transform", ["identity", "month", "bucket[4]"])
def test_scan_batches_opens_only_the_partitions_that_can_match(tmp_path, monkeypatch, transform):
    table = create_table(str(tmp_path / "t"), SCHEMA, partition_spec=_spec(3, transform))
    first = date(2026, 1, 1)
    table.append_records([{"id": i, "day": first + timedelta(days=31 * i)} for i in range(8)])
    monkeypatch.setattr("datashard.filters.prune_files_by_bounds", lambda files, *_: files)
    manager, opened = table.file_manager.data_file_manager, []
    real = manager.parquet_source
    monkeypatch.setattr(manager, "parquet_source", lambda path: (opened.append(path), real(path))[1])
    wanted = {"day": first + timedelta(days=62)}
    found = [row for batch in table.scan_batches(filter=wanted) for row in batch]
    assert _ids(found) == [2]
    files = len(table._get_all_data_files())
    assert files > 1 and len(opened) < files
    opened.clear()
    assert len([row for batch in table.scan_batches() for row in batch]) == 8
    assert len(opened) == files


@pytest.mark.parametrize("parallel, workers", [(True, 3), (1, 1), (5, 5)])
def test_a_parallel_scan_uses_the_cpus_of_the_process(tmp_path, monkeypatch, parallel, workers):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    for i in range(4):
        table.append_records([{"id": i}])
    monkeypatch.setattr(table_scan, "_usable_cpus", lambda: 3)
    real, used = concurrent.futures.ThreadPoolExecutor, []

    def pool(max_workers):
        used.append(max_workers)
        return real(max_workers=max_workers)

    monkeypatch.setattr(concurrent.futures, "ThreadPoolExecutor", pool)
    assert _ids(table.scan(parallel=parallel)) == [0, 1, 2, 3]
    assert used == [workers]
    assert _ids(table.scan()) == [0, 1, 2, 3]
    assert used == [workers]


# ------------------------------------------------------------------ markers

def test_markers_are_not_synced_and_all_other_files_are(tmp_path, monkeypatch):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    real, synced = os.fsync, []

    def fsync(fd):
        synced.append(os.path.relpath(os.readlink(f"/proc/self/fd/{fd}"), table.table_path))
        real(fd)

    if not os.path.exists("/proc/self/fd"):
        pytest.skip("needs /proc to name a descriptor")
    monkeypatch.setattr(os, "fsync", fsync)
    table.append_records([{"id": 2}])
    assert [path for path in synced if "inflight" in path] == []
    names = [path.rsplit("/", 1)[-1] for path in synced]
    for part in (".parquet", "-m0.avro", "snap-", "v3.metadata.json", "version-hint.text"):
        assert any(part in name for name in names), (part, synced)
    assert {"data", "metadata"} <= set(synced)


@pytest.mark.parametrize("content", [b"", b'{"file_pa'])
def test_a_marker_that_was_cut_off_does_not_stop_a_collection(tmp_path, content):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    inflight = tmp_path / "t" / "metadata" / "inflight"
    inflight.mkdir(exist_ok=True)
    (inflight / "kept.parquet.inflight").write_bytes(content)
    old = time.time() - 7200
    for name in ("kept.parquet", "orphan.parquet"):
        (tmp_path / "t" / "data" / name).write_bytes(b"x")
        os.utime(tmp_path / "t" / "data" / name, (old, old))
    assert table.garbage_collect()["data_files"] == 1
    assert (tmp_path / "t" / "data" / "kept.parquet").exists()
    assert not (tmp_path / "t" / "data" / "orphan.parquet").exists()


# ------------------------------------------------------------------ rewrites

def test_a_rewrite_limits_the_decoded_size_of_a_group(tmp_path, monkeypatch):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    for i in range(7):
        table.append_records([{"id": 1000 * i + n, "k": "x" * 100} for n in range(1000)])
    one = table._read_datafile_table(table._get_all_data_files()[0], None, None, "off", *_arrow()).nbytes
    monkeypatch.setattr(compaction, "MAX_DECODED_BYTES", int(one * 3.5))
    report = table.rewrite_data_files(min_input_files=2)
    assert (report["rewritten_files"], report["added_files"], report["rows"]) == (6, 2, 6000)
    assert sorted(f.record_count for f in load_table(table.table_path)._get_all_data_files()) == [1000, 3000, 3000]
    assert _ids(load_table(table.table_path).scan()) == sorted(1000 * i + n for i in range(7) for n in range(1000))


def test_files_that_fit_with_no_other_one_are_left_alone(tmp_path, monkeypatch):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    for i in range(3):
        table.append_records([{"id": i}])
    before = {f.file_path for f in table._get_all_data_files()}
    monkeypatch.setattr(compaction, "MAX_DECODED_BYTES", 1)
    report = table.rewrite_data_files(min_input_files=2)
    assert report["committed"] is False and report["rewritten_files"] == 0
    assert {f.file_path for f in load_table(table.table_path)._get_all_data_files()} == before
    assert len(table.snapshots()) == 3
    table.append_records([{"id": 3}])
    assert _ids(table.scan()) == [0, 1, 2, 3]


def _arrow():
    import pyarrow as pa
    import pyarrow.parquet as pq

    return pa, pq


# ------------------------------------------------------------------ the lock file

@pytest.mark.parametrize("code", [errno.EACCES, errno.EPERM, errno.EROFS])
def test_a_lock_file_that_cannot_be_opened_fails_at_once(tmp_path, monkeypatch, code):
    path = str(tmp_path / "table.lock")

    def refuse(_path, _flags):
        raise OSError(code, os.strerror(code))

    monkeypatch.setattr("datashard.file_lock._open_lock_file", refuse)
    started = time.monotonic()
    with pytest.raises(PermissionError, match="Cannot open the lock file") as caught:
        FileLock(path, timeout=20).acquire()
    assert caught.value.filename == path
    assert time.monotonic() - started < 5


# ------------------------------------------------------------------ partition directories

def test_short_partition_values_keep_their_names():
    longest = "a" * (MAX_SEGMENT_BYTES - len("k="))
    assert path_segment("k", "a b/c") == "k=a%20b%2Fc"
    assert path_segment("k", longest) == f"k={longest}"


@pytest.mark.parametrize("value", ["a" * 300, "\u00e9" * 120, "/" * 400, "\U0001d11e" * 50])
def test_long_partition_values_get_short_distinct_names(value):
    name, other = path_segment("k", value), path_segment("k", value + "b")
    assert len(name.encode()) <= MAX_SEGMENT_BYTES
    assert name != other and name == path_segment("k", value)
    assert name.startswith("k=") and "~" in name
    assert "%" not in name.partition("~")[0][-2:]


def test_a_table_with_a_long_partition_value(tmp_path, caplog):
    table = create_table(str(tmp_path / "t"), SCHEMA, partition_spec=_spec(2))
    values = ["x" * 400 + end for end in "abc"]
    with caplog.at_level(logging.ERROR):
        table.append_records([{"id": i, "k": value} for i, value in enumerate(values)])
    assert len(load_table(table.table_path)._get_all_data_files()) == 3
    for i, value in enumerate(values):
        assert _ids(load_table(table.table_path).scan(filter={"k": value})) == [i]
    assert load_table(table.table_path).verify(deep=True)["ok"]

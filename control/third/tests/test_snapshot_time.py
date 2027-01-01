"""
The times of snapshots when hosts disagree about the time (#115).
"""
import errno
import os
import time
from datetime import datetime, timezone

import pytest

from datashard import Schema, create_table, load_table
from datashard.s3_consistency import server_time
from datashard.storage_clock import StorageClock

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
MINUTE = 60_000


@pytest.fixture
def table(tmp_path):
    return create_table(str(tmp_path / "t"), SCHEMA)


def _append_at(table, monkeypatch, now_ms, n=1):
    monkeypatch.setattr(table.storage, "now_ms", lambda: now_ms)
    table.append_records([{"id": n}])
    return table.current_snapshot()


def test_a_parent_a_little_ahead_is_followed_by_one_millisecond(table, monkeypatch):
    now = int(time.time() * 1000)
    first = _append_at(table, monkeypatch, now + 5 * MINUTE)
    second = _append_at(table, monkeypatch, now)
    assert second.timestamp_ms == first.timestamp_ms + 1


def test_a_parent_far_ahead_does_not_move_later_snapshots(table, monkeypatch, caplog):
    now = int(time.time() * 1000)
    _append_at(table, monkeypatch, now - MINUTE)
    _append_at(table, monkeypatch, now + 5 * MINUTE + 1)
    with caplog.at_level("WARNING"):
        third = _append_at(table, monkeypatch, now)
    assert third.timestamp_ms == now
    assert "ahead of the storage clock" in caplog.text
    fourth = _append_at(table, monkeypatch, now + 1000)
    assert fourth.timestamp_ms == now + 1000


def test_the_snapshot_log_never_falls(table, monkeypatch):
    now = int(time.time() * 1000)
    for offset in (-MINUTE, 60 * MINUTE, 0, 1000):
        _append_at(table, monkeypatch, now + offset)
    metadata = load_table(table.table_path).metadata_manager.refresh()
    times = [entry.timestamp_ms for entry in metadata.snapshot_log]
    assert times == sorted(times) == [now - MINUTE, now, now, now + 1000]
    assert [s.timestamp_ms for s in metadata.snapshots] == [now - MINUTE, now + 60 * MINUTE, now, now + 1000]


def test_last_updated_still_rises_with_each_commit(table, monkeypatch):
    now = int(time.time() * 1000)
    seen = []
    for offset in (60 * MINUTE, 0, -MINUTE):
        _append_at(table, monkeypatch, now + offset)
        seen.append(table.metadata_manager.refresh().last_updated_ms)
    assert seen == [now + 60 * MINUTE, now + 60 * MINUTE + 1, now + 60 * MINUTE + 2]


@pytest.mark.parametrize("use_property", [False, True])
def test_retention_by_count_keeps_the_latest_commits(table, monkeypatch, use_property):
    now = int(time.time() * 1000)
    _append_at(table, monkeypatch, now + 60 * MINUTE, 1)
    later = [_append_at(table, monkeypatch, now + i, 2 + i).snapshot_id for i in range(3)]
    if use_property:
        table.set_properties({"datashard.snapshot.retention-count": "3"})
        later = later[1:] + [_append_at(table, monkeypatch, now + 10, 9).snapshot_id]
    else:
        table.expire_snapshots(retain_last=3, compact_manifests=False)
    assert [s["snapshot_id"] for s in table.snapshots()] == later


def test_expiry_by_age_uses_the_storage_clock(table, monkeypatch):
    day = 24 * 3600 * 1000
    now = int(time.time() * 1000)
    _append_at(table, monkeypatch, now - 6 * day, 1)
    _append_at(table, monkeypatch, now - 4 * day, 2)
    _append_at(table, monkeypatch, now, 3)
    monkeypatch.setattr(table.storage, "now_ms", lambda: now - 2 * day)
    assert table.expire_snapshots(compact_manifests=False) == 0
    monkeypatch.setattr(table.storage, "now_ms", lambda: now)
    assert table.expire_snapshots(compact_manifests=False) == 1


# ------------------------------------------------------------------ the S3 server's clock

class _Answer:
    def __init__(self, ahead):
        from email.utils import formatdate

        self.headers = {"Date": formatdate(time.time() + ahead, usegmt=True)}


@pytest.mark.parametrize("ahead, corrected", [(0, False), (4, False), (-4, False), (30, True), (-600, True)])
def test_the_server_clock_corrects_only_a_real_difference(ahead, corrected):
    clock = StorageClock()
    clock.observe_answer(http_response=_Answer(ahead))
    difference = clock.now() - time.time()
    assert abs(difference - (ahead if corrected else 0)) < 1.1


def test_an_answer_without_a_date_changes_nothing():
    clock = StorageClock()
    clock.observe_answer(http_response=None)
    clock.observe_answer(http_response=type("A", (), {"headers": {"Date": "yesterday"}})())
    assert abs(clock.now() - time.time()) < 1


@pytest.mark.parametrize("zone", ["GMT", "-0000", "+0000"])
def test_a_date_header_without_a_zone_is_in_utc(zone):
    answer = {"ResponseMetadata": {"HTTPHeaders": {"date": f"Fri, 01 Jan 2027 15:00:00 {zone}"}}}
    assert server_time(answer) == datetime(2027, 1, 1, 15, tzinfo=timezone.utc)


# ------------------------------------------------------------------ the clock of a shared filesystem

def _host_clock_ahead(monkeypatch, seconds):
    """This host's clock differs from the one that dates the files."""
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + seconds)


@pytest.mark.parametrize("hours", [-25, 25])
def test_ages_are_measured_on_the_clock_of_the_filesystem(tmp_path, monkeypatch, hours):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    tx = load_table(table.table_path).new_transaction().begin()
    tx.append_data([{"id": 1}])
    with monkeypatch.context() as patch:
        _host_clock_ahead(patch, hours * 3600)
        stats = load_table(table.table_path).garbage_collect()
    assert stats["data_files"] == 0
    assert tx.commit()
    assert [r["id"] for r in load_table(table.table_path).scan()] == [1]


@pytest.mark.parametrize("hours", [-25, 25])
def test_local_snapshots_use_the_clock_of_the_filesystem(tmp_path, monkeypatch, hours):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    real = time.time
    with monkeypatch.context() as patch:
        _host_clock_ahead(patch, hours * 3600)
        load_table(table.table_path).append_records([{"id": 1}])
        load_table(table.table_path).set_properties({"a": "b"})
    fresh = load_table(table.table_path)
    assert abs(fresh.current_snapshot().timestamp_ms / 1000 - real()) < 10
    assert abs(fresh.metadata_manager.refresh().last_updated_ms / 1000 - real()) < 10


def test_a_slow_write_is_no_clock_difference():
    clock = StorageClock()
    now = time.time()
    clock.observe(now - 300, now - 300.01, now)
    assert abs(clock.now() - time.time()) < 1
    clock.observe(now - 400, now - 300, now)
    assert -101 < clock.now() - time.time() < -99


@pytest.mark.parametrize("code, falls_back", [(errno.ENOSPC, True), (errno.EIO, False)])
def test_reading_the_clock_on_a_full_disk(tmp_path, monkeypatch, code, falls_back):
    table = create_table(str(tmp_path / "t"), SCHEMA)

    def fail(*_args, **_kwargs):
        raise OSError(code, os.strerror(code))

    monkeypatch.setattr("datashard.local_backend.tempfile.mkstemp", fail)
    if falls_back:
        assert abs(table.storage.clock_ms() / 1000 - time.time()) < 1
    else:
        with pytest.raises(OSError):
            table.storage.clock_ms()


def test_s3_snapshots_use_the_server_clock(s3_env, monkeypatch):
    """This host's clock is an hour fast; the server's is right."""
    name = s3_env.table_name()
    table = create_table(name, SCHEMA)
    real = time.time
    with monkeypatch.context() as patch:
        patch.setattr("datashard.storage_clock.time.time", lambda: real() + 3600)
        table.append_records([{"id": 1}])
    assert abs(load_table(name).current_snapshot().timestamp_ms / 1000 - real()) < 10

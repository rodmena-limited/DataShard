"""
The grace period of a garbage collection counts from the moment a file became
unreachable, so readers that are still at work keep their files (#110).
"""
import glob
import json
import os
import shutil
import time
from dataclasses import replace

import pytest

from datashard import GarbageCollectionAborted, Schema, create_table, load_table
from datashard.gc_reachability import Reachability
from datashard.version_hint import METADATA_FILE_RE

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
HOUR = 3600


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    for i in range(3):
        table.append_records([{"id": i}])
    _shift(table, 48 * HOUR)
    return table


def _shift(table, seconds):
    """Let `seconds` pass: move every file of the table that far into the past."""
    for path in glob.glob(table.table_path + "/**", recursive=True):
        if os.path.isfile(path):
            then = os.path.getmtime(path) - seconds
            os.utime(path, (then, then))


def _date(path, seconds):
    """Date a file `seconds` ago."""
    os.utime(path, (time.time() - seconds,) * 2)


def _version(table, number):
    return f"{table.table_path}/metadata/v{number}.metadata.json"


def _rows(table):
    return sorted(r["id"] for r in load_table(table.table_path).scan())


def _replace_all_rows(table):
    """A rewrite and an expiry: nothing of the earlier snapshots is reachable afterwards."""
    table.rewrite_data_files(min_input_files=2)
    table.expire_snapshots(retain_last=1)


def test_a_scan_that_started_before_the_expiry_finishes(table):
    batches = iter(load_table(table.table_path).scan_batches(batch_size=1))
    seen = list(next(batches))
    _replace_all_rows(table)
    assert table.garbage_collect()["data_files"] == 0
    seen += [row for batch in batches for row in batch]
    assert sorted(row["id"] for row in seen) == [0, 1, 2]


def test_a_time_travel_reader_keeps_its_manifests(table):
    reader = load_table(table.table_path)
    metadata = reader.metadata_manager.refresh()
    _replace_all_rows(table)
    table.garbage_collect()
    assert len(reader._get_all_data_files(metadata)) == 3
    for data_file in reader._get_all_data_files(metadata):
        assert reader.storage.exists(data_file.file_path)


def test_the_files_are_deleted_after_the_grace_period(table):
    _replace_all_rows(table)
    assert table.garbage_collect()["data_files"] == 0
    _shift(table, 0.5 * HOUR)
    assert table.garbage_collect()["data_files"] == 0
    _shift(table, 0.6 * HOUR)
    stats = table.garbage_collect()
    assert stats["data_files"] == 3 and stats["manifest_files"] > 0
    assert _rows(table) == [0, 1, 2]
    assert table.verify(deep=True)["ok"]


def test_a_shorter_grace_period_deletes_earlier(table):
    _replace_all_rows(table)
    _shift(table, 600)
    assert table.garbage_collect()["data_files"] == 0
    assert table.garbage_collect(grace_period_ms=400_000)["data_files"] == 3


def test_grace_zero_keeps_only_the_current_version(table):
    _replace_all_rows(table)
    assert table.garbage_collect(grace_period_ms=0, allow_short_grace=True)["data_files"] == 3
    assert _rows(table) == [0, 1, 2]


def test_an_old_file_that_was_in_the_table_for_a_moment_is_kept(table, tmp_path):
    """Appended and removed within the grace period: no version at either end names it."""
    donor = create_table(str(tmp_path / "donor"), SCHEMA)
    donor.append_records([{"id": 7}])
    data_file = donor._get_all_data_files()[0]
    path = table.table_path + "/data/old.parquet"
    shutil.copy(donor.table_path + data_file.file_path, path)
    os.utime(path, (time.time() - 48 * HOUR,) * 2)
    with table.new_transaction() as tx:
        tx.append_files([replace(data_file, file_path="data/old.parquet")])
    reader = load_table(table.table_path)
    metadata = reader.metadata_manager.refresh()
    with table.new_transaction() as tx:
        tx.delete_files(["data/old.parquet"])
    table.expire_snapshots(retain_last=1)
    assert table.garbage_collect()["data_files"] == 0
    assert os.path.exists(path)
    assert len(reader._get_all_data_files(metadata)) == 4
    _shift(table, 2 * HOUR)
    assert table.garbage_collect()["data_files"] == 1


def test_the_version_that_was_current_at_the_cutoff_is_kept(table):
    for i in range(20):
        table.set_properties({"n": str(i)})
    table.garbage_collect()
    versions = sorted(
        int(METADATA_FILE_RE.match(os.path.basename(p)).group(1))
        for p in glob.glob(table.table_path + "/metadata/v*.metadata.json")
    )
    assert versions == list(range(4, 25))
    _shift(table, 2 * HOUR)
    table.garbage_collect()
    remaining = glob.glob(table.table_path + "/metadata/v*.metadata.json")
    assert len(remaining) == 11


def test_old_versions_go_from_the_lowest_upwards_and_stop_at_a_failure(table, monkeypatch):
    for i in range(16):
        table.set_properties({"n": str(i)})
    _shift(table, 2 * HOUR)
    attempts = []
    real = table.storage.delete_file

    def delete(path):
        if path.startswith("metadata/v"):
            attempts.append(int(METADATA_FILE_RE.match(os.path.basename(path)).group(1)))
            if attempts[-1] == 4:
                raise PermissionError("injected")
        real(path)

    monkeypatch.setattr(table.storage, "delete_file", delete)
    table.garbage_collect()
    assert attempts == [1, 2, 3, 4]
    monkeypatch.undo()
    table.garbage_collect()
    assert len(glob.glob(table.table_path + "/metadata/v*.metadata.json")) == 11


@pytest.mark.parametrize("limit, kept", [("0", 1), ("-3", 1), ("1", 1), ("3", 3), ("x", 10)])
def test_at_least_one_previous_version_is_kept(table, limit, kept):
    table.set_properties({"write.metadata.previous-versions-max": limit})
    for i in range(14):
        table.append_records([{"id": 10 + i}])
    _shift(table, 2 * HOUR)
    table.garbage_collect()
    assert len(glob.glob(table.table_path + "/metadata/v*.metadata.json")) == 1 + kept
    assert len(table.metadata_manager.refresh().metadata_log) == kept
    table.append_records([{"id": 99}])
    assert len(_rows(table)) == 18


# ------------------------------------------------------------------ which version was current

def test_a_collection_chooses_again_when_another_one_deleted_its_version(table, monkeypatch):
    """Two collections overlap. The second one starts a little later, needs a later version,
    and deletes the one that the first has chosen and not yet read."""
    for i in range(16):
        table.set_properties({"n": str(i)})
    _date(_version(table, 5), HOUR + 2)
    _date(_version(table, 6), HOUR - 2)
    reader = load_table(table.table_path)
    metadata = reader.metadata_manager.refresh()
    _replace_all_rows(table)
    first, second = load_table(table.table_path), load_table(table.table_path)
    real, chosen = Reachability._read_old_version, []

    def read(self, path):
        chosen.append(path)
        if len(chosen) == 1:
            second.garbage_collect(grace_period_ms=(HOUR - 10) * 1000)
        return real(self, path)

    monkeypatch.setattr(Reachability, "_read_old_version", read)
    first.garbage_collect()
    assert chosen == [f"metadata/v{n}.metadata.json" for n in (5, 6, 6)]
    assert not os.path.exists(_version(table, 5))
    files = reader._get_all_data_files(metadata)
    assert len(files) == 3 and all(reader.storage.exists(f.file_path) for f in files)


def test_a_collection_gives_up_when_its_version_is_deleted_every_time(table, monkeypatch):
    def read(self, path):
        raise FileNotFoundError(path)

    orphan = table.table_path + "/data/orphan.parquet"
    open(orphan, "w").close()
    _date(orphan, 2 * HOUR)
    with monkeypatch.context() as patched:
        patched.setattr(Reachability, "_read_old_version", read)
        with pytest.raises(GarbageCollectionAborted, match="other collections deleted"):
            table.garbage_collect()
    assert os.path.exists(orphan)
    assert table.garbage_collect()["data_files"] == 1


@pytest.mark.parametrize("pause", [0, 1800])
def test_a_snapshot_whose_commit_waited_is_kept(table, pause):
    """The manifest list is written, and the version that commits it follows `pause` seconds
    later. The list is older than the cutoff, and the snapshot was current after the cutoff."""
    table.rewrite_data_files(min_input_files=2)
    reader = load_table(table.table_path)
    metadata = reader.metadata_manager.refresh()
    files = reader._get_all_data_files(metadata)
    written = [f.file_path for f in files]
    written.append(metadata.snapshots[-1].manifest_list)
    written += [m.manifest_path for m in reader.file_manager.read_manifest_list_file(written[-1])]
    for path in written:
        _date(table.table_path + "/" + reader.file_manager.to_relative(path).lstrip("/"), HOUR + 5)
    _date(_version(table, 5), HOUR + 5 - pause)
    with table.new_transaction() as tx:
        tx.append_data([{"id": 9}])
        tx.delete_files([f.file_path for f in files])
    table.expire_snapshots(retain_last=1)
    assert load_table(table.table_path).garbage_collect()["data_files"] == 0
    assert all(reader.storage.exists(f.file_path) for f in files)
    assert len(reader._get_all_data_files(metadata)) == 1
    _shift(table, 2 * HOUR)
    assert load_table(table.table_path).garbage_collect()["data_files"] == 4
    assert _rows(table) == [9]


def _abandon_a_transaction(table, monkeypatch):
    """Leave the files of a process that was killed before its commit, without its markers."""
    def files():
        return {p for p in glob.glob(table.table_path + "/**", recursive=True) if os.path.isfile(p)}

    before, left = files(), {}

    def killed(_metadata):
        for path in files() - before:
            if path.endswith((".parquet", ".avro")):
                with open(path, "rb") as f:
                    left[path] = f.read()
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(table.metadata_manager, "encode_metadata", killed)
        with pytest.raises(KeyboardInterrupt):
            table.append_records([{"id": 9}])
    for path, content in left.items():
        assert not os.path.exists(path)
        with open(path, "wb") as f:
            f.write(content)
    assert len(left) == 3


@pytest.mark.parametrize("committed_since", [False, True])
def test_the_files_of_a_killed_transaction_are_deleted(table, monkeypatch, committed_since):
    """Its manifest list is newer than the version at the cutoff. If another version follows
    within the grace period, that version could have committed the list, and the files stay until
    the grace period of that version has passed."""
    _abandon_a_transaction(table, monkeypatch)
    _shift(table, 2 * HOUR)
    if committed_since:
        table.append_records([{"id": 3}])
        assert table.garbage_collect()["data_files"] == 0
        _shift(table, 2 * HOUR)
    deleted = table.garbage_collect()
    assert (deleted["data_files"], deleted["manifest_lists"] + deleted["manifest_files"]) == (1, 2)
    assert _rows(table) == ([0, 1, 2, 3] if committed_since else [0, 1, 2])


def test_an_empty_version_file_is_not_the_version_at_the_cutoff(table):
    """A committer on a filesystem without hard links stopped before it wrote version 5."""
    open(_version(table, 5), "w").close()
    _date(_version(table, 5), 2 * HOUR)
    oldest_needed = Reachability(table.file_manager).add_grace_period(
        table.metadata_manager,
        lambda: table.storage.list_files_with_mtime("metadata"),
        (time.time() - HOUR) * 1000,
    )
    assert oldest_needed == "metadata/v4.metadata.json"
    assert table.garbage_collect()["data_files"] == 0
    assert _rows(table) == [0, 1, 2]


# ------------------------------------------------------------------ files that cannot be read

def _damage(path):
    with open(path, "r+b") as f:
        f.truncate(10)


def test_a_missing_or_damaged_file_of_an_old_version_does_not_stop_the_collection(table):
    old_lists = set(glob.glob(table.table_path + "/metadata/snap-*.avro"))
    _replace_all_rows(table)
    first, second, *_others = sorted(old_lists)
    os.remove(first)
    _damage(second)
    orphan = table.table_path + "/data/orphan.parquet"
    open(orphan, "w").close()
    os.utime(orphan, (time.time() - 2 * HOUR,) * 2)
    assert table.garbage_collect()["data_files"] >= 1
    assert not os.path.exists(orphan)
    assert _rows(table) == [0, 1, 2]


def test_a_damaged_old_version_document_does_not_stop_the_collection(table):
    table.append_records([{"id": 3}])
    with open(table.table_path + "/metadata/v4.metadata.json", "w") as f:
        f.write("{")
    _shift(table, 0)
    table.garbage_collect()
    assert _rows(table) == [0, 1, 2, 3]


def test_a_missing_manifest_of_the_current_version_stops_the_collection(table):
    table.append_records([{"id": 3}])
    current = table.metadata_manager.refresh()
    path = table.table_path + "/" + current.snapshots[0].manifest_list.lstrip("/")
    os.remove(path)
    orphan = table.table_path + "/data/orphan.parquet"
    open(orphan, "w").close()
    os.utime(orphan, (time.time() - 2 * HOUR,) * 2)
    with pytest.raises(GarbageCollectionAborted):
        table.garbage_collect()
    assert os.path.exists(orphan)


def test_an_error_while_reading_an_old_version_stops_the_collection(table, monkeypatch):
    old_lists = {os.path.basename(p) for p in glob.glob(table.table_path + "/metadata/snap-*.avro")}
    _replace_all_rows(table)
    real = table.storage.read_file

    def read(path):
        if os.path.basename(path) in old_lists:
            raise PermissionError("injected")
        return real(path)

    monkeypatch.setattr(table.storage, "read_file", read)
    with pytest.raises(GarbageCollectionAborted, match="older version"):
        table.garbage_collect()


def test_a_moved_table_keeps_the_old_manifests_for_the_grace_period(table, tmp_path):
    moved = str(tmp_path / "moved")
    shutil.copytree(table.table_path, moved)
    there = load_table(moved)
    reader = load_table(moved)
    metadata = reader.metadata_manager.refresh()
    there.relocate()
    there.garbage_collect()
    assert len(reader._get_all_data_files(metadata)) == 3
    recorded = json.load(open(glob.glob(moved + "/metadata/v5.metadata.json")[0]))["location"]
    assert recorded.endswith("/moved")
    assert there.location == recorded
    _shift(there, 2 * HOUR)
    there.garbage_collect()
    assert _rows(there) == [0, 1, 2]


def test_a_marker_timeout_below_two_hours_needs_the_opt_in(table):
    from datashard.garbage_collector import GarbageCollector

    gc = GarbageCollector(table.table_path, table.metadata_manager, table.file_manager)
    with pytest.raises(ValueError, match="inflight_timeout_ms"):
        gc.collect(inflight_timeout_ms=60_000)
    gc.collect(inflight_timeout_ms=7_200_000)

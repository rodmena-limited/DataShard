"""
Automatic compaction merges small manifests and leaves large ones alone (#123).
"""
import pytest

from datashard import Schema, create_table, load_table, transaction_commit

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


def _manifests(table):
    fresh = load_table(table.table_path)
    return fresh.file_manager.read_manifest_list_file(fresh.current_snapshot().manifest_list)


def _rows(table):
    fresh = load_table(table.table_path)
    assert fresh.verify(deep=True)["ok"]
    return sorted(r["id"] for r in fresh.scan())


@pytest.fixture
def table(tmp_path, monkeypatch):
    """One manifest with ten files that counts as large. Three small ones are merged."""
    table = create_table(str(tmp_path / "t"), SCHEMA)
    for i in range(10):
        table.append_records([{"id": i}])
    table.compact_manifests()
    (large,) = _manifests(table)
    monkeypatch.setattr(transaction_commit, "SMALL_MANIFEST_BYTES", large.manifest_length)
    table.set_properties({"datashard.manifest.compaction-threshold": "3"})
    return table


def test_a_large_manifest_stays_when_small_ones_are_merged(table):
    (large,) = _manifests(table)
    for i in range(10, 14):
        table.append_records([{"id": i}])
    first, merged, newest = _manifests(table)
    assert (first.manifest_path, first.checksum) == (large.manifest_path, large.checksum)
    assert merged.existing_data_files_count == 3 and newest.added_data_files_count == 1
    assert _rows(table) == list(range(14))


def test_large_manifests_do_not_count_towards_the_threshold(table, monkeypatch):
    table.append_records([{"id": 10}])
    table.append_records([{"id": 11}])
    assert len(_manifests(table)) == 3
    monkeypatch.setattr(transaction_commit, "SMALL_MANIFEST_BYTES", 1)
    for i in range(12, 16):
        table.append_records([{"id": i}])
    assert len(_manifests(table)) == 7
    assert _rows(table) == list(range(16))


def test_an_explicit_compaction_rewrites_all_manifests(table):
    (large,) = _manifests(table)
    table.append_records([{"id": 10}])
    assert table.compact_manifests()
    (merged,) = _manifests(table)
    assert merged.manifest_path != large.manifest_path
    assert merged.existing_data_files_count == 11
    assert _rows(table) == list(range(11))


def test_files_in_a_large_manifest_can_be_deleted(table):
    first = load_table(table.table_path)._get_all_data_files()[0]
    for i in range(10, 14):
        table.append_records([{"id": i}])
    with table.new_transaction() as tx:
        tx.delete_files([first.file_path])
    assert len(_rows(table)) == 13


def test_automatic_compaction_keeps_the_order_of_the_rows(tmp_path, monkeypatch):
    """Two small manifests on each side of a large one."""
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.set_properties({"datashard.manifest.compaction-threshold": "0"})
    for i in (1, 2):
        table.append_records([{"id": i}])
    with table.new_transaction() as tx:
        for i in range(3, 9):
            tx.append_data([{"id": i}])
    for i in (9, 10):
        table.append_records([{"id": i}])
    sizes = [m.manifest_length for m in _manifests(table)]
    assert sizes[2] == max(sizes) > sizes[3]
    monkeypatch.setattr(transaction_commit, "SMALL_MANIFEST_BYTES", sizes[2])
    table.set_properties({"datashard.manifest.compaction-threshold": "4"})
    table.append_records([{"id": 11}])
    assert [m.existing_data_files_count for m in _manifests(table)] == [0] * 6
    table.append_records([{"id": 12}])
    assert [m.existing_data_files_count for m in _manifests(table)] == [2, 0, 3, 0]
    assert [r["id"] for r in load_table(table.table_path).scan()] == list(range(1, 13))

"""
Data files that a caller hands to append_files() (#118).
"""
import os
import shutil
from dataclasses import replace

import pytest

from datashard import (
    PartitionField,
    PartitionSpec,
    Schema,
    create_table,
    load_table,
)

SCHEMA = Schema(schema_id=1, fields=[
    {"id": 1, "name": "id", "type": "long", "required": True},
    {"id": 2, "name": "day", "type": "string", "required": False},
])
SPEC = PartitionSpec(spec_id=0, fields=[PartitionField(source_id=2, field_id=1000, name="day", transform="identity")])


def _rows(table):
    return sorted(r["id"] for r in load_table(table.table_path).scan())


def _foreign_file(table, tmp_path, ids, name="given.parquet", day=None):
    """A parquet file in data/ that no transaction of this table wrote, and its entry."""
    donor = create_table(str(tmp_path / f"donor-{name}"), SCHEMA)
    donor.append_records([{"id": i, "day": day} for i in ids])
    entry = donor._get_all_data_files()[0]
    shutil.copy(donor.table_path + entry.file_path, os.path.join(table.table_path, "data", name))
    return replace(entry, file_path=f"data/{name}", partition_values={})


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1, "day": "a"}])
    return table


@pytest.fixture
def partitioned(tmp_path):
    table = create_table(str(tmp_path / "p"), SCHEMA, partition_spec=SPEC)
    table.append_records([{"id": 1, "day": "a"}])
    return table


def _append(table, *entries):
    with table.new_transaction() as tx:
        tx.append_files(list(entries))


def test_the_row_count_and_the_size_come_from_the_file(table, tmp_path, caplog):
    entry = _foreign_file(table, tmp_path, [2, 3])
    with caplog.at_level("WARNING"):
        _append(table, replace(entry, record_count=1000, file_size_in_bytes=7))
    assert "has 2 rows; the given record_count 1000" in caplog.text
    fresh = load_table(table.table_path)
    assert fresh.row_count() == 3 and _rows(table) == [1, 2, 3]
    stored = next(f for f in fresh._get_all_data_files() if f.file_path.endswith("given.parquet"))
    assert stored.file_size_in_bytes == os.path.getsize(table.table_path + "/data/given.parquet")
    assert fresh.verify(deep=True)["ok"]


def test_a_correct_row_count_is_taken_without_a_warning(table, tmp_path, caplog):
    with caplog.at_level("WARNING"):
        _append(table, _foreign_file(table, tmp_path, [2, 3]))
    assert "record_count" not in caplog.text
    assert load_table(table.table_path).row_count() == 3


@pytest.mark.parametrize("second", ["data/given.parquet", "/data/given.parquet", "data//given.parquet"])
@pytest.mark.parametrize("one_call", [True, False])
def test_a_path_given_twice_is_refused(table, tmp_path, second, one_call):
    entry = _foreign_file(table, tmp_path, [2])
    again = replace(entry, file_path=second)
    with pytest.raises(ValueError, match="in the table twice"):
        with table.new_transaction() as tx:
            if one_call:
                tx.append_files([entry, again])
            else:
                tx.append_files([entry])
                tx.append_files([again])
    assert _rows(table) == [1]
    _append(table, entry)
    assert _rows(table) == [1, 2]


def test_a_file_that_is_in_the_table_is_refused(table, tmp_path):
    entry = _foreign_file(table, tmp_path, [2])
    _append(table, entry)
    for i in range(3, 6):
        table.append_records([{"id": i, "day": "a"}])
    with pytest.raises(ValueError, match="in the table already") as caught:
        _append(table, entry)
    assert caught.value.commit_outcome == "not_committed"
    assert _rows(table) == [1, 2, 3, 4, 5]
    assert os.path.exists(table.table_path + "/data/given.parquet")


def test_a_file_that_another_writer_adds_first_is_refused(table, tmp_path):
    """Both transactions hold the same file. The second finds it when it is built again."""
    entry = _foreign_file(table, tmp_path, [2])
    first, second = load_table(table.table_path).new_transaction(), load_table(table.table_path).new_transaction()
    for tx in (first.begin(), second.begin()):
        tx.append_files([entry])
    assert first.commit()
    with pytest.raises(ValueError, match="in the table already"):
        second.commit()
    assert _rows(table) == [1, 2]


def test_a_file_can_be_deleted_and_appended_in_one_transaction(table, tmp_path):
    entry = _foreign_file(table, tmp_path, [2])
    _append(table, entry)
    with table.new_transaction() as tx:
        tx.delete_files([entry.file_path])
        tx.append_files([entry])
    assert _rows(table) == [1, 2]
    with table.new_transaction() as tx:
        tx.delete_files([entry.file_path])
    _append(table, entry)
    assert _rows(table) == [1, 2]


def test_a_missing_partition_value_is_refused(partitioned, tmp_path):
    entry = _foreign_file(partitioned, tmp_path, [2], day="b")
    with pytest.raises(ValueError, match=r"no partition value for \['day'\]"):
        _append(partitioned, entry)
    assert _rows(partitioned) == [1]
    _append(partitioned, replace(entry, partition_values={"day": "b"}))
    assert [r["id"] for r in load_table(partitioned.table_path).scan(filter={"day": "b"})] == [2]


def test_a_null_partition_value_is_accepted(partitioned, tmp_path):
    entry = _foreign_file(partitioned, tmp_path, [2], day=None)
    _append(partitioned, replace(entry, partition_values={"day": None}))
    assert _rows(partitioned) == [1, 2]
    assert [r["id"] for r in load_table(partitioned.table_path).scan(filter={"day": "a"})] == [1]


def test_rows_written_by_datashard_read_no_manifests(table, monkeypatch):
    monkeypatch.setattr(table.file_manager, "read_manifest_file", lambda *a, **k: pytest.fail("not needed"))
    table.append_records([{"id": 2, "day": "a"}])

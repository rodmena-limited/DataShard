"""
Storage that has disappeared is an error and never an empty table (#124).
"""
import os

import pytest

from datashard import Schema, create_table, load_table

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
READS = {
    "scan": lambda t: t.scan(),
    "scan_batches": lambda t: list(t.scan_batches()),
    "to_pandas": lambda t: t.to_pandas(),
    "row_count": lambda t: t.row_count(),
    "snapshots": lambda t: t.snapshots(),
    "current_snapshot": lambda t: t.current_snapshot(),
    "properties": lambda t: t.properties(),
    "garbage_collect": lambda t: t.garbage_collect(),
}


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return load_table(table.table_path)


@pytest.mark.parametrize("mount_point_stays", [True, False])
@pytest.mark.parametrize("read", READS)
def test_a_read_fails_while_the_volume_is_not_mounted(table, tmp_path, read, mount_point_stays):
    os.rename(table.table_path, tmp_path / "unmounted")
    if mount_point_stays:
        os.mkdir(table.table_path)
    with pytest.raises(FileNotFoundError, match="has disappeared"):
        READS[read](table)
    with pytest.raises(FileNotFoundError, match="has disappeared"):
        table.append_records([{"id": 2}])
    report = table.verify()
    assert report["ok"] is False and "has disappeared" in report["errors"][0]


def test_an_open_table_works_again_when_the_volume_is_back(table, tmp_path):
    os.rename(table.table_path, tmp_path / "unmounted")
    with pytest.raises(FileNotFoundError):
        table.scan()
    os.rename(tmp_path / "unmounted", table.table_path)
    table.append_records([{"id": 2}])
    assert sorted(r["id"] for r in table.scan()) == [1, 2]


def test_a_path_without_a_table_is_reported_as_before(tmp_path):
    with pytest.raises(ValueError, match="No Iceberg table found"):
        load_table(str(tmp_path / "none"))
    (tmp_path / "empty").mkdir()
    with pytest.raises(ValueError, match="No Iceberg table found"):
        load_table(str(tmp_path / "empty"))
    assert create_table(str(tmp_path / "empty"), SCHEMA).scan() == []
    assert create_table(str(tmp_path / "a" / "b" / "c"), SCHEMA).scan() == []


def test_a_change_of_the_working_directory_does_not_move_an_open_table(tmp_path, monkeypatch):
    for name in ("first", "second"):
        (tmp_path / name).mkdir()
    monkeypatch.chdir(tmp_path / "first")
    table = create_table("t", SCHEMA)
    monkeypatch.chdir(tmp_path / "second")
    create_table("t", SCHEMA).append_records([{"id": 99}])
    table.append_records([{"id": 1}])
    assert [r["id"] for r in table.scan()] == [1]
    assert table.table_path == str(tmp_path / "first" / "t")
    assert [r["id"] for r in load_table("t").scan()] == [99]
    assert sorted(os.listdir(tmp_path / "first" / "t" / "data")) != []


@pytest.mark.parametrize("relative", [False, True])
def test_a_path_through_a_symbolic_link_and_a_parent_is_the_one_of_the_kernel(tmp_path, monkeypatch, relative):
    """current -> releases/7, so current/../shared is releases/shared and not shared."""
    (tmp_path / "releases" / "7").mkdir(parents=True)
    (tmp_path / "releases" / "shared").mkdir()
    os.symlink("releases/7", tmp_path / "current")
    monkeypatch.chdir(tmp_path)
    create_table(str(tmp_path / "releases" / "shared" / "orders"), SCHEMA).append_records([{"id": 1}])
    path = "current/../shared/orders"
    table = create_table(path if relative else f"{tmp_path}/{path}", SCHEMA)
    assert table.created is False
    assert [r["id"] for r in table.scan()] == [1]
    assert not (tmp_path / "shared").exists()


def test_an_absolute_path_works_when_the_working_directory_is_gone(tmp_path, monkeypatch):
    (tmp_path / "gone").mkdir()
    monkeypatch.chdir(tmp_path / "gone")
    (tmp_path / "gone").rmdir()
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    assert [r["id"] for r in load_table(str(tmp_path / "t")).scan()] == [1]

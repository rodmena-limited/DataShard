"""
A metadata version that was damaged from outside, and the repair that docs/operating.rst describes
(#112).
"""
import errno
import glob
import os

import pytest

from datashard import (
    GarbageCollectionAborted,
    Schema,
    create_table,
    load_table,
    local_backend,
)

from .commit_helpers import collect_after, make_older, rows_of

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _version(table, number):
    return f"{table.table_path}/metadata/v{number}.metadata.json"


def _go_back_to(table, number, tmp_path):
    """Steps 2 and 3 of the documented repair."""
    os.rename(_version(table, number + 1), tmp_path / "damaged")
    with open(f"{table.table_path}/metadata/version-hint.text", "w") as f:
        f.write(str(number))


def test_an_empty_version_is_damage_on_a_filesystem_with_hard_links(table):
    """A version appears there complete or not at all."""
    table.append_records([{"id": 2}])
    content = open(_version(table, 3), "rb").read()
    open(_version(table, 3), "w").close()
    make_older(table, 2)
    for action in (
        lambda: load_table(table.table_path).scan(),
        lambda: table.append_records([{"id": 3}]),
        table.garbage_collect,
    ):
        with pytest.raises(ValueError, match="Expecting value"):
            action()
    with open(_version(table, 3), "wb") as f:
        f.write(content)
    assert rows_of(table) == [1, 2]
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


def test_a_refused_link_to_a_file_of_another_user_does_not_hide_damage(table, monkeypatch):
    """Linux answers EPERM for such a link, and so do filesystems without hard links."""
    table.append_records([{"id": 2}])
    open(_version(table, 3), "w").close()
    real = os.link

    def link(source, target, **kwargs):
        if os.path.basename(source) == "v3.metadata.json":
            raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))
        return real(source, target, **kwargs)

    monkeypatch.setattr(local_backend.os, "link", link)
    with pytest.raises(ValueError, match="v3.metadata.json is damaged"):
        load_table(table.table_path).scan()
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


@pytest.mark.parametrize("content", [b"", b'{"format-version": 2, "table-u'])
def test_the_documented_repair_of_a_damaged_version(table, tmp_path, content):
    table.append_records([{"id": 2}])
    with open(_version(table, 3), "wb") as f:
        f.write(content)
    with pytest.raises(ValueError, match="v3.metadata.json is damaged"):
        load_table(table.table_path)
    _go_back_to(table, 2, tmp_path)
    assert load_table(table.table_path).verify()["ok"]
    assert rows_of(table) == [1]
    load_table(table.table_path).append_records([{"id": 3}])
    assert rows_of(table) == [1, 3]


def test_the_documented_repair_when_the_damaged_version_was_an_expiry(table, tmp_path):
    """The version before it still names a snapshot whose files were collected."""
    table.append_records([{"id": 2}])
    table.expire_snapshots(retain_last=1, compact_manifests=False)
    assert collect_after(table, 5)["manifest_files"] >= 1
    os.truncate(_version(table, 4), 100)
    with pytest.raises(ValueError, match="v4.metadata.json is damaged"):
        load_table(table.table_path)
    _go_back_to(table, 3, tmp_path)
    assert rows_of(table) == [1, 2]
    with pytest.raises(GarbageCollectionAborted):
        load_table(table.table_path).garbage_collect()
    load_table(table.table_path).expire_snapshots(retain_last=1)
    load_table(table.table_path).garbage_collect()
    assert rows_of(table) == [1, 2]

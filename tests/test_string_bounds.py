"""
Manifests hold short bounds of string and binary columns, and filters stay correct (#122).
"""
import os

import pytest

from datashard import Schema, create_table, load_table
from datashard.iceberg_bounds import shortened_lower_bound, shortened_upper_bound
from datashard.manifest_writer import _bounds_map

SCHEMA = Schema(schema_id=1, fields=[
    {"id": 1, "name": "id", "type": "long", "required": True},
    {"id": 2, "name": "s", "type": "string", "required": False},
])
TOP = chr(0x10FFFF)


@pytest.mark.parametrize("value, lower, upper", [
    ("", "", ""),
    ("a" * 16, "a" * 16, "a" * 16),
    ("a" * 17, "a" * 16, "a" * 15 + "b"),
    ("a" * 15 + TOP + "x", "a" * 15 + TOP, "a" * 14 + "b"),
    ("a" * 15 + "\ud7ff" + "x", "a" * 15 + "\ud7ff", "a" * 15 + "\ue000"),
    ("\U0001d11e" * 20, "\U0001d11e" * 16, "\U0001d11e" * 15 + "\U0001d11f"),
    (TOP * 17, TOP * 16, None),
    (TOP * 16, TOP * 16, TOP * 16),
])
def test_bounds_of_a_string(value, lower, upper):
    assert shortened_lower_bound(value, "string") == lower
    assert shortened_upper_bound(value, "string") == upper
    assert lower <= value
    assert upper is None or upper.encode() >= value.encode()


@pytest.mark.parametrize("value, lower, upper", [
    (b"a" * 16, b"a" * 16, b"a" * 16),
    (b"a" * 40, b"a" * 16, b"a" * 15 + b"b"),
    (b"a" * 15 + b"\xff\xff", b"a" * 15 + b"\xff", b"a" * 14 + b"b"),
    (b"\xff" * 17, b"\xff" * 16, None),
])
def test_bounds_of_a_binary(value, lower, upper):
    assert shortened_lower_bound(value, "binary") == lower
    assert shortened_upper_bound(value, "binary") == upper


@pytest.mark.parametrize("value, iceberg_type", [
    (b"\xff" * 32, "fixed[32]"), ("6ba7b810-9dad-11d1-80b4-00c04fd430c8", "uuid"), (5, "long"), (5, "string"),
])
def test_other_bounds_are_stored_whole(value, iceberg_type):
    assert shortened_lower_bound(value, iceberg_type) == value
    assert shortened_upper_bound(value, iceberg_type) == value


def test_a_bound_that_cannot_be_shortened_is_left_out():
    assert _bounds_map({2: TOP * 17}, {2: "string"}, shortened_upper_bound) is None


STORED = [
    "a" * 15, "a" * 16, "a" * 16 + "b", "a" * 16 + "c", "a" * 15 + "b", "a" * 15 + "b" + "z",
    "a" * 15 + TOP + "x", TOP * 17, TOP * 20, "", "b", "\ud7ff" * 17, "\ue000", None,
]


@pytest.fixture(scope="module")
def one_file_per_value(tmp_path_factory):
    table = create_table(str(tmp_path_factory.mktemp("bounds") / "t"), SCHEMA)
    for i, value in enumerate(STORED):
        table.append_records([{"id": i, "s": value}])
    return load_table(table.table_path)


@pytest.mark.parametrize("op, matches", [
    ("==", lambda v, asked: v == asked),
    ("!=", lambda v, asked: v != asked),
    ("<", lambda v, asked: v < asked),
    ("<=", lambda v, asked: v <= asked),
    (">", lambda v, asked: v > asked),
    (">=", lambda v, asked: v >= asked),
])
def test_filters_return_the_rows_that_python_finds(one_file_per_value, op, matches):
    asked_values = [v for v in STORED if v is not None] + ["a" * 17, "a" * 15 + "b", "\ue000" * 16]
    for asked in asked_values:
        expected = [i for i, v in enumerate(STORED) if v is not None and matches(v, asked)]
        found = sorted(r["id"] for r in one_file_per_value.scan(filter={"s": (op, asked)}))
        assert found == expected, (op, asked)


def test_long_values_do_not_make_long_manifests(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1, "s": "x" * 100_000}])
    manifests = [p for p in os.listdir(tmp_path / "t" / "metadata") if p.endswith(".avro")]
    assert manifests
    assert max(os.path.getsize(tmp_path / "t" / "metadata" / p) for p in manifests) < 20_000
    (data_file,) = load_table(table.table_path)._get_all_data_files()
    assert data_file.lower_bounds[2] == "x" * 16
    assert data_file.upper_bounds[2] == "x" * 15 + "y"

"""Regression tests for #100 and #101: pruning never changes what a filter returns."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from datashard import PartitionField, PartitionSpec, Schema, create_table
from datashard.prune_values import NotComparable, column_value, value_range

UTC = timezone.utc
INDIA = timezone(timedelta(hours=5, minutes=30))
PACIFIC = timezone(timedelta(hours=-8))


def _table(path, iceberg_type, transform=None):
    schema = Schema(schema_id=1, fields=[
        {"id": 1, "name": "k", "type": iceberg_type, "required": False},
        {"id": 2, "name": "id", "type": "long", "required": False},
    ])
    spec = None
    if transform is not None:
        name = "k" if transform == "identity" else "k_part"
        spec = PartitionSpec(0, [PartitionField(source_id=1, field_id=1000, name=name, transform=transform)])
    return create_table(str(path / "t"), schema, partition_spec=spec)


def _fill(table, values):
    for i, value in enumerate(values):
        table.append_records([{"k": value, "id": i}])
    return table


def _both(table, condition):
    scanned = sorted(r["id"] for r in table.scan(filter={"k": condition}))
    streamed = sorted(r["id"] for batch in table.scan_batches(filter={"k": condition}) for r in batch)
    return scanned, streamed


def _opened(table, condition, monkeypatch):
    seen = []
    original = type(table)._read_datafile_table

    def counting(self, data_file, *args, **kwargs):
        seen.append(data_file.file_path)
        return original(self, data_file, *args, **kwargs)

    monkeypatch.setattr(type(table), "_read_datafile_table", counting)
    table.scan(filter={"k": condition})
    return len(seen)


@pytest.mark.parametrize("transform", ["year", "month", "day", "hour", "identity"])
@pytest.mark.parametrize("op", [">", ">=", "<", "<=", "=="])
@pytest.mark.parametrize("zone", [INDIA, PACIFIC, UTC])
def test_a_filter_in_any_time_zone_selects_the_same_instants(tmp_path, transform, op, zone):
    instants = [datetime(2025, 12, 31, 18, tzinfo=UTC) + timedelta(hours=3 * i) for i in range(8)]
    table = _fill(_table(tmp_path, "timestamptz", transform), instants)
    compare = {
        ">": lambda a, b: a > b, ">=": lambda a, b: a >= b, "<": lambda a, b: a < b,
        "<=": lambda a, b: a <= b, "==": lambda a, b: a == b,
    }[op]
    for bound in (instants[1], instants[4]):
        expected = [i for i, v in enumerate(instants) if compare(v, bound)]
        assert _both(table, (op, bound.astimezone(zone))) == (expected, expected)


@pytest.mark.parametrize("transform", ["identity", "day", "month", None])
def test_a_date_column_filtered_with_a_datetime(tmp_path, transform):
    days = [date(2025, 12, 31), date(2026, 1, 1), date(2026, 1, 2)]
    table = _fill(_table(tmp_path, "date", transform), days)
    assert _both(table, (">=", datetime(2026, 1, 1))) == ([1, 2], [1, 2])
    assert _both(table, ("==", datetime(2026, 1, 1))) == ([1], [1])


@pytest.mark.parametrize("transform", [None, "bucket[3]"])
@pytest.mark.parametrize("value", [0.1, Decimal("0.1"), Decimal("0.10"), Decimal("0.100")])
def test_a_decimal_column_matches_a_float_or_another_scale(tmp_path, transform, value):
    table = _fill(_table(tmp_path, "decimal(10,2)", transform), [Decimal("0.10"), Decimal("0.50"), Decimal("7.25")])
    assert _both(table, ("==", value)) == ([0], [0])
    assert _both(table, (">=", value)) == ([0, 1, 2], [0, 1, 2])
    assert _both(table, ("in", [value])) == ([0], [0])


def test_a_double_column_matches_a_decimal(tmp_path):
    table = _fill(_table(tmp_path, "double"), [0.1, 0.5])
    assert _both(table, ("==", Decimal("0.1"))) == ([0], [0])


def test_a_32_bit_float_column_matches_an_in_list(tmp_path):
    table = _fill(_table(tmp_path, "float"), [0.1, 0.5])
    assert _both(table, ("in", [0.1])) == ([0], [0])


@pytest.mark.parametrize("iceberg_type,transform,values,condition,files", [
    ("timestamptz", "day", [datetime(2026, 1, d, tzinfo=UTC) for d in (1, 2, 3, 4)],
     (">=", datetime(2026, 1, 4, 5, 30, tzinfo=INDIA)), 1),
    ("date", "identity", [date(2026, 1, d) for d in (1, 2, 3, 4)], ("==", date(2026, 1, 3)), 1),
    ("decimal(10,2)", None, [Decimal(d) for d in ("1.00", "2.00", "3.00")], ("==", Decimal("2")), 1),
    ("decimal(10,2)", None, [Decimal(d) for d in ("1.00", "2.00", "3.00")], (">", Decimal("9.005")), 0),
    ("long", None, [1, 5, 9], ("==", 5), 1),
    ("float", None, [0.1, 0.5, 2.0], (">", 1.0), 1),
    ("string", "identity", ["a", "b", "c"], ("in", ["a", "c"]), 2),
])
def test_files_that_cannot_match_are_still_skipped(
    tmp_path, monkeypatch, iceberg_type, transform, values, condition, files
):
    table = _fill(_table(tmp_path, iceberg_type, transform), values)
    assert _opened(table, condition, monkeypatch) == files


@pytest.mark.parametrize("value,iceberg_type", [
    (0.1, "decimal(10,2)"), ("0.10", "decimal(10,2)"), (True, "decimal(10,2)"), (Decimal("NaN"), "decimal(10,2)"),
    (Decimal("0.1"), "double"), (10**400, "double"), (5, "string"), (datetime(2026, 1, 1), "date"),
    (date(2026, 1, 1), "timestamp"), (datetime(2026, 1, 1, tzinfo=UTC), "timestamp"),
    (datetime(2026, 1, 1), "timestamptz"), ("2026-01-01", "date"), ("01:00", "time"),
])
def test_values_of_another_kind_are_refused(value, iceberg_type):
    with pytest.raises(NotComparable):
        column_value(value, iceberg_type)


def test_a_float_value_covers_its_32_bit_rounding():
    low, high = value_range(0.1, "float")
    assert low == 0.1 and high == pytest.approx(0.1, abs=1e-8) and high > low
    assert value_range(0.5, "float") == (0.5, 0.5)
    assert value_range(0.1, "double") == (0.1, 0.1)


@pytest.mark.parametrize("iceberg_type,transform,value", [
    ("timestamptz", "hour", datetime(2026, 1, 1, tzinfo=UTC)), ("timestamptz", "day", datetime(2026, 1, 1, tzinfo=UTC)),
    ("timestamp", "month", datetime(2026, 1, 1)), ("date", "year", date(2026, 1, 1)),
])
def test_a_null_in_a_temporal_partition_column_is_stored(tmp_path, iceberg_type, transform, value):
    table = _table(tmp_path, iceberg_type, transform)
    table.append_records([{"k": None, "id": 0}, {"k": value, "id": 1}])
    assert sorted(r["id"] for r in table.scan()) == [0, 1]
    assert _both(table, ("is_null", True)) == ([0], [0])
    assert _both(table, ("==", value)) == ([1], [1])

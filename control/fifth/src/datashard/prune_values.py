"""
Comparing a filter value with a column's statistics (#100).

Bounds and partition values are held in the form the column returns. A filter value of
another kind orders differently in Python than in the reader that evaluates the filter,
so these functions either return the value in the column's form or raise NotComparable.
"""

import struct
from datetime import date, datetime, time as dt_time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Tuple

from .data_structures import parse_decimal_type

_NUMBERS = (int, float, Decimal)


class NotComparable(TypeError):
    """The filter value is not of the column's kind."""


def _refuse(value: Any, iceberg_type: str) -> Any:
    raise NotComparable(f"{type(value).__name__} is not comparable with a {iceberg_type} column")


def _as_float(value: Any, iceberg_type: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _refuse(value, iceberg_type)
    try:
        return float(value)
    except OverflowError:
        return float(_refuse(value, iceberg_type))


def _as_decimal(value: Any, iceberg_type: str, scale: int) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        _refuse(value, iceberg_type)
    number = Decimal(value)
    if not number.is_finite():
        _refuse(value, iceberg_type)
    try:
        rescaled = number.quantize(Decimal(1).scaleb(-scale))
    except InvalidOperation:
        return number
    return rescaled if rescaled == number else number


def column_value(value: Any, iceberg_type: str) -> Any:
    """`value` in the form a column of `iceberg_type` returns it, or NotComparable."""
    if iceberg_type in ("int", "long"):
        return value if isinstance(value, _NUMBERS) else _refuse(value, iceberg_type)
    if iceberg_type in ("float", "double"):
        return _as_float(value, iceberg_type)
    if iceberg_type == "string":
        return value if isinstance(value, str) else _refuse(value, iceberg_type)
    if iceberg_type == "date":
        if isinstance(value, datetime) or not isinstance(value, date):
            _refuse(value, iceberg_type)
        return value
    if iceberg_type == "timestamp":
        if not isinstance(value, datetime) or value.tzinfo is not None:
            _refuse(value, iceberg_type)
        return value
    if iceberg_type == "timestamptz":
        if not isinstance(value, datetime) or value.tzinfo is None:
            _refuse(value, iceberg_type)
        return value.astimezone(timezone.utc)
    if iceberg_type == "time":
        return value if isinstance(value, dt_time) else _refuse(value, iceberg_type)
    decimal_type = parse_decimal_type(iceberg_type)
    if decimal_type is not None:
        return _as_decimal(value, iceberg_type, decimal_type[1])
    return value


def value_range(value: Any, iceberg_type: str) -> Tuple[Any, Any]:
    """(lowest, highest) form of `value` a reader may compare the column with.

    The two differ only for a 32-bit `float` column: a reader compares either the double
    or the double rounded to 32 bits, depending on the operator.
    """
    exact = column_value(value, iceberg_type)
    if iceberg_type != "float":
        return exact, exact
    try:
        rounded = struct.unpack("<f", struct.pack("<f", exact))[0]
    except OverflowError:
        return exact, exact
    return (exact, rounded) if exact <= rounded else (rounded, exact)

"""Claim (#100): a filter returns the same rows with file pruning on and off.

Every operator, partition transform and column type is combined with filter values of the
column's own kind and of other kinds. The reference is the same scan with both pruners
replaced by functions that keep every file. On 0.11.2 this finds 51 wrong results.
"""
import datetime as dt
import itertools
import logging
import os
import tempfile
import uuid
from decimal import Decimal as D

import _harness as H

H.local_env()

import datashard.filters as F  # noqa: E402
import datashard.partition_pruning as P  # noqa: E402
from datashard import PartitionField, PartitionSpec, Schema, create_table  # noqa: E402

logging.getLogger("datashard").setLevel(logging.CRITICAL)
T, U = dt.datetime, dt.timezone.utc
EAST, WEST = dt.timezone(dt.timedelta(hours=5, minutes=30)), dt.timezone(dt.timedelta(hours=-8))
STAMPS = [T(2025, 12, 31, 18), T(2025, 12, 31, 23, 59), T(2026, 1, 1), T(2026, 1, 1, 20), T(2026, 1, 2, 3), T(2026, 2, 1)]
TEMPORAL = ["none", "identity", "year", "month", "day", "hour", "bucket[3]"]
CASES = {
    "long": ([1, 5, 9, 10, -3], [5, 9.0, 5.5], ["none", "identity", "truncate[4]", "bucket[3]"]),
    "double": ([0.1, 0.5, -2.5], [0.1, 1, D("0.5"), D("0.1")], ["none"]),
    "float": ([0.1, 0.5, -2.5], [0.1, 0.5, 1], ["none"]),
    "decimal(10,2)": ([D("0.10"), D("0.50"), D("-2.50")], [D("0.10"), D("0.1"), 0.1, 0.5], ["none", "bucket[3]"]),
    "string": (["a", "ab", "b", "\u00e9", "\U0001d11e", ""], ["ab", "a", "zz", 5], ["none", "identity", "truncate[1]", "bucket[3]"]),
    "boolean": ([True, False], [True, False], ["none", "identity"]),
    "uuid": ([str(uuid.UUID(int=1)), str(uuid.UUID(int=2**127))], [str(uuid.UUID(int=1)), uuid.UUID(int=2**127), "nonsense"], ["none", "bucket[3]"]),
    "date": ([t.date() for t in STAMPS], [dt.date(2026, 1, 1), T(2026, 1, 1), T(2026, 1, 1, 5), "2026-01-01"], [t for t in TEMPORAL if t != "hour"]),
    "timestamp": (STAMPS, [T(2026, 1, 1), dt.date(2026, 1, 1), T(2026, 1, 1, 5, 30, tzinfo=EAST)], TEMPORAL),
    "timestamptz": ([t.replace(tzinfo=U) for t in STAMPS], [T(2026, 1, 1, 5, 30, tzinfo=EAST), T(2026, 1, 1, 1, tzinfo=EAST), T(2025, 12, 31, 18, tzinfo=WEST), dt.date(2026, 1, 1)], TEMPORAL),
}
OPS = {"==": "==", "!=": "!=", ">=": ">=", "<": "<", "in": "in", "between": "between"}
BOUNDS, PARTITION = F.prune_files_by_bounds, P.prune_files_by_partition


def rows(table, condition, pruning):
    F.prune_files_by_bounds = BOUNDS if pruning else (lambda files, e, s: files)
    P.prune_files_by_partition = PARTITION if pruning else (lambda files, e, s, c: files)
    out = []
    for read in (lambda: table.scan(filter=condition), lambda: [r for b in table.scan_batches(filter=condition) for r in b]):
        try:
            out.append(sorted(r["id"] for r in read()))
        except Exception as e:  # noqa: BLE001
            out.append(type(e).__name__)
    return out


compared, wrong, skipped_files = 0, [], 0
with tempfile.TemporaryDirectory() as root:
    for iceberg_type, (stored, asked, transforms) in CASES.items():
        for transform in transforms:
            schema = Schema(schema_id=1, fields=[
                {"id": 1, "name": "k", "type": iceberg_type, "required": False},
                {"id": 2, "name": "id", "type": "long", "required": False}])
            name = "k" if transform == "identity" else "k_part"
            spec = None if transform == "none" else PartitionSpec(0, [PartitionField(1, 1000, name, transform)])
            table = create_table(os.path.join(root, uuid.uuid4().hex), schema, partition_spec=spec)
            for i, value in enumerate(stored):
                table.append_records([{"k": value, "id": i}])
            for value, op in itertools.product(asked, OPS):
                condition = {"k": (op, [value] if op == "in" else (value, value) if op == "between" else value)}
                for mode, pruned, truth in zip(("scan", "scan_batches"), rows(table, condition, True), rows(table, condition, False), strict=True):
                    if isinstance(truth, str):
                        continue
                    compared += 1
                    if pruned != truth:
                        wrong.append(f"{iceberg_type}/{transform} {op} {value!r} {mode}: {pruned} instead of {truth}")

H.report("pruning-never-changes-the-rows-a-filter-returns", compared > 1000 and not wrong,
         f"{compared} comparisons, {len(wrong)} wrong{'; first: ' + wrong[0] if wrong else ''}")
H.finish()

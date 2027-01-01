"""Claim (#122): DuckDB and pyiceberg find all rows of a column whose bounds were cut.

Each row is a file of its own, so a wrong bound hides a row. The control writes upper bounds
that are cut and not raised, and both engines must then miss rows.
"""
import random
import tempfile

import _harness as H

H.local_env()

try:
    import duckdb
    from pyiceberg.expressions import (
        EqualTo,
        GreaterThan,
        GreaterThanOrEqual,
        LessThan,
        LessThanOrEqual,
        NotEqualTo,
    )
    from pyiceberg.table import StaticTable
except ImportError:
    H.skip("cut-bounds-foreign-readers", "duckdb and/or pyiceberg not installed")
    H.finish()

import datashard.manifest_writer as W  # noqa: E402
from datashard import Schema, create_table, load_table  # noqa: E402

H.quiet_logs()
con = duckdb.connect()
try:
    con.execute("INSTALL iceberg; LOAD iceberg; SET unsafe_enable_version_guessing = true")
except Exception as error:
    H.skip("cut-bounds-foreign-readers", f"the iceberg extension of DuckDB is not available: {error}")
    H.finish()

OPS = {
    "=": (EqualTo, lambda v, a: v == a), "<>": (NotEqualTo, lambda v, a: v != a),
    "<": (LessThan, lambda v, a: v < a), "<=": (LessThanOrEqual, lambda v, a: v <= a),
    ">": (GreaterThan, lambda v, a: v > a), ">=": (GreaterThanOrEqual, lambda v, a: v >= a),
}
SCHEMA = Schema(schema_id=1, fields=[
    {"id": 1, "name": "id", "type": "long", "required": True},
    {"id": 2, "name": "s", "type": "string", "required": False},
])
rng = random.Random(7)
letters = ["a", "b", "\u00e9", "\ud7ff", "\ue000", "\U0001d11e", chr(0x10FFFF)]
values = ["".join(rng.choice(letters) for _ in range(n)) for n in (1, 15, 16, 17, 17, 40, 40, 400)]
values += [v[:16] for v in values[-3:]] + ["a" * 15 + chr(0x10FFFF) + "x", chr(0x10FFFF) * 20]


def wrong_answers(root):
    table = create_table(root, SCHEMA)
    for i, value in enumerate(values):
        table.append_records([{"id": i, "s": value}])
    table = load_table(root)
    newest = table.metadata_manager._current_version_info()[1]
    static = StaticTable.from_metadata(f"{root}/metadata/{newest}", properties={})
    wrong, asked = {"duckdb": 0, "pyiceberg": 0}, 0
    for value in values:
        for op, (expression, matches) in OPS.items():
            asked += 1
            expected = [i for i, v in enumerate(values) if matches(v, value)]
            found = con.execute(f"SELECT id FROM iceberg_scan('{root}') WHERE s {op} ? ORDER BY id", [value])
            wrong["duckdb"] += [r[0] for r in found.fetchall()] != expected
            rows = static.scan(row_filter=expression("s", value)).to_arrow()
            wrong["pyiceberg"] += sorted(rows["id"].to_pylist()) != expected
    return wrong, asked


with tempfile.TemporaryDirectory() as root:
    wrong, asked = wrong_answers(root + "/t")
    H.report("duckdb-and-pyiceberg-find-all-rows-with-cut-bounds", not any(wrong.values()),
             f"{asked} filters on {len(values)} files, wrong answers {wrong}")
    W.shortened_upper_bound = lambda value, kind: value[:16] if kind == "string" else value
    wrong, asked = wrong_answers(root + "/control")
    H.report("negative-control--bounds-that-are-only-cut-hide-rows", all(wrong.values()),
             f"{asked} filters, wrong answers {wrong}")

H.finish()

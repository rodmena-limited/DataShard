"""Claim (#101): a null in a year, month, day or hour partition column can be written and found.

On 0.11.2 the append raises, because the transforms refuse a null.
"""
import datetime as dt
import os
import tempfile

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import PartitionField, PartitionSpec, Schema, create_table, load_table  # noqa: E402

WHEN = dt.datetime(2026, 1, 1, 5)
results = {}
with tempfile.TemporaryDirectory() as root:
    for iceberg_type, value in (("date", WHEN.date()), ("timestamp", WHEN), ("timestamptz", WHEN.replace(tzinfo=dt.timezone.utc))):
        for transform in ("year", "month", "day", "hour"):
            if (iceberg_type, transform) == ("date", "hour"):
                continue
            name = f"{transform}({iceberg_type})"
            schema = Schema(schema_id=1, fields=[
                {"id": 1, "name": "ts", "type": iceberg_type, "required": False},
                {"id": 2, "name": "id", "type": "long", "required": True}])
            path = os.path.join(root, name)
            table = create_table(path, schema, partition_spec=PartitionSpec(0, [PartitionField(1, 1000, "p", transform)]))
            try:
                table.append_records([{"ts": None, "id": 1}, {"ts": value, "id": 2}])
                found = [[r["id"] for r in load_table(path).scan(filter={"ts": condition})]
                         for condition in (("is_null", None), ("==", value))]
                results[name] = found if found != [[1], [2]] else "ok"
            except Exception as e:  # noqa: BLE001
                results[name] = f"{type(e).__name__}: {e}"[:90]

bad = {k: v for k, v in results.items() if v != "ok"}
H.report("null-in-a-temporal-partition-column-is-written-and-found", len(results) == 11 and not bad,
         f"{len(results) - len(bad)} of {len(results)} combinations{'; ' + str(bad) if bad else ''}")
H.finish()

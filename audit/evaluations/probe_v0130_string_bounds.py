"""Claim (#122): long strings are not copied into the manifests, and filters stay correct.

One table gets log lines of 100,000 characters. Its manifests must stay small, and every
filter must return the same rows with pruning on and off.
"""
import glob
import os
import random
import tempfile

import _harness as H

H.local_env()

import datashard.filters as F  # noqa: E402
from datashard import Schema, create_table, load_table  # noqa: E402

H.quiet_logs()
LIMIT = int(os.environ.get("AUDIT_MAX_MANIFEST_BYTES", "20000"))
rng = random.Random(5)
letters = ["a", "b", "\u00e9", "\ud7ff", "\ue000", "\U0001d11e", chr(0x10FFFF)]
PRUNE = F.prune_files_by_bounds


def found(table, condition, pruning):
    F.prune_files_by_bounds = PRUNE if pruning else (lambda files, e, s: files)
    return sorted(r["id"] for r in table.scan(filter={"s": condition}))


with tempfile.TemporaryDirectory() as root:
    table = create_table(root + "/t", Schema(schema_id=1, fields=[
        {"id": 1, "name": "id", "type": "long", "required": True},
        {"id": 2, "name": "s", "type": "string", "required": False},
    ]))
    table.append_records([{"id": 0, "s": "x" * 100_000}])
    largest = max(os.path.getsize(p) for p in glob.glob(root + "/t/metadata/*.avro"))
    H.report("a value of 100,000 characters leaves the manifest small", largest <= LIMIT,
             f"largest manifest {largest} bytes, limit {LIMIT}")

    values = ["".join(rng.choice(letters) for _ in range(rng.choice([1, 15, 16, 17, 40]))) for _ in range(30)]
    values += [v[:16] for v in values[:10]]
    asked_values = values[:12] + values[-8:]
    for i, value in enumerate(values, 1):
        table.append_records([{"id": i, "s": value}])
    table = load_table(root + "/t")
    wrong = [
        (op, asked[:20]) for asked in asked_values for op in ("==", "!=", "<", "<=", ">", ">=")
        if found(table, (op, asked), True) != found(table, (op, asked), False)
    ]
    hits = sum(len(found(table, ("==", asked), True)) > 0 for asked in asked_values)
    H.report("filters return the same rows with and without pruning", not wrong and hits == len(asked_values),
             f"{len(asked_values) * 6} filters, {len(wrong)} wrong, {hits} of {len(asked_values)} values found {wrong[:3]}")

H.finish()

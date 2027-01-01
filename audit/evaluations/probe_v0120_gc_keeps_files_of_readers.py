"""Claim (#110, #111): garbage collection keeps the files that readers and open transactions still use,
and deletes them once the grace period has passed since they left the table.

The files are two days old when they leave the table. On 0.11.3 the collection deletes them at
once, a running scan fails, and an open transaction fails and loses its rows.
"""
import os
import tempfile

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


def data_files(path):
    return sum(len(names) for _, _, names in os.walk(os.path.join(path, "data")))


def table_of_three(root, name):
    path = os.path.join(root, name)
    table = create_table(path, SCHEMA)
    for i in range(3):
        table.append_records(row(i))
    H.age_files(path, 48)
    return path


def replace_all_rows(path):
    load_table(path).rewrite_data_files(min_input_files=2)
    load_table(path).expire_snapshots(retain_last=1)


def continue_scan(batches, seen):
    for batch in batches:
        seen += [r["id"] for r in batch]
    return sorted(seen)


with tempfile.TemporaryDirectory() as root:
    path = table_of_three(root, "scan")
    batches = iter(load_table(path).scan_batches(batch_size=1))
    seen = [r["id"] for r in next(batches)]
    replace_all_rows(path)
    first = load_table(path).garbage_collect()["data_files"]
    result = H.outcome_of(lambda: continue_scan(batches, seen))
    H.report("a-running-scan-finishes", result == [0, 1, 2] and first == 0, f"scan {result}, collected {first}")

    H.age_files(path, 2)
    second = load_table(path).garbage_collect()["data_files"]
    ids = H.read_ids(path)
    H.report("the-space-is-freed-after-the-grace", second == 3 and data_files(path) == 1 and ids == [0, 1, 2],
             f"collected {second}, {data_files(path)} data file left, rows {ids}")

    path = table_of_three(root, "zero")
    replace_all_rows(path)
    first = load_table(path).garbage_collect(grace_period_ms=0, allow_short_grace=True)["data_files"]
    H.report("grace-zero-frees-it-at-once", first == 3 and H.read_ids(path) == [0, 1, 2], f"collected {first}")

    for label, options in (("grace-1h", {}), ("grace-zero", {"grace_period_ms": 0, "allow_short_grace": True})):
        path = table_of_three(root, label)
        tx = load_table(path).new_transaction().begin()
        tx.append_data(row(9))
        replace_all_rows(path)
        load_table(path).garbage_collect(**options)
        result = H.outcome_of(tx.commit)
        ids = H.read_ids(path)
        H.report(f"a-transaction-whose-base-expired-{label}", result is True and ids == [0, 1, 2, 9],
                 f"commit {result}, rows {ids}")
H.finish()

"""Claim (#109): garbage collection never deletes a file that a transaction commits at the same time,
and a transaction that outlived its markers does not commit rows whose file is gone.

The collector is stopped inside the operating system call that deletes the file. On 0.11.3
the append succeeds, the file is deleted, and the table cannot be read.
"""
import os
import shutil
import tempfile
import threading
import time
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


def table_with_old_file(root, name):
    table = create_table(os.path.join(root, name), SCHEMA)
    table.append_records(row(1))
    donor = create_table(os.path.join(root, name + "-donor"), SCHEMA)
    donor.append_records(row(2))
    data_file = donor._get_all_data_files()[0]
    target = os.path.join(table.table_path, "data", "old.parquet")
    shutil.copy(os.path.join(donor.table_path, data_file.file_path.lstrip("/")), target)
    os.utime(target, (time.time() - 7200,) * 2)
    return table, target, replace(data_file, file_path="data/old.parquet")


def append(table, data_file):
    return H.outcome_of(lambda: load_table(table.table_path).append_data([data_file]))


with tempfile.TemporaryDirectory() as root:
    table, target, data_file = table_with_old_file(root, "append")
    at_delete, go_on = threading.Event(), threading.Event()
    originals = {name: getattr(os, name) for name in ("unlink", "remove")}

    def stopped(name):
        def call(path, *args, **kwargs):
            if str(path).endswith("old.parquet"):
                at_delete.set()
                go_on.wait(60)
            return originals[name](path, *args, **kwargs)

        return call

    for name in originals:
        setattr(os, name, stopped(name))
    collector = threading.Thread(target=load_table(table.table_path).garbage_collect)
    collector.start()
    reached = at_delete.wait(30)
    answer = []
    writer = threading.Thread(target=lambda: answer.append(append(table, data_file)))
    writer.start()
    writer.join(45)
    go_on.set()
    collector.join()
    writer.join()
    for name, original in originals.items():
        setattr(os, name, original)
    ids = H.read_ids(table.table_path)
    H.report("append-during-the-delete", reached and answer == ["GarbageCollectionConflict"] and ids == [1],
             f"append {answer}, rows {ids}")

    table, target, data_file = table_with_old_file(root, "free")
    answer = append(table, data_file)
    stats = load_table(table.table_path).garbage_collect()
    ids = H.read_ids(table.table_path)
    H.report("append-without-a-collection", answer is True and ids == [1, 2] and stats["data_files"] == 0,
             f"append {answer}, rows {ids}, collected {stats['data_files']}")

    table, target, data_file = table_with_old_file(root, "orphan")
    stats = load_table(table.table_path).garbage_collect()
    H.report("an-orphan-is-still-deleted", stats["data_files"] == 1 and not os.path.exists(target),
             f"collected {stats['data_files']}")

    path = os.path.join(root, "long")
    create_table(path, SCHEMA).append_records(row(1))
    real_time = time.time
    tx = load_table(path).new_transaction().begin()
    tx.append_data(row(2))
    H.age_files(os.path.join(path, "data"), 25)
    H.age_files(os.path.join(path, "metadata", "inflight"), 25)
    load_table(path).garbage_collect()
    time.time = lambda: real_time() + 25 * 3600
    try:
        answer = H.outcome_of(tx.commit)
    finally:
        time.time = real_time
    ids = H.read_ids(path)
    H.report("transaction-open-for-25-hours", answer == "FileNotFoundError" and ids == [1],
             f"commit {answer}, rows {ids}")
H.finish()

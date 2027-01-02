"""Claim (#123): an append does not rewrite the entries of all files again and again.

A table gets AUDIT_FILES data files (hard links to one file) in one manifest. 130 appends
follow, which is two automatic compactions. The large manifest must stay as it is, and the
number of manifests must stay small.
"""
import os
import statistics
import tempfile
import time
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs()
from datashard import create_table, load_table  # noqa: E402

FILES = int(os.environ.get("AUDIT_FILES", "40000"))


def manifests(path):
    table = load_table(path)
    return table.file_manager.read_manifest_list_file(table.current_snapshot().manifest_list)


with tempfile.TemporaryDirectory() as root:
    donor = create_table(f"{root}/donor", H.simple_schema())
    donor.append_records([{"id": 1, "name": "b", "value": 1.0}])
    entry = donor._get_all_data_files()[0]
    path = f"{root}/t"
    table = create_table(path, H.simple_schema())
    os.makedirs(f"{path}/data", exist_ok=True)
    for i in range(FILES):
        os.link(f"{root}/donor/{entry.file_path.lstrip('/')}", f"{path}/data/f{i}.parquet")
    with table.new_transaction() as tx:
        tx.append_files([replace(entry, file_path=f"data/f{i}.parquet", partition_values={}) for i in range(FILES)])
    (large,) = manifests(path)
    seconds = []
    for i in range(130):
        started = time.monotonic()
        table.append_records([{"id": i, "name": "a", "value": 2.0}])
        seconds.append(time.monotonic() - started)
    after = manifests(path)
    H.report("the large manifest is not rewritten", large.manifest_path in {m.manifest_path for m in after},
             f"{FILES} files, manifest of {large.manifest_length} bytes; append median "
             f"{statistics.median(seconds):.3f} s, slowest {max(seconds):.3f} s")
    H.report("small manifests are still merged", len(after) < 70, f"{len(after)} manifests after 130 appends")
    H.report("no file is lost", load_table(path).row_count() == FILES + 130, f"{load_table(path).row_count()} rows")

H.finish()

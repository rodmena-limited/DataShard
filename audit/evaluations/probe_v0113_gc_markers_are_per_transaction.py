"""Claim (#103): two open transactions whose files share a name both keep their files through a GC.

On 0.11.2 the second transaction overwrites the GC marker of the first, and default GC deletes
the first file before its transaction commits.
"""
import os
import shutil
import tempfile
import time
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

with tempfile.TemporaryDirectory() as root:
    path = os.path.join(root, "t")
    table = create_table(path, H.simple_schema())
    table.append_records([{"id": 1, "name": "a", "value": 1.0}])
    entry = table._get_all_data_files()[0]
    source = os.path.join(path, entry.file_path.lstrip("/"))
    open_transactions = []
    for name in ("data/day=1/part-0.parquet", "data/day=2/part-0.parquet", "data/orphan.parquet"):
        target = os.path.join(path, name)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        shutil.copy(source, target)
        then = time.time() - 7200
        os.utime(target, (then, then))
        if "part-0" in name:
            tx = load_table(path).new_transaction().begin()
            tx.append_files([replace(entry, file_path=name)])
            open_transactions.append(tx)
    load_table(path).garbage_collect()
    outcomes = []
    for tx in open_transactions:
        try:
            outcomes.append(tx.commit())
        except Exception as e:  # noqa: BLE001
            outcomes.append(type(e).__name__)
    try:
        rows = len(load_table(path).scan())
    except Exception as e:  # noqa: BLE001
        rows = type(e).__name__
    orphan = os.path.exists(os.path.join(path, "data", "orphan.parquet"))
    left = os.listdir(os.path.join(path, "metadata", "inflight"))
    H.report("open-transactions-with-one-file-name-keep-both-files", rows == 3 and outcomes == [True, True],
             f"commits={outcomes} rows={rows} (expected 3)")
    H.report("the-orphan-is-still-deleted-and-no-marker-is-left", not orphan and not left,
             f"orphan kept={orphan}, markers left={left}")
H.finish()

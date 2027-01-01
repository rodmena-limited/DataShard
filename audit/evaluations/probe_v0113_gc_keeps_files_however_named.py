"""Claim (#102): default garbage collection keeps every committed file, however its path was spelled.

On 0.11.2 the local cases lose the file, because GC compares the committed spelling with the
listed one. S3 keys are literal, so 'data//x' must stay a different object from 'data/x'.
"""
import os
import shutil
import tempfile
import time
import uuid
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()
ROW = [{"id": 1, "name": "a", "value": 1.0}]


def outcome(path):
    try:
        return len(load_table(path).scan())
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


lost = {}
spellings = ["data/in.parquet", "data//in.parquet", "data/./in.parquet", "./data/in.parquet", "data/d/../in.parquet", "data/link/in.parquet", "data/alias.parquet"]
with tempfile.TemporaryDirectory() as root:
    for i, spelling in enumerate(spellings):
        path = os.path.join(root, f"t{i}")
        table = create_table(path, SCHEMA)
        table.append_records(ROW)
        entry = table._get_all_data_files()[0]
        os.makedirs(os.path.join(path, "data", "d"))
        os.makedirs(os.path.join(path, "data", "real"))
        if "link" in spelling:
            os.symlink("real", os.path.join(path, "data", "link"))
        if "alias" in spelling:
            os.symlink("in.parquet", os.path.join(path, "data", "alias.parquet"))
        source = os.path.join(path, entry.file_path.lstrip("/"))
        for target in ("data/in.parquet", "data/real/in.parquet", "data/orphan.parquet"):
            shutil.copy(source, os.path.join(path, target))
            then = time.time() - 7200
            os.utime(os.path.join(path, target), (then, then))
        table.append_data([replace(entry, file_path=spelling)])
        load_table(path).garbage_collect()
        if outcome(path) != 2:
            lost[spelling] = outcome(path)
        if os.path.exists(os.path.join(path, "data", "orphan.parquet")):
            lost[spelling + " (orphan kept)"] = True
H.report("local-gc-keeps-the-file-and-deletes-the-orphan", not lost, f"{len(spellings)} spellings, lost: {lost or 'none'}")

bucket = f"audit-literal-{uuid.uuid4().hex[:8]}"
s3 = H.s3_env(bucket)
if s3 is None:
    H.skip("s3-keys-stay-literal", "moto_server unavailable")
    H.finish()
table = create_table("lit", SCHEMA)
table.append_records(ROW)
entry = table._get_all_data_files()[0]
body = s3.get_object(Bucket=bucket, Key="lit/" + entry.file_path.lstrip("/"))["Body"].read()
s3.put_object(Bucket=bucket, Key="lit/data//x.parquet", Body=body)
s3.put_object(Bucket=bucket, Key="lit/data/x.parquet", Body=b"another object")
table.append_data([replace(entry, file_path="data//x.parquet")])
time.sleep(1.1)
load_table("lit").garbage_collect(grace_period_ms=0, allow_short_grace=True)
kept, other = (H.count_s3_keys(s3, bucket, k) for k in ("lit/data//x.parquet", "lit/data/x.parquet"))
H.report("s3-keys-stay-literal", (outcome("lit"), kept, other) == (2, 1, 0),
         f"rows={outcome('lit')} committed 'data//x.parquet' kept={kept}, unreferenced 'data/x.parquet' kept={other}")
H.finish()

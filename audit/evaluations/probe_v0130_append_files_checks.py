"""Claim: a data file given to append_files() is counted once, with the rows it has (#118).

A path that the table or the transaction already holds is refused, and so is a file without a
partition value. The row count comes from the parquet footer. Valid files are accepted.
"""
import os
import shutil
import tempfile
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs()
from datashard import PartitionField, PartitionSpec, create_table, load_table  # noqa: E402

root = tempfile.mkdtemp()


def given_file(path, name, ids):
    donor = create_table(os.path.join(tempfile.mkdtemp(), "donor"), H.simple_schema())
    donor.append_records([{"id": i, "name": "b", "value": 1.0} for i in ids])
    entry = donor._get_all_data_files()[0]
    shutil.copy(os.path.join(donor.table_path, entry.file_path.lstrip("/")), os.path.join(path, "data", name))
    return replace(entry, file_path=f"data/{name}", partition_values={})


def append(path, *entries):
    try:
        with load_table(path).new_transaction() as tx:
            tx.append_files(list(entries))
        return "committed"
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def state(path):
    table = load_table(path)
    return table.row_count(), sorted(row["id"] for row in table.scan())


path = os.path.join(root, "plain")
create_table(path, H.simple_schema()).append_records([{"id": 1, "name": "a", "value": 1.0}])
entry = given_file(path, "given.parquet", [2, 3])

outcome = append(path, replace(entry, record_count=1000))
H.report("the-row-count-is-the-one-in-the-file", outcome == "committed" and state(path) == (3, [1, 2, 3]),
         f"{outcome}; row_count and ids: {state(path)}")

outcome = append(path, entry)
H.report("a-file-of-the-table-is-refused", outcome == "ValueError" and state(path) == (3, [1, 2, 3]),
         f"{outcome}; row_count and ids: {state(path)}")

second = given_file(path, "second.parquet", [4])
outcome = append(path, second, replace(second, file_path="/data//second.parquet"))
H.report("a-path-given-twice-is-refused", outcome == "ValueError" and state(path) == (3, [1, 2, 3]),
         f"{outcome}; row_count and ids: {state(path)}")

outcome = append(path, second)
H.report("the-same-file-given-once-is-accepted", outcome == "committed" and state(path) == (4, [1, 2, 3, 4]),
         f"{outcome}; row_count and ids: {state(path)}")

path = os.path.join(root, "partitioned")
create_table(path, H.simple_schema(), partition_spec=PartitionSpec(
    spec_id=0, fields=[PartitionField(source_id=2, field_id=1000, name="name", transform="identity")]))
entry = given_file(path, "given.parquet", [2])
outcome = append(path, entry)
H.report("a-missing-partition-value-is-refused", outcome == "ValueError" and state(path) == (0, []),
         f"{outcome}; row_count and ids: {state(path)}")

outcome = append(path, replace(entry, partition_values={"name": "b"}))
found = [row["id"] for row in load_table(path).scan(filter={"name": "b"})]
H.report("a-file-with-its-partition-value-is-accepted", outcome == "committed" and found == [2],
         f"{outcome}; ids with name=b: {found}")
H.finish()

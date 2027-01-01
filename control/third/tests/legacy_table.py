"""
Tables written by the released datashard 0.9.1.

`legacy_0_9_1_commit_after_migration.tar.gz` holds the files that client wrote when it
appended one row to the other fixture after its migration had been interrupted before the
old hint was retired.
"""
import json
import os
import tarfile

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")


def _extract(name, directory):
    with tarfile.open(os.path.join(FIXTURES, name)) as tar:
        tar.extractall(directory, filter="data")


def make_legacy_table(directory):
    """Returns (table path, its ids)."""
    os.makedirs(directory, exist_ok=True)
    _extract("legacy_table_0_9_1.tar.gz", directory)
    with open(os.path.join(directory, "legacy_091_rows.json")) as f:
        rows = json.load(f)
    return os.path.join(directory, "legacy_091"), sorted(row["id"] for row in rows)


def commit_with_the_old_client(table_path):
    _extract("legacy_0_9_1_commit_after_migration.tar.gz", os.path.dirname(table_path))

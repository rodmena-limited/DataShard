"""Claim (#107): a writer whose files were collected while it was suspended does not report a commit.

The process sleeps for more than a day between writing its files and creating the version. A
collector then takes the files for abandoned. On 0.11.3 the append returns True and nobody can read
the table. A pause of 20 hours is the other direction: the files are kept and the commit counts.
"""
import glob
import os
import tempfile
import time

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402
from datashard.snapshot_manager import SnapshotManager  # noqa: E402

try:
    from datashard import elapsed
except ImportError:
    elapsed = None


class Later:
    """The clocks of a process that wakes up after `offset` seconds."""

    offset = 0.0
    monotonic = staticmethod(time.monotonic)

    @classmethod
    def time(cls):
        return time.time() + cls.offset


class NoLock:
    """Stands for a lock that does not reach the other hosts."""

    def acquire(self):
        return True

    try_acquire = is_held = acquire

    def release(self):
        pass


def row(number):
    return {"id": number, "name": "x", "value": 1.0}


def make_older(path, hours):
    for name in glob.glob(path + "/**", recursive=True):
        if os.path.isfile(name):
            then = os.path.getmtime(name) - hours * 3600
            os.utime(name, (then, then))


def nothing(_path):
    pass


def operator_removes_the_commit(path):
    manager = SnapshotManager(load_table(path).metadata_manager)
    manager.delete_snapshot(manager.get_current_snapshot().snapshot_id)


def suspended_append(path, hours, then):
    """(what the append reported, data files collected)"""
    table, collected = load_table(path), []
    table.metadata_manager.lock_provider = NoLock()
    real = table.storage.create_exclusive

    def create(name, content):
        if not collected:
            make_older(path, hours)
            collected.append(load_table(path).garbage_collect()["data_files"])
            Later.offset = hours * 3600.0
            real(name, content)
            then(path)
        else:
            real(name, content)

    table.storage.create_exclusive = create
    try:
        reported = "done" if table.append_records([row(2)], schema=H.simple_schema()) else "not done"
    except BaseException as e:  # noqa: BLE001
        reported = getattr(e, "commit_outcome", type(e).__name__)
    Later.offset = 0.0
    return reported, collected[0]


if elapsed is not None:
    elapsed.time = Later
with tempfile.TemporaryDirectory() as root:
    for name, hours, then, expected, rows in (
        ("files-kept", 20, nothing, "done", [1, 2]),
        ("files-collected", 25, nothing, "not_committed", [1]),
        ("files-collected-and-snapshot-removed", 25, operator_removes_the_commit, "unknown", [1]),
    ):
        path = os.path.join(root, name)
        create_table(path, H.simple_schema()).append_records([row(1)])
        reported, collected = suspended_append(path, hours, then)
        ids = H.read_ids(path)
        H.report(name, collected == (hours > 24) and reported == expected and ids == rows,
                 f"{hours} h: append told {reported}, {collected} of its data files collected, rows {ids}")

    path = os.path.join(root, "first-append")
    create_table(path)
    reported, collected = suspended_append(path, 25, nothing)
    fields = [f["name"] for s in load_table(path).metadata_manager.refresh().schemas for f in s.fields]
    H.report("first-append-with-a-schema", collected == 1 and reported == "not_committed" and not fields,
             f"append told {reported}, {collected} of its data files collected, columns of the table: {fields}")
H.finish()

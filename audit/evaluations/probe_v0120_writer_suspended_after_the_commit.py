"""Claim (#107): a writer that is suspended right after its commit point knows that it has committed.

Other writers build on its version and collect it meanwhile. On 0.11.3 an interrupt then deletes
the files of the committed rows, and nobody can read the table. Maintenance that rewrites the
files during the pause is no reason to report an unknown outcome either.
"""
import glob
import os
import tempfile
import time

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

try:
    from datashard import elapsed
except ImportError:
    elapsed = None

HOURS = 30


class Later:
    """The clocks of a process that wakes up after HOURS."""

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


def make_older(path):
    for name in glob.glob(path + "/**", recursive=True) + glob.glob(path + "/metadata/inflight/*"):
        if os.path.isfile(name):
            then = os.path.getmtime(name) - HOURS * 3600
            os.utime(name, (then, then))


def others_append(path):
    for number in range(100, 114):
        load_table(path).append_records([row(number)])


def others_do_maintenance(path):
    load_table(path).rewrite_data_files(min_input_files=2)
    with load_table(path).new_transaction() as tx:
        tx.expire_snapshots(retain_last=1)


def suspended_append(path, meanwhile, error):
    """(what the append reported, whether its version was collected, files collected)"""
    table, seen = load_table(path), []
    table.metadata_manager.lock_provider = NoLock()
    real = table.storage.create_exclusive

    def create(name, content):
        real(name, content)
        if not seen:
            meanwhile(path)
            make_older(path)
            load_table(path).append_records([row(99)])
            collected = sum(load_table(path).garbage_collect().values())
            seen.extend([not os.path.exists(f"{path}/{name}"), collected])
            Later.offset = HOURS * 3600.0
            if error is not None:
                raise error

    table.storage.create_exclusive = create
    try:
        reported = "done" if table.append_records([row(2)]) else "not done"
    except BaseException as e:  # noqa: BLE001
        reported = getattr(e, "commit_outcome", type(e).__name__)
    Later.offset = 0.0
    return reported, *seen


if elapsed is not None:
    elapsed.time = Later
with tempfile.TemporaryDirectory() as root:
    for name, meanwhile, error, rows, expected in (
        ("interrupted", others_append, KeyboardInterrupt(), [1, 2, 99, *range(100, 114)], "committed"),
        ("directory-sync-failed", others_append, OSError(5, "I/O error"), [1, 2, 99, *range(100, 114)], "done"),
        ("files-were-rewritten", others_do_maintenance, None, [1, 2, 99], "done"),
    ):
        path = os.path.join(root, name)
        create_table(path, H.simple_schema()).append_records([row(1)])
        reported, version_gone, collected = suspended_append(path, meanwhile, error)
        ids = H.read_ids(path)
        again = H.outcome_of(lambda p=path: load_table(p).garbage_collect())
        reached = version_gone if meanwhile is others_append else collected > 0
        H.report(name, reached and reported == expected and ids == rows and isinstance(again, dict),
                 f"append told {reported}, its version was collected: {version_gone}, {collected} files collected, "
                 f"rows {ids}, next collection {'works' if isinstance(again, dict) else again}")
H.finish()

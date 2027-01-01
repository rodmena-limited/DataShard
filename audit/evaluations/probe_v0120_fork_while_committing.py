"""Claim (#116): a process that forks while its threads commit gets children that can use the table.

On 0.11.3 some children inherit a lock that no thread of theirs holds, and hang.
"""
import os
import tempfile
import threading
import time
import warnings

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
warnings.filterwarnings("ignore", category=DeprecationWarning)
from datashard import create_table  # noqa: E402

SCHEMA = H.simple_schema()
CHILDREN = int(os.environ.get("AUDIT_CHILDREN", "20"))


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


def child_of(action, limit):
    """Exit status of a forked child, or None when it had to be killed after `limit` seconds."""
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            action()
            status = 0
        finally:
            os._exit(status)
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.01)
    os.kill(pid, 9)
    os.waitpid(pid, 0)
    return None


with tempfile.TemporaryDirectory() as root:
    path = os.path.join(root, "t")
    table = create_table(path, SCHEMA)
    table.append_records(row(1))
    stop, written = threading.Event(), []

    def write():
        n = 100
        while not stop.is_set():
            table.append_records(row(n))
            written.append(n)
            n += 1

    thread = threading.Thread(target=write)
    thread.start()
    scans = [child_of(lambda: table.scan(), 10) for _ in range(CHILDREN)]
    appends = [child_of(lambda n=n: table.append_records(row(n)), 30) for n in range(2, 7)]
    stop.set()
    thread.join()
    ids = H.read_ids(path)
    H.report("children-that-scan", scans == [0] * CHILDREN, f"{scans.count(0)} ok, {scans.count(None)} hung, of {CHILDREN}")
    H.report("children-that-append", appends == [0] * 5 and ids == sorted([1, 2, 3, 4, 5, 6, *written]),
             f"{appends.count(0)} ok, {appends.count(None)} hung, of 5; {len(ids)} rows")

    path = os.path.join(root, "open")
    table = create_table(path, SCHEMA)
    with table.new_transaction() as tx:
        tx.append_data(row(1))
        child_of(lambda: tx.__exit__(ValueError, ValueError("x"), None), 10)
        result = H.outcome_of(tx.commit)
    ids = H.read_ids(path)
    H.report("a-child-leaves-the-files-of-an-open-transaction", result is True and ids == [1], f"commit {result}, rows {ids}")
H.finish()

"""
datashard in a process that was forked while other threads were at work (#116).
"""
import os
import threading
import time

import pytest

from datashard import Schema, create_table, file_lock, load_table
from datashard.file_lock import FileLock

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork"),
    pytest.mark.filterwarnings("ignore::DeprecationWarning"),
]

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _in_child(action, timeout=20):
    """Exit status of `action` in a forked child: 0 ok, 1 exception, None when it hangs."""
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            action()
            status = 0
        except BaseException as e:  # noqa: BLE001
            print(f"child: {e!r}", flush=True)
        finally:
            os._exit(status)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.01)
    os.kill(pid, 9)
    os.waitpid(pid, 0)
    return None


def _rows(table):
    return sorted(r["id"] for r in load_table(table.table_path).scan())


def test_a_child_can_use_a_table_that_another_thread_was_using(table):
    """Another thread holds the locks of the same Table object at the moment of the fork."""
    held, go_on = threading.Event(), threading.Event()

    def hold():
        with table.metadata_manager._lock, table.metadata_manager._commit_lock, table.transaction_manager._lock:
            held.set()
            go_on.wait(60)

    thread = threading.Thread(target=hold)
    thread.start()
    held.wait()
    try:
        assert _in_child(lambda: table.scan()) == 0
        assert _in_child(lambda: table.append_records([{"id": 2}])) == 0
    finally:
        go_on.set()
        thread.join()
    table.append_records([{"id": 3}])
    assert _rows(table) == [1, 2, 3]


def test_forks_during_commits(table):
    stop = threading.Event()
    written = []

    def write():
        n = 100
        while not stop.is_set():
            table.append_records([{"id": n}])
            written.append(n)
            n += 1

    thread = threading.Thread(target=write)
    thread.start()
    try:
        results = [_in_child(lambda: table.scan()) for _ in range(15)]
    finally:
        stop.set()
        thread.join()
    assert results == [0] * 15
    assert _rows(table) == [1, *written]


def test_the_child_waits_for_a_lock_that_the_parent_holds(table):
    provider = table.metadata_manager.lock_provider
    provider.acquire()

    def child():
        assert not provider.is_held()
        assert not provider.try_acquire()

    try:
        assert _in_child(child) == 0
        other = FileLock(provider.lock.lock_file)
        assert other.acquire(blocking=False) is False
    finally:
        provider.release()
    assert _in_child(lambda: table.append_records([{"id": 2}])) == 0
    assert _rows(table) == [1, 2]


def test_the_parent_can_release_while_the_child_lives(table):
    provider = table.metadata_manager.lock_provider
    provider.acquire()
    pid = os.fork()
    if pid == 0:
        time.sleep(30)
        os._exit(0)
    try:
        provider.release()
        other = FileLock(provider.lock.lock_file)
        assert other.acquire(blocking=False) is True
        other.release()
    finally:
        os.kill(pid, 9)
        os.waitpid(pid, 0)


def _descriptors_of(path):
    target, found = os.stat(path), []
    for descriptor in range(3, 1024):
        try:
            status = os.fstat(descriptor)
        except OSError:
            continue
        if (status.st_dev, status.st_ino) == (target.st_dev, target.st_ino):
            found.append(descriptor)
    return found


@pytest.mark.skipif(not file_lock.FCNTL_AVAILABLE, reason="needs fcntl")
@pytest.mark.parametrize("moment", ["opened", "locked"])
def test_a_fork_while_a_thread_opens_the_lock_file(table, monkeypatch, moment):
    """No object of the child knows the descriptor yet. Kept open in the child, it would hold
    the lock after the parent was killed."""
    reached, go_on = threading.Event(), threading.Event()
    path = table.metadata_manager.lock_provider.lock.lock_file

    def pause():
        if threading.current_thread() is writer and not reached.is_set():
            reached.set()
            go_on.wait(60)

    real_open, real_flock = file_lock._open_lock_file, file_lock.fcntl.flock

    def opening(*args):
        file = real_open(*args)
        if moment == "opened":
            pause()
        return file

    def locking(file, operation):
        real_flock(file, operation)
        if moment == "locked" and operation & file_lock.fcntl.LOCK_EX:
            pause()

    monkeypatch.setattr(file_lock, "_open_lock_file", opening)
    monkeypatch.setattr(file_lock.fcntl, "flock", locking)
    writer = threading.Thread(target=lambda: table.append_records([{"id": 2}]))
    writer.start()
    assert reached.wait(20)

    def child():
        assert _descriptors_of(path) == []
        assert [r["id"] for r in table.scan()] == [1]

    try:
        assert len(_descriptors_of(path)) == 1
        assert _in_child(child) == 0
        assert len(_descriptors_of(path)) == 1
    finally:
        go_on.set()
        writer.join()
    assert _in_child(lambda: table.append_records([{"id": 3}])) == 0
    assert _rows(table) == [1, 2, 3]


def test_the_exit_of_a_child_keeps_the_files_of_an_open_transaction(table):
    """A child that leaves through the `with` block of the parent's transaction."""
    with table.new_transaction() as tx:
        tx.append_data([{"id": 2}])
        pid = os.fork()
        if pid == 0:
            try:
                with tx_left_in_child(tx):
                    raise SystemExit(0)
            finally:
                os._exit(0)
        os.waitpid(pid, 0)
    assert _rows(table) == [1, 2]


class tx_left_in_child:
    def __init__(self, tx):
        self.tx = tx

    def __enter__(self):
        return self.tx

    def __exit__(self, *details):
        return self.tx.__exit__(*details)


def test_a_child_cannot_commit_the_transaction_of_its_parent(table):
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    assert _in_child(tx.commit) == 1
    assert tx.commit()
    assert _rows(table) == [1, 2]


def test_s3_clients_are_rebuilt_in_the_child(s3_env):
    name = s3_env.table_name()
    table = create_table(name, SCHEMA)
    table.append_records([{"id": 1}])
    before = table.storage.s3

    def child():
        assert table.storage.s3 is not before
        table.append_records([{"id": 2}])
        assert table.metadata_manager.lock_provider.s3 is table.storage.s3

    assert _in_child(child, timeout=60) == 0
    assert table.storage.s3 is before
    table.append_records([{"id": 3}])
    assert sorted(r["id"] for r in load_table(name).scan()) == [1, 2, 3]

"""
The table lock is released in every case, and a waiter gets it (#108).
"""
import contextlib
import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from datashard import LockTimeoutError, Schema, create_table, load_table
from datashard.file_lock import FileLock
from datashard.lock_provider import LocalLockProvider
from datashard.table_lock import TableLockInUse, run_if_free, run_locked

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def lock_path(tmp_path):
    return str(tmp_path / "t.lock")


def _is_free(path):
    other = FileLock(path, timeout=0.2)
    try:
        other.acquire()
    except TimeoutError:
        return False
    other.release()
    return True


def _opcodes(frame_files, body, step):
    """Raise KeyboardInterrupt before opcode `step` of the traced files. True if it was reached.

    Python 3.12 reports opcodes only if a frame asked for them before settrace().
    """
    count = [0]

    def trace(frame, event, _arg):
        if os.path.basename(frame.f_code.co_filename) not in frame_files:
            return None
        frame.f_trace_opcodes = True
        if event == "opcode":
            count[0] += 1
            if count[0] == step:
                raise KeyboardInterrupt
        return trace

    before = sys.gettrace()
    sys._getframe().f_trace_opcodes = True
    sys.settrace(trace)
    try:
        body()
    except KeyboardInterrupt:
        pass
    finally:
        sys.settrace(before)
    return count[0] >= step


def _fail():
    raise ValueError("x")


@pytest.mark.parametrize("run", [run_locked, run_if_free])
@pytest.mark.parametrize("action", [lambda: None, _fail], ids=["success", "error"])
def test_an_interrupt_at_any_instruction_leaves_the_lock_free(lock_path, action, run):
    """Every opcode of run_locked, the provider and FileLock. The provider can be used again."""
    step, held_at = 1, []
    while True:
        provider = LocalLockProvider(lock_path, timeout=1)

        def body(provider=provider):
            with contextlib.suppress(ValueError):
                run(provider, action)

        reached = _opcodes({"table_lock.py", "file_lock.py", "lock_provider.py"}, body, step)
        if not _is_free(lock_path):
            held_at.append(step)
            provider.release()
        assert run_locked(provider, lambda: 7) == 7
        if not reached:
            break
        step += 1
    assert step > 50
    assert held_at == []


def test_the_action_does_not_run_without_the_lock(lock_path):
    holder = FileLock(lock_path, timeout=1)
    holder.acquire()
    ran = []
    with pytest.raises(LockTimeoutError) as caught:
        run_locked(LocalLockProvider(lock_path, timeout=0.3), lambda: ran.append(1))
    assert isinstance(caught.value, TimeoutError)
    assert ran == [] and holder.is_held()
    holder.release()
    assert run_locked(LocalLockProvider(lock_path, timeout=0.3), lambda: 7) == 7


def test_a_taken_lock_is_left_alone_without_waiting(lock_path):
    holder = FileLock(lock_path)
    holder.acquire()
    started = time.monotonic()
    assert run_if_free(LocalLockProvider(lock_path), lambda: 1) is None
    assert time.monotonic() - started < 1 and holder.is_held() and not _is_free(lock_path)
    holder.release()
    assert run_if_free(LocalLockProvider(lock_path), lambda: 1) == 1
    assert _is_free(lock_path)


def test_an_error_of_the_action_is_raised_and_the_lock_is_free(lock_path):
    def fail():
        assert not _is_free(lock_path)
        raise ValueError("x")

    with pytest.raises(ValueError, match="x"):
        run_locked(LocalLockProvider(lock_path), fail)
    assert _is_free(lock_path)


def test_code_that_runs_inside_the_lock_cannot_free_it(lock_path):
    """The release of the inner call freed the lock while the outer call was still at work."""
    provider, ran = LocalLockProvider(lock_path, timeout=0.3), []

    def outer():
        with pytest.raises(TableLockInUse, match="in the middle of a commit"):
            run_locked(provider, lambda: ran.append("inner"))
        assert run_if_free(provider, lambda: ran.append("inner")) is None
        assert provider.is_held() and not _is_free(lock_path)
        ran.append("outer")

    run_locked(provider, outer)
    assert ran == ["outer"]
    assert _is_free(lock_path)
    assert run_locked(provider, lambda: 1) == 1


_OPERATIONS = [
    "read_file", "write_file", "write_files", "write_markers", "exists", "has_content", "list_files", "delete_file",
    "create_exclusive", "now_ms",
]


def _append_inside_an_append(table, monkeypatch, point):
    """Append row 2, and row 50 after storage operation number `point` of that append. Returns
    the result or the error of the inner append, or None when there are fewer operations."""
    seen, nested = [], []

    def hook(real):
        def hooked(*args, **kwargs):
            answer = real(*args, **kwargs)
            seen.append(1)
            if len(seen) == point:
                try:
                    nested.append(table.append_records([{"id": 50}]))
                except Exception as e:  # noqa: BLE001 - the test looks at it
                    nested.append(e)
            return answer

        return hooked

    with monkeypatch.context() as patched:
        for name in _OPERATIONS:
            patched.setattr(table.storage, name, hook(getattr(table.storage, name)))
        assert table.append_records([{"id": 2}]) is True
    return nested[0] if nested else None


def test_an_append_from_inside_a_commit_of_the_same_table(tmp_path, monkeypatch):
    """A signal or logging handler appends through the Table object that is committing, after
    each storage operation in turn. Every append that returns True has added its row."""
    added, refused, point = 0, 0, 1
    while True:
        table = create_table(str(tmp_path / f"t{point}"), SCHEMA)
        table.append_records([{"id": 1}])
        table.metadata_manager.lock_provider.lock.timeout = 0.3
        inner = _append_inside_an_append(table, monkeypatch, point)
        if inner is None:
            break
        rows = sorted(r["id"] for r in load_table(table.table_path).scan())
        if inner is True:
            added += 1
            assert rows == [1, 2, 50], point
        else:
            refused += 1
            assert isinstance(inner, TableLockInUse) and inner.commit_outcome == "not_committed", (point, inner)
            assert rows == [1, 2], point
        point += 1
    assert added >= 2 and refused >= 2


def test_a_waiter_takes_the_lock_when_it_is_released(lock_path):
    release, got = threading.Event(), []

    def hold():
        run_locked(LocalLockProvider(lock_path), lambda: release.wait(10))

    holder = threading.Thread(target=hold)
    holder.start()
    while _is_free(lock_path):
        time.sleep(0.01)
    waiter = threading.Thread(target=lambda: got.append(run_locked(LocalLockProvider(lock_path), lambda: 1)))
    waiter.start()
    time.sleep(0.3)
    assert got == []
    release.set()
    waiter.join(10)
    holder.join(10)
    assert got == [1]


@pytest.mark.parametrize("method", ["release", "_read_version_hint"])
def test_a_table_can_commit_after_an_interrupt_inside_the_lock(tmp_path, monkeypatch, method):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    target = table.metadata_manager.lock_provider if method == "release" else table.metadata_manager
    real, fired = getattr(target, method), []

    def interrupted(*args, **kwargs):
        if not fired:
            fired.append(1)
            raise KeyboardInterrupt
        return real(*args, **kwargs)

    monkeypatch.setattr(target, method, interrupted)
    with pytest.raises(KeyboardInterrupt):
        table.append_records([{"id": 1}])
    monkeypatch.undo()
    other = load_table(table.table_path)
    other.metadata_manager.lock_provider.lock.timeout = 1
    other.append_records([{"id": 2}])
    rows = sorted(r["id"] for r in load_table(table.table_path).scan())
    assert rows in ([2], [1, 2])
    if method == "release":
        assert rows == [1, 2]


_HOLDER = """
import sys, time
from datashard.lock_provider import LocalLockProvider
provider = LocalLockProvider(sys.argv[1])
provider.acquire()
print("held", flush=True)
time.sleep(60)
"""


def test_the_lock_of_a_killed_process_is_free_at_once(lock_path):
    process = subprocess.Popen([sys.executable, "-c", _HOLDER, lock_path], stdout=subprocess.PIPE)
    assert process.stdout.readline().strip() == b"held"
    assert not _is_free(lock_path)
    process.send_signal(signal.SIGKILL)
    process.wait()
    process.stdout.close()
    assert _is_free(lock_path)


def test_each_user_of_the_table_lock_goes_through_the_helper():
    """Direct acquire() calls outside the lock modules would skip the guaranteed release."""
    import datashard

    root = os.path.dirname(datashard.__file__)
    users = {}
    for name in sorted(os.listdir(root)):
        if name.endswith(".py"):
            with open(os.path.join(root, name)) as f:
                text = f.read()
            if "lock_provider.acquire(" in text or "provider.acquire(" in text:
                users[name] = text.count("provider.acquire(")
    assert users == {"table_lock.py": 1}
    with open(os.path.join(root, "version_hint.py")) as f:
        assert "try_acquire(" not in f.read()

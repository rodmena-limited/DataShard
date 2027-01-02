"""Claim (#107, #108): an interrupt at any bytecode instruction of an append leaves a readable table
that holds the old rows, or the old rows and the new one. The exception says which of the two it
is, and a second append works.

AUDIT_STEP selects each n-th instruction (default 41; 1 tests all of them, which takes many
minutes). In the second run another writer takes the version just before the append creates it,
so that the append needs two attempts. On 0.11.3 about 5% of the instructions lose the
committed data file or leave the lock held.
"""
import collections
import os
import shutil
import sys
import tempfile

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
import datashard  # noqa: E402
from datashard import Schema, create_table, load_table  # noqa: E402

SOURCE = os.path.dirname(datashard.__file__)
SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
STEP = int(os.environ.get("AUDIT_STEP", "41"))
OFFSET = int(os.environ.get("AUDIT_OFFSET", "1"))


class Interrupt(BaseException):
    pass


class NoLock:
    """Stands for a lock that does not reach the other writer."""

    def acquire(self):
        return True

    try_acquire = is_held = acquire

    def release(self):
        pass


def lose_the_first_race(table, path):
    real, fired = table.storage.create_exclusive, []

    def create(version, content):
        if not fired:
            fired.append(version)
            trace = sys.gettrace()
            sys.settrace(None)
            other = load_table(path)
            other.metadata_manager.lock_provider = NoLock()
            other.append_records([{"id": 9}])
            sys.settrace(trace)
        return real(version, content)

    table.storage.create_exclusive = create


def append(path, stop_at, race):
    """(what the append reported, instructions it ran)

    Python 3.12 reports instructions only if a frame asked for them before settrace().
    """
    table, count, fired = load_table(path), 0, False
    if race:
        lose_the_first_race(table, path)

    def trace(frame, event, _arg):
        nonlocal count, fired
        if not frame.f_code.co_filename.startswith(SOURCE):
            return None
        frame.f_trace_opcodes = True
        if event == "opcode" and not fired:
            count += 1
            if count == stop_at:
                fired = True
                raise Interrupt
        return trace

    sys._getframe().f_trace_opcodes = True
    sys.settrace(trace)
    try:
        table.append_records([{"id": 2}])
        reported = "done"
    except BaseException as e:  # noqa: BLE001
        reported = getattr(e, "commit_outcome", None)
    finally:
        sys.settrace(None)
    return reported, count


def is_true(reported, ids):
    """Whether a report agrees with the rows. Without a report both are possible."""
    if reported in ("done", "committed"):
        return 2 in ids
    return reported != "not_committed" or 2 not in ids


def check(copy, race):
    label = "-after-a-lost-race" if race else ""
    reported, total = append(copy("whole"), 0, race)
    H.report(f"control-no-interrupt{label}", reported == "done" and total > 1000,
             f"append {reported}, {total} instructions")
    expected = ([1], [1, 9], [1, 2, 9]) if race else ([1], [1, 2])
    seen, bad = collections.Counter(), []
    for n in range(OFFSET, total + 1, STEP):
        path = copy(f"at{n}")
        reported, _ = append(path, n, race)
        ids = H.read_ids(path)
        again = H.outcome_of(lambda p=path: load_table(p).append_records([{"id": 3}]))
        after = H.read_ids(path)
        seen[f"{reported} {ids}"] += 1
        if ids not in expected or not is_true(reported, ids) or again is not True or after != sorted([*ids, 3]):
            bad.append((n, reported, ids, again, after))
        shutil.rmtree(path)
    H.report(f"interrupts{label}", not bad and len(seen) > 1, f"{dict(seen)}, bad {len(bad)} {bad[:5]}")


with tempfile.TemporaryDirectory() as root:
    base = os.path.join(root, "base")
    create_table(base, SCHEMA).append_records([{"id": 1}])

    def copy(name):
        path = os.path.join(root, name)
        shutil.rmtree(path, ignore_errors=True)
        shutil.copytree(base, path)
        return path

    check(copy, race=False)
    check(copy, race=True)
H.finish()

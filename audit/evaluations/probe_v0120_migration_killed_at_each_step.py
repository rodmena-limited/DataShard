"""Claim (#114): a migration or relocation that is killed at any change it makes to the disk loses no
row, and a second run completes it.

A child process exits before, or right after, its n-th call that changes a file, for every n.
The same runs are repeated without hard links.
"""
import collections
import errno
import glob
import os
import shutil
import sys
import tempfile
import time

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
sys.path.insert(0, H.ROOT)
from datashard import create_table, load_table, migrate_table  # noqa: E402
from tests.legacy_table import make_legacy_table  # noqa: E402

CHANGES = ("replace", "link", "remove", "unlink", "open", "mkdir", "write", "fsync")
REAL_LINK = os.link


def no_link(src, dst, **_kwargs):
    raise OSError(errno.EPERM, os.strerror(errno.EPERM), src, None, dst)


def exit_at(step, when):
    count = [0]

    def wrap(name, real):
        def call(*args, **kwargs):
            if name == "open" and not (len(args) > 1 and args[1] & os.O_CREAT):
                return real(*args, **kwargs)
            count[0] += 1
            number = count[0]
            if number == step and when == "before":
                os._exit(9)
            answer = real(*args, **kwargs)
            if number == step:
                os._exit(9)
            return answer

        return call

    for name in CHANGES:
        if getattr(os, name) is not no_link:
            setattr(os, name, wrap(name, getattr(os, name)))


def in_child(action, step, when):
    pid = os.fork()
    if pid == 0:
        exit_at(step, when)
        try:
            action()
        except BaseException as e:  # noqa: BLE001
            print(f"child {step}: {e!r}", flush=True)
            os._exit(3)
        os._exit(0)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])


def relocate(path):
    return load_table(path).relocate()


def check(name, source, ids, action, readable_when_killed):
    """Kill `action` at each step on a fresh copy of `source`."""
    for when in ("before", "after"):
        step, bad, seen = 0, [], collections.Counter()
        with tempfile.TemporaryDirectory() as root:
            while True:
                step += 1
                path = os.path.join(root, f"k{step}")
                shutil.copytree(source, path)
                code = in_child(lambda p=path: action(p), step, when)
                killed = H.read_ids(path)
                for version in glob.glob(path + "/metadata/v*.metadata.json"):
                    if os.path.getsize(version) == 0:
                        os.utime(version, (time.time() - 61,) * 2)
                second = H.outcome_of(lambda p=path: action(p) is not None)
                after = H.read_ids(path)
                added = H.outcome_of(lambda p=path: load_table(p).append_records([{"id": 777}]))
                last = H.read_ids(path)
                seen[str(killed) if isinstance(killed, str) else "all rows"] += 1
                if not (code in (0, 9) and (killed == ids or killed in readable_when_killed) and second is True
                        and after == ids and added is True and last == sorted([*ids, 777])):
                    bad.append((step, code, killed, second, after, added))
                shutil.rmtree(path)
                if code != 9:
                    break
        H.report(f"{name}-killed-{when}-each-step", step > 20 and not bad,
                 f"{step - 1} steps, a reader then got {dict(seen)}, {len(bad)} bad {bad[:3]}")


with tempfile.TemporaryDirectory() as base:
    legacy, legacy_ids = make_legacy_table(os.path.join(base, "old"))
    table = create_table(os.path.join(base, "before"), H.simple_schema())
    for i in range(3):
        table.append_records([{"id": i, "name": "a", "value": 1.0}])
    moved = os.path.join(base, "after")
    shutil.move(table.table_path, moved)
    for label, link in (("", REAL_LINK), ("-without-links", no_link)):
        os.link = link
        check("migrate" + label, legacy, legacy_ids, migrate_table, ("LegacyLayoutError",))
        check("relocate" + label, moved, [0, 1, 2], relocate, ())
H.finish()

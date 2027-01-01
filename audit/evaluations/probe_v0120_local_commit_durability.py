"""Claim (#112): a write that stops halfway on a filesystem without hard links leaves the table
readable, a stalled reader cannot move the hint back, and new directories are synced.

The kernel cuts the writes short through a file size limit (RLIMIT_FSIZE), as a full disk does.
`os.link` is refused, as on exFAT. In the second case the limit starts when the link is refused,
so the space runs out after the temporary file is complete. On 0.11.3 that leaves a partial
metadata version under its final name, and nobody can read the table.
"""
import errno
import os
import resource
import signal
import subprocess
import sys
import tempfile
import threading

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()


def row(i, text="a"):
    return [{"id": i, "name": text, "value": 1.0}]


def refuse_links(before=lambda: None):
    def link(src, dst, **_kwargs):
        before()
        raise OSError(errno.EPERM, os.strerror(errno.EPERM), src, None, dst)

    os.link = link


def cut_off_writes(root, late):
    """Runs in its own process. Prints the appends that succeeded, failed and did damage."""
    limit = None

    def start_limit():
        if late and limit is not None:
            resource.setrlimit(resource.RLIMIT_FSIZE, (limit, hard))

    refuse_links(start_limit)
    path = os.path.join(root, "t")
    create_table(path, SCHEMA)
    for i in range(12):
        load_table(path).append_records(row(i))
    largest = max(os.path.getsize(os.path.join(path, "metadata", n)) for n in os.listdir(os.path.join(path, "metadata"))
                  if n.endswith(".metadata.json"))
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    _soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    largest = largest // 2 if late else largest
    counts = {"ok": 0, "failed": 0, "damaged": 0}
    for step in range(1, 31):
        limit = largest * 2 * step // 30
        before = H.read_ids(path)
        if not late:
            resource.setrlimit(resource.RLIMIT_FSIZE, (limit, hard))
        result = H.outcome_of(lambda n=step: load_table(path).append_records(row(100 + n)))
        resource.setrlimit(resource.RLIMIT_FSIZE, (hard, hard))
        after = H.read_ids(path)
        expected = sorted(before + [100 + step]) if result is True and isinstance(before, list) else before
        if not isinstance(before, list) or after != expected:
            counts["damaged"] += 1
            print("DAMAGE", limit, result, before if isinstance(before, str) else len(before), after)
            break
        counts["ok" if result is True else "failed"] += 1
    print("COUNTS", *counts.values())


def partial_writes(mode):
    with tempfile.TemporaryDirectory() as root:
        done = subprocess.run([sys.executable, __file__, mode, root], capture_output=True, text=True, timeout=300)
    lines = done.stdout.splitlines()
    ok, failed, damaged = next(map(int, line.split()[1:]) for line in lines if line.startswith("COUNTS"))
    late = mode == "--late"
    H.report(f"space-runs-out{mode}", ok > 0 and (failed > 0 or late) and damaged == 0,
             f"{ok} appends succeeded, {failed} failed and changed nothing, {damaged} damaged the table "
             f"{[line for line in lines if line.startswith('DAMAGE')]}")


def stalled_reader():
    """A reader that heals a lagging hint stops before it writes; the table moves on."""
    with tempfile.TemporaryDirectory() as root:
        path = os.path.join(root, "t")
        create_table(path, SCHEMA)
        for i in range(3):
            load_table(path).append_records(row(i))
        hint = os.path.join(path, "metadata", "version-hint.text")
        with open(hint) as f:
            current = int(f.read())
        with open(hint, "w") as f:
            f.write(str(current - 1))
        reached, go_on, real_open = threading.Event(), threading.Event(), os.open

        def stopping(name, flags, *args, **kwargs):
            if flags & os.O_CREAT and "version-hint" in str(name) and threading.current_thread().name == "reader":
                reached.set()
                go_on.wait(60)
            return real_open(name, flags, *args, **kwargs)

        os.open = stopping
        answer = []
        reader = threading.Thread(target=lambda: answer.append(H.read_ids(path)), name="reader")
        reader.start()
        stopped = reached.wait(10)

        def others():
            for i in range(3, 16):
                load_table(path).append_records(row(i))
            load_table(path).expire_snapshots(retain_last=1)
            H.age_files(path, 2)
            load_table(path).garbage_collect(grace_period_ms=0, allow_short_grace=True)

        writer = threading.Thread(target=others)
        writer.start()
        writer.join(5)
        go_on.set()
        reader.join()
        writer.join()
        os.open = real_open
        with open(hint) as f:
            value = int(f.read())
        ids = H.read_ids(path)
        H.report("a-stalled-reader-does-not-move-the-hint-back",
                 stopped and isinstance(answer[0], list) and ids == list(range(16)) and value >= current + 13,
                 f"reader stopped {stopped} and read {answer[0]}, hint {value} of {current + 13} or more, rows afterwards {ids}")


def synced_directories():
    with tempfile.TemporaryDirectory() as root:
        fds, synced, real_open, real_fsync = {}, set(), os.open, os.fsync

        def opening(path, *args, **kwargs):
            fd = real_open(path, *args, **kwargs)
            fds[fd] = os.path.realpath(path)
            return fd

        def syncing(fd):
            synced.add(fds.get(fd))
            return real_fsync(fd)

        os.open, os.fsync = opening, syncing
        try:
            create_table(os.path.join(root, "a", "b", "t"), SCHEMA).append_records(row(1))
        finally:
            os.open, os.fsync = real_open, real_fsync
        root = os.path.realpath(root)
        parents = [root, root + "/a", root + "/a/b", root + "/a/b/t"]
        missing = [p for p in parents if p not in synced]
        H.report("parents-of-new-directories-are-synced", not missing, f"{len(parents) - len(missing)} of {len(parents)} synced")


if __name__ == "__main__":
    if sys.argv[1:2] in (["--early"], ["--late"]):
        cut_off_writes(sys.argv[2], late=sys.argv[1] == "--late")
    else:
        partial_writes("--early")
        partial_writes("--late")
        stalled_reader()
        synced_directories()
        H.finish()

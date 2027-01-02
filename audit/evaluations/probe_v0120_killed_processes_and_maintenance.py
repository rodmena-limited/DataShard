"""Claim (#107, #109, #110, #112): while processes are killed at random and maintenance runs, every
append that was reported as done stays readable, and one reported as not committed adds no row.

Writers, a writer of files that are already old, a rewriter that also expires snapshots, two
collectors with a short grace period and a reader share one local table for AUDIT_SECONDS
(default 60), and longer until ENOUGH_FILES were collected, up to AUDIT_MAX_SECONDS (default
240): a run in which nothing was collected shows nothing about collections. About once a second
one of them is killed with SIGKILL and started again. The second run has no hard links.
"""
import collections
import errno
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import replace

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()
SECONDS = float(os.environ.get("AUDIT_SECONDS", "60"))
MAX_SECONDS = float(os.environ.get("AUDIT_MAX_SECONDS", "240"))
ENOUGH_FILES = 20
GRACE_MS = int(os.environ.get("AUDIT_GRACE_MS", "5000"))
ROLES = ("append", "append", "append", "old-file", "maintain", "collect", "collect", "read")


def refuse_links():
    def link(src, dst, **_kwargs):
        raise OSError(errno.EPERM, os.strerror(errno.EPERM), src, None, dst)

    os.link = link


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


def lines_of(directory):
    """Complete lines of every log, split into words."""
    for name in os.listdir(directory):
        with open(os.path.join(directory, name)) as f:
            for line in f.read().split("\n")[:-1]:
                yield line.split()


def collected_files(words):
    return sum(int(w[1]) for w in words if w[0] == "collected")


def append_old_file(table, i):
    with tempfile.TemporaryDirectory() as scratch:
        donor = create_table(os.path.join(scratch, "donor"), SCHEMA)
        donor.append_records(row(i))
        data_file = donor._get_all_data_files()[0]
        name = f"data/etl-{uuid.uuid4().hex}.parquet"
        target = os.path.join(table.table_path, name)
        shutil.copy(donor.table_path + data_file.file_path, target + ".part")
        os.utime(target + ".part", (time.time() - 7200,) * 2)
        os.rename(target + ".part", target)
    return table.append_data([replace(data_file, file_path=name)])


def work(role, path, logs):
    """Runs in its own process until it is killed."""
    with open(os.path.join(logs, f"{role}-{os.getpid()}"), "a", buffering=1) as log:
        table = load_table(path)
        while True:
            i = time.time_ns() // 1000 * 1000 + os.getpid() % 1000
            try:
                if role in ("append", "old-file"):
                    log.write(f"try {i}\n")
                    table.append_records(row(i)) if role == "append" else append_old_file(table, i)
                    log.write(f"ok {i}\n")
                elif role == "maintain":
                    table.rewrite_data_files(min_input_files=2)
                    log.write("rewrote\n")
                    table.expire_snapshots(retain_last=2)
                    log.write("expired\n")
                    table.compact_manifests()
                    log.write("compacted\n")
                    time.sleep(0.2)
                elif role == "collect":
                    stats = table.garbage_collect(grace_period_ms=GRACE_MS, allow_short_grace=True)
                    log.write(f"collected {stats['data_files']}\n")
                    time.sleep(0.2)
                else:
                    done = {int(words[1]) for words in lines_of(logs) if words[0] == "ok"}
                    seen = [r["id"] for r in load_table(path).scan()]
                    lost = len(done - set(seen))
                    log.write(f"lost {lost}\n" if lost or len(seen) != len(set(seen)) else "read\n")
            except Exception as e:  # noqa: BLE001 - counted by the parent
                log.write(f"error {role} {getattr(e, 'commit_outcome', None)} {i} {type(e).__name__} {e!r}"
                          .replace("\n", " ") + "\n")


def append_within(path, i, seconds):
    """An abandoned empty version file blocks commits for a minute."""
    deadline = time.monotonic() + seconds
    while True:
        result = H.outcome_of(lambda: load_table(path).append_records(row(i)))
        if result is True or time.monotonic() > deadline:
            return result


def run(mode):
    with tempfile.TemporaryDirectory() as root:
        path, logs = os.path.join(root, "t"), os.path.join(root, "logs")
        os.makedirs(logs)
        create_table(path, SCHEMA).append_records(row(1))

        def start(role):
            return role, subprocess.Popen([sys.executable, __file__, mode, role, path, logs])

        running, kills = [start(role) for role in ROLES], 0
        started = time.monotonic()
        try:
            while time.monotonic() - started < SECONDS or (
                time.monotonic() - started < MAX_SECONDS and collected_files(lines_of(logs)) < ENOUGH_FILES
            ):
                time.sleep(random.uniform(0.4, 1.6))
                role, process = running.pop(random.randrange(len(running)))
                process.send_signal(signal.SIGKILL)
                process.wait()
                kills += 1
                running.append(start(role))
        finally:
            for _role, process in running:
                process.send_signal(signal.SIGKILL)
                process.wait()

        seconds = time.monotonic() - started
        words = list(lines_of(logs))
        counts = collections.Counter(w[0] for w in words)
        done = {int(w[1]) for w in words if w[0] == "ok"}
        tried = {int(w[1]) for w in words if w[0] == "try"}
        refused = {int(w[3]) for w in words if w[0] == "error" and w[2] == "not_committed"}
        collected = collected_files(words)
        reads_failed = [" ".join(w[4:])[:160] for w in words if w[:2] == ["error", "read"]]
        errors = collections.Counter((w[1], w[2], w[4]) for w in words if w[0] == "error")
        seen = H.read_ids(path)
        again = append_within(path, 2, 90)
        healthy = load_table(path).verify(deep=True)["ok"] if isinstance(seen, list) else False
        rows = seen if isinstance(seen, list) else []
        H.report(
            f"killed-processes{mode}",
            kills > 0 and len(done) > 20 and collected > 0 and counts["read"] > 0 and isinstance(seen, list)
            and not done - set(rows) and len(rows) == len(set(rows)) and set(rows) <= tried | {1}
            and not refused & set(rows) and not counts["lost"] and not reads_failed and again is True and healthy,
            f"{seconds:.0f} s, {kills} kills, {len(done)} appends done, {len(done - set(rows))} of them lost, "
            f"{len(refused & set(rows))} refused but present, {len(rows) - len(set(rows))} twice, "
            f"{counts['rewrote']} rewrites, {counts['expired']} expiries, {counts['compacted']} compactions, "
            f"{counts['collected']} collections deleted {collected} files, "
            f"{counts['read']} reads, {reads_failed[:2]} failed, next append {again}, "
            f"verified {healthy}, errors {dict(errors)}{'' if rows else ', table ' + str(seen)}",
        )


if __name__ == "__main__":
    if len(sys.argv) > 2:
        if sys.argv[1] == "--without-links":
            refuse_links()
        work(*sys.argv[2:])
    else:
        run("--with-links")
        run("--without-links")
        H.finish()

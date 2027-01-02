"""Claim (#109 REQ-19, CHANGELOG): clients of an older and of this version can work on one table while
this version collects garbage. Each row whose append was confirmed is there once, and both
versions read the same rows.

AUDIT_OLD_SITE names a directory with the older version, for example from
`pip install --no-deps --target old/site datashard==0.11.3`. Without it the probe is skipped.
Tunables: AUDIT_PROCS writers per version (default 4), AUDIT_APPENDS per writer (default 25).
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
from collections import Counter

import _harness as H

OLD = os.environ.get("AUDIT_OLD_SITE")
WRITERS = int(os.environ.get("AUDIT_PROCS", "4"))
APPENDS = int(os.environ.get("AUDIT_APPENDS", "25"))
AGINGS, HOURS = 5, 2


def write(path, writer, appends):
    from datashard import load_table

    table, confirmed, errors = load_table(path), [], []
    for i in range(appends):
        number = writer * 1000 + i
        try:
            table.append_records([{"id": number, "name": f"w{writer}", "value": 0.5}], H.simple_schema())
            confirmed.append(number)
        except Exception as e:  # noqa: BLE001 - reported
            errors.append([number, f"{type(e).__name__}: {str(e)[:120]}"])
    return {"confirmed": confirmed, "errors": errors}


def child(source, *args):
    """Start this file with the datashard of `source`."""
    env = {**os.environ, "AUDIT_SRC": source}
    command = [sys.executable, os.path.abspath(__file__), *map(str, args)]
    return subprocess.Popen(command, env=env, stdout=subprocess.PIPE, text=True)


def answer(process):
    out, _ = process.communicate(timeout=600)
    assert process.returncode == 0, process.returncode
    return json.loads(out.strip().splitlines()[-1])


def make_older(path):
    for directory, _, names in os.walk(path):
        for name in names:
            file = os.path.join(directory, name)
            try:
                then = os.path.getmtime(file) - HOURS * 3600
                os.utime(file, (then, then))
            except FileNotFoundError:
                continue


def set_clock_ahead(table):
    """S3 sets the time of an object, so the collector gets a clock that is 2 hours ahead."""
    clock = table.storage.clock_ms
    table.storage.clock_ms = lambda: clock() + HOURS * 3_600_000


def maintain(kind, path, stop, deleted):
    """Expire and collect until `stop`. The files become 2 hours older in some rounds, so a
    collection finds files to delete. Markers stay well below their limit of 24 hours."""
    from datashard import load_table

    rounds = 0
    while not stop.wait(1.0):
        table = load_table(path)
        table.expire_snapshots(retain_last=20)
        if rounds < AGINGS and kind == "local":
            make_older(path)
        elif rounds < AGINGS:
            set_clock_ahead(table)
        deleted.update(table.garbage_collect())
        rounds += 1
    deleted["rounds"] = rounds


def differences(confirmed, refused, present):
    """(confirmed rows that are not there, rows that are there twice, refused rows that are there)"""
    count = Counter(present)
    return (
        [n for n in confirmed if not count[n]],
        [n for n, times in count.items() if times > 1],
        [n for n in refused if count[n]],
    )


def run(kind, path):
    from datashard import create_table

    create_table(path, H.simple_schema())
    sources = [OLD, H.SRC]
    versions = [answer(child(s, kind, "version"))["version"] for s in sources]
    H.report(f"{kind}-two-versions", versions[0] in ("0.11.3", "0.12.0") and versions[0] != versions[1], f"{versions}")
    stop, deleted, failures = threading.Event(), Counter(), []

    def maintenance():
        try:
            maintain(kind, path, stop, deleted)
        except Exception as e:  # noqa: BLE001 - reported
            failures.append(f"{type(e).__name__}: {e}")

    thread = threading.Thread(target=maintenance)
    thread.start()
    writers = [child(sources[w % 2], kind, "write", path, w + 1, APPENDS) for w in range(2 * WRITERS)]
    results = [answer(w) for w in writers]
    stop.set()
    thread.join()
    confirmed = [n for r in results for n in r["confirmed"]]
    errors = [e for r in results for e in r["errors"]]
    readers = [answer(child(s, kind, "read", path)) for s in sources]
    for version, reader in zip(versions, readers, strict=True):
        lost, twice, refused = differences(confirmed, [n for n, _ in errors], reader["ids"])
        H.report(
            f"{kind}-rows-read-by-{version}", reader["ok"] and not (lost or twice or refused),
            f"{len(confirmed)} appends confirmed, {len(reader['ids'])} rows, {len(lost)} lost {lost[:5]}, "
            f"{len(twice)} twice, {len(refused)} refused but there",
        )
    H.report(f"{kind}-no-append-fails", not errors, f"{len(errors)} of {2 * WRITERS * APPENDS} failed {errors[:3]}")
    files = deleted["data_files"] + deleted["manifest_files"]
    H.report(
        f"{kind}-maintenance", not failures and files > 0,
        f"{deleted['rounds']} rounds deleted {files} data files and manifests, {failures[:2]}",
    )


def main():
    if not OLD:
        H.skip("old-and-new-clients", "AUDIT_OLD_SITE is not set")
        H.finish()
    found = differences([1, 2, 3], [9], [1, 2, 2, 9])
    H.report("the-comparison-finds-differences", found == ([3], [2], [9]), f"{found}")
    H.local_env()
    H.quiet_logs()
    run("local", os.path.join(tempfile.mkdtemp(prefix="audit_mixed_"), "t"))
    if H.s3_env("audit-mixed") is None:
        H.skip("s3", "no moto server")
    else:
        run("s3", "mixed")
    H.finish()


if __name__ == "__main__":
    if len(sys.argv) == 1:
        main()
    if sys.argv[1] == "local":
        H.local_env()
    H.quiet_logs()
    action, rest = sys.argv[2], sys.argv[3:]
    if action == "version":
        import datashard

        result = {"version": datashard.__version__}
    elif action == "write":
        result = write(rest[0], int(rest[1]), int(rest[2]))
    else:
        from datashard import load_table

        opened = load_table(rest[0])
        result = {"ok": opened.verify(deep=True)["ok"], "ids": [r["id"] for r in opened.scan()]}
    print(json.dumps(result))

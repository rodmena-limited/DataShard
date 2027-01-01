"""Claim (#115): the time of a snapshot comes from the storage, and one snapshot with a time in the
future does not move the later ones there.

On S3 a proxy moves the server's clock one hour back, which is the same as a host whose clock is
one hour ahead. On local storage one append runs in a process whose clock is one day ahead of the
clock that dates the files, as on a shared filesystem. On 0.11.3 both snapshots carry the time of
the host.
"""
import contextlib
import os
import sys
import tempfile
import time
import uuid
from datetime import datetime, timedelta

import _fault_proxy
import _harness as H

H.quiet_logs("CRITICAL")


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


@contextlib.contextmanager
def clock_one_day_ahead():
    """time.time() and the datetime class that each datashard module uses."""

    class Ahead(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(days=1)

    real = time.time
    modules = [m for name, m in list(sys.modules.items())
               if name.startswith("datashard.") and getattr(m, "datetime", None) is datetime]
    time.time = lambda: real() + 86400
    for module in modules:
        module.datetime = Ahead
    try:
        yield
    finally:
        time.time = real
        for module in modules:
            module.datetime = datetime


def on_s3():
    if H.s3_env("audit-snapshot-time", conditional=None) is None:
        H.skip("s3-snapshot-time", "moto_server is not installed")
        return
    from datashard import create_table, load_table

    proxy = _fault_proxy.FaultProxy(os.environ["DATASHARD_S3_ENDPOINT"])
    os.environ["DATASHARD_S3_ENDPOINT"] = proxy.url
    for name, offset in (("same-clock", 0), ("host-one-hour-ahead", -3600)):
        proxy.clock_offset = offset
        path = f"t-{uuid.uuid4().hex[:8]}"
        create_table(path, H.simple_schema()).append_records(row(1))
        stamp = load_table(path).current_snapshot().timestamp_ms
        away = stamp / 1000 - (time.time() + offset)
        H.report(f"s3-{name}", abs(away) < 10, f"snapshot is {away:.1f} s from the server's time")

    proxy.clock_offset = 86400
    path = f"t-{uuid.uuid4().hex[:8]}"
    create_table(path, H.simple_schema()).append_records(row(1))
    ahead = load_table(path).current_snapshot().timestamp_ms / 1000 - time.time()
    proxy.clock_offset = 0
    load_table(path).append_records(row(2))
    away = load_table(path).current_snapshot().timestamp_ms / 1000 - time.time()
    H.report("s3-after-a-snapshot-from-the-future", ahead > 80000 and abs(away) < 10,
             f"first snapshot {ahead:.0f} s ahead, the next one {away:.1f} s")
    load_table(path).expire_snapshots(retain_last=1)
    ids = H.read_ids(path)
    kept = len(load_table(path).snapshots())
    H.report("retention-by-count-keeps-the-last-commit", ids == [1, 2] and kept == 1, f"{kept} kept, rows {ids}")
    proxy.close()


def on_disk():
    H.local_env()
    from datashard import create_table, load_table

    with tempfile.TemporaryDirectory() as root:
        path = os.path.join(root, "t")
        create_table(path, H.simple_schema()).append_records(row(1))
        with clock_one_day_ahead():
            load_table(path).append_records(row(2))
        away = load_table(path).current_snapshot().timestamp_ms / 1000 - time.time()
        H.report("local-host-one-day-ahead", abs(away) < 10 and H.read_ids(path) == [1, 2],
                 f"snapshot is {away:.1f} s from the filesystem's time")


on_s3()
on_disk()
H.finish()

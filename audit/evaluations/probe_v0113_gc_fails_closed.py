"""Claim (#104): when storage cannot answer, GC deletes nothing and create_table replaces nothing.

Local faults are raised by the operating system calls. S3 faults are HTTP 500 answers from a
proxy in front of the S3 server. On 0.11.2 GC goes on without the markers it could not read and
deletes the data file of an open transaction.
"""
import builtins
import contextlib
import errno
import os
import tempfile
import time
import uuid

import _fault_proxy
import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
from datashard import PartitionField, PartitionSpec, create_table, load_table  # noqa: E402

SCHEMA = H.simple_schema()
SPEC = PartitionSpec(0, [PartitionField(source_id=1, field_id=1000, name="id", transform="identity")])


def row(i):
    return [{"id": i, "name": "a", "value": 1.0}]


@contextlib.contextmanager
def failing(module, name, suffix):
    original = getattr(module, name)

    def call(path, *args, **kwargs):
        if str(path).endswith(suffix):
            raise OSError(errno.EIO, os.strerror(errno.EIO), str(path))
        return original(path, *args, **kwargs)

    setattr(module, name, call)
    try:
        yield
    finally:
        setattr(module, name, original)


def collect_then_commit(path, tx, fault, **gc_options):
    """(what GC did under the fault, rows after the open transaction commits)"""
    with fault:
        try:
            load_table(path).garbage_collect(**gc_options)
            did = "completed"
        except Exception as e:  # noqa: BLE001
            did = type(e).__name__
    try:
        tx.commit()
        return did, sorted(r["id"] for r in load_table(path).scan())
    except Exception as e:  # noqa: BLE001
        return did, type(e).__name__


with tempfile.TemporaryDirectory() as root:
    for label, fault in (
        ("listing", lambda: failing(os, "scandir", "/metadata/inflight")),
        ("stat", lambda: failing(os, "stat", "/metadata/inflight")),
        ("reading", lambda: failing(builtins, "open", ".inflight")),
        ("no-fault", contextlib.nullcontext),
    ):
        path = os.path.join(root, label)
        table = create_table(path, SCHEMA, partition_spec=SPEC)
        table.append_records(row(1))
        tx = table.new_transaction().begin()
        tx.append_data(row(2))
        for d, _, names in os.walk(os.path.join(path, "data")):
            for n in names:
                then = time.time() - 7200
                os.utime(os.path.join(d, n), (then, then))
        did, rows = collect_then_commit(path, tx, fault())
        expected = "completed" if label == "no-fault" else "GarbageCollectionAborted"
        H.report(f"local-gc-{label}", (did, rows) == (expected, [1, 2]), f"gc {did}, rows after commit {rows}")

    path = os.path.join(root, "create")
    create_table(path, SCHEMA).append_records(row(1))
    os.remove(os.path.join(path, "metadata", "version-hint.text"))
    os.remove(os.path.join(path, "metadata", "v1.metadata.json"))
    with failing(os, "scandir", "/create/metadata"):
        try:
            create_table(path, SCHEMA)
            did = "created a table"
        except Exception as e:  # noqa: BLE001
            did = type(e).__name__
    rows = sorted(r["id"] for r in load_table(path).scan())
    H.report("create-does-not-replace-a-table-it-cannot-list", did == "OSError" and rows == [1], f"create: {did}, rows afterwards {rows}")

bucket = f"audit-closed-{uuid.uuid4().hex[:8]}"
if H.s3_env(bucket) is None:
    H.skip("s3-gc-fails-closed", "moto_server unavailable")
    H.finish()
proxy = _fault_proxy.FaultProxy(os.environ["DATASHARD_S3_ENDPOINT"])
os.environ["DATASHARD_S3_ENDPOINT"] = proxy.url


@contextlib.contextmanager
def http_fault(rule):
    proxy.rule, proxy.injected = rule, []
    try:
        yield
    finally:
        proxy.rule = lambda method, path: None


RULES = {
    "listing": lambda m, p: 500 if m == "GET" and "list-type=2" in p and "metadata/inflight" in p else None,
    "reading": lambda m, p: 500 if m == "GET" and p.split("?")[0].endswith(".inflight") else None,
    "no-fault": lambda m, p: None,
}
for label, rule in RULES.items():
    table = create_table(f"s3-{label}", SCHEMA, partition_spec=SPEC)
    table.append_records(row(1))
    tx = table.new_transaction().begin()
    tx.append_data(row(2))
    time.sleep(1.1)
    did, rows = collect_then_commit(f"s3-{label}", tx, http_fault(rule), grace_period_ms=0, allow_short_grace=True)
    expected = "completed" if label == "no-fault" else "GarbageCollectionAborted"
    hit = bool(proxy.injected) == (label != "no-fault")
    H.report(f"s3-gc-{label}", hit and (did, rows) == (expected, [1, 2]),
             f"{len(proxy.injected)} faults injected, gc {did}, rows after commit {rows}")
proxy.close()
H.finish()

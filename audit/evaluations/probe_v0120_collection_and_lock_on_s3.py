"""Claim (#109, #110, #113): on S3 a collection deletes only files that nothing needs, and a
table lock is taken over only when its holder is gone.

Runs against moto. With AUDIT_ALLOW_EXTERNAL=1 it uses the bucket of DATASHARD_S3_* instead, writes
only under a unique 'audit-probe-<uuid>/' prefix and deletes that prefix at the end.
AUDIT_ORPHANS is the number of files that no snapshot names. The default of 1,100 needs a second
page of the listing and a second delete request.
"""
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import _harness as H

H.quiet_logs()
EXTERNAL = os.environ.get("AUDIT_ALLOW_EXTERNAL") == "1"
ORPHANS = int(os.environ.get("AUDIT_ORPHANS", "1100"))
PREFIX = f"audit-probe-{uuid.uuid4().hex}"
LEASE, MARGIN, TAKERS = 3, 5.0, 4
HOUR_MS = 3_600_000


def connect():
    """(client, bucket) of the service under test, with datashard pointed at it."""
    if not EXTERNAL:
        bucket = f"audit-collection-{uuid.uuid4().hex[:8]}"
        return H.s3_env(bucket, conditional=None, prefix=PREFIX), bucket
    import boto3

    env = os.environ
    env.pop("DATASHARD_S3_USE_CONDITIONAL_WRITES", None)
    env.update({"DATASHARD_STORAGE_TYPE": "s3", "DATASHARD_S3_PREFIX": PREFIX, "AWS_EC2_METADATA_DISABLED": "true"})
    client = boto3.client(
        "s3",
        endpoint_url=env["DATASHARD_S3_ENDPOINT"],
        aws_access_key_id=env["DATASHARD_S3_ACCESS_KEY"],
        aws_secret_access_key=env["DATASHARD_S3_SECRET_KEY"],
        region_name=env["DATASHARD_S3_REGION"],
    )
    return client, env["DATASHARD_S3_BUCKET"]


def check_clock(s3, bucket):
    from datashard.s3_consistency import server_time
    from datashard.storage_clock import http_date

    key = f"{PREFIX}/clock"
    s3.put_object(Bucket=bucket, Key=key, Body=b"now")
    answer = s3.head_object(Bucket=bucket, Key=key)
    sent = http_date(answer["ResponseMetadata"]["HTTPHeaders"])
    age = (server_time(answer) - answer["LastModified"]).total_seconds()
    H.report(
        "the-server-clock-and-the-time-of-an-object-agree",
        sent is not None and -2 <= age <= 5,
        f"Date header {'sent' if sent else 'MISSING'}; a new object is {age:+.0f}s old on the server's clock",
    )


def check_lock(s3, bucket):
    from datashard.lock_provider import S3LockProvider

    key = f"{PREFIX}/locks/table.lock"

    def provider(timeout):
        return S3LockProvider(s3, bucket, key, timeout=timeout, lease_seconds=LEASE, takeover_margin_seconds=MARGIN)

    def lock_object():
        answer = s3.get_object(Bucket=bucket, Key=key)
        return answer["Body"].read().decode(), answer["ETag"]

    holder = provider(1.0)
    holder.acquire()
    first = lock_object()
    started = time.monotonic()
    refused = H.outcome_of(provider(1.0).acquire)
    last = lock_object()
    H.report(
        "a-lock-in-use-is-not-taken-over",
        refused == "LockTimeoutError" and last[0].startswith(f"{holder.lock_id}:"),
        f"the rival got {refused} after {time.monotonic() - started:.1f}s with a lease of {LEASE}s",
    )
    H.report("a-renewal-changes-the-etag", first[1] != last[1], f"{first[1]} -> {last[1]}")
    holder.release()
    free = provider(1.0)
    H.report("a-released-lock-can-be-acquired", H.outcome_of(free.acquire) is True, "acquired after the release")
    free.release()

    s3.put_object(Bucket=bucket, Key=key, Body=b"a-process-that-died")
    started, guard, inside, most, waits = time.monotonic(), threading.Lock(), 0, 0, []

    def take():
        nonlocal inside, most
        lock = provider(60.0)
        lock.acquire()
        with guard:
            waits.append(time.monotonic() - started)
            inside += 1
            most = max(most, inside)
        time.sleep(0.4)
        with guard:
            inside -= 1
        lock.release()

    with ThreadPoolExecutor(TAKERS) as pool:
        outcomes = list(pool.map(lambda _n: H.outcome_of(take), range(TAKERS)))
    H.report(
        "a-lock-of-a-dead-process-goes-to-one-taker-at-a-time",
        outcomes == [None] * TAKERS and most == 1 and min(waits) >= LEASE - 1,
        f"{len(waits)} of {TAKERS} acquired it, at most {most} at once, the first after {min(waits, default=0):.1f}s",
    )


def check_collection(s3, bucket):
    from datashard import create_table, load_table

    schema, root = H.simple_schema(), f"{PREFIX}/table/"
    table = create_table("table", schema)
    H.report("datashard-finds-conditional-writes-by-itself", table.storage.supports_cas, f"{table.storage.supports_cas}")
    for n in range(6):
        table.append_records([{"id": n, "name": "row", "value": 0.5}], schema)
    rewritten = table.rewrite_data_files(min_input_files=2)["rewritten_files"]
    table.expire_snapshots(retain_last=1)
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(
            lambda n: s3.put_object(Bucket=bucket, Key=f"{root}data/orphan-{n:05d}.parquet", Body=b"orphan"),
            range(ORPHANS),
        ))
    open_transaction = load_table("table").new_transaction().begin()
    open_transaction.append_data([{"id": 6, "name": "row", "value": 0.5}], schema)
    before = H.count_s3_keys(s3, bucket, f"{root}data/")

    young = load_table("table").garbage_collect()
    H.report("files-younger-than-the-grace-period-stay", not any(young.values()), f"deleted {young}")

    collector = load_table("table")
    clock = collector.storage.clock_ms
    collector.storage.clock_ms = lambda: clock() + 2 * HOUR_MS
    started = time.monotonic()
    deleted = collector.garbage_collect()
    after = H.count_s3_keys(s3, bucket, f"{root}data/")
    H.report(
        "a-collection-deletes-each-file-that-nothing-needs",
        deleted["data_files"] == ORPHANS + rewritten == before - after and after == 2 and rewritten == 6,
        f"{before} data files before, {after} after; it counted {deleted} in {time.monotonic() - started:.1f}s",
    )
    H.report("the-rows-stay-readable", H.read_ids("table") == list(range(6)), f"ids {H.read_ids('table')}")
    committed = H.outcome_of(open_transaction.commit)
    H.report(
        "a-transaction-that-was-open-can-commit",
        committed is True and H.read_ids("table") == list(range(7)),
        f"commit returned {committed}; ids {H.read_ids('table')}",
    )
    intents = H.count_s3_keys(s3, bucket, f"{root}metadata/gc-intents/")
    H.report("no-deletion-intent-is-left", intents == 0, f"{intents} left")


def remove_prefix(s3, bucket):
    keys = [
        {"Key": entry["Key"]}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{PREFIX}/")
        for entry in page.get("Contents", [])
    ]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[i : i + 1000], "Quiet": True})
    print(f"  info: {len(keys)} objects removed, {H.count_s3_keys(s3, bucket, PREFIX + '/')} left under {PREFIX}/")


if __name__ == "__main__":
    client, name = connect()
    if client is None:
        H.skip("collection-and-lock-on-s3", "moto_server unavailable")
        H.finish()
    print(f"  info: {'the configured S3 service' if EXTERNAL else 'moto'}, {ORPHANS} files without a snapshot")
    try:
        check_clock(client, name)
        check_lock(client, name)
        check_collection(client, name)
    finally:
        remove_prefix(client, name)
    H.finish()

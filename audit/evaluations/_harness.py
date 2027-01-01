"""Shared helpers for the datashard audit probes (issuedb #55).

Every probe prints one line per claim: ``PASS <name>: <evidence>`` when the claim
holds, ``FAIL <name>: <evidence>`` when the defect reproduces, ``SKIP`` when the
environment cannot exercise it. ``finish()`` exits non-zero on any FAIL.
"""
import atexit
import http.client
import os
import shutil
import socket
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# AUDIT_SRC runs a probe against the sources of another version.
SRC = os.environ.get("AUDIT_SRC") or os.path.join(ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

_results = []


def report(name, ok, evidence):
    print(f"{'PASS' if ok else 'FAIL'} {name}: {evidence}", flush=True)
    _results.append(bool(ok))
    return ok


def skip(name, why):
    print(f"SKIP {name}: {why}", flush=True)


def finish():
    sys.exit(0 if all(_results) else 1)


def local_env():
    """Force the local backend regardless of the caller's shell (.env may say s3)."""
    os.environ["DATASHARD_STORAGE_TYPE"] = "local"
    for k in list(os.environ):
        if k.startswith("DATASHARD_S3_"):
            os.environ.pop(k)


def quiet_logs(level="ERROR"):
    import logging

    import datashard  # noqa: F401 - its first import sets the level to INFO

    logging.getLogger("datashard").setLevel(getattr(logging, level))
    logging.getLogger("datashard.lock_provider").setLevel(getattr(logging, level))
    logging.getLogger("datashard.garbage_collector").setLevel(getattr(logging, level))


def simple_schema():
    from datashard import Schema

    return Schema(
        schema_id=1,
        fields=[
            {"id": 1, "name": "id", "type": "long", "required": True},
            {"id": 2, "name": "name", "type": "string", "required": False},
            {"id": 3, "name": "value", "type": "double", "required": False},
        ],
    )


def age_files(root, hours):
    """Let `hours` pass for a table: move the time of each of its files into the past."""
    for directory, _, names in os.walk(root):
        for name in names:
            path = os.path.join(directory, name)
            then = os.path.getmtime(path) - hours * 3600
            os.utime(path, (then, then))


def read_ids(path):
    """The sorted ids a new reader sees, or the name of the error it gets."""
    from datashard import load_table

    try:
        return sorted(r["id"] for r in load_table(path).scan())
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def outcome_of(action):
    """What `action` returned, or the name of the exception it raised."""
    try:
        return action()
    except BaseException as e:  # noqa: BLE001
        return type(e).__name__


MOTO_PORT = int(os.environ.get("AUDIT_MOTO_PORT", "5599"))
_moto_proc = None


def _is_moto(port):
    """True if a moto server answers on the port; another service may be using it."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        conn.request("GET", "/moto-api/")
        answer = conn.getresponse()
        return answer.status == 200 and b"moto" in answer.read().lower()
    except (OSError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _stop_moto():
    if _moto_proc is not None and _moto_proc.poll() is None:
        _moto_proc.terminate()  # by PID of the process we started - never pkill


def ensure_moto():
    """Endpoint URL of a moto S3 server; starts one on a free port if MOTO_PORT has none."""
    global _moto_proc, MOTO_PORT
    if _is_moto(MOTO_PORT):
        return f"http://127.0.0.1:{MOTO_PORT}"
    exe = os.path.join(os.path.dirname(sys.executable), "moto_server")
    if not os.path.exists(exe):
        exe = shutil.which("moto_server")
    if not exe:
        return None
    MOTO_PORT = _free_port()
    _moto_proc = subprocess.Popen(
        [exe, "-p", str(MOTO_PORT)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    atexit.register(_stop_moto)
    for _ in range(100):
        if _is_moto(MOTO_PORT):
            return f"http://127.0.0.1:{MOTO_PORT}"
        time.sleep(0.1)
    return None


def s3_env(bucket, conditional=True, prefix="", allow_unsafe=False):
    """Point datashard at the moto server; returns a boto3 client or None if unavailable.

    conditional: True -> force CAS, False -> force the polling lock, None -> let
    datashard probe the endpoint (the default in 0.8.0+). allow_unsafe sets
    DATASHARD_S3_ALLOW_UNSAFE_LOCK=1 (required for the polling lock since #59).
    """
    ep = ensure_moto()
    if ep is None:
        return None
    os.environ.pop("DATASHARD_S3_USE_CONDITIONAL_WRITES", None)
    os.environ.pop("DATASHARD_S3_ALLOW_UNSAFE_LOCK", None)
    if conditional is not None:
        os.environ["DATASHARD_S3_USE_CONDITIONAL_WRITES"] = "true" if conditional else "false"
    if allow_unsafe:
        os.environ["DATASHARD_S3_ALLOW_UNSAFE_LOCK"] = "1"
    os.environ.update(
        {
            "DATASHARD_STORAGE_TYPE": "s3",
            "DATASHARD_S3_ENDPOINT": ep,
            "DATASHARD_S3_ACCESS_KEY": "testing",
            "DATASHARD_S3_SECRET_KEY": "testing",
            "DATASHARD_S3_BUCKET": bucket,
            "DATASHARD_S3_REGION": "us-east-1",
            "DATASHARD_S3_PREFIX": prefix,
            # pyarrow's S3FileSystem (still used on the write path) reads these
            "AWS_ACCESS_KEY_ID": "testing",
            "AWS_SECRET_ACCESS_KEY": "testing",
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
        }
    )
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=ep,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    try:
        s3.create_bucket(Bucket=bucket)
    except Exception:
        pass
    return s3


def count_s3_keys(s3, bucket, prefix):
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        n += len(page.get("Contents", []))
    return n

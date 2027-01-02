"""
What the S3 fault tests share. The faults are injected by an HTTP proxy between boto3 and the
server (audit/evaluations/_fault_proxy.py); the `faults` fixture is in conftest.py.
"""
import re

from datashard import load_table


def no_faults(_method, _path):
    return None


def times(count, fault, method, pattern):
    """Inject `fault` into the first `count` requests that match."""
    left = [count]

    def rule(seen_method, path):
        if left[0] > 0 and seen_method == method and re.search(pattern, path):
            left[0] -= 1
            return fault
        return None

    return rule


def rows_of(table):
    fresh = load_table(table.table_path)
    assert fresh.verify(deep=True)["ok"]
    return sorted(r["id"] for r in fresh.scan())


def keys_of(s3_env, table, prefix):
    return {k.split("/", 1)[1] for k in s3_env.keys_under(f"{table.table_path}/{prefix}")}

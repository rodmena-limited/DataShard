"""Claim (#107): a commit whose answer is lost is a commit, and a failed one is not reported as unknown.

A proxy in front of the S3 server drops or refuses the PUT of the new metadata version. On
0.11.3 one dropped answer makes datashard delete the manifests of its own commit, and no
client can read the table afterwards.
"""
import os
import uuid

import _fault_proxy
import _harness as H

H.quiet_logs("CRITICAL")
BUCKET = "audit-commit-outcome"


def times(count, fault):
    left = [count]

    def rule(method, path):
        if method == "PUT" and path.endswith("/v3.metadata.json") and left[0] > 0:
            left[0] -= 1
            return fault
        return None

    return rule


def main():
    if H.s3_env(BUCKET, conditional=None) is None:
        H.skip("s3-commit-outcome", "moto_server is not installed")
        H.finish()
    from datashard import create_table, load_table

    proxy = _fault_proxy.FaultProxy(os.environ["DATASHARD_S3_ENDPOINT"])
    os.environ["DATASHARD_S3_ENDPOINT"] = proxy.url
    for name, count, fault in (
        ("no-fault", 0, None),
        ("one-lost-answer", 1, "lose-answer"),
        ("three-lost-answers", 3, "lose-answer"),
        ("three-503", 3, 503),
    ):
        path = f"t-{uuid.uuid4().hex[:8]}"
        table = create_table(path, H.simple_schema())
        table.append_records([{"id": 1, "name": "a", "value": 1.0}])
        proxy.injected.clear()
        proxy.rule = times(count, fault)
        result = H.outcome_of(lambda t=table: t.append_records([{"id": 2, "name": "b", "value": 2.0}]))
        proxy.rule = lambda *_request: None
        ids = H.read_ids(path)
        H.report(name, result is True and ids == [1, 2] and len(proxy.injected) == count,
                 f"append: {result}, rows {ids}, faults {len(proxy.injected)}")

    path = f"t-{uuid.uuid4().hex[:8]}"
    table = create_table(path, H.simple_schema())
    table.append_records([{"id": 1, "name": "a", "value": 1.0}])
    proxy.rule = times(10**6, 503)
    try:
        table.append_records([{"id": 2, "name": "b", "value": 2.0}])
        told = "no error"
    except Exception as e:  # noqa: BLE001
        told = (type(e).__name__, getattr(e, "commit_outcome", None))
    proxy.rule = lambda *_request: None
    ids = H.read_ids(path)
    again = H.outcome_of(lambda: load_table(path).append_records([{"id": 3, "name": "c", "value": 3.0}]))
    H.report("an-outage-at-the-commit-point", told == ("AmbiguousCommitError", "unknown") and ids == [1] and again is True,
             f"append told {told}, rows {ids}, next append {again}")
    proxy.close()
    H.finish()


if __name__ == "__main__":
    main()

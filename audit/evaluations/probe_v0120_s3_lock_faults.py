"""Claim (#113): one lost or refused S3 answer costs no lease and does not disable conditional writes,
and a host with a fast clock does not take a lock that is in use.

Faults and the clock difference come from a proxy in front of the S3 server. On 0.11.3 a lost
answer to the lock PUT costs more than 60 s, and the fast clock takes the live lock.
"""
import os
import time
import uuid

import _fault_proxy
import _harness as H

H.quiet_logs("CRITICAL")
BUCKET = "audit-s3-lock"
LOCK = "/.locks/metadata.lock"


def times(count, fault, method, part):
    left = [count]

    def rule(seen, path):
        if left[0] > 0 and seen == method and part in path:
            left[0] -= 1
            return fault
        return None

    return rule


def provider_of(path):
    from datashard import load_table

    return load_table(path).metadata_manager.lock_provider


def main():
    if H.s3_env(BUCKET, conditional=None) is None:
        H.skip("s3-lock-faults", "moto_server is not installed")
        H.finish()
    from datashard import create_table

    proxy = _fault_proxy.FaultProxy(os.environ["DATASHARD_S3_ENDPOINT"])
    os.environ["DATASHARD_S3_ENDPOINT"] = proxy.url

    path, puts = f"probe-{uuid.uuid4().hex[:8]}", []

    def conditional_puts(method, seen):
        """The first PUT of the capability probe is answered, the conditional ones get 503."""
        if method != "PUT" or ".cas-probe-" not in seen:
            return None
        puts.append(seen)
        return 503 if len(puts) > 1 else None

    proxy.rule = conditional_puts
    first = H.outcome_of(lambda: create_table(path, H.simple_schema()) and True)
    proxy.rule = lambda *_request: None
    second = H.outcome_of(lambda: create_table(path, H.simple_schema()).storage.supports_cas)
    H.report("the-endpoint-is-asked-again-after-an-outage", first is not True and second is True,
             f"during the outage {first}, afterwards conditional writes: {second}")
    if second is not True:
        os.environ["DATASHARD_S3_USE_CONDITIONAL_WRITES"] = "true"

    for name, count, fault in (("no-fault", 0, None), ("lost-answer", 1, "lose-answer"), ("four-503", 4, 503)):
        path = f"{name}-{uuid.uuid4().hex[:8]}"
        table = create_table(path, H.simple_schema())
        proxy.injected.clear()
        proxy.rule = times(count, fault, "PUT", LOCK)
        started = time.monotonic()
        result = H.outcome_of(lambda t=table: t.append_records([{"id": 1, "name": "a", "value": 1.0}]))
        took = time.monotonic() - started
        proxy.rule = lambda *_request: None
        H.report(f"lock-{name}", result is True and took < 20 and len(proxy.injected) == count,
                 f"append {result} after {took:.1f} s, faults {len(proxy.injected)}")

    path = f"clock-{uuid.uuid4().hex[:8]}"
    create_table(path, H.simple_schema())
    proxy.clock_offset = -3600
    holder, waiter = provider_of(path), provider_of(path)
    holder.acquire()
    taken = H.outcome_of(waiter._try_acquire)
    held = holder.is_held()
    H.report("a-fast-clock-does-not-take-a-live-lock", taken is False and held, f"taken {taken}, holder still has it {held}")
    holder.release()
    free = H.outcome_of(waiter._try_acquire)
    waiter.is_locked = True
    waiter.release()
    H.report("a-released-lock-is-free", free is True, f"taken {free}")

    proxy.clock_offset = 0
    dead, waiter = provider_of(path), provider_of(path)
    dead.acquire()
    dead._stop_heartbeat_thread()
    waiter.timeout, waiter.lease_seconds = 1.0, 2
    started = time.monotonic()
    taken = H.outcome_of(waiter.acquire)
    took = time.monotonic() - started
    waiter.release()
    H.report("an-abandoned-lock-is-taken-after-its-lease", taken is True and 1 < took < 10, f"taken {taken} after {took:.1f} s")

    renewing = provider_of(path)
    renewing.lease_seconds = 3
    renewing.acquire()
    before = renewing.s3.head_object(Bucket=BUCKET, Key=renewing.key)["ETag"]
    time.sleep(1.6)
    after = renewing.s3.head_object(Bucket=BUCKET, Key=renewing.key)["ETag"]
    held = renewing.is_held()
    renewing.release()
    H.report("a-renewal-changes-the-lock-object", before != after and held, f"ETag {before} then {after}, held {held}")
    proxy.close()
    H.finish()


if __name__ == "__main__":
    main()

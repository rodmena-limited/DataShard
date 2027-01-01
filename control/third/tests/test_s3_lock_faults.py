"""
The table lock on S3 when answers are lost, refused or late (#108, #113).
"""
import re
import threading
import time

import pytest

from datashard import LockTimeoutError, Schema, create_table, load_table
from datashard.lock_provider_polling import S3PollingLockProvider

from .s3_fault_helpers import keys_of, no_faults, rows_of, times

pytest.importorskip("botocore")

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
LOCK = ".locks/metadata.lock"


@pytest.fixture
def table(faults, s3_env):
    table = create_table(s3_env.table_name(), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _provider(table, **settings):
    provider = load_table(table.table_path).metadata_manager.lock_provider
    for name, value in settings.items():
        setattr(provider, name, value)
    return provider


@pytest.mark.parametrize("fault", ["lose-answer", 503])
def test_a_fault_while_the_lock_is_taken_costs_no_lease(table, faults, fault):
    faults.rule = times(4, fault, "PUT", re.escape(LOCK))
    started = time.monotonic()
    table.append_records([{"id": 2}])
    assert len(faults.injected) >= (2 if fault == "lose-answer" else 4)
    assert time.monotonic() - started < 15
    assert rows_of(table) == [1, 2]


def test_a_permanent_error_while_the_lock_is_taken_is_raised_at_once(table, faults):
    provider = _provider(table)
    faults.rule = lambda method, path: 501 if method == "PUT" and LOCK in path else None
    started = time.monotonic()
    with pytest.raises(Exception) as caught:
        provider.acquire()
    assert not isinstance(caught.value, LockTimeoutError)
    assert time.monotonic() - started < 10


def test_an_acquire_gives_up_at_its_deadline_when_s3_does_not_answer(table, faults):
    provider = _provider(table, timeout=1.0, lease_seconds=1, takeover_margin_seconds=1)
    faults.rule = lambda method, path: 503 if LOCK in path else None
    with pytest.raises(LockTimeoutError, match="did not answer"):
        provider.acquire()
    provider.release()
    faults.rule = no_faults
    assert provider.acquire() and provider.is_held()
    provider.release()


def test_each_acquire_uses_a_new_id(table):
    provider = _provider(table)
    seen = set()
    for _ in range(3):
        provider.acquire()
        seen.add(provider.lock_id)
        provider.release()
    assert len(seen) == 3


def test_a_renewal_whose_answer_is_lost_keeps_the_lock(table, faults):
    provider = _provider(table, lease_seconds=3)
    provider.acquire()
    faults.rule = times(2, "lose-answer", "PUT", re.escape(LOCK))
    time.sleep(4.5)
    assert faults.injected
    assert provider.is_locked and provider.is_held()
    provider.release()
    assert _provider(table).acquire()


def test_each_renewal_changes_the_lock_object(table, s3_env):
    provider = _provider(table, lease_seconds=3)
    provider.acquire()
    first = s3_env.client.head_object(Bucket=s3_env.bucket, Key=provider.key)["ETag"]
    time.sleep(1.6)
    second = s3_env.client.head_object(Bucket=s3_env.bucket, Key=provider.key)["ETag"]
    time.sleep(1.2)
    third = s3_env.client.head_object(Bucket=s3_env.bucket, Key=provider.key)["ETag"]
    provider.release()
    assert len({first, second, third}) == 3


def test_a_fast_clock_does_not_take_over_a_live_lock(table, monkeypatch):
    holder = _provider(table)
    holder.acquire()
    from datetime import datetime, timedelta

    from datashard import lock_provider_s3, s3_consistency

    class Fast(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(hours=1)

    for module in (lock_provider_s3, s3_consistency):
        if hasattr(module, "datetime"):
            monkeypatch.setattr(module, "datetime", Fast)
    waiter = _provider(table)
    assert waiter._try_acquire() is False
    assert holder.is_held()
    holder.release()
    assert waiter._try_acquire() is True
    waiter._may_hold = True
    waiter.release()


def test_an_abandoned_lock_is_taken_over_after_the_lease(table):
    dead = _provider(table, lease_seconds=3600)
    dead.acquire()
    dead._stop_heartbeat_thread()
    waiter = _provider(table, timeout=1.0, lease_seconds=2, takeover_margin_seconds=6)
    started = time.monotonic()
    assert waiter.acquire()
    assert 1.0 < time.monotonic() - started < 8
    assert dead.is_held() is False
    waiter.release()


def test_a_waiter_gets_the_lock_when_it_is_released(table):
    holder = _provider(table)
    holder.acquire()
    waiter = _provider(table)
    got = []
    thread = threading.Thread(target=lambda: got.append(waiter.acquire()))
    thread.start()
    time.sleep(1.5)
    assert got == []
    holder.release()
    thread.join(timeout=10)
    assert got == [True]
    waiter.release()


def test_an_interrupted_acquire_leaves_no_lock(table, faults, s3_env):
    """The lock object is stored, and the interrupt arrives before the answer is used."""
    provider = _provider(table)
    real = provider._set_etag

    def interrupted(etag):
        if etag is not None:
            raise KeyboardInterrupt
        real(etag)

    provider._set_etag = interrupted
    from datashard.table_lock import run_locked

    with pytest.raises(KeyboardInterrupt):
        run_locked(provider, lambda: pytest.fail("not reached"))
    assert keys_of(s3_env, table, LOCK) == set()


def test_a_lock_that_could_not_be_released_costs_no_lease(table, faults, s3_env):
    """Only the provider that failed to release the lock knows that nobody uses it."""
    faults.rule = lambda method, path: 503 if method == "DELETE" and LOCK in path else None
    table.append_records([{"id": 2}])
    assert faults.injected
    faults.rule = no_faults
    assert keys_of(s3_env, table, LOCK) == {LOCK}
    assert _provider(table)._try_acquire() is False
    started = time.monotonic()
    table.append_records([{"id": 3}])
    assert time.monotonic() - started < 15
    assert rows_of(table) == [1, 2, 3]
    assert keys_of(s3_env, table, LOCK) == set()


def test_a_lock_of_unknown_age_is_not_taken_over(table):
    holder = _provider(table)
    holder.acquire()
    waiter = _provider(table, lease_seconds=0)
    real = waiter._read_lock

    def without_date():
        content, answer = real()
        return content, {key: value for key, value in answer.items() if key != "LastModified"}

    time.sleep(2)
    waiter._read_lock = without_date
    assert waiter._try_acquire() is False
    assert holder.is_held()
    waiter._read_lock = real
    assert waiter._try_acquire() is True
    assert not holder.is_held()
    holder.release()
    waiter._may_hold = True
    waiter.release()


# ------------------------------------------------------------------ without conditional writes

@pytest.fixture
def polling_table(faults, s3_env, monkeypatch):
    monkeypatch.setenv("DATASHARD_S3_USE_CONDITIONAL_WRITES", "false")
    monkeypatch.setenv("DATASHARD_S3_ALLOW_UNSAFE_LOCK", "1")
    table = create_table(s3_env.table_name(), SCHEMA)
    table.append_records([{"id": 1}])
    assert isinstance(table.metadata_manager.lock_provider, S3PollingLockProvider)
    return table


@pytest.mark.parametrize("count", [1, 2, 4])
def test_a_polling_lock_that_cannot_be_read_back_costs_no_lease(polling_table, faults, count):
    written, left = [], [count]

    def rule(method, path):
        if LOCK not in path:
            return None
        if method == "PUT":
            written.append(path)
        elif method == "GET" and written and left[0]:
            left[0] -= 1
            return 503
        return None

    faults.rule = rule
    started = time.monotonic()
    polling_table.append_records([{"id": 2}])
    assert left == [0]
    assert time.monotonic() - started < 20
    assert rows_of(polling_table) == [1, 2]


@pytest.mark.parametrize("operation", ["append", "set_properties", "expire", "delete"])
def test_a_lagging_hint_does_not_block_a_polling_lock(polling_table, s3_env, operation):
    """A writer stopped between its version and the hint. The next commit moved the hint
    while it held the lock, released that lock, and then waited for its own lease."""
    polling_table.append_records([{"id": 2}])
    key = f"{polling_table.table_path}/metadata/version-hint.text"
    assert s3_env.client.get_object(Bucket=s3_env.bucket, Key=key)["Body"].read() == b"3"
    other = load_table(polling_table.table_path)
    s3_env.client.put_object(Bucket=s3_env.bucket, Key=key, Body=b"2")
    started = time.monotonic()
    if operation == "append":
        other.append_records([{"id": 3}])
    elif operation == "set_properties":
        other.set_properties({"a": "b"})
    elif operation == "expire":
        other.expire_snapshots(retain_last=1)
    else:
        with other.new_transaction() as tx:
            tx.delete_files([other._get_all_data_files()[0].file_path])
    assert time.monotonic() - started < 20
    assert s3_env.client.get_object(Bucket=s3_env.bucket, Key=key)["Body"].read() == b"4"
    assert len(rows_of(polling_table)) == {"append": 3, "delete": 1}.get(operation, 2)

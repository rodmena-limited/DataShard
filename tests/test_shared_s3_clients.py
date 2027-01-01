"""
Tables that use the same S3 endpoint and credentials share one client (#125).
"""
import gc
import logging
import signal
import threading

import pytest

from datashard import Schema, create_table, load_table

pytest.importorskip("botocore")

from datashard import s3_client  # noqa: E402
from datashard.s3_backend import S3StorageBackend  # noqa: E402
from datashard.storage_backend import create_storage_backend  # noqa: E402

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


def _backend(**changed):
    settings = {
        "endpoint_url": "https://s3.invalid", "access_key": "key", "secret_key": "secret",
        "region": "us-east-1", "use_conditional_writes": True, **changed,
    }
    return S3StorageBackend("bucket", **settings)


def test_tables_share_one_client(s3_env):
    first, second = (create_table(s3_env.table_name(), SCHEMA) for _ in range(2))
    assert first.storage.s3 is second.storage.s3
    assert load_table(first.table_path).storage.s3 is first.storage.s3
    first.append_records([{"id": 1}])
    second.append_records([{"id": 2}])
    assert [r["id"] for r in first.scan()] == [1]
    assert [r["id"] for r in second.scan()] == [2]


@pytest.mark.parametrize("changed", [
    {"endpoint_url": "https://other.invalid"}, {"region": "gra"}, {"access_key": "other"}, {"secret_key": "other"},
])
def test_other_settings_get_another_client(changed):
    first, other = _backend(), _backend(**changed)
    assert _backend().s3 is first.s3
    assert other.s3 is not first.s3


def test_a_table_uses_the_credentials_that_the_environment_holds_when_it_is_opened(monkeypatch):
    settings = {
        "STORAGE_TYPE": "s3", "S3_BUCKET": "bucket", "S3_ENDPOINT": "https://s3.invalid",
        "S3_ACCESS_KEY": "old", "S3_SECRET_KEY": "secret", "S3_USE_CONDITIONAL_WRITES": "true",
    }
    for name, value in settings.items():
        monkeypatch.setenv(f"DATASHARD_{name}", value)

    def key_of(backend):
        return backend.s3._request_signer._credentials.access_key

    before = create_storage_backend("t")
    monkeypatch.setenv("DATASHARD_S3_ACCESS_KEY", "new")
    after = create_storage_backend("t")
    assert (key_of(before), key_of(after)) == ("old", "new")


def test_credentials_of_the_default_chain_are_not_shared(monkeypatch):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "from-the-environment")
    first, second = _backend(access_key=None, secret_key=None), _backend(access_key=None, secret_key=None)
    assert first.s3 is not second.s3
    assert first.s3 is first.s3


def test_threads_that_open_tables_together_use_one_client():
    barrier, clients = threading.Barrier(8), []

    def open_one():
        barrier.wait()
        backend = _backend(access_key="threads")
        clients.append((backend.s3, backend))

    threads = [threading.Thread(target=open_one) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(clients) == 8
    assert len({id(client) for client, _ in clients}) == 1


def test_a_client_goes_away_with_its_last_table():
    backend = _backend(access_key="short-lived")
    assert backend.s3 is not None
    key = ("https://s3.invalid", "us-east-1", "short-lived", "secret")
    assert key in s3_client._shared._connections
    del backend
    gc.collect()
    assert key not in s3_client._shared._connections


def _delete_nothing(storage):
    missing = {"Key": storage._get_s3_key("data/none")}
    storage.s3.delete_objects(Bucket=storage.bucket, Delete={"Objects": [missing]})


def test_a_guard_concerns_only_the_deletes_of_its_thread(s3_env):
    table, other = (create_table(s3_env.table_name(), SCHEMA) for _ in range(2))
    asked = []
    with table.storage._guarded(lambda: asked.append(threading.current_thread().name)):
        thread = threading.Thread(target=_delete_nothing, args=(other.storage,), name="other")
        thread.start()
        thread.join(60)
        assert asked == []
        other.append_records([{"id": 1}])
        assert other.storage.delete_files(["data/none"])
        assert asked == []
        _delete_nothing(table.storage)
        assert asked == [threading.current_thread().name]
    _delete_nothing(table.storage)
    assert len(asked) == 1
    assert [r["id"] for r in other.scan()] == [1]


def _finishes(action, seconds=10):
    done = threading.Event()
    threading.Thread(target=lambda: (action(), done.set()), daemon=True).start()
    return done.wait(seconds)


@pytest.fixture
def own_registry(monkeypatch):
    """A test that hangs must not leave the lock of the real registry taken."""
    monkeypatch.setattr(s3_client, "_shared", s3_client._SharedConnections())


def test_a_log_handler_can_open_a_table_while_a_client_is_created(own_registry):
    """botocore logs at DEBUG while it creates a client."""

    class ToDatashard(logging.Handler):
        store = None
        busy = False

        def handle(self, _record):
            if self.busy or self.store is not None:
                return
            self.busy = True
            self.store = _backend(access_key="logs")
            assert self.store.s3 is not None
            self.busy = False

    handler, root = ToDatashard(), logging.getLogger()
    level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        assert _finishes(lambda: _backend(access_key="data").s3), "the thread waits for its own lock"
    finally:
        root.removeHandler(handler)
        root.setLevel(level)
    assert handler.store is not None


def test_a_signal_handler_can_open_a_table_while_a_client_is_created(own_registry, monkeypatch):
    real, opened = S3StorageBackend._new_client, []

    def interrupted(self):
        if self.access_key == "data":
            signal.raise_signal(signal.SIGUSR1)
        return real(self)

    class Hangs(Exception):
        pass

    def give_up(*_args):
        raise Hangs

    monkeypatch.setattr(S3StorageBackend, "_new_client", interrupted)
    before = signal.signal(signal.SIGUSR1, lambda *_args: opened.append(_backend(access_key="flush").s3))
    alarm = signal.signal(signal.SIGALRM, give_up)
    signal.alarm(10)
    try:
        assert _backend(access_key="data").s3 is not None
    except Hangs:
        pytest.fail("the signal handler waits for a lock that its own thread holds")
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGUSR1, before)
        signal.signal(signal.SIGALRM, alarm)
    assert len(opened) == 1


def test_a_client_that_takes_long_does_not_stop_other_tables(own_registry, monkeypatch):
    real, started, go_on = S3StorageBackend._new_client, threading.Event(), threading.Event()

    def slow(self):
        if self.access_key == "slow":
            started.set()
            go_on.wait(30)
        return real(self)

    monkeypatch.setattr(S3StorageBackend, "_new_client", slow)
    thread = threading.Thread(target=lambda: _backend(access_key="slow").s3, daemon=True)
    thread.start()
    try:
        assert started.wait(10)
        assert _finishes(lambda: _backend(access_key="other").s3)
    finally:
        go_on.set()
        thread.join(30)

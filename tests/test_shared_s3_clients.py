"""
Tables that use the same S3 endpoint and credentials share one client (#125).
"""
import gc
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


def test_threads_that_open_tables_together_create_one_client(monkeypatch):
    real, created = S3StorageBackend._new_client, []
    monkeypatch.setattr(
        S3StorageBackend, "_new_client", lambda self: (created.append(1), real(self))[1]
    )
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
    assert len(created) == 1
    assert len({id(client) for client, _ in clients}) == 1


def test_a_client_goes_away_with_its_last_table():
    backend = _backend(access_key="short-lived")
    assert backend.s3 is not None
    key = ("https://s3.invalid", "us-east-1", "short-lived", "secret")
    assert key in s3_client._shared._connections
    del backend
    gc.collect()
    assert key not in s3_client._shared._connections


def test_a_guard_concerns_only_the_requests_of_its_thread(s3_env):
    table, other = (create_table(s3_env.table_name(), SCHEMA) for _ in range(2))
    asked, done = [], threading.Event()

    def append():
        other.append_records([{"id": 1}])
        done.set()

    with table.storage._guarded(lambda: asked.append(threading.current_thread().name)):
        thread = threading.Thread(target=append, name="other")
        thread.start()
        assert done.wait(60)
        table.storage.exists("metadata/version-hint.text")
    thread.join()
    assert asked == [threading.current_thread().name]
    table.storage.exists("metadata/version-hint.text")
    assert len(asked) == 1

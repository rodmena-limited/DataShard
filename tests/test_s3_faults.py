"""
Commits, migrations and garbage collection on S3 when answers are lost, refused or late
(#107, #109, #113). The lock is in test_s3_lock_faults.py.
"""
import os
import shutil
import time

import pytest

from datashard import (
    AmbiguousCommitError,
    Schema,
    create_table,
    load_table,
    migrate_table,
)
from datashard.version_hint import LEGACY_HINT_PATH, MIGRATED_HINT_PATH

from .legacy_table import make_legacy_table
from .s3_fault_helpers import keys_of, no_faults, rows_of, times

pytest.importorskip("botocore")

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(faults, s3_env):
    table = create_table(s3_env.table_name(), SCHEMA)
    table.append_records([{"id": 1}])
    return table


# ------------------------------------------------------------------ the commit point

@pytest.mark.parametrize("count", [1, 2, 3])
def test_a_lost_answer_at_the_commit_point_is_a_commit(table, faults, count):
    faults.rule = times(count, "lose-answer", "PUT", r"/v3\.metadata\.json")
    table.append_records([{"id": 2}])
    assert faults.injected
    assert rows_of(table) == [1, 2]
    assert len(table.snapshots()) == 2


@pytest.mark.parametrize("count", [1, 3, 5])
def test_a_create_that_was_not_stored_is_sent_again(table, faults, count):
    faults.rule = times(count, 503, "PUT", r"/v3\.metadata\.json")
    table.append_records([{"id": 2}])
    assert len(faults.injected) == count
    assert rows_of(table) == [1, 2]


def test_a_create_that_keeps_failing_is_ambiguous_and_keeps_the_files(table, faults, s3_env):
    faults.rule = times(10**6, 503, "PUT", r"/v3\.metadata\.json")
    with pytest.raises(AmbiguousCommitError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert len(keys_of(s3_env, table, "data/")) == 2
    assert len(keys_of(s3_env, table, "metadata/inflight/")) > 0
    faults.rule = no_faults
    assert rows_of(table) == [1]


def test_a_version_that_cannot_be_read_back_is_ambiguous(table, faults):
    lose = times(1, "lose-answer", "PUT", r"/v3\.metadata\.json")
    faults.rule = lambda method, path: lose(method, path) or (
        503 if "v3.metadata.json" in path and method in ("GET", "PUT") else None
    )
    with pytest.raises(AmbiguousCommitError, match="cannot be read back") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    faults.rule = no_faults
    assert rows_of(table) == [1, 2]


def test_a_refused_create_with_other_bytes_is_retried(table, faults, s3_env):
    other = load_table(table.table_path)
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if not fired:
            fired.append(path)
            other.metadata_manager.lock_provider.acquire = lambda: True
            other.append_records([{"id": 9}])
        return real(path, content)

    table.storage.create_exclusive = create
    table.append_records([{"id": 2}])
    assert rows_of(table) == [1, 2, 9]


def test_a_permission_error_at_the_commit_point_is_not_a_commit(table, faults, s3_env):
    before = keys_of(s3_env, table, "data/")
    real = table.storage.create_exclusive

    def denied(path, content):
        from botocore.exceptions import ClientError

        raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")

    table.storage.create_exclusive = denied
    with pytest.raises(Exception, match="AccessDenied") as caught:
        table.append_records([{"id": 2}])
    table.storage.create_exclusive = real
    assert caught.value.commit_outcome == "not_committed"
    assert keys_of(s3_env, table, "data/") == before


def test_a_lost_answer_while_creating_a_table(faults, s3_env):
    faults.rule = times(3, "lose-answer", "PUT", r"/v1\.metadata\.json")
    table = create_table(s3_env.table_name(), SCHEMA)
    assert faults.injected and table.created
    table.append_records([{"id": 1}])
    assert rows_of(table) == [1]


# ------------------------------------------------------------------ migration

@pytest.mark.parametrize("count, fault", [(0, None), (1, "lose-answer"), (3, "lose-answer"), (3, 503)])
def test_a_migration_continues_when_its_own_version_is_stored(faults, s3_env, tmp_path, count, fault):
    local, ids = make_legacy_table(str(tmp_path))
    name = s3_env.table_name()
    shutil.rmtree(os.path.join(local, ".locks"))
    for directory, _, files in os.walk(local):
        for file in files:
            path = os.path.join(directory, file)
            with open(path, "rb") as f:
                key = f"{name}/{os.path.relpath(path, local)}"
                s3_env.client.put_object(Bucket=s3_env.bucket, Key=key, Body=f.read())
    faults.rule = times(count, fault, "PUT", r"/metadata/v\d+\.metadata\.json")
    assert migrate_table(name)["status"] == "migrated"
    assert len(faults.injected) == count
    table = load_table(name)
    assert sorted(r["id"] for r in table.scan()) == ids
    assert not table.storage.exists(LEGACY_HINT_PATH) and table.storage.exists(MIGRATED_HINT_PATH)
    assert migrate_table(name)["status"] == "already-migrated"


# ------------------------------------------------------------------ the probe

@pytest.mark.parametrize("answered", [0, 1, 2])
def test_a_probe_that_meets_an_outage_raises_and_is_asked_again(faults, s3_env, answered):
    """The probe sends one plain PUT and two conditional ones; `answered` of them succeed."""
    name, puts = s3_env.table_name(), []

    def rule(method, path):
        if method != "PUT" or ".cas-probe-" not in path:
            return None
        puts.append(path)
        return 503 if len(puts) > answered else None

    faults.rule = rule
    with pytest.raises(Exception) as caught:
        create_table(name, SCHEMA)
    assert "conditional writes (If-None-Match" not in str(caught.value)
    faults.rule = no_faults
    assert create_table(name, SCHEMA).storage.supports_cas


# ------------------------------------------------------------------ bulk deletes

def test_an_intent_stays_when_s3_does_not_answer_the_deletes(table, faults, s3_env):
    s3_env.client.put_object(Bucket=s3_env.bucket, Key=f"{table.table_path}/data/orphan.parquet", Body=b"x")
    time.sleep(1.1)

    def rule(method, path):
        if (method == "POST" and "delete" in path) or (method == "DELETE" and "/data/" in path):
            return 503
        return None

    faults.rule = rule
    stats = table.garbage_collect(grace_period_ms=0, allow_short_grace=True)
    assert stats["data_files"] == 0
    assert len(keys_of(s3_env, table, "metadata/gc-intents/")) == 1
    faults.rule = no_faults
    assert table.garbage_collect(grace_period_ms=0, allow_short_grace=True)["data_files"] == 1
    assert rows_of(table) == [1]


@pytest.mark.parametrize("fault, intents", [(None, 0), (503, 1), ("lose-answer", 1)])
def test_an_intent_stays_when_a_delete_had_to_be_repeated(table, faults, s3_env, fault, intents):
    """The first request can arrive late, when a job has used the name of the file again."""
    s3_env.client.put_object(Bucket=s3_env.bucket, Key=f"{table.table_path}/data/orphan.parquet", Body=b"x")
    time.sleep(1.1)
    faults.rule = times(1 if fault else 0, fault, "POST", "delete")
    assert table.garbage_collect(grace_period_ms=0, allow_short_grace=True)["data_files"] == 1
    assert len(faults.injected) == (1 if fault else 0)
    assert len(keys_of(s3_env, table, "metadata/gc-intents/")) == intents
    assert rows_of(table) == [1]


@pytest.mark.parametrize("hours, lost", [(0, False), (20, False), (25, True)])
def test_a_commit_after_the_host_was_paused(table, faults, s3_env, hours, lost):
    """Both clocks of the host stood still, and a collection on another host deleted the file
    after 24 hours. Only the answers of S3 show how much time has passed."""
    before = keys_of(s3_env, table, "data/")
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    if lost:
        (new,) = keys_of(s3_env, table, "data/") - before
        s3_env.client.delete_object(Bucket=s3_env.bucket, Key=f"{table.table_path}/{new}")
    faults.clock_offset = hours * 3600
    if lost:
        with pytest.raises(FileNotFoundError) as caught:
            tx.commit()
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1]
    else:
        assert tx.commit()
        assert rows_of(table) == [1, 2]


@pytest.mark.parametrize("answer", [None, 503])
def test_no_delete_is_sent_after_the_deletion_window(table, faults, s3_env, monkeypatch, answer):
    """The collector is suspended for eleven minutes before it sends the deletes, or between
    a delete that failed and the second try inside botocore."""
    s3_env.client.put_object(Bucket=s3_env.bucket, Key=f"{table.table_path}/data/orphan.parquet", Body=b"x")
    time.sleep(1.1)
    real_time, sent = time.time, []

    def suspend():
        monkeypatch.setattr("datashard.elapsed.time.time", lambda: real_time() + 660)

    def rule(method, path):
        if (method == "POST" and "delete" in path) or (method == "DELETE" and "/data/" in path):
            sent.append(path)
            suspend()
            return answer
        return None

    faults.rule = rule
    if answer is None:
        real = table.storage.delete_files
        monkeypatch.setattr(table.storage, "delete_files", lambda *a, **k: (suspend(), real(*a, **k))[1])
    stats = table.garbage_collect(grace_period_ms=0, allow_short_grace=True)
    assert stats["data_files"] == 0
    assert len(sent) == (0 if answer is None else 1)
    assert "data/orphan.parquet" in keys_of(s3_env, table, "data/")
    assert len(keys_of(s3_env, table, "metadata/gc-intents/")) == 1

    monkeypatch.setattr("datashard.elapsed.time.time", real_time)
    faults.rule = no_faults
    assert load_table(table.table_path).garbage_collect(
        grace_period_ms=0, allow_short_grace=True
    )["data_files"] == 1
    assert rows_of(table) == [1]

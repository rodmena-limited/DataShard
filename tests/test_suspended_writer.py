"""
A writer that is suspended for hours inside a commit, while other writers commit and garbage
collection runs (#107, #109).
"""
import errno
import glob
import os
import threading
import time

import pytest

from datashard import AmbiguousCommitError, Schema, create_table, gc_intents, load_table
from datashard.storage_clock import StorageClock

from .commit_helpers import NoLock, others_commit_and_collect, raise_on, rows_of, stall

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _suspend_until(monkeypatch, hours):
    """Let `hours` pass for this process, while its CLOCK_MONOTONIC stood still."""
    real = time.time
    monkeypatch.setattr("datashard.elapsed.time.time", lambda: real() + hours * 3600)


@pytest.mark.parametrize("kind", ["rows", "metadata"])
def test_a_stalled_writer_notices_that_fewer_versions_are_kept_now(table, monkeypatch, kind):
    """Version 3 is collected after two commits, because another writer has lowered the limit."""
    def meanwhile():
        load_table(table.table_path).set_properties({"write.metadata.previous-versions-max": "1"})
        others_commit_and_collect(table, 4)

    fired = stall(table, monkeypatch, meanwhile)
    if kind == "rows":
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2, 100, 101, 102, 103]
    else:
        with pytest.raises(AmbiguousCommitError):
            table.set_properties({"owner": "me"})
        assert rows_of(table) == [1, 100, 101, 102, 103]
    assert fired == ["metadata/v3.metadata.json"]


def _make_older(table, hours):
    for path in glob.glob(table.table_path + "/**", recursive=True):
        if os.path.isfile(path):
            then = os.path.getmtime(path) - hours * 3600
            os.utime(path, (then, then))


def _collect_after(table, hours):
    _make_older(table, hours)
    return load_table(table.table_path).garbage_collect()


@pytest.mark.parametrize("hours, collected", [(20, 0), (25, 1)])
def test_a_writer_that_was_suspended_before_the_create(table, monkeypatch, hours, collected):
    """Collectors ignore markers after 24 hours."""
    real, deleted = table.metadata_manager.encode_metadata, []

    def encode(metadata):
        if not deleted:
            deleted.append(_collect_after(table, hours)["data_files"])
            _suspend_until(monkeypatch, hours)
        return real(metadata)

    monkeypatch.setattr(table.metadata_manager, "encode_metadata", encode)
    if collected:
        with pytest.raises(FileNotFoundError) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1]
        assert not os.path.exists(table.table_path + "/metadata/v3.metadata.json")
    else:
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2]
    assert deleted == [collected]
    load_table(table.table_path).append_records([{"id": 3}])
    assert 3 in rows_of(table)


@pytest.mark.parametrize("hours, collected", [(20, 0), (25, 1)])
def test_a_writer_that_was_suspended_inside_the_create(table, monkeypatch, hours, collected):
    """The version is stored after its files were deleted: the next version takes it back."""
    real, deleted = table.storage.create_exclusive, []

    def create(path, content):
        if not deleted:
            deleted.append(_collect_after(table, hours)["data_files"])
            _suspend_until(monkeypatch, hours)
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    if collected:
        with pytest.raises(FileNotFoundError) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1]
        assert load_table(table.table_path).metadata_manager.refresh().last_sequence_number == 2
    else:
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2]
    assert deleted == [collected]
    load_table(table.table_path).append_records([{"id": 3}])
    assert 3 in rows_of(table)


def test_a_version_without_files_that_others_built_on_is_reported_as_unknown(table, monkeypatch):
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if not fired:
            fired.append(path)
            _collect_after(table, 25)
            _suspend_until(monkeypatch, 25)
        if path.endswith("v4.metadata.json"):
            raise OSError("injected")
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    with pytest.raises(AmbiguousCommitError, match="could not be reverted") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"


def test_an_unreadable_hint_after_a_stall(table, monkeypatch):
    """Others took version 3, and it was collected. The hint can be neither read nor written."""
    added = []

    def meanwhile():
        added.extend(others_commit_and_collect(table, 14))
        _suspend_until(monkeypatch, 2)
        for method in ("read_file", "write_file"):
            _break_hint(table, monkeypatch, method)

    fired = stall(table, monkeypatch, meanwhile)
    with pytest.raises(OSError, match="network is down") as caught:
        table.append_records([{"id": 2}])
    assert fired == ["metadata/v3.metadata.json"]
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, *added]
    assert not os.path.exists(table.table_path + "/metadata/v3.metadata.json")


def _break_hint(table, monkeypatch, method):
    real = getattr(table.storage, method)

    def call(path, *args):
        if path.endswith("version-hint.text"):
            raise OSError("network is down")
        return real(path, *args)

    monkeypatch.setattr(table.storage, method, call)


def test_an_interrupted_stalled_writer_does_not_claim_the_version_of_another(table, monkeypatch):
    """The interrupt arrives right after the create of a version that had been collected."""
    added = []
    stall(table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)))
    raise_on(table.storage, monkeypatch, "create_exclusive", lambda p: True, KeyboardInterrupt(), after=True)
    with pytest.raises(KeyboardInterrupt) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, *added]


@pytest.mark.parametrize("kind", ["rows", "metadata"])
def test_a_commit_that_others_built_on_is_recognised(table, monkeypatch, kind):
    """Twelve versions follow before this writer looks at the hint. The newest one names its
    snapshot, or its version and time in the metadata log."""
    others = 12 if kind == "rows" else 9
    real, fired = table.storage.create_exclusive, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real(path, content)
        if not fired:
            fired.append(path)
            other = load_table(table.table_path)
            for i in range(others):
                other.append_records([{"id": 100 + i}])
            _suspend_until(monkeypatch, 2)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    if kind == "rows":
        table.append_records([{"id": 2}])
        assert rows_of(table) == [1, 2, *range(100, 112)]
        assert len(load_table(table.table_path).snapshots()) == 14
    else:
        table.set_properties({"owner": "me"})
        assert load_table(table.table_path).metadata_manager.refresh().properties["owner"] == "me"


# ------------------------------------------------------------------ a version that was collected

def _after_the_create(table, monkeypatch, meanwhile, error=None, store=True):
    """Run `meanwhile` right after the create of this table's next version, then raise `error`."""
    table.metadata_manager.lock_provider = NoLock()
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if fired:
            return real(path, content)
        fired.append(path)
        if store:
            real(path, content)
        meanwhile()
        assert not os.path.exists(f"{table.table_path}/{path}")
        if error is not None:
            raise error

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    return fired


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, OSError])
@pytest.mark.parametrize("hours", [0, 2, 25])
def test_a_commit_whose_version_was_superseded_and_collected(table, monkeypatch, error, hours):
    """Others build on the version and collect it, and then the writer is interrupted. Its rows
    are in the table."""
    added = []

    def meanwhile():
        added.extend(others_commit_and_collect(table, 14))
        _suspend_until(monkeypatch, hours)

    _after_the_create(table, monkeypatch, meanwhile, error(errno.EIO, "injected"))
    if error is OSError:
        assert table.append_records([{"id": 2}]) is True
    else:
        with pytest.raises(error) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "committed"
    assert rows_of(table) == [1, 2, *added]
    load_table(table.table_path).garbage_collect()
    assert rows_of(table) == [1, 2, *added]


@pytest.mark.parametrize("error", [KeyboardInterrupt, OSError])
def test_a_collected_version_of_another_writer_is_not_claimed(table, monkeypatch, error):
    added = []
    _after_the_create(
        table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)),
        error(errno.EIO, "injected"), store=False,
    )
    if error is OSError:
        assert table.append_records([{"id": 2}]) is True
        assert rows_of(table) == [1, 2, *added]
    else:
        with pytest.raises(KeyboardInterrupt) as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "not_committed"
        assert rows_of(table) == [1, *added]


def test_a_collected_version_that_nothing_names_any_more_is_reported_as_unknown(table, monkeypatch):
    added = []
    _after_the_create(
        table, monkeypatch, lambda: added.extend(others_commit_and_collect(table, 14)), KeyboardInterrupt()
    )
    with pytest.raises(KeyboardInterrupt) as caught:
        table.set_properties({"owner": "me"})
    assert caught.value.commit_outcome == "unknown"
    assert rows_of(table) == [1, *added]
    assert load_table(table.table_path).metadata_manager.refresh().properties["owner"] == "me"


@pytest.mark.parametrize("snapshot", ["expired", "kept"])
def test_a_commit_whose_files_were_rewritten_and_collected(table, monkeypatch, snapshot):
    """Maintenance during the pause: a rewrite, an expiry and a collection. No row is missing."""
    real, collected = table.storage.create_exclusive, []
    table.metadata_manager.lock_provider = NoLock()

    def create(path, content):
        real(path, content)
        if not collected:
            other = load_table(table.table_path)
            other.rewrite_data_files(min_input_files=2)
            if snapshot == "expired":
                other.expire_snapshots(retain_last=1)
            collected.append(_collect_after(table, 30)["data_files"])
            _suspend_until(monkeypatch, 30)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    assert table.append_records([{"id": 2}]) is True
    assert collected == [2 if snapshot == "expired" else 0]
    assert rows_of(table) == [1, 2]


# ------------------------------------------------------------------ manifests that are being deleted

@pytest.mark.parametrize("moment", ["manifest list", "before the create", "inside the create"])
def test_a_writer_resumes_while_a_collector_deletes_its_manifests(table, monkeypatch, moment):
    """The writer was suspended for 25 hours. The collector has looked for the last time when
    the writer resumes."""
    monkeypatch.setattr(gc_intents, "WRITER_WAIT_SECONDS", 0.2)
    monkeypatch.setattr(gc_intents, "_POLL_SECONDS", 0.05)
    writer = load_table(table.table_path)
    paused, resumed, result = threading.Event(), threading.Event(), []
    owner, method = {
        "manifest list": (writer.storage, "write_file"),
        "before the create": (writer.metadata_manager, "encode_metadata"),
        "inside the create": (writer.storage, "create_exclusive"),
    }[moment]
    real = getattr(owner, method)

    def pausing(*args):
        if not paused.is_set() and (method != "write_file" or args[0].startswith("metadata/snap-")):
            paused.set()
            assert resumed.wait(60)
        return real(*args)

    monkeypatch.setattr(owner, method, pausing)

    def write():
        try:
            result.append(writer.append_records([{"id": 2}]))
        except Exception as e:  # noqa: BLE001 - checked below
            result.append(e)

    thread = threading.Thread(target=write)
    thread.start()
    assert paused.wait(60)
    collector = load_table(table.table_path)
    delete_files, seen = collector.storage.delete_files, []

    def delete_after_the_writer(paths, guard=None):
        if not seen and any(path.endswith(".avro") for path in paths):
            seen.extend(paths)
            resumed.set()
            thread.join(60)
        return delete_files(paths, guard=guard)

    monkeypatch.setattr(collector.storage, "delete_files", delete_after_the_writer)
    _make_older(table, 25)
    _suspend_until(monkeypatch, 25)
    collector.garbage_collect()
    resumed.set()
    thread.join(60)
    assert seen and result == [True]
    assert rows_of(table) == [1, 2]


# ------------------------------------------------------------------ a virtual machine that was paused

def _storage_runs_ahead(monkeypatch, hours):
    """The clocks of this host stood still for `hours`. Answers of the storage show its clock."""
    real = StorageClock.observe
    monkeypatch.setattr(
        StorageClock, "observe", lambda self, seen, *bounds: real(self, seen + hours * 3600, *bounds)
    )


@pytest.mark.parametrize("hours, collected", [(20, 0), (25, 1)])
@pytest.mark.parametrize("moment", ["open transaction", "inside the create"])
def test_a_writer_whose_host_was_paused(table, monkeypatch, moment, hours, collected):
    deleted = []

    def pause():
        deleted.append(_collect_after(table, hours)["data_files"])
        _storage_runs_ahead(monkeypatch, hours)

    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    if moment == "open transaction":
        pause()
    else:
        real = table.storage.create_exclusive

        def create(path, content):
            if not deleted:
                pause()
            return real(path, content)

        monkeypatch.setattr(table.storage, "create_exclusive", create)
    if collected:
        with pytest.raises(FileNotFoundError) as caught:
            tx.commit()
        assert caught.value.commit_outcome == "not_committed"
    else:
        assert tx.commit()
    assert deleted == [collected]
    monkeypatch.undo()
    assert rows_of(table) == ([1] if collected else [1, 2])


# ------------------------------------------------------------------ a version that is taken back

def _lose_a_data_file_in_the_create(table, monkeypatch, then=lambda: None):
    """The version is stored after its data file has been deleted. `then` runs before the writer
    looks at the table again."""
    table.metadata_manager.lock_provider = NoLock()
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if fired:
            return real(path, content)
        fired.append(path)
        known = {p.lstrip("/") for p in (f.file_path for f in load_table(table.table_path)._get_all_data_files())}
        for name in os.listdir(f"{table.table_path}/data"):
            if f"data/{name}" not in known:
                os.remove(f"{table.table_path}/data/{name}")
        _suspend_until(monkeypatch, 25)
        real(path, content)
        then()

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    return fired


def test_an_interrupt_after_the_version_was_taken_back(table, monkeypatch):
    _lose_a_data_file_in_the_create(table, monkeypatch)
    raise_on(table.metadata_manager, monkeypatch, "_advance_hint", lambda version: version == 4, KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1]
    assert os.path.exists(table.table_path + "/metadata/v4.metadata.json")


def test_a_lost_answer_while_the_version_is_taken_back(table, monkeypatch):
    _lose_a_data_file_in_the_create(table, monkeypatch)
    raise_on(
        table.storage, monkeypatch, "create_exclusive", lambda p: p.endswith("v4.metadata.json"),
        OSError("no answer"), after=True,
    )
    with pytest.raises(FileNotFoundError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1]


def test_a_change_of_the_properties_survives_when_the_version_before_it_is_taken_back(table, monkeypatch):
    _lose_a_data_file_in_the_create(
        table, monkeypatch, lambda: load_table(table.table_path).set_properties({"owner": "other"})
    )
    with pytest.raises(FileNotFoundError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1]
    metadata = load_table(table.table_path).metadata_manager.refresh()
    assert metadata.properties["owner"] == "other"
    assert [entry.snapshot_id for entry in metadata.snapshot_log] == [metadata.current_snapshot_id]
    load_table(table.table_path).append_records([{"id": 3}])
    assert rows_of(table) == [1, 3]


def test_rows_that_others_added_to_a_version_without_files_are_not_taken_back(table, monkeypatch):
    _lose_a_data_file_in_the_create(
        table, monkeypatch, lambda: load_table(table.table_path).append_records([{"id": 9}])
    )
    with pytest.raises(AmbiguousCommitError, match="other writers have built version 4 on it") as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert len(load_table(table.table_path).snapshots()) == 3


@pytest.mark.parametrize("files_of_the_base", ["present", "missing"])
def test_the_snapshot_before_it_was_expired_by_another_writer(table, monkeypatch, files_of_the_base):
    earlier = [f"{table.table_path}/{f.file_path.lstrip('/')}" for f in table._get_all_data_files()]

    def then():
        load_table(table.table_path).expire_snapshots(retain_last=1, compact_manifests=False)
        assert len(load_table(table.table_path).snapshots()) == 1
        if files_of_the_base == "missing":
            for path in earlier:
                os.remove(path)

    _lose_a_data_file_in_the_create(table, monkeypatch, then)
    if files_of_the_base == "missing":
        with pytest.raises(AmbiguousCommitError, match="the snapshot before it has expired") as caught:
            table.append_records([{"id": 2}])
        assert caught.value.commit_outcome == "unknown"
        return
    with pytest.raises(FileNotFoundError) as caught:
        table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1]
    load_table(table.table_path).append_records([{"id": 3}])
    load_table(table.table_path).garbage_collect()
    assert rows_of(table) == [1, 3]


@pytest.mark.parametrize("built_on", [True, False])
def test_other_changes_of_a_transaction_whose_rows_are_taken_back(table, monkeypatch, built_on):
    def then():
        if built_on:
            load_table(table.table_path).set_properties({"owner": "other"})

    _lose_a_data_file_in_the_create(table, monkeypatch, then)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    tx.set_properties({"load.day": "2027-01-01"})
    with pytest.raises(AmbiguousCommitError if built_on else FileNotFoundError) as caught:
        tx.commit()
    properties = load_table(table.table_path).metadata_manager.refresh().properties
    assert rows_of(table) == [1]
    assert ("load.day" in properties) is built_on
    assert caught.value.commit_outcome == ("unknown" if built_on else "not_committed")
    if built_on:
        assert "built on them: properties" in str(caught.value)
        assert properties["owner"] == "other"

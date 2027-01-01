"""
Publishing a version on local storage, and finding the newest one again (#112).
"""
import errno
import glob
import os
import stat
import threading
import time

import pytest

from datashard import (
    AmbiguousCommitError,
    Schema,
    create_table,
    disk_utils,
    load_table,
    local_backend,
    table as table_module,
)
from datashard.metadata_manager import TableExistsError
from datashard.storage_backend import CASConflictError

from .commit_helpers import NoLock

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _rows(table):
    return sorted(r["id"] for r in load_table(table.table_path).scan())


def _version(table, number):
    return f"{table.table_path}/metadata/v{number}.metadata.json"


def _hint(table):
    with open(f"{table.table_path}/metadata/version-hint.text") as f:
        return int(f.read())


def _set_hint(table, number):
    with open(f"{table.table_path}/metadata/version-hint.text", "w") as f:
        f.write(str(number))


def _age(path, seconds):
    then = time.time() - seconds
    os.utime(path, (then, then))


@pytest.fixture(params=[errno.EPERM, errno.EOPNOTSUPP, errno.ENOTSUP, errno.EINVAL])
def no_links(monkeypatch, request):
    def link(*_args, **_kwargs):
        raise OSError(request.param, os.strerror(request.param))

    monkeypatch.setattr(local_backend.os, "link", link)


# ------------------------------------------------------------------ without hard links

def test_commits_work_without_hard_links(table, no_links):
    table.append_records([{"id": 2}])
    assert _rows(table) == [1, 2]
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


def test_only_one_of_many_creators_wins_without_hard_links(table, no_links):
    results, start = [], threading.Barrier(8)

    def create(n):
        start.wait()
        try:
            table.storage.create_exclusive("metadata/v50.metadata.json", b"%d" % n)
            results.append(n)
        except CASConflictError:
            pass

    threads = [threading.Thread(target=create, args=(n,)) for n in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(results) == 1
    assert table.storage.read_file("metadata/v50.metadata.json") == b"%d" % results[0]


def test_a_full_disk_leaves_no_version_file(table, no_links, monkeypatch):
    def full(*_args):
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))

    real = os.replace
    monkeypatch.setattr(
        local_backend.os, "replace", lambda a, b: full() if b.endswith("v3.metadata.json") else real(a, b)
    )
    with pytest.raises(OSError, match="No space left"):
        table.append_records([{"id": 2}])
    assert not os.path.exists(_version(table, 3))
    monkeypatch.undo()
    table.append_records([{"id": 3}])
    assert _rows(table) == [1, 3]


def test_an_empty_version_file_is_not_a_version(table):
    open(_version(table, 3), "w").close()
    assert _rows(table) == [1]
    os.remove(f"{table.table_path}/metadata/version-hint.text")
    assert _rows(table) == [1]
    assert _hint(table) == 2


def test_a_hint_that_names_an_empty_version_is_ignored(table, no_links):
    """Clients of 0.11 move the hint to an empty version without reading it."""
    open(_version(table, 3), "w").close()
    _set_hint(table, 3)
    assert _rows(table) == [1]
    _age(_version(table, 3), 61)
    table.append_records([{"id": 2}])
    assert _rows(table) == [1, 2]
    assert os.path.getsize(_version(table, 3)) > 0


def test_an_empty_version_is_damage_on_a_filesystem_with_hard_links(table):
    """A version appears there complete or not at all."""
    table.append_records([{"id": 2}])
    content = open(_version(table, 3), "rb").read()
    open(_version(table, 3), "w").close()
    for path in glob.glob(f"{table.table_path}/**", recursive=True):
        if os.path.isfile(path):
            _age(path, 7200)
    for action in (
        lambda: load_table(table.table_path).scan(),
        lambda: table.append_records([{"id": 3}]),
        table.garbage_collect,
    ):
        with pytest.raises(ValueError, match="Expecting value"):
            action()
    with open(_version(table, 3), "wb") as f:
        f.write(content)
    assert _rows(table) == [1, 2]
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


def test_a_refused_link_to_a_file_of_another_user_does_not_hide_damage(table, monkeypatch):
    """Linux answers EPERM for such a link, and so do filesystems without hard links."""
    table.append_records([{"id": 2}])
    open(_version(table, 3), "w").close()
    real = os.link

    def link(source, target, **kwargs):
        if os.path.basename(source) == "v3.metadata.json":
            raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))
        return real(source, target, **kwargs)

    monkeypatch.setattr(local_backend.os, "link", link)
    with pytest.raises(ValueError, match="v3.metadata.json is damaged"):
        load_table(table.table_path).scan()
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


@pytest.mark.parametrize("content", [b"", b'{"format-version": 2, "table-u'])
def test_the_documented_repair_of_a_damaged_version(table, tmp_path, content):
    table.append_records([{"id": 2}])
    with open(_version(table, 3), "wb") as f:
        f.write(content)
    with pytest.raises(ValueError, match="v3.metadata.json is damaged"):
        load_table(table.table_path)
    os.rename(_version(table, 3), tmp_path / "v3.metadata.json.damaged")
    _set_hint(table, 2)
    assert load_table(table.table_path).verify()["ok"]
    assert _rows(table) == [1]
    load_table(table.table_path).append_records([{"id": 3}])
    assert _rows(table) == [1, 3]


def test_a_table_whose_creator_was_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(table_module, "CREATION_WAIT_SECONDS", 0.3)
    root = tmp_path / "new"
    (root / "metadata").mkdir(parents=True)
    first = root / "metadata" / "v1.metadata.json"
    first.touch()
    with pytest.raises(TableExistsError, match="has not finished"):
        create_table(str(root), SCHEMA)
    _age(first, 61)
    table = create_table(str(root), SCHEMA)
    table.append_records([{"id": 1}])
    assert _rows(table) == [1]


def test_a_creator_waits_for_the_metadata_of_another_one(tmp_path, monkeypatch):
    root = tmp_path / "new"
    donor = create_table(str(tmp_path / "donor"), SCHEMA)
    (root / "metadata").mkdir(parents=True)
    first = root / "metadata" / "v1.metadata.json"
    first.touch()

    def sleep(_seconds):
        first.write_bytes(open(_version(donor, 1), "rb").read())

    monkeypatch.setattr(table_module.time, "sleep", sleep)
    assert create_table(str(root), SCHEMA).created is False


@pytest.mark.parametrize("links", [True, False])
def test_a_version_has_the_time_of_its_commit(table, monkeypatch, links):
    """The writer stops for two hours between its temporary file and the version."""
    if not links:
        monkeypatch.setattr(local_backend.os, "link", _refuse_links)
    real = table.storage._write_temporary

    def write_and_stop(full_path, *args, **kwargs):
        temporary = real(full_path, *args, **kwargs)
        _age(temporary, 7200)
        return temporary

    monkeypatch.setattr(table.storage, "_write_temporary", write_and_stop)
    started = time.time()
    table.append_records([{"id": 2}])
    assert os.path.getmtime(_version(table, 2)) < started + 1
    assert os.path.getmtime(_version(table, 3)) >= started - 1


@pytest.mark.parametrize("links", [True, False])
def test_a_version_has_the_time_of_its_commit_after_a_pause_in_the_publication(table, monkeypatch, links):
    """The writer stops for two hours after it has set the time of its temporary file."""
    if not links:
        monkeypatch.setattr(local_backend.os, "link", _refuse_links)
    step = "link" if links else "replace"
    real, fired = getattr(os, step), []

    def stop_first(source, target):
        if target.endswith("v3.metadata.json"):
            fired.append(1)
            _age(source, 7200)
        return real(source, target)

    monkeypatch.setattr(local_backend.os, step, stop_first)
    started = time.time()
    table.append_records([{"id": 2}])
    assert fired == [1]
    assert os.path.getmtime(_version(table, 3)) >= started - 1


def test_a_filesystem_that_refuses_to_set_file_times(table, monkeypatch):
    def refuse(*_args, **_kwargs):
        raise PermissionError(errno.EPERM, os.strerror(errno.EPERM))

    monkeypatch.setattr(local_backend.os, "utime", refuse)
    assert table.append_records([{"id": 2}]) is True
    assert _rows(table) == [1, 2]


def _refuse_links(*_args, **_kwargs):
    raise OSError(errno.EOPNOTSUPP, os.strerror(errno.EOPNOTSUPP))


def test_an_abandoned_placeholder_is_replaced(table):
    open(_version(table, 3), "w").close()
    _age(_version(table, 3), 61)
    table.append_records([{"id": 2}])
    assert _rows(table) == [1, 2]


def test_a_young_placeholder_is_a_conflict(table):
    open(_version(table, 3), "w").close()
    with pytest.raises(CASConflictError):
        table.storage.create_exclusive("metadata/v3.metadata.json", b"{}")
    assert os.path.getsize(_version(table, 3)) == 0


def test_a_suspended_owner_of_a_placeholder_does_not_overwrite_its_successor(table, no_links, monkeypatch):
    """The table lock does not reach the other host. The owner stops between the empty file
    and its content for longer than a minute, and the other host commits the version."""
    real, fired = os.replace, []

    def replace(source, target):
        if target.endswith("v3.metadata.json") and not fired:
            fired.append(1)
            _age(target, 61)
            other = load_table(table.table_path)
            other.metadata_manager.lock_provider = NoLock()
            assert other.append_records([{"id": 9}])
            assert _rows(table) == [1, 9]
        return real(source, target)

    monkeypatch.setattr(local_backend.os, "replace", replace)
    assert table.append_records([{"id": 2}])
    assert fired and _rows(table) == [1, 2, 9]
    assert glob.glob(f"{table.table_path}/metadata/.tmp.*") == []


def test_a_placeholder_that_its_owner_fills_at_the_last_moment_is_left_alone(table, monkeypatch):
    open(_version(table, 3), "w").close()
    _age(_version(table, 3), 61)
    real = os.listdir

    def listdir(path):
        with open(_version(table, 3), "w") as f:
            f.write("owner")
        return real(path)

    monkeypatch.setattr(local_backend.os, "listdir", listdir)
    with pytest.raises(CASConflictError, match="filled by its committer"):
        table.storage.create_exclusive("metadata/v3.metadata.json", b"{}")
    with open(_version(table, 3)) as f:
        assert f.read() == "owner"


def test_a_version_with_content_is_never_replaced(table):
    _age(_version(table, 2), 3600)
    with pytest.raises(CASConflictError):
        table.storage.create_exclusive("metadata/v2.metadata.json", b"{}")
    assert _rows(table) == [1]


# ------------------------------------------------------------------ directories

def test_new_directories_are_synced_into_their_parents(tmp_path, monkeypatch):
    synced = []
    real = disk_utils.fsync_directory
    monkeypatch.setattr(disk_utils, "fsync_directory", lambda path: (synced.append(path), real(path))[1])
    disk_utils.make_directories(str(tmp_path / "a" / "b" / "c"))
    assert synced == [str(tmp_path), str(tmp_path / "a"), str(tmp_path / "a" / "b")]
    synced.clear()
    disk_utils.make_directories(str(tmp_path / "a" / "b"))
    assert synced == []


def test_create_table_syncs_each_directory_it_creates(tmp_path, monkeypatch):
    opened, synced = {}, set()
    real_open, real_fsync = os.open, os.fsync

    def opening(path, *args, **kwargs):
        fd = real_open(path, *args, **kwargs)
        opened[fd] = str(path)
        return fd

    monkeypatch.setattr(os, "open", opening)
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.add(opened.get(fd)), real_fsync(fd))[1])
    create_table(str(tmp_path / "a" / "b" / "t"), SCHEMA).append_records([{"id": 1}])
    parents = {str(tmp_path), str(tmp_path / "a"), str(tmp_path / "a" / "b"), str(tmp_path / "a" / "b" / "t")}
    assert parents <= synced


def _fail_directory_sync(monkeypatch, code, when=lambda: True):
    real = os.fsync

    def fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode) and when():
            raise OSError(code, os.strerror(code))
        return real(fd)

    monkeypatch.setattr(os, "fsync", fsync)


def test_a_commit_whose_directory_cannot_be_synced_is_reported_as_unknown(table, monkeypatch):
    with monkeypatch.context() as patched:
        _fail_directory_sync(patched, errno.EIO, when=lambda: os.path.exists(_version(table, 3)))
        with pytest.raises(AmbiguousCommitError, match="durable") as caught:
            table.append_records([{"id": 2}])
    assert caught.value.commit_outcome == "unknown"
    assert _rows(table) == [1, 2]


@pytest.mark.parametrize("error", [KeyboardInterrupt(), MemoryError()])
@pytest.mark.parametrize("second_sync_fails", [False, True])
def test_the_directory_is_synced_after_an_interrupt_before_the_sync(table, monkeypatch, error, second_sync_fails):
    real, calls = local_backend.fsync_directory, []

    def sync(path):
        if os.path.exists(_version(table, 3)):
            calls.append(path)
            if len(calls) == 1:
                raise error
            if second_sync_fails:
                raise OSError(errno.EIO, os.strerror(errno.EIO))
        real(path)

    outcome = "committed"
    with monkeypatch.context() as patched:
        patched.setattr(local_backend, "fsync_directory", sync)
        try:
            table.append_records([{"id": 2}])
        except (KeyboardInterrupt, AmbiguousCommitError) as e:
            outcome = e.commit_outcome
    assert calls[0] == calls[1] and calls[0].endswith("/metadata")
    assert outcome == ("unknown" if second_sync_fails else "committed")
    assert _rows(table) == [1, 2]


@pytest.mark.parametrize("code, rows", [(errno.EIO, [1]), (errno.EINVAL, [1, 2]), (errno.ENOTSUP, [1, 2])])
def test_an_error_while_a_directory_is_synced(table, monkeypatch, code, rows):
    """A disk error stops the append. A filesystem that cannot sync directories does not."""
    with monkeypatch.context() as patched:
        _fail_directory_sync(patched, code)
        if code == errno.EIO:
            with pytest.raises(OSError) as caught:
                table.append_records([{"id": 2}])
            assert caught.value.errno == errno.EIO
            assert caught.value.commit_outcome == "not_committed"
        else:
            table.append_records([{"id": 2}])
    assert _rows(table) == rows


# ------------------------------------------------------------------ the hint and readers

def test_a_reader_moves_a_lagging_hint_forward(table):
    table.append_records([{"id": 2}])
    _set_hint(table, 2)
    assert _rows(table) == [1, 2]
    assert _hint(table) == 3


def test_a_reader_leaves_the_hint_alone_while_a_writer_has_the_lock(table):
    table.append_records([{"id": 2}])
    _set_hint(table, 2)
    writer = load_table(table.table_path)
    _set_hint(table, 2)
    writer.metadata_manager.lock_provider.acquire()
    try:
        started = time.monotonic()
        assert _rows(table) == [1, 2]
        assert time.monotonic() - started < 2
        assert _hint(table) == 2
    finally:
        writer.metadata_manager.lock_provider.release()
    assert _rows(table) == [1, 2]
    assert _hint(table) == 3


def test_a_stalled_reader_does_not_move_the_hint_back(table, monkeypatch):
    """The reader stops between its look at the versions and its write of the hint."""
    table.append_records([{"id": 2}])
    _set_hint(table, 2)
    reader = load_table(table.table_path)
    _set_hint(table, 2)
    writer = load_table(table.table_path)
    _set_hint(table, 2)
    create_lock = reader.storage.create_lock
    stalls = []

    def lock_of_a_stalled_reader(*args, **kwargs):
        provider = create_lock(*args, **kwargs)
        real = provider.try_acquire

        def stalled():
            stalls.append(True)
            for i in range(14):
                writer.append_records([{"id": 10 + i}])
            return real()

        provider.try_acquire = stalled
        return provider

    monkeypatch.setattr(reader.storage, "create_lock", lock_of_a_stalled_reader)
    reader.metadata_manager.refresh()
    assert stalls == [True]
    assert _hint(table) == 17
    assert len(_rows(table)) == 16


def test_a_hint_that_names_a_collected_version_leads_to_the_newest(table):
    for i in range(14):
        table.append_records([{"id": 10 + i}])
    for path in glob.glob(f"{table.table_path}/metadata/v*.metadata.json"):
        _age(path, 7200)
    table.garbage_collect()
    _set_hint(table, 2)
    assert not os.path.exists(_version(table, 2))
    assert len(_rows(table)) == 15
    _set_hint(table, 2)
    load_table(table.table_path).append_records([{"id": 99}])
    assert len(_rows(table)) == 16


def test_a_missing_current_version_is_an_error(table):
    table.append_records([{"id": 2}])
    os.remove(_version(table, 3))
    with pytest.raises(FileNotFoundError, match="no newer version"):
        load_table(table.table_path).scan()
    with pytest.raises(FileNotFoundError, match="no newer version"):
        table.append_records([{"id": 3}])


def test_a_reader_without_write_permission_sees_the_newest_version(table, tmp_path):
    table.append_records([{"id": 2}])
    _set_hint(table, 2)
    reader = load_table(table.table_path)
    _set_hint(table, 2)
    directories = [table.table_path, f"{table.table_path}/metadata", f"{table.table_path}/.locks"]
    for directory in directories:
        os.chmod(directory, 0o555)
    os.chmod(f"{table.table_path}/.locks/metadata.lock", 0o444)
    try:
        if os.access(table.table_path, os.W_OK):
            pytest.skip("this user can write to a directory without write permission")
        assert sorted(r["id"] for r in reader.scan()) == [1, 2]
        assert _hint(table) == 2
    finally:
        os.chmod(f"{table.table_path}/.locks/metadata.lock", 0o666)
        for directory in directories:
            os.chmod(directory, 0o755)

"""
What the tests of commits share: faults at one storage call, and writers that stall.
"""
import glob
import os
import time

from datashard import load_table


def rows_of(table):
    fresh = load_table(table.table_path)
    assert fresh.verify(deep=True)["ok"]
    return sorted(r["id"] for r in fresh.scan())


def files_of(table):
    return {
        os.path.relpath(path, table.table_path)
        for path in glob.glob(table.table_path + "/**", recursive=True)
        if os.path.isfile(path) and ".locks" not in path
    }


def raise_on(storage, monkeypatch, method, matches, error, after=False):
    """Make one storage call raise, before or after it has done its work."""
    real, fired = getattr(storage, method), []

    def call(*args, **kwargs):
        if not fired and matches(args[0]):
            fired.append(args[0])
            if after:
                real(*args, **kwargs)
            raise error
        return real(*args, **kwargs)

    monkeypatch.setattr(storage, method, call)
    return fired


class NoLock:
    """Stands for a lease that ran out while its holder was suspended."""

    def acquire(self):
        return True

    def try_acquire(self):
        return True

    def is_held(self):
        return True

    def release(self):
        pass


def stall(table, monkeypatch, meanwhile):
    """Run `meanwhile` just before this table's next create of a version."""
    table.metadata_manager.lock_provider = NoLock()
    real, fired = table.storage.create_exclusive, []

    def create(path, content):
        if not fired:
            fired.append(path)
            meanwhile()
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    return fired


def others_commit_and_collect(table, commits):
    other = load_table(table.table_path)
    for i in range(commits):
        other.append_records([{"id": 100 + i}])
    old = time.time() - 7200
    for path in glob.glob(table.table_path + "/metadata/v*.metadata.json"):
        os.utime(path, (old, old))
    other.garbage_collect()
    return [100 + i for i in range(commits)]

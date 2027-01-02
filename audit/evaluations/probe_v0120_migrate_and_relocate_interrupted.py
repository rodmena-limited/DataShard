"""Claim (#114): a migration that was killed starts again in the next run and includes what old clients
have added since, a second history is reported, and garbage collection cannot delete the manifests
of a running relocation.

The table and the late commit were written by the released datashard 0.9.1. On 0.11.3 the
second run leaves the old hint in place, so 0.9 clients keep writing their own history, and a
collection during the relocation makes the table unreadable.
"""
import os
import shutil
import sys
import tempfile
import time

import _harness as H

H.local_env()
H.quiet_logs("CRITICAL")
sys.path.insert(0, H.ROOT)
from datashard import create_table, load_table, migrate_table  # noqa: E402
from tests.legacy_table import commit_with_the_old_client, make_legacy_table  # noqa: E402

OLD_HINT = "metadata.version-hint.text"


def killed_migration(path):
    """Run the migration in a child that dies when it retires the old hint."""
    pid = os.fork()
    if pid == 0:
        for name in ("remove", "unlink"):
            real = getattr(os, name)

            def dying(target, *args, real=real, **kwargs):
                if str(target).endswith(OLD_HINT):
                    os._exit(7)
                return real(target, *args, **kwargs)

            setattr(os, name, dying)
        migrate_table(path)
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    return os.waitstatus_to_exitcode(status)


def old_hint(path):
    return any(name == OLD_HINT for _, _, names in os.walk(path) for name in names)


def with_collection_at_the_commit(path, action):
    """Two hours pass and a collection runs just before the new metadata version appears."""
    real, fired = os.link, []

    def link(src, dst, **kwargs):
        if not fired and str(dst).endswith(".metadata.json"):
            fired.append(1)
            for name in os.listdir(os.path.join(path, "metadata")):
                if name.endswith(".avro"):
                    os.utime(os.path.join(path, "metadata", name), (time.time() - 7200,) * 2)
            load_table(path).garbage_collect()
        return real(src, dst, **kwargs)

    os.link = link
    try:
        return H.outcome_of(action), len(fired)
    finally:
        os.link = real


with tempfile.TemporaryDirectory() as root:
    path, ids = make_legacy_table(os.path.join(root, "a"))
    code = killed_migration(path)
    half = old_hint(path)
    again = H.outcome_of(lambda: migrate_table(path)["status"])
    H.report("the-second-run-retires-the-old-hint",
             code == 7 and half and again == "migrated" and not old_hint(path) and H.read_ids(path) == ids,
             f"first run exit {code}, old hint left {half}; second run {again}, old hint left {old_hint(path)}")

    path, ids = make_legacy_table(os.path.join(root, "b"))
    killed_migration(path)
    commit_with_the_old_client(path)
    again = H.outcome_of(lambda: migrate_table(path)["status"])
    seen = H.read_ids(path)
    H.report("rows-added-after-a-killed-migration-are-migrated",
             again == "migrated" and isinstance(seen, list) and len(seen) > len(ids) and set(ids) <= set(seen),
             f"second run {again}, {len(ids)} rows before, rows now {seen}")

    path, ids = make_legacy_table(os.path.join(root, "c"))
    first = H.outcome_of(lambda: migrate_table(path)["status"])
    commit_with_the_old_client(path)
    again = H.outcome_of(lambda: migrate_table(path)["status"])
    H.report("a-commit-of-an-old-client-after-the-migration-is-reported",
             first == "migrated" and again == "AmbiguousMetadataError" and H.read_ids(path) == ids,
             f"first run {first}, second run {again}")

    path = os.path.join(root, "before")
    table = create_table(path, H.simple_schema())
    for i in range(3):
        table.append_records([{"id": i, "name": "a", "value": 1.0}])
    moved = os.path.join(root, "after")
    shutil.move(path, moved)
    result, collections = with_collection_at_the_commit(moved, lambda: load_table(moved).relocate()["manifests"])
    seen = H.read_ids(moved)
    H.report("a-collection-during-the-relocation", result == 3 and collections == 1 and seen == [0, 1, 2],
             f"relocated {result} manifests, {collections} collection, rows {seen}")
H.finish()

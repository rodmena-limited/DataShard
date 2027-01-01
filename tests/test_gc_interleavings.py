"""
Garbage collection and writers that commit existing files, in every order (#109).

These tests run a real collection and a real transaction in turns that switch at storage
operations. Each of them has controls that leave out one step of the protocol and must lose
a file, which shows that the schedules reach the dangerous moments.
"""
import glob
import os
import random
import shutil
import time
from dataclasses import replace

import pytest

from datashard import (
    Schema,
    attempt_files,
    create_table,
    garbage_collector as gc_module,
    gc_intents,
    inflight_markers,
    load_table,
)
from datashard.elapsed import Stopwatch

from .interleave import Schedule, two_switches

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])
HOUR = 3600


@pytest.fixture(autouse=True)
def fast_disk(monkeypatch):
    monkeypatch.setattr(os, "fsync", lambda fd: None)


def _age(path, hours):
    then = time.time() - hours * HOUR
    os.utime(path, (then, then))


@pytest.fixture
def base(tmp_path):
    """A table with one row, and a valid parquet file that no snapshot names."""
    root = tmp_path / "base"
    table = create_table(str(root), SCHEMA)
    table.append_records([{"id": 1}])
    donor = create_table(str(tmp_path / "donor"), SCHEMA)
    donor.append_records([{"id": 2}])
    data_file = donor._get_all_data_files()[0]
    shutil.copy(str(tmp_path / "donor" / data_file.file_path.lstrip("/")), root / "data" / "old.parquet")
    _age(root / "data" / "old.parquet", 2)
    return root, replace(data_file, file_path="data/old.parquet")


def _rows(root):
    return sorted(r["id"] for r in load_table(str(root)).scan())


def _markers(root):
    return glob.glob(str(root / "metadata" / "inflight" / "*"))


def _append_old(root, data_file, schedule):
    table = schedule.watch(load_table(str(root)))

    def write():
        with table.new_transaction() as tx:
            tx.append_files([data_file])

    return write


def _commit_long_open(root, _data_file, schedule):
    table = schedule.watch(load_table(str(root)))
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    _age(str(root) + "/" + tx._written_files[0], 25)
    for marker in _markers(root):
        _age(marker, 25)
    tx._marked_paths = {path: Stopwatch(0.0, 0.0) for path in tx._marked_paths}
    return tx.commit


def _play(base, tmp_path, monkeypatch, writer, turns, collectors=1):
    root, data_file = base
    target = tmp_path / "play"
    shutil.copytree(root, target)
    try:
        names = [f"gc{n}" for n in range(collectors)]
        schedule = Schedule(turns, ["writer", *names])
        monkeypatch.setattr(gc_intents.time, "sleep", schedule.yield_turn)
        actors = {"writer": writer(target, data_file, schedule)}
        for name in names:
            actors[name] = schedule.watch(load_table(str(target))).garbage_collect
        results = schedule.run(**actors)
        try:
            rows = _rows(target)
        except Exception as e:  # noqa: BLE001
            rows = type(e).__name__
        return results, rows, _markers(target), schedule.trace
    finally:
        shutil.rmtree(target)


def _explore(base, tmp_path, monkeypatch, writer, schedules, collectors=1):
    """Returns (outcomes, losses) over `schedules`."""
    outcomes, losses = {}, []
    for turns in schedules:
        results, rows, markers, trace = _play(base, tmp_path, monkeypatch, writer, turns, collectors)
        for name, (kind, value) in results.items():
            if name != "writer":
                assert kind == "ok", (turns, value)
        kind, value = results["writer"]
        outcome = "committed" if kind == "ok" else type(value).__name__
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if rows != ([1, 2] if kind == "ok" else [1]):
            losses.append((turns, outcome, rows, trace))
        elif markers:
            losses.append((turns, outcome, "markers left", trace))
    return outcomes, losses


WRITERS = {"append-old-file": _append_old, "long-open-transaction": _commit_long_open}


def _operations(base, tmp_path, monkeypatch, writer):
    """How many storage operations the writer and the collector make when one follows the other."""
    counts = {"writer": 0, "gc0": 0}
    for first in counts:
        *_result, trace = _play(base, tmp_path, monkeypatch, writer, [(first, 10**6)])
        for actor in counts:
            counts[actor] = max(counts[actor], sum(name == actor for name, _operation in trace))
    return counts


def _all_schedules(base, tmp_path, monkeypatch, writer):
    steps = _operations(base, tmp_path, monkeypatch, writer)
    for first, second in (("writer", "gc0"), ("gc0", "writer")):
        yield from two_switches(first, second, steps[first], steps[second])


@pytest.mark.parametrize("writer", WRITERS)
def test_no_file_is_lost_in_any_interleaving(base, tmp_path, monkeypatch, writer):
    stride = int(os.environ.get("DATASHARD_TEST_STRIDE", "7"))
    schedules = list(_all_schedules(base, tmp_path, monkeypatch, WRITERS[writer]))
    outcomes, losses = _explore(base, tmp_path, monkeypatch, WRITERS[writer], schedules[::stride])
    print(f"{len(schedules[::stride])} of {len(schedules)} schedules: {outcomes}")
    assert losses == [], (len(losses), losses[0])
    assert outcomes.get("committed"), outcomes
    assert set(outcomes) <= {"committed", "FileNotFoundError", "GarbageCollectionConflict"}
    assert len(outcomes) > 1, f"the writer never met the collector: {outcomes}"


def _without_second_look(monkeypatch):
    monkeypatch.setattr(gc_module._Run, "look_again", lambda self: None)


def _without_reading_intents(monkeypatch):
    monkeypatch.setattr(inflight_markers, "wait_until_unannounced", lambda *a: None)


def _without_the_first_claim(monkeypatch):
    monkeypatch.setattr(inflight_markers._InflightMixin, "_claim_old_files", lambda self, paths: None)


def _with_the_old_marker_kept(monkeypatch):
    _without_the_first_claim(monkeypatch)
    monkeypatch.setattr(attempt_files.AttemptFiles, "need_protection", lambda self: False)


@pytest.mark.parametrize("writer, sabotage", [
    ("append-old-file", _without_second_look),
    ("append-old-file", _without_reading_intents),
    ("long-open-transaction", _without_second_look),
    ("long-open-transaction", _without_reading_intents),
    ("long-open-transaction", _with_the_old_marker_kept),
])
def test_leaving_out_a_step_loses_a_file(base, tmp_path, monkeypatch, writer, sabotage):
    sabotage(monkeypatch)
    schedules = list(_all_schedules(base, tmp_path, monkeypatch, WRITERS[writer]))
    for start in range(0, len(schedules), 50):
        _outcomes, losses = _explore(
            base, tmp_path, monkeypatch, WRITERS[writer], schedules[start : start + 50]
        )
        if losses:
            return
    pytest.fail("no schedule lost a file, so these schedules prove nothing")


def test_a_claim_right_before_the_commit_is_enough(base, tmp_path, monkeypatch):
    _without_the_first_claim(monkeypatch)
    schedules = list(_all_schedules(base, tmp_path, monkeypatch, _commit_long_open))
    outcomes, losses = _explore(base, tmp_path, monkeypatch, _commit_long_open, schedules[::7])
    assert losses == [], (len(losses), losses[0])
    assert outcomes.get("committed"), outcomes


@pytest.mark.parametrize("writer", WRITERS)
def test_no_file_is_lost_with_two_collections(base, tmp_path, monkeypatch, writer):
    rng = random.Random(7)
    schedules = [
        [(rng.choice(["writer", "gc0", "gc1"]), rng.randint(1, 9)) for _ in range(14)]
        for _ in range(int(os.environ.get("DATASHARD_TEST_RANDOM", "60")))
    ]
    outcomes, losses = _explore(base, tmp_path, monkeypatch, WRITERS[writer], schedules, collectors=2)
    print(f"{len(schedules)} schedules with two collections: {outcomes}")
    assert losses == [], (len(losses), losses[0])
    assert len(outcomes) > 1, outcomes

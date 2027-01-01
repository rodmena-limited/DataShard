"""
A transaction whose commit() is running refuses every other call, and its errors say what
happened to the rows (#107).
"""
import threading

import pytest

from datashard import Schema, create_table, load_table

from .commit_helpers import files_of, rows_of, stall

SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": True}])


@pytest.fixture
def table(tmp_path):
    table = create_table(str(tmp_path / "t"), SCHEMA)
    table.append_records([{"id": 1}])
    return table


def _during_the_commit(table, monkeypatch, moment, action):
    """Run `action` at one moment of the next commit and return its result or its error."""
    method, matches = moment
    real, results = getattr(table.storage, method), []

    def call(*args, **kwargs):
        answer = real(*args, **kwargs)
        if not results and matches(args[0]):
            try:
                results.append(action())
            except Exception as e:  # noqa: BLE001 - the test looks at it
                results.append(e)
        return answer

    monkeypatch.setattr(table.storage, method, call)
    return results


MOMENTS = [
    ("write_file", lambda p: p.endswith("-m0.avro")),
    ("write_file", lambda p: "snap-" in p),
    ("create_exclusive", lambda p: True),
    ("write_file", lambda p: p.endswith("version-hint.text")),
]


@pytest.mark.parametrize("moment", MOMENTS, ids=["manifest", "list", "create", "hint"])
@pytest.mark.parametrize("call", ["rollback", "commit", "append", "set_properties"])
@pytest.mark.parametrize("thread", [False, True], ids=["handler", "thread"])
def test_a_running_commit_refuses_other_calls(table, monkeypatch, moment, call, thread):
    """A signal handler that rolled the transaction back deleted its files, and commit() then
    reported success."""
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    actions = {
        "rollback": tx.rollback,
        "commit": tx.commit,
        "append": lambda: tx.append_data([{"id": 9}]),
        "set_properties": lambda: tx.set_properties({"a": "b"}),
    }
    action = actions[call]
    if thread:
        def action(inner=actions[call]):
            result = []

            def run():
                try:
                    result.append(inner())
                except Exception as e:  # noqa: BLE001
                    result.append(e)

            worker = threading.Thread(target=run)
            worker.start()
            worker.join(20)
            return result[0] if result else "blocked"

    results = _during_the_commit(table, monkeypatch, moment, action)
    assert tx.commit() is True
    assert [type(r) for r in results] == [RuntimeError], results
    assert "running" in str(results[0])
    assert rows_of(table) == [1, 2]


def test_a_rollback_between_two_attempts_is_refused(table, monkeypatch):
    stall(table, monkeypatch, lambda: load_table(table.table_path).append_records([{"id": 9}]))
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    refused = []

    def sleep(_seconds):
        with pytest.raises(RuntimeError, match="running"):
            tx.rollback()
        refused.append(1)

    monkeypatch.setattr("datashard.transaction.time.sleep", sleep)
    assert tx.commit()
    assert refused == [1]
    assert rows_of(table) == [1, 2, 9]


def test_a_handler_that_raises_what_rollback_raised_ends_the_commit(table, monkeypatch):
    before = files_of(table)
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    real, fired = table.storage.write_file, []

    def write(path, content):
        real(path, content)
        if "snap-" in path and not fired:
            fired.append(1)
            tx.rollback()

    monkeypatch.setattr(table.storage, "write_file", write)
    with pytest.raises(RuntimeError, match="running") as caught:
        tx.commit()
    assert caught.value.commit_outcome == "not_committed"
    assert files_of(table) == before
    assert not tx.is_active() and tx.rollback() is False


def test_a_transaction_can_be_rolled_back_or_used_again_after_a_commit(table):
    tx = table.new_transaction().begin()
    tx.append_data([{"id": 2}])
    assert tx.rollback() is True
    tx.begin()
    tx.append_data([{"id": 3}])
    assert tx.commit()
    tx.begin()
    assert tx.commit()
    assert rows_of(table) == [1, 3]


def test_an_error_after_the_commit_carries_the_outcome(table):
    with pytest.raises(KeyboardInterrupt) as caught:
        with table.new_transaction() as tx:
            tx.append_data([{"id": 2}])
            tx.commit()
            raise KeyboardInterrupt
    assert caught.value.commit_outcome == "committed"
    with pytest.raises(ValueError) as caught:
        with table.new_transaction() as tx:
            tx.append_data([{"id": 3}])
            raise ValueError("x")
    assert caught.value.commit_outcome == "not_committed"
    assert rows_of(table) == [1, 2]


def test_an_error_while_another_thread_commits_reports_an_unknown_outcome(table, monkeypatch):
    reached, go_on, results = threading.Event(), threading.Event(), []
    real = table.storage.create_exclusive

    def create(path, content):
        reached.set()
        go_on.wait(20)
        return real(path, content)

    monkeypatch.setattr(table.storage, "create_exclusive", create)
    with pytest.raises(ValueError, match="mine") as caught:
        with table.new_transaction() as tx:
            tx.append_data([{"id": 2}])
            worker = threading.Thread(target=lambda: results.append(tx.commit()))
            worker.start()
            reached.wait(20)
            raise ValueError("mine")
    assert caught.value.commit_outcome == "unknown"
    go_on.set()
    worker.join(20)
    assert results == [True]
    assert rows_of(table) == [1, 2]

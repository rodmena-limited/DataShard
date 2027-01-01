"""
The first append gives a table without a schema its schema. Data files name their columns by
field id, so a second schema must have the same ids as the first (#107).
"""
import pytest

from datashard import Schema, create_table, load_table


def _schema(*names, kind="long"):
    fields = [{"id": i, "name": n, "type": kind, "required": False} for i, n in enumerate(names, 1)]
    return Schema(schema_id=1, fields=fields)


@pytest.fixture
def path(tmp_path):
    create_table(str(tmp_path / "t"))
    return str(tmp_path / "t")


def _race(path, first, second):
    """Both transactions append before either commits."""
    transactions = []
    for schema, row in ((first, {"a": 1, "b": 1000}), (second, {"a": 2, "b": 2000})):
        tx = load_table(path).new_transaction().begin()
        tx.append_data([row], schema=schema)
        transactions.append(tx)
    assert transactions[0].commit()
    return transactions[1].commit()


def test_two_first_appends_with_the_same_schema_both_commit(path):
    assert _race(path, _schema("a", "b"), _schema("a", "b"))
    table = load_table(path)
    assert sorted(r["a"] for r in table.scan()) == [1, 2]
    assert table.scan(filter={"a": 2}) == [{"a": 2, "b": 2000}]


def test_two_first_appends_that_number_the_columns_differently(path):
    with pytest.raises(ValueError, match="different schema") as caught:
        _race(path, _schema("a", "b"), _schema("b", "a"))
    assert caught.value.commit_outcome == "not_committed"
    table = load_table(path)
    assert table.scan() == [{"a": 1, "b": 1000}]
    assert table.verify(deep=True)["ok"]


@pytest.mark.parametrize("second, row", [
    (_schema("b", "a"), {"a": 2, "b": 2000}),
    (_schema("c", kind="string"), {"c": "x"}),
])
def test_one_transaction_uses_one_schema(path, second, row):
    with pytest.raises(ValueError, match="Use one schema in the transaction"):
        with load_table(path).new_transaction() as tx:
            tx.append_data([{"a": 1, "b": 1000}], schema=_schema("a", "b"))
            tx.append_data([row], schema=second)
    assert load_table(path).scan() == []


def test_two_appends_with_one_schema_in_a_transaction(path):
    with load_table(path).new_transaction() as tx:
        tx.append_data([{"a": 1, "b": 1000}], schema=_schema("a", "b"))
        tx.append_data([{"a": 2, "b": 2000}], schema=_schema("a", "b"))
    table = load_table(path)
    assert table.scan(filter={"b": 2000}) == [{"a": 2, "b": 2000}]
    assert len(table.scan()) == 2

"""Regression tests for #105: a failed local write keeps nothing open and nothing on disk."""

import errno
import os
import re
from pathlib import Path

import pytest

from datashard import Schema, create_table
from datashard.transaction import Transaction

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = Schema(schema_id=1, fields=[{"id": 1, "name": "id", "type": "long", "required": False}])


@pytest.mark.parametrize("call", ["write", "fsync", "replace"])
@pytest.mark.parametrize("error", [OSError(errno.ENOSPC, "No space left on device"), KeyboardInterrupt()])
def test_a_failed_write_closes_its_descriptor_and_removes_its_file(tmp_path, monkeypatch, call, error):
    storage = create_table(str(tmp_path / "t"), SCHEMA).file_manager.storage
    opened, closed = [], []
    real_mkstemp, real_close = __import__("tempfile").mkstemp, os.close

    def mkstemp(*args, **kwargs):
        fd, path = real_mkstemp(*args, **kwargs)
        opened.append(fd)
        return fd, path

    def close(fd):
        closed.append(fd)
        real_close(fd)

    def failing(*args, **kwargs):
        raise error

    with monkeypatch.context() as fault:
        fault.setattr("tempfile.mkstemp", mkstemp)
        fault.setattr(os, "close", close)
        fault.setattr(os, call, failing)
        with pytest.raises(type(error)):
            storage.write_file("data/x.bin", b"abc")
    assert len(opened) == 1 and closed.count(opened[0]) == 1
    assert os.listdir(tmp_path / "t" / "data") == []


def test_a_write_still_replaces_the_file(tmp_path):
    storage = create_table(str(tmp_path / "t"), SCHEMA).file_manager.storage
    storage.write_file("data/x.bin", b"old")
    storage.write_file("data/x.bin", b"new")
    assert storage.read_file("data/x.bin") == b"new"
    assert os.listdir(tmp_path / "t" / "data") == ["x.bin"]


def _transaction_methods_named_in(text):
    return set(re.findall(r"\btx\.(\w+)\(", text))


@pytest.mark.parametrize("path", ["README.md", "docs", "src/datashard"])
def test_every_transaction_method_the_documentation_names_exists(path):
    target = ROOT / path
    files = [target] if target.is_file() else [p for p in target.rglob("*") if p.suffix in (".rst", ".md", ".py")]
    named = set().union(*(_transaction_methods_named_in(p.read_text()) for p in files))
    assert named, f"no transaction call found under {path}"
    assert sorted(m for m in named if not hasattr(Transaction, m)) == []

"""Offline tests for pkbrokers/scripts/db_writer.py."""
from unittest.mock import MagicMock

from pkbrokers.scripts import db_writer


def test_fails_without_key(monkeypatch):
    monkeypatch.delenv("PK_BACKUP_KEY", raising=False)
    assert db_writer.run(dbFactory=MagicMock()) == 1


def test_fails_without_token(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.delenv("CI_PAT", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    assert db_writer.run(dbFactory=MagicMock()) == 1


def test_drains_and_closes_as_writer(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = "/x/db"
    db.drainWriteQueue.return_value = 3
    assert db_writer.run(dbFactory=lambda: db) == 0
    db.drainWriteQueue.assert_called_once()
    db.close.assert_called_once()
    import os
    assert os.environ["PK_SQLITE_WRITER"] == "1" and os.environ["PK_DB_PROVIDER"] == "sqlite"


def test_fails_when_no_database_restored(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = None
    assert db_writer.run(dbFactory=lambda: db) == 1

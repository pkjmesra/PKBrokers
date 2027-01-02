"""Offline tests for pkbrokers/scripts/db_writer.py."""
from unittest.mock import MagicMock

import pytest

from pkbrokers.scripts import db_writer


def test_fails_without_key(monkeypatch):
    monkeypatch.delenv("PK_BACKUP_KEY", raising=False)
    assert db_writer.run(dbFactory=MagicMock()) == 1


def test_fails_without_token(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.delenv("CI_PAT", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    assert db_writer.run(dbFactory=MagicMock()) == 1


def _no_settlement(_db):
    """These tests cover the drain and publish only; payment settlement has its own tests."""
    return {}


@pytest.fixture(autouse=True)
def _restore_provider_env(monkeypatch):
    """db_writer.run() sets these process-wide; register them with monkeypatch so they never leak."""
    monkeypatch.setenv("PK_DB_PROVIDER", "")
    monkeypatch.setenv("PK_SQLITE_WRITER", "")
    monkeypatch.delenv("PK_DB_PROVIDER")
    monkeypatch.delenv("PK_SQLITE_WRITER")


def test_drains_and_closes_as_writer(monkeypatch, capsys):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = "/x/db"
    db.writeQueue.appliedTotal = 3
    assert db_writer.run(dbFactory=lambda: db, settler=_no_settlement) == 0
    db.drainWriteQueue.assert_called_once()
    db.close.assert_called_once()
    import os
    assert os.environ["PK_SQLITE_WRITER"] == "1" and os.environ["PK_DB_PROVIDER"] == "sqlite"
    assert "applied 3 queued statements in total" in capsys.readouterr().out


def test_log_total_includes_the_startup_drain(monkeypatch, capsys):
    """DBManager init drains before run(); the total must count that startup drain too."""
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = "/x/db"
    db.writeQueue.appliedTotal = 2  # 2 applied at startup, 0 by the final drain (already applied)
    assert db_writer.run(dbFactory=lambda: db, settler=_no_settlement) == 0
    assert "applied 2 queued statements in total" in capsys.readouterr().out


def test_fails_when_no_database_restored(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = None
    assert db_writer.run(dbFactory=lambda: db, settler=_no_settlement) == 1


def test_reports_failure_when_the_final_push_left_changes_unpublished(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = "/x/db"
    db.drainWriteQueue.return_value = 0
    db.sqliteSync._dirty = True
    assert db_writer.run(dbFactory=lambda: db, settler=_no_settlement) == 1

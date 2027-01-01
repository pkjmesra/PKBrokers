"""Offline tests: a changed/created daily data key must make PKScreener refresh the OTP PDFs (after publish)."""
import datetime
import sqlite3
from unittest.mock import MagicMock

import pytest

from pkbrokers.bot import keyChangeNotifier as kn
from pkbrokers.scripts import db_writer

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
NOW = datetime.datetime(2027, 1, 4, 10, 0, tzinfo=IST)


class _Db:
    """Just enough of DBManager for the notifier: an in-memory datakeys table."""
    def __init__(self, created_at=None):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute("CREATE TABLE datakeys (keyDate TEXT PRIMARY KEY, baseKey TEXT, paidKey TEXT, createdAt TEXT)")
        if created_at is not None:
            self.conn.execute("INSERT INTO datakeys VALUES ('2027-01-04','b','p',?)", (created_at,))

    def ensureDataKeysSchema(self):
        return True

    def execute_query(self, sql, params=()):
        return self.conn.execute(sql, params)


def test_recent_key_is_detected_and_old_or_missing_is_not():
    assert kn.keys_recently_changed(_Db((NOW - datetime.timedelta(minutes=5)).isoformat()), now=NOW)
    assert not kn.keys_recently_changed(_Db((NOW - datetime.timedelta(hours=3)).isoformat()), now=NOW)
    assert not kn.keys_recently_changed(_Db(None), now=NOW)                    # no key rows at all


def test_naive_timestamps_are_taken_as_ist():
    naive = (NOW - datetime.timedelta(minutes=3)).replace(tzinfo=None).isoformat()
    assert kn.latest_key_age_minutes(_Db(naive), now=NOW) == pytest.approx(3, abs=0.01)


def test_unreadable_database_means_no_notification_not_an_error():
    broken = MagicMock()
    broken.execute_query.side_effect = RuntimeError("db down")
    assert kn.latest_key_age_minutes(broken, now=NOW) is None


def test_dispatch_targets_the_refresh_workflow_with_the_refreshkeys_subtype():
    post = MagicMock(return_value=MagicMock(status_code=204))
    assert kn.notify_keys_changed("x", token="t0k", post=post) is True
    url = post.call_args.args[0]
    body = post.call_args.kwargs["json"]
    assert url.endswith("/repos/pkjmesra/PKScreener/actions/workflows/w18-workflow-sub-data.yml/dispatches")
    assert body["ref"] == "main" and body["inputs"]["subtype"] == "refreshkeys"
    assert post.call_args.kwargs["headers"]["Authorization"] == "Bearer t0k"


def test_dispatch_failures_never_raise(monkeypatch):
    monkeypatch.delenv("CI_PAT", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    no_call = MagicMock()
    assert kn.notify_keys_changed(post=no_call) is False and not no_call.called          # no token
    assert kn.notify_keys_changed(token="t", post=MagicMock(return_value=MagicMock(status_code=404))) is False
    assert kn.notify_keys_changed(token="t", post=MagicMock(side_effect=OSError("net"))) is False


# ---- db_writer: notify only when keys changed AND only after a successful publish ----
@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    monkeypatch.setenv("PK_DB_PROVIDER", ""); monkeypatch.setenv("PK_SQLITE_WRITER", "")
    monkeypatch.delenv("PK_DB_PROVIDER"); monkeypatch.delenv("PK_SQLITE_WRITER")


def _writer_db(events, dirty=False):
    db = MagicMock()
    db.sqlitePath = "/x/db"
    db.drainWriteQueue.return_value = 1
    db.close.side_effect = lambda: events.append("publish")
    db.sqliteSync = MagicMock(_dirty=dirty)
    return db


def test_writer_notifies_after_publish_when_keys_just_changed(monkeypatch):
    events = []
    monkeypatch.setattr(db_writer, "_keys_recently_changed", lambda db: True)
    monkeypatch.setattr(db_writer, "_notify_keys_changed", lambda: events.append("notify"))
    assert db_writer.run(dbFactory=lambda: _writer_db(events)) == 0
    assert events == ["publish", "notify"]          # never before the new key is published


def test_writer_does_not_notify_when_keys_are_unchanged(monkeypatch):
    events = []
    monkeypatch.setattr(db_writer, "_keys_recently_changed", lambda db: False)
    monkeypatch.setattr(db_writer, "_notify_keys_changed", lambda: events.append("notify"))
    assert db_writer.run(dbFactory=lambda: _writer_db(events)) == 0
    assert "notify" not in events


def test_writer_does_not_notify_when_the_publish_failed(monkeypatch):
    events = []
    monkeypatch.setattr(db_writer, "_keys_recently_changed", lambda db: True)
    monkeypatch.setattr(db_writer, "_notify_keys_changed", lambda: events.append("notify"))
    assert db_writer.run(dbFactory=lambda: _writer_db(events, dirty=True)) == 1
    assert "notify" not in events                   # PKScreener would read the OLD database


def test_a_notification_problem_never_fails_the_writer(monkeypatch):
    monkeypatch.setattr(db_writer, "_keys_recently_changed", lambda db: True)
    monkeypatch.setattr(kn, "notify_keys_changed", MagicMock(side_effect=RuntimeError("boom")))
    assert db_writer.run(dbFactory=lambda: _writer_db([])) == 0

"""Offline tests: every UPI payment is credited at most once, and every reuse is reported (in-memory SQLite, no network)."""
import sqlite3
from unittest.mock import MagicMock

import pytest

from pkbrokers.scripts import db_writer, payment_ledger as pl

NOW = "2027-01-02T10:00:00+00:00"


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    pl.ensureTables(c)
    yield c
    c.close()


def _claim(conn, utr, userId, amount=100, notified=0, status="open"):
    conn.execute("INSERT INTO paymentclaims(utr,userId,amount,claimedAt,status,notified) VALUES(?,?,?,?,?,?)",
                 (utr, userId, amount, NOW, status, notified))
    conn.commit()


def _statuses(conn):
    return [tuple(r) for r in conn.execute("SELECT utr, userId, status, notified FROM paymentclaims ORDER BY id")]


class Recorder:
    def __init__(self, fail_credit=False, fail_notify=False):
        self.credits, self.notices = [], []
        self.fail_credit, self.fail_notify = fail_credit, fail_notify

    def credit(self, userId, amount):
        if self.fail_credit:
            raise RuntimeError("subscription service down")
        self.credits.append((userId, amount))

    def notify(self, kind, info):
        if self.fail_notify:
            raise RuntimeError("telegram down")
        self.notices.append((kind, info["userId"], info["firstUserId"]))


def test_tables_are_created_once_and_detected(conn):
    assert pl.tablesReady(conn)
    pl.ensureTables(conn)  # idempotent
    bare = sqlite3.connect(":memory:")
    assert not pl.tablesReady(bare)


def test_first_claim_is_credited_once_and_the_winner_is_told(conn):
    _claim(conn, "123456789012", userId=1, amount=199)
    rec = Recorder()
    counts = pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.credits == [(1, 199.0)]
    assert counts["credited"] == 1
    assert rec.notices == [("credited", 1, 1)]
    assert conn.execute("SELECT userId FROM paymentledger WHERE utr='123456789012'").fetchone() == (1,)
    assert _statuses(conn) == [("123456789012", 1, "credited", 1)]


def test_a_second_account_with_the_same_utr_is_never_credited(conn):
    _claim(conn, "123456789012", userId=1, amount=199, notified=1, status="open")
    _claim(conn, "123456789012", userId=2, amount=199, notified=0)
    rec = Recorder()
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.credits == [(1, 199.0)]  # only the first claim was credited
    kinds = [k for k, *_ in rec.notices]
    assert "misuse" in kinds
    assert ("misuse", 2, 1) in rec.notices  # the misuser is told, with the first claimer as firstUserId
    assert _statuses(conn)[1] == ("123456789012", 2, "misuse", 1)


def test_a_reused_utr_already_in_the_ledger_is_not_credited_again_in_a_later_run(conn):
    conn.execute("INSERT INTO paymentledger VALUES('123456789012', 1, 199, ?)", (NOW,))
    conn.commit()
    _claim(conn, "123456789012", userId=2, amount=199)
    rec = Recorder()
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.credits == []
    assert rec.notices == [("misuse", 2, 1)]


def test_the_same_account_sending_the_same_utr_twice_is_a_duplicate_not_a_misuse(conn):
    _claim(conn, "123456789012", userId=1, amount=199)
    _claim(conn, "123456789012", userId=1, amount=199)
    rec = Recorder()
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.credits == [(1, 199.0)]
    assert ("duplicate", 1, 1) in rec.notices
    assert ("misuse", 1, 1) not in rec.notices


def test_each_notice_is_sent_once_even_when_settlement_runs_again(conn):
    _claim(conn, "123456789012", userId=1, amount=199)
    _claim(conn, "123456789012", userId=2, amount=199)
    rec = Recorder()
    pl.settle(conn, rec.credit, rec.notify, NOW)
    first = list(rec.notices)
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.notices == first
    assert rec.credits == [(1, 199.0)]


def test_a_failed_credit_leaves_the_claim_open_for_the_next_run(conn):
    _claim(conn, "123456789012", userId=1, amount=199)
    failing = Recorder(fail_credit=True)
    counts = pl.settle(conn, failing.credit, failing.notify, NOW)
    assert counts["failed"] == 1 and counts["credited"] == 0
    assert conn.execute("SELECT COUNT(*) FROM paymentledger").fetchone()[0] == 0
    assert _statuses(conn) == [("123456789012", 1, "open", 0)]
    later = Recorder()
    pl.settle(conn, later.credit, later.notify, NOW)
    assert later.credits == [(1, 199.0)]


def test_a_failed_notice_is_retried_and_does_not_repeat_the_credit(conn):
    _claim(conn, "123456789012", userId=1, amount=199)
    rec = Recorder(fail_notify=True)
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert _statuses(conn) == [("123456789012", 1, "credited", 0)]
    later = Recorder()
    pl.settle(conn, later.credit, later.notify, NOW)
    assert later.credits == []  # already credited: only the notice is sent now
    assert later.notices == [("credited", 1, 1)]


def test_a_claim_without_an_amount_is_closed_and_never_credited(conn):
    _claim(conn, "123456789012", userId=1, amount=0)
    rec = Recorder()
    counts = pl.settle(conn, rec.credit, rec.notify, NOW)
    assert rec.credits == [] and counts["invalid"] == 1
    assert _statuses(conn) == [("123456789012", 1, "invalid", 0)]


def test_different_utrs_are_settled_independently(conn):
    _claim(conn, "111111111111", userId=1, amount=99)
    _claim(conn, "222222222222", userId=2, amount=499)
    rec = Recorder()
    pl.settle(conn, rec.credit, rec.notify, NOW)
    assert sorted(rec.credits) == [(1, 99.0), (2, 499.0)]


def test_writer_notices_text_masks_the_utr_for_users_and_names_it_for_the_owner():
    sent = []
    send = lambda text, userID: sent.append((userID, text))
    info = {"utr": "123456789012", "userId": 2, "firstUserId": 1, "amount": 199}
    db_writer.send_payment_notice("misuse", info, send, ownerId=99)
    users = {uid: text for uid, text in sent}
    assert "not</b> credited" in users[2]
    assert "9012" in users[1] and "123456789012" not in users[1]
    assert "123456789012" in users[99]


def test_writer_run_reports_a_settlement_failure_and_fails_the_run(monkeypatch):
    monkeypatch.setenv("PK_BACKUP_KEY", "k")
    monkeypatch.setenv("CI_PAT", "t")
    db = MagicMock()
    db.sqlitePath = "/x/db"

    def boom(_db):
        raise RuntimeError("disk full")

    assert db_writer.run(dbFactory=lambda: db, settler=boom) == 1
    db.close.assert_not_called()

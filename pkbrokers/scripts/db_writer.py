"""Designated single writer of the GitHub-hosted encrypted SQLite database.

Applies the encrypted write queue left by every other job (``queue/*.enc`` on the
``actions-data-download`` branch), publishes a new database generation and removes the applied
queue files. Run it on a schedule with ``concurrency`` so only one instance runs at a time
(``w6-workflow-db-writer.yml``). Requires PK_BACKUP_KEY and a GitHub token (CI_PAT/GITHUB_TOKEN).
"""
import os
import sys


def run(dbFactory=None, settler=None) -> int:
    os.environ["PK_DB_PROVIDER"] = "sqlite"
    os.environ["PK_SQLITE_WRITER"] = "1"
    if not (os.environ.get("PK_BACKUP_KEY") or "").strip():
        print("ERROR: PK_BACKUP_KEY is not set", file=sys.stderr)
        return 1
    if not (os.environ.get("CI_PAT") or os.environ.get("GITHUB_TOKEN")):
        print("ERROR: CI_PAT/GITHUB_TOKEN is not set", file=sys.stderr)
        return 1
    if dbFactory is None:
        from PKDevTools.classes.DBManager import DBManager as dbFactory
    db = dbFactory()
    if not getattr(db, "sqlitePath", None):
        print("ERROR: SQLite provider was not initialised (no database could be restored)", file=sys.stderr)
        return 1
    db.drainWriteQueue()  # DBManager init already drained once; this catches late arrivals
    # Payments: credit every new UTR once and report every reuse (payment_ledger). Only the writer may do this,
    # because the writer is the single process that publishes, so claims are decided one at a time.
    try:
        counts = (settler or _settle_payments)(db)
        if counts:
            print(f"db_writer: payments {counts}")
    except Exception as e:
        print(f"ERROR: payment settlement failed, nothing new was credited: {e}", file=sys.stderr)
        return 1
    keys_changed = _keys_recently_changed(db)   # sampled now: the connection is closed by the publish below
    db.close()  # flushes the publish
    sync = getattr(db, "sqliteSync", None)
    if getattr(sync, "_dirty", False) is True:  # the push failed: never report success for unpublished data
        print("ERROR: the SQLite database still has unpublished changes after the push", file=sys.stderr)
        return 1
    # Total over the startup drain (in DBManager init) and the final drain above.
    applied = getattr(getattr(db, "writeQueue", None), "appliedTotal", 0)
    print(f"db_writer: applied {applied} queued statements in total (startup + final drain)")
    if keys_changed:
        # The new data key is published now: have PKScreener rebuild every still-valid OTP PDF (same OTP)
        # so console users can use it straight away. Best-effort: never fails the writer run.
        _notify_keys_changed()
    return 0


def _settle_payments(db) -> dict:
    """Credit the open UPI claims of the Telegram bot and send the owed notices (see payment_ledger)."""
    from datetime import datetime, timezone
    from pkbrokers.scripts import payment_ledger
    from PKDevTools.classes.UserSubscriptions import PKUserSusbscriptions
    from PKDevTools.classes.Environment import PKEnvironment
    from PKDevTools.classes.Telegram import send_message

    def credit(userId, amount):
        value = int(float(amount))
        if value <= 0:
            raise ValueError(f"amount {amount} is not creditable")
        PKUserSusbscriptions.updateSubscription(
            userID=int(userId),
            subscription=PKUserSusbscriptions.subscriptionModelFromValue(value),
            subValue=value,
        )

    def notify(kind, info):
        send_payment_notice(kind, info, send_message, PKEnvironment().chat_idADMIN)

    payment_ledger.ensureTables(db.conn)
    return payment_ledger.settle(db.conn, credit=credit, notify=notify,
                                 now=datetime.now(timezone.utc).isoformat())


def send_payment_notice(kind, info, send, ownerId) -> None:
    """One message per outcome. ``send(text, userID=...)`` is PKDevTools' Telegram sender. Raises on failure."""
    last4 = str(info.get("utr", ""))[-4:]
    if kind == "credited":
        send("✅ <b>Payment confirmed.</b> Your PKScreener subscription is active. Tap /otp to see your plan.",
             userID=info["userId"])
    elif kind == "duplicate":
        send("ℹ️ This payment was already credited to your account. Nothing was charged or credited twice.",
             userID=info["userId"])
    elif kind == "misuse":
        send("⚠️ This payment has already been used on another PKScreener account, so it was <b>not</b> credited. "
             "Each payment works only once. If this is a mistake, contact @ItsOnlyPK.", userID=info["userId"])
        if info.get("firstUserId") is not None:
            send(f"⚠️ Someone tried to use your payment (UTR ending {last4}) on another account. "
                 "It was blocked; your credit is not affected.", userID=info["firstUserId"])
        send(f"🚨 Payment reuse blocked. UTR {info.get('utr')}: claimed by {info['userId']}, "
             f"already credited to {info.get('firstUserId')}.", userID=ownerId)
    else:
        raise ValueError(f"unknown notice kind {kind}")


def _keys_recently_changed(db) -> bool:
    try:
        from pkbrokers.bot.keyChangeNotifier import keys_recently_changed
        return bool(keys_recently_changed(db))
    except Exception:
        return False


def _notify_keys_changed() -> None:
    try:
        from pkbrokers.bot.keyChangeNotifier import notify_keys_changed
        notify_keys_changed("(published by db_writer)")
    except Exception as e:  # pragma: no cover - notification must never break the writer
        print(f"db_writer: could not notify PKScreener of the key change: {e}")


if __name__ == "__main__":
    sys.exit(run())

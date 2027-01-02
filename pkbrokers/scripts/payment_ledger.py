"""
Credit each UPI payment at most once, and report every attempt to reuse one.

Two tables live in the same SQLite database as everything else:

* ``paymentclaims`` - append-only log of claims. The Telegram bot appends one row each time a user
  presents a UTR that the payment emails confirm. It has no UNIQUE constraint on purpose: two jobs can claim
  the same UTR at the same time, and both rows must be replicated without one failing the other's write-queue file.
* ``paymentledger`` - one row per UTR that has been credited. Only the single writer (``db_writer``) writes it.

``settle`` is the only place a credit is decided. It runs inside the writer, which is the only process that
publishes the database, so it processes claims one by one in order. The earliest open claim for a UTR wins and is
credited; every later claim is reported as ``misuse`` (another account) or ``duplicate`` (the same account again)
and is never credited. Nothing is credited twice because the ledger row is written right after the credit and
before the next claim is looked at.

Pure SQLite and callables only: the Telegram messages and the subscription credit are passed in, so this module
has no network access and its tests run offline against an in-memory database.
"""
import logging
from typing import Callable, Dict

logger = logging.getLogger(__name__)

STATUS_OPEN = "open"          # appended by the bot, not yet settled by the writer
STATUS_CREDITED = "credited"  # the winning claim: its UTR is in paymentledger
STATUS_MISUSE = "misuse"      # the UTR was already credited to, or claimed first by, another account
STATUS_DUPLICATE = "duplicate"  # the same account presented the same UTR again
STATUS_INVALID = "invalid"    # a claim with no usable amount: closed, never credited

DDL = (
    """CREATE TABLE IF NOT EXISTS paymentclaims(
           id INTEGER PRIMARY KEY AUTOINCREMENT, utr TEXT NOT NULL, userId INTEGER NOT NULL,
           amount REAL DEFAULT 0, claimedAt TEXT DEFAULT '', status TEXT DEFAULT 'open',
           notified INTEGER DEFAULT 0)""",
    "CREATE INDEX IF NOT EXISTS ix_paymentclaims_utr ON paymentclaims(utr)",
    """CREATE TABLE IF NOT EXISTS paymentledger(
           utr TEXT PRIMARY KEY, userId INTEGER NOT NULL, amount REAL DEFAULT 0, creditedAt TEXT DEFAULT '')""",
)


def ensureTables(conn) -> None:
    """Create the two tables if they are missing. Writer only: non-writer jobs must not change the schema."""
    for statement in DDL:
        conn.execute(statement)
    conn.commit()


def tablesReady(conn) -> bool:
    """True when both tables exist in this connection's copy of the database (used by the bot before claiming)."""
    names = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('paymentclaims','paymentledger')")}
    return names == {"paymentclaims", "paymentledger"}


def settle(conn, credit: Callable[[int, float], None], notify: Callable[[str, Dict], None], now: str) -> Dict[str, int]:
    """
    Decide every open claim and send the notices that are still owed. Returns counts per outcome.

    ``credit(userId, amount)`` must raise if the subscription could not be credited; that UTR then stays open and is
    retried by the next writer run. ``notify(kind, info)`` sends one message (kind: credited / misuse / duplicate,
    info: utr, userId, firstUserId, amount); a failure leaves the row unnotified so it is sent next time.
    """
    counts = {STATUS_CREDITED: 0, STATUS_MISUSE: 0, STATUS_DUPLICATE: 0, STATUS_INVALID: 0, "failed": 0}
    utrs = [r[0] for r in conn.execute(
        "SELECT DISTINCT utr FROM paymentclaims WHERE status=? ORDER BY utr", (STATUS_OPEN,))]
    for utr in utrs:
        claims = conn.execute(
            "SELECT id, userId, amount FROM paymentclaims WHERE utr=? AND status=? ORDER BY id",
            (utr, STATUS_OPEN)).fetchall()
        ledger = conn.execute("SELECT userId FROM paymentledger WHERE utr=?", (utr,)).fetchone()
        if ledger is not None:
            firstUserId = ledger[0]  # already credited in an earlier run: every open claim is a reuse
        elif claims:
            claimId, firstUserId, amount = claims[0]
            if not float(amount or 0) > 0:
                # A claim without an amount can never be credited: close it so it is not retried forever.
                conn.execute("UPDATE paymentclaims SET status=? WHERE id=?", (STATUS_INVALID, claimId))
                conn.commit()
                counts[STATUS_INVALID] += 1
                logger.error(f"Payment {utr}: claim {claimId} has no amount; not credited")
                continue
            try:
                credit(firstUserId, float(amount))
            except Exception as e:  # not credited: the claims stay open and the next writer run retries
                counts["failed"] += 1
                logger.error(f"Payment {utr}: credit to {firstUserId} failed, retried next run: {e}")
                continue
            # Ledger row right after the credit, before the next claim is looked at: a second claim can never
            # see "not credited yet" within the same run.
            conn.execute("INSERT INTO paymentledger(utr, userId, amount, creditedAt) VALUES(?,?,?,?)",
                         (utr, firstUserId, float(amount), now))
            conn.execute("UPDATE paymentclaims SET status=? WHERE id=?", (STATUS_CREDITED, claimId))
            conn.commit()
            counts[STATUS_CREDITED] += 1
            claims = claims[1:]
        else:
            continue
        for claimId, userId, _amount in claims:
            status = STATUS_DUPLICATE if userId == firstUserId else STATUS_MISUSE
            conn.execute("UPDATE paymentclaims SET status=? WHERE id=?", (status, claimId))
            counts[status] += 1
        conn.commit()

    _sendOwedNotices(conn, notify, counts)
    return counts


def _sendOwedNotices(conn, notify, counts) -> None:
    """Send each outcome notice once. A row is marked notified only after its message was sent."""
    rows = conn.execute(
        "SELECT c.id, c.utr, c.userId, c.amount, c.status, l.userId "
        "FROM paymentclaims c LEFT JOIN paymentledger l ON l.utr = c.utr "
        "WHERE c.notified=0 AND c.status IN (?,?,?) ORDER BY c.id",
        (STATUS_CREDITED, STATUS_MISUSE, STATUS_DUPLICATE)).fetchall()
    for claimId, utr, userId, amount, status, firstUserId in rows:
        info = {"utr": utr, "userId": userId, "firstUserId": firstUserId, "amount": amount}
        try:
            notify(status, info)
        except Exception as e:
            counts["failed"] += 1
            logger.error(f"Payment {utr}: '{status}' notice to {userId} not sent, retried next run: {e}")
            continue
        conn.execute("UPDATE paymentclaims SET notified=1 WHERE id=?", (claimId,))
        conn.commit()

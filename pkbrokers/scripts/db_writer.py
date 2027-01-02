"""Designated single writer of the GitHub-hosted encrypted SQLite database.

Applies the encrypted write queue left by every other job (``queue/*.enc`` on the
``actions-data-download`` branch), publishes a new database generation and removes the applied
queue files. Run it on a schedule with ``concurrency`` so only one instance runs at a time
(``w6-workflow-db-writer.yml``). Requires PK_BACKUP_KEY and a GitHub token (CI_PAT/GITHUB_TOKEN).
"""
import os
import sys


def run(dbFactory=None) -> int:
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

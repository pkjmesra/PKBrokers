"""One place that decides whether Turso may be touched at all.

``PK_DB_PROVIDER=sqlite`` means the encrypted SQLite file on the ``actions-data-download`` branch is the
primary database.  The tick/instrument/history writers historically chose Turso from ``DB_TYPE`` alone, so
they must defer to this switch: with SQLite primary nothing in PKBrokers may open a Turso connection.
"""
import os


def sqlite_primary() -> bool:
    """True when ``PK_DB_PROVIDER=sqlite`` (no Turso traffic of any kind)."""
    return str(os.environ.get("PK_DB_PROVIDER", "")).strip().lower() == "sqlite"


def force_local_if_sqlite(db_type):
    """Return ``"local"`` when SQLite is primary, otherwise ``db_type`` unchanged (``None`` passes through)."""
    return "local" if sqlite_primary() else db_type

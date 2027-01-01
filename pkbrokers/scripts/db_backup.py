"""Encrypted disaster-recovery backup/restore of the whole Turso database.

The database is exported (every table, schema + indexes) into ONE SQLite file, compressed and
encrypted with AES-256-GCM using ``PK_BACKUP_KEY`` (a random 256-bit key, base64url).  The
encrypted file is meant to live on the ``actions-data-download`` branch, which is public:
without the key the file is useless.

* ``backup``  - Turso -> ``pkscreener_data.db.enc`` + ``pkscreener_data.manifest.json``.
                Nothing is written if the data did not change (logical digest), so the git
                history only grows when the data does.
* ``restore`` - ``.enc`` -> a plain SQLite file usable with ``PK_DB_PROVIDER=sqlite``
                (``PK_SQLITE_PATH``).  Row counts/digest are checked against the manifest.
* ``verify``  - same as restore into a temp file, then discard.

Read cost against Turso is bounded: each table is read in pages and the export aborts as soon as
one table exceeds ``--max-rows-per-table`` (so a refilled bulk table can never burn the free
read quota nor bloat git).  Only the standard library + PKDevTools.PKDataCrypto are needed.
"""
import argparse
import base64
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import zlib
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple

BACKUP_AAD = b"pkscreener-db-backup:v1"
ENC_NAME = "pkscreener_data.db.enc"
MANIFEST_NAME = "pkscreener_data.manifest.json"
DEFAULT_MAX_ROWS_PER_TABLE = 100_000
DEFAULT_MAX_TOTAL_ROWS = 300_000
PAGE_SIZE = 1000


class BackupError(RuntimeError):
    """Raised for any condition that must fail the backup/restore loudly."""


# ----------------------------------------------------------------------------- Turso (HTTPS)
def _decode_cell(cell: dict):
    t = cell.get("type")
    v = cell.get("value")
    if t == "null" or v is None:
        return None
    if t == "integer":
        return int(v)
    if t == "float":
        return float(v)
    if t == "blob":
        return base64.b64decode(v + "=" * (-len(v) % 4))
    return v


class TursoHTTP:
    """Minimal read client for Turso's ``/v2/pipeline`` endpoint (no libsql needed)."""

    def __init__(self, url: str, token: str, session=None, timeout: int = 60):
        if not url or not token:
            raise BackupError("TDU/TAT credentials are required")
        self.endpoint = url.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        self.timeout = timeout
        if session is None:
            import requests

            session = requests
        self.session = session

    def query(self, sql: str, args: Optional[list] = None) -> Tuple[List[str], List[list]]:
        stmt: dict = {"sql": sql}
        if args:
            stmt["args"] = [
                {"type": "integer", "value": str(a)} if isinstance(a, int) else {"type": "text", "value": str(a)}
                for a in args
            ]
        resp = self.session.post(
            self.endpoint,
            json={"requests": [{"type": "execute", "stmt": stmt}, {"type": "close"}]},
            headers=self.headers,
            timeout=self.timeout,
        )
        if resp.status_code != 200:
            raise BackupError(f"Turso HTTP {resp.status_code} for: {sql[:60]}")
        first = resp.json()["results"][0]
        if first.get("type") != "ok":
            raise BackupError(f"Turso error for '{sql[:60]}': {str(first)[:200]}")
        result = first["response"]["result"]
        cols = [c.get("name") for c in result.get("cols", [])]
        rows = [[_decode_cell(c) for c in row] for row in result.get("rows", [])]
        return cols, rows


# ----------------------------------------------------------------------------- export
def export_to_sqlite(
    client,
    out_path: str,
    max_rows_per_table: int = DEFAULT_MAX_ROWS_PER_TABLE,
    max_total_rows: int = DEFAULT_MAX_TOTAL_ROWS,
    page_size: int = PAGE_SIZE,
) -> Dict[str, int]:
    """Copy every user table (schema, indexes, rows) from ``client`` into a SQLite file.

    Returns ``{table: row_count}``.  Raises :class:`BackupError` when a size guard trips.
    """
    _, objects = client.query(
        "SELECT type, name, tbl_name, sql FROM sqlite_master "
        "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type DESC, name"
    )
    tables = [o for o in objects if o[0] == "table"]
    others = [o for o in objects if o[0] in ("index", "trigger", "view")]
    if not tables:
        raise BackupError("Source database has no tables; refusing to write an empty backup")

    if os.path.exists(out_path):
        os.remove(out_path)
    dst = sqlite3.connect(out_path)
    counts: Dict[str, int] = {}
    total = 0
    try:
        for _, name, _, ddl in tables:
            dst.execute(ddl)
            rows_seen = 0
            last_rowid = None
            while True:
                if last_rowid is None:
                    cols, rows = client.query(
                        f'SELECT rowid AS "__rid", * FROM "{name}" ORDER BY rowid LIMIT {page_size}'
                    )
                else:
                    cols, rows = client.query(
                        f'SELECT rowid AS "__rid", * FROM "{name}" WHERE rowid > ? ORDER BY rowid LIMIT {page_size}',
                        [last_rowid],
                    )
                if not rows:
                    break
                rows_seen += len(rows)
                total += len(rows)
                if rows_seen > max_rows_per_table:
                    raise BackupError(
                        f"Table '{name}' exceeds {max_rows_per_table} rows - refusing to back it up. "
                        "A bulk table was probably refilled (DB_TYPE=turso?). Truncate it or raise the limit."
                    )
                if total > max_total_rows:
                    raise BackupError(f"Total rows exceed {max_total_rows}; refusing to continue")
                data_cols = cols[1:]
                placeholders = ",".join("?" for _ in data_cols)
                col_list = ",".join(f'"{c}"' for c in data_cols)
                dst.executemany(
                    f'INSERT INTO "{name}" ({col_list}) VALUES ({placeholders})',
                    [tuple(r[1:]) for r in rows],
                )
                last_rowid = rows[-1][0]
                if len(rows) < page_size:
                    break
            counts[name] = rows_seen
        for _, _, _, ddl in others:
            dst.execute(ddl)
        dst.commit()
    finally:
        dst.close()
    return counts


def logical_digest(db_path: str) -> str:
    """Order-stable digest of a database's schema and rows (independent of SQLite file bytes)."""
    h = hashlib.sha256()
    con = sqlite3.connect(db_path)
    try:
        names = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        for name in names:
            h.update(f"T:{name}\n".encode())
            for row in con.execute(f'SELECT * FROM "{name}" ORDER BY rowid'):
                h.update(json.dumps(row, default=lambda b: base64.b64encode(b).decode(), ensure_ascii=True)
                         .encode())
                h.update(b"\n")
    finally:
        con.close()
    return h.hexdigest()


def table_counts(db_path: str) -> Dict[str, int]:
    con = sqlite3.connect(db_path)
    try:
        names = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {n: con.execute(f'SELECT count(*) FROM "{n}"').fetchone()[0] for n in names}
    finally:
        con.close()


# ----------------------------------------------------------------------------- crypto helpers
def _crypto():
    from PKDevTools.classes.PKDataCrypto import PKDataCrypto

    return PKDataCrypto


def encrypt_file(src_db: str, key_b64: str) -> bytes:
    with open(src_db, "rb") as f:
        raw = f.read()
    return _crypto().encryptBytes(zlib.compress(raw, 9), key_b64, aad=BACKUP_AAD)


def decrypt_blob(blob: bytes, key_b64: str) -> bytes:
    try:
        return zlib.decompress(_crypto().decryptBytes(blob, key_b64, aad=BACKUP_AAD))
    except ValueError as exc:
        raise BackupError(f"Cannot decrypt backup (wrong PK_BACKUP_KEY or corrupted file): {exc}") from exc


def _require_key(key: Optional[str]) -> str:
    if not key:
        raise BackupError("PK_BACKUP_KEY is not set")
    return key.strip()


# ----------------------------------------------------------------------------- backup / restore
def _atomic_write(path: str, data: bytes) -> None:
    tmp = f"{path}.tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def run_backup(client, out_dir: str, key: str, max_rows_per_table: int = DEFAULT_MAX_ROWS_PER_TABLE,
               max_total_rows: int = DEFAULT_MAX_TOTAL_ROWS, now: Optional[datetime] = None) -> dict:
    """Export + encrypt.  Returns ``{"changed": bool, "manifest": {...}}``; writes only when changed."""
    key = _require_key(key)
    os.makedirs(out_dir, exist_ok=True)
    with tempfile.TemporaryDirectory() as work:
        snap = os.path.join(work, "snapshot.db")
        counts = export_to_sqlite(client, snap, max_rows_per_table, max_total_rows)
        digest = logical_digest(snap)
        manifest_path = os.path.join(out_dir, MANIFEST_NAME)
        enc_path = os.path.join(out_dir, ENC_NAME)
        if os.path.exists(manifest_path) and os.path.exists(enc_path):
            try:
                with open(manifest_path, encoding="utf-8") as f:
                    previous = json.load(f)
                if previous.get("digest") == digest:
                    return {"changed": False, "manifest": previous}
            except (OSError, ValueError):
                pass
        blob = encrypt_file(snap, key)
        manifest = {
            "version": 1,
            "created_at": (now or datetime.now(timezone.utc)).isoformat(),
            "digest": digest,
            "tables": counts,
            "enc_file": ENC_NAME,
            "enc_sha256": hashlib.sha256(blob).hexdigest(),
            "enc_bytes": len(blob),
        }
        _atomic_write(enc_path, blob)
        _atomic_write(manifest_path, json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8"))
    return {"changed": True, "manifest": manifest}


def run_restore(src_dir: str, out_db: str, key: str) -> dict:
    """Decrypt ``src_dir/pkscreener_data.db.enc`` to ``out_db`` and verify it against the manifest."""
    key = _require_key(key)
    with open(os.path.join(src_dir, MANIFEST_NAME), encoding="utf-8") as f:
        manifest = json.load(f)
    with open(os.path.join(src_dir, manifest.get("enc_file", ENC_NAME)), "rb") as f:
        blob = f.read()
    if hashlib.sha256(blob).hexdigest() != manifest.get("enc_sha256"):
        raise BackupError("Backup file checksum does not match its manifest")
    raw = decrypt_blob(blob, key)
    os.makedirs(os.path.dirname(os.path.abspath(out_db)), exist_ok=True)
    tmp = f"{out_db}.restore"
    _atomic_write(tmp, raw)
    try:
        if logical_digest(tmp) != manifest["digest"] or table_counts(tmp) != manifest["tables"]:
            raise BackupError("Restored database does not match the manifest digest/row counts")
    except BackupError:
        os.remove(tmp)
        raise
    except Exception as exc:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise BackupError(f"Restored file is not a valid database: {exc}") from exc
    os.replace(tmp, out_db)
    return manifest


# ----------------------------------------------------------------------------- CLI
def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip().strip("'\"")


def main(argv: Optional[List[str]] = None, client_factory: Callable = None) -> int:
    p = argparse.ArgumentParser(description="Encrypted Turso disaster-recovery backup")
    p.add_argument("--mode", required=True, choices=["backup", "restore", "verify"])
    p.add_argument("--dir", required=True, help="Directory holding/receiving the .enc + manifest files")
    p.add_argument("--out", help="restore: output SQLite path (e.g. $PK_SQLITE_PATH)")
    p.add_argument("--max-rows-per-table", type=int, default=DEFAULT_MAX_ROWS_PER_TABLE)
    p.add_argument("--max-total-rows", type=int, default=DEFAULT_MAX_TOTAL_ROWS)
    a = p.parse_args(argv)
    try:
        if a.mode == "backup":
            client = (client_factory or (lambda: TursoHTTP(_env("TDU"), _env("TAT"))))()
            res = run_backup(client, a.dir, _env("PK_BACKUP_KEY"), a.max_rows_per_table, a.max_total_rows)
            state = "CHANGED" if res["changed"] else "UNCHANGED"
            print(f"backup {state}: tables={res['manifest']['tables']}")
            if os.environ.get("GITHUB_OUTPUT"):
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
                    f.write(f"changed={'true' if res['changed'] else 'false'}\n")
        elif a.mode == "restore":
            if not a.out:
                raise BackupError("--out is required for restore")
            m = run_restore(a.dir, a.out, _env("PK_BACKUP_KEY"))
            print(f"restored {a.out}: tables={m['tables']}")
        else:
            with tempfile.TemporaryDirectory() as work:
                m = run_restore(a.dir, os.path.join(work, "verify.db"), _env("PK_BACKUP_KEY"))
            print(f"verify OK: tables={m['tables']} created_at={m['created_at']}")
    except BackupError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

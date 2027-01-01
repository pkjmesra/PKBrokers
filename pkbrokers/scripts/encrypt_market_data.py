"""Encrypt/decrypt PKBrokers market data artifacts (Base T-1 + Paid T Delta + DB zip).

Uses PKDevTools.classes.PKDataCrypto (AES-256-GCM) and PKDevTools.classes.DBManager
(`datakeys` table) so PKBrokers and PKScreener share daily Base/Paid DEKs cleanly.
"""
import argparse
import json
import os
import pickle
import sys
from datetime import datetime

from PKDevTools.classes.DBManager import DBManager
from PKDevTools.classes.PKDataCrypto import PKDataCrypto


def _dmy_to_ymd(target_date_dmy: str) -> str:
    return datetime.strptime(target_date_dmy, "%d%m%Y").strftime("%Y-%m-%d")


_INSERT_KEYS_IF_ABSENT_SQL = (
    "INSERT INTO datakeys (keyDate, baseKey, paidKey, createdAt) VALUES (?, ?, ?, ?) "
    "ON CONFLICT(keyDate) DO NOTHING"
)


def _insert_keys_if_absent(db: DBManager, key_date_ymd: str, base_key: str, paid_key: str) -> None:
    """Insert keys only if no row exists for the date.

    ``DBManager.saveDataKeys`` is an upsert: it would overwrite keys that another
    process already used to encrypt published blobs, making them undecryptable.
    """
    from PKDevTools.classes.PKDateUtilities import PKDateUtilities

    if hasattr(db, "ensureDataKeysSchema"):
        db.ensureDataKeysSchema()
    result = db.execute_query(
        _INSERT_KEYS_IF_ABSENT_SQL,
        (str(key_date_ymd), str(base_key), str(paid_key), PKDateUtilities.currentDateTime().isoformat()),
        commit=True,
    )
    if result is None:
        raise RuntimeError(f"Failed to persist daily data keys in DBManager for {key_date_ymd}")


def _assert_authoritative_db(db) -> None:
    """Refuse to mint keys in a throw-away database.

    ``DBManager`` silently falls back to an empty ``local_cache.db`` when libsql or the Turso
    credentials are missing.  Keys generated there exist nowhere else, so every blob encrypted
    with them would be undecryptable for the bots.  Only Turso or the explicit
    ``PK_DB_PROVIDER=sqlite`` file (restored from the encrypted backup) is authoritative.
    """
    if not hasattr(db, "libsql_available"):
        return  # test doubles / non-DBManager stores
    if getattr(db, "failoverActive", False) and str(os.environ.get("PK_SQLITE_WRITER", "0")).strip().lower() not in ("1", "true", "yes"):
        raise RuntimeError(
            "Turso failover is active and this process is not the designated SQLite writer "
            "(PK_SQLITE_WRITER=1): refusing to create data keys that Turso would never see"
        )
    if not (db.libsql_available or getattr(db, "sqlitePath", None)):
        raise RuntimeError(
            "No authoritative database (Turso credentials/libsql missing and PK_DB_PROVIDER!=sqlite): "
            "refusing to create data keys in a local fallback database"
        )


def _default_db():
    """``DBManager`` that also honours TDU/TAT passed only as environment variables.

    ``DBManager`` reads the Turso credentials from ``.env.dev``; a workflow step that ``cd``s away
    from the workspace root never finds it, and the database silently degrades to a local
    throw-away file.  Older PKDevTools releases lack the environment fallback, so apply it here.
    """
    db = DBManager()
    url, token = os.environ.get("TDU"), os.environ.get("TAT")
    if (
        hasattr(db, "libsql_available")
        and not db.libsql_available
        and not getattr(db, "sqlitePath", None)
        and url
        and token
    ):
        try:
            import libsql  # noqa: F401

            db.url, db.token, db.libsql_available = url, token, True
        except ImportError:
            pass
    return db


def get_or_create_daily_keys(key_date_ymd: str, db: DBManager = None) -> dict:
    """Fetch existing (baseKey, paidKey) for ``key_date_ymd``, or generate and persist new ones.

    Keys are NEVER overwritten once stored: concurrent producers (bot + workflow)
    or a transient read failure must not rotate a key that published blobs depend on.
    After insert-if-absent, the stored row is re-read so all racing writers converge
    on the same (first-written) keys.
    """
    db = db or _default_db()
    existing = db.getDataKeys(key_date_ymd)
    if existing and existing.get("baseKey") and existing.get("paidKey"):
        return existing
    _assert_authoritative_db(db)
    _insert_keys_if_absent(db, key_date_ymd, PKDataCrypto.generateDEK(), PKDataCrypto.generateDEK())
    stored = db.getDataKeys(key_date_ymd)
    if not (stored and stored.get("baseKey") and stored.get("paidKey")):
        raise RuntimeError(f"Could not read back daily data keys for {key_date_ymd}")
    return stored


def _write_atomic(path: str, data: bytes) -> None:
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def encrypt_day_pkl(src_pkl: str, out_dir: str, target_date_dmy: str, db: DBManager = None) -> dict:
    """Split daily PKL into Base (< T) and Delta (>= T), encrypt both, and write data_manifest.json."""
    with open(src_pkl, "rb") as f:
        stock_dict = pickle.load(f)

    base_dict, delta_dict, latest_date_ymd = PKDataCrypto.splitBaseAndDelta(stock_dict)
    key_date_ymd = latest_date_ymd or _dmy_to_ymd(target_date_dmy)
    keys = get_or_create_daily_keys(key_date_ymd, db=db)

    base_blob = PKDataCrypto.encryptPickle(
        base_dict, keys["baseKey"], aad=f"{key_date_ymd}:base".encode("utf-8")
    )
    delta_blob = PKDataCrypto.encryptPickle(
        delta_dict, keys["paidKey"], aad=f"{key_date_ymd}:delta".encode("utf-8")
    )

    os.makedirs(out_dir, exist_ok=True)
    base_name = f"stock_data_base_{target_date_dmy}.pkl.enc"
    delta_name = f"stock_data_delta_{target_date_dmy}.pkl.enc"
    generic_base = "daily_candles_base.pkl.enc"
    generic_delta = "daily_candles_delta.pkl.enc"

    _write_atomic(os.path.join(out_dir, base_name), base_blob)
    _write_atomic(os.path.join(out_dir, generic_base), base_blob)
    _write_atomic(os.path.join(out_dir, delta_name), delta_blob)
    _write_atomic(os.path.join(out_dir, generic_delta), delta_blob)

    manifest = {
        "version": 1,
        "latest_date": key_date_ymd,
        "target_date_dmy": target_date_dmy,
        "base_file": base_name,
        "delta_file": delta_name,
        "generic_base_file": generic_base,
        "generic_delta_file": generic_delta,
        "base_symbols": len(base_dict),
        "delta_symbols": len(delta_dict),
    }
    _write_atomic(
        os.path.join(out_dir, "data_manifest.json"),
        json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8"),
    )
    return manifest


def encrypt_intraday_pkl(
    src_pkl: str,
    out_dir: str,
    target_file: str,
    generic_file: str,
    target_date_dmy: str,
    period: str,
    db: DBManager = None,
) -> None:
    """Encrypt intraday PKL with today's Paid DEK (never accessible to Free/Trial users)."""
    key_date_ymd = _dmy_to_ymd(target_date_dmy)
    keys = get_or_create_daily_keys(key_date_ymd, db=db)
    with open(src_pkl, "rb") as f:
        raw = f.read()
    blob = PKDataCrypto.encryptBytes(
        raw, keys["paidKey"], aad=f"{key_date_ymd}:intraday:{period}".encode("utf-8")
    )
    os.makedirs(out_dir, exist_ok=True)
    _write_atomic(os.path.join(out_dir, f"{target_file}.enc"), blob)
    _write_atomic(os.path.join(out_dir, f"{generic_file}.enc"), blob)


def encrypt_db_zip(src_zip: str, dst_enc: str, target_date_dmy: str, period: str, db: DBManager = None) -> None:
    """Encrypt instrument_history_*.db.zip with today's Paid DEK."""
    key_date_ymd = _dmy_to_ymd(target_date_dmy)
    keys = get_or_create_daily_keys(key_date_ymd, db=db)
    with open(src_zip, "rb") as f:
        raw = f.read()
    blob = PKDataCrypto.encryptBytes(
        raw, keys["paidKey"], aad=f"{key_date_ymd}:db:{period}".encode("utf-8")
    )
    _write_atomic(dst_enc, blob)


def decrypt_db_zip(src_enc: str, dst_zip: str, target_date_dmy: str, period: str, db: DBManager = None) -> None:
    """Decrypt instrument_history_*.db.zip.enc for CI cache reuse."""
    key_date_ymd = _dmy_to_ymd(target_date_dmy)
    db = db or _default_db()
    keys = db.getDataKeys(key_date_ymd)
    if not keys or not keys.get("paidKey"):
        raise RuntimeError(f"No data key found in DBManager for {key_date_ymd}")
    with open(src_enc, "rb") as f:
        blob = f.read()
    raw = PKDataCrypto.decryptBytes(
        blob, keys["paidKey"], aad=f"{key_date_ymd}:db:{period}".encode("utf-8")
    )
    _write_atomic(dst_zip, raw)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Encrypt/decrypt PKBrokers market data files")
    parser.add_argument("--mode", required=True, choices=["pkl-day", "pkl-intraday", "encrypt-db", "decrypt-db"])
    parser.add_argument("--src", required=True, help="Source file path")
    parser.add_argument("--dst", help="Destination file path (for encrypt-db / decrypt-db)")
    parser.add_argument("--out-dir", help="Output directory (for pkl-day / pkl-intraday)")
    parser.add_argument("--target-date", required=True, help="Target date in DDMMYYYY format")
    parser.add_argument("--period", default="day", help="Data period (day, minute, etc.)")
    parser.add_argument("--target-file", help="Dated target filename (for pkl-intraday)")
    parser.add_argument("--generic-file", help="Generic target filename (for pkl-intraday)")
    args = parser.parse_args(argv)

    if args.mode == "pkl-day":
        manifest = encrypt_day_pkl(args.src, args.out_dir, args.target_date)
        print(f"Encrypted day PKL for {manifest['latest_date']}: base={manifest['base_symbols']} syms, delta={manifest['delta_symbols']} syms")
    elif args.mode == "pkl-intraday":
        encrypt_intraday_pkl(
            args.src, args.out_dir, args.target_file, args.generic_file, args.target_date, args.period
        )
        print(f"Encrypted intraday PKL: {args.target_file}.enc, {args.generic_file}.enc")
    elif args.mode == "encrypt-db":
        encrypt_db_zip(args.src, args.dst, args.target_date, args.period)
        print(f"Encrypted DB zip -> {args.dst}")
    elif args.mode == "decrypt-db":
        decrypt_db_zip(args.src, args.dst, args.target_date, args.period)
        print(f"Decrypted DB zip -> {args.dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
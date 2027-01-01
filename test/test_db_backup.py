"""Offline unit tests for pkbrokers/scripts/db_backup.py (a local SQLite stands in for Turso)."""
import json
import os
import sqlite3

import pytest

from PKDevTools.classes.PKDataCrypto import PKDataCrypto
from pkbrokers.scripts import db_backup as bk


class _FakeTurso:
    """Same ``query`` contract as TursoHTTP, backed by an in-memory SQLite."""

    def __init__(self, path):
        self.con = sqlite3.connect(path)
        self.calls = 0

    def query(self, sql, args=None):
        self.calls += 1
        cur = self.con.execute(sql, tuple(args or ()))
        cols = [d[0] for d in cur.description or []]
        return cols, [list(r) for r in cur.fetchall()]


@pytest.fixture
def source(tmp_path):
    p = str(tmp_path / "src.db")
    con = sqlite3.connect(p)
    con.executescript(
        """
        CREATE TABLE users(userid INTEGER PRIMARY KEY, username TEXT, totptoken TEXT);
        CREATE TABLE datakeys(keyDate TEXT PRIMARY KEY, baseKey TEXT NOT NULL, paidKey TEXT NOT NULL);
        CREATE TABLE alertssummary(userId INTEGER, scannerId TEXT, blobcol BLOB, price REAL);
        CREATE INDEX idx_alerts ON alertssummary(userId);
        """
    )
    con.executemany("INSERT INTO users VALUES (?,?,?)", [(9233357289 + i, f"u{i}", "t") for i in range(2500)])
    con.execute("INSERT INTO datakeys VALUES ('2027-01-01','b','p')")
    con.execute("INSERT INTO alertssummary VALUES (1,'X',?,1.5)", (b"\x00\x01",))
    con.execute("INSERT INTO alertssummary VALUES (2,NULL,NULL,NULL)")
    con.commit()
    con.close()
    return p


@pytest.fixture
def key():
    return PKDataCrypto.generateDEK()


def test_backup_restore_roundtrip_is_exact_and_paged(source, key, tmp_path):
    client = _FakeTurso(source)
    res = bk.run_backup(client, str(tmp_path / "out"), key)
    assert res["changed"] is True
    assert res["manifest"]["tables"] == {"alertssummary": 2, "datakeys": 1, "users": 2500}

    restored = str(tmp_path / "restored.db")
    bk.run_restore(str(tmp_path / "out"), restored, key)
    assert bk.logical_digest(restored) == bk.logical_digest(source)
    con = sqlite3.connect(restored)
    assert con.execute("SELECT blobcol FROM alertssummary WHERE userId=1").fetchone()[0] == b"\x00\x01"
    assert con.execute("SELECT name FROM sqlite_master WHERE name='idx_alerts'").fetchone()
    con.close()


def test_unchanged_data_writes_nothing(source, key, tmp_path):
    out = str(tmp_path / "out")
    bk.run_backup(_FakeTurso(source), out, key)
    mtime = os.path.getmtime(os.path.join(out, bk.ENC_NAME))
    res = bk.run_backup(_FakeTurso(source), out, key)
    assert res["changed"] is False
    assert os.path.getmtime(os.path.join(out, bk.ENC_NAME)) == mtime

    con = sqlite3.connect(source)
    con.execute("UPDATE users SET username='changed' WHERE userid=9233357289")
    con.commit()
    con.close()
    assert bk.run_backup(_FakeTurso(source), out, key)["changed"] is True


def test_encrypted_file_has_no_plaintext_and_wrong_key_fails(source, key, tmp_path):
    out = str(tmp_path / "out")
    bk.run_backup(_FakeTurso(source), out, key)
    blob = open(os.path.join(out, bk.ENC_NAME), "rb").read()
    assert PKDataCrypto.isEncryptedPayload(blob)
    assert b"9233357289" not in blob and b"SQLite format" not in blob  # (2-byte markers match random ciphertext by chance)
    with pytest.raises(bk.BackupError, match="Cannot decrypt"):
        bk.run_restore(out, str(tmp_path / "x.db"), PKDataCrypto.generateDEK())
    assert not os.path.exists(str(tmp_path / "x.db"))


def test_size_guard_aborts_refilled_bulk_table(source, key, tmp_path):
    with pytest.raises(bk.BackupError, match="exceeds"):
        bk.run_backup(_FakeTurso(source), str(tmp_path / "out"), key, max_rows_per_table=2000)
    assert not os.path.exists(str(tmp_path / "out" / bk.ENC_NAME))


def test_tampered_backup_is_rejected(source, key, tmp_path):
    out = str(tmp_path / "out")
    bk.run_backup(_FakeTurso(source), out, key)
    p = os.path.join(out, bk.ENC_NAME)
    data = bytearray(open(p, "rb").read())
    data[-5] ^= 0xFF
    open(p, "wb").write(bytes(data))
    with pytest.raises(bk.BackupError):
        bk.run_restore(out, str(tmp_path / "x.db"), key)


def test_missing_key_and_empty_source_fail_loudly(tmp_path):
    empty = str(tmp_path / "empty.db")
    sqlite3.connect(empty).close()
    with pytest.raises(bk.BackupError, match="PK_BACKUP_KEY"):
        bk.run_backup(_FakeTurso(empty), str(tmp_path / "o"), "")
    with pytest.raises(bk.BackupError, match="no tables"):
        bk.run_backup(_FakeTurso(empty), str(tmp_path / "o"), PKDataCrypto.generateDEK())


def test_cli_backup_and_verify(source, key, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("PK_BACKUP_KEY", key)
    out = str(tmp_path / "out")
    assert bk.main(["--mode", "backup", "--dir", out], client_factory=lambda: _FakeTurso(source)) == 0
    assert bk.main(["--mode", "verify", "--dir", out]) == 0
    monkeypatch.setenv("PK_BACKUP_KEY", PKDataCrypto.generateDEK())
    assert bk.main(["--mode", "verify", "--dir", out]) == 1
    assert "Cannot decrypt" in capsys.readouterr().err
    assert json.load(open(os.path.join(out, bk.MANIFEST_NAME)))["digest"]

"""Offline unit tests for pkbrokers/scripts/encrypt_market_data.py (no network/DB)."""
import json
import pickle

import pandas as pd
import pytest

from PKDevTools.classes.PKDataCrypto import PKDataCrypto
from pkbrokers.scripts import encrypt_market_data as emd


class _FakeDB:
    def __init__(self):
        self.store = {}

    def getDataKeys(self, keyDate=None):
        if keyDate:
            return self.store.get(keyDate)
        if not self.store:
            return None
        return self.store[max(self.store)]

    def saveDataKeys(self, keyDate, baseKey, paidKey):
        self.store[keyDate] = {"date": keyDate, "baseKey": baseKey, "paidKey": paidKey}
        return True

    def ensureDataKeysSchema(self):
        return True

    def execute_query(self, query, params=None, commit=False):
        # Emulates INSERT ... ON CONFLICT(keyDate) DO NOTHING
        assert "DO NOTHING" in query
        keyDate, baseKey, paidKey, _ = params
        self.store.setdefault(keyDate, {"date": keyDate, "baseKey": baseKey, "paidKey": paidKey})
        return object()


def test_encrypt_day_pkl_splits_and_encrypts_with_distinct_keys(tmp_path):
    db = _FakeDB()
    dates = pd.to_datetime(["2026-12-29", "2026-12-30"])
    original = {"RELIANCE": pd.DataFrame({"Close": [2800.0, 2850.0]}, index=dates)}
    src_pkl = tmp_path / "stock_data_30122026.pkl"
    src_pkl.write_bytes(pickle.dumps(original))

    out_dir = tmp_path / "out"
    manifest = emd.encrypt_day_pkl(str(src_pkl), str(out_dir), "30122026", db=db)
    assert manifest["latest_date"] == "2026-12-30"
    assert (out_dir / "data_manifest.json").exists()

    keys = db.getDataKeys("2026-12-30")
    base_blob = (out_dir / "stock_data_base_30122026.pkl.enc").read_bytes()
    delta_blob = (out_dir / "stock_data_delta_30122026.pkl.enc").read_bytes()

    # Free/Trial user with only baseKey can decrypt Base (< T) but NOT Delta (T)
    base_data = PKDataCrypto.decryptPickle(base_blob, keys["baseKey"], aad=b"2026-12-30:base")
    assert list(base_data["RELIANCE"].index.strftime("%Y-%m-%d")) == ["2026-12-29"]
    with pytest.raises(ValueError):
        PKDataCrypto.decryptPickle(delta_blob, keys["baseKey"], aad=b"2026-12-30:delta")

    # Paid user with baseKey  paidKey reconstructs full dataset
    delta_data = PKDataCrypto.decryptPickle(delta_blob, keys["paidKey"], aad=b"2026-12-30:delta")
    merged = PKDataCrypto.mergeBaseAndDelta(base_data, delta_data)
    pd.testing.assert_frame_equal(merged["RELIANCE"], original["RELIANCE"])

    # Manifest holds no keys and no OHLCV
    manifest_text = (out_dir / "data_manifest.json").read_text()
    assert keys["baseKey"] not in manifest_text
    assert keys["paidKey"] not in manifest_text
    assert json.loads(manifest_text)["base_file"] == "stock_data_base_30122026.pkl.enc"


def test_encrypt_intraday_and_db_zip_reuse_same_daily_keys(tmp_path):
    db = _FakeDB()
    src_zip = tmp_path / "instrument_history_day_30122026.db.zip"
    src_zip.write_bytes(b"PK\x03\x04fake-sqlite-zip-payload")
    enc_zip = tmp_path / "instrument_history_day_30122026.db.zip.enc"
    dec_zip = tmp_path / "restored.db.zip"

    emd.encrypt_db_zip(str(src_zip), str(enc_zip), "30122026", "day", db=db)
    keys_after_db = dict(db.getDataKeys("2026-12-30"))
    emd.decrypt_db_zip(str(enc_zip), str(dec_zip), "30122026", "day", db=db)
    assert dec_zip.read_bytes() == src_zip.read_bytes()

    src_intra = tmp_path / "intraday_stock_data_30122026.pkl"
    src_intra.write_bytes(pickle.dumps({"INFY": [1, 2, 3]}))
    out_dir = tmp_path / "intra_out"
    emd.encrypt_intraday_pkl(
        str(src_intra), str(out_dir),
        "intraday_stock_data_30122026.pkl", "intraday_1m_candles.pkl",
        "30122026", "minute", db=db,
    )
    # Reused the exact same daily key pair
    assert db.getDataKeys("2026-12-30") == keys_after_db
    intra_blob = (out_dir / "intraday_stock_data_30122026.pkl.enc").read_bytes()
    assert pickle.loads(
        PKDataCrypto.decryptBytes(intra_blob, keys_after_db["paidKey"], aad=b"2026-12-30:intraday:minute")
    ) == {"INFY": [1, 2, 3]}

def test_get_or_create_never_overwrites_existing_keys_on_transient_read_miss():
    """A racing/failed read must not rotate keys that published blobs depend on."""
    db = _FakeDB()
    first = emd.get_or_create_daily_keys("2027-01-01", db=db)

    real_get = db.getDataKeys
    calls = {"n": 0}

    def flaky_get(keyDate=None):
        calls["n"] += 1
        return None if calls["n"] == 1 else real_get(keyDate)

    db.getDataKeys = flaky_get
    second = emd.get_or_create_daily_keys("2027-01-01", db=db)
    assert second["baseKey"] == first["baseKey"]
    assert second["paidKey"] == first["paidKey"]


def test_turso_key_lookup_is_exact_date_only(monkeypatch):
    from unittest.mock import MagicMock, patch
    from pkbrokers.bot.dataSharingManager import DataSharingManager

    captured = {}

    def fake_post(url, json=None, **kw):
        captured["sql"] = json["requests"][0]["stmt"]["sql"]
        resp = MagicMock(status_code=200)
        resp.json.return_value = {"results": [{"response": {"result": {"rows": []}}}]}
        return resp

    monkeypatch.setenv("TDU", "libsql://x.example")
    monkeypatch.setenv("TAT", "t")
    mgr = DataSharingManager.__new__(DataSharingManager)
    mgr.logger = MagicMock()
    with patch("pkbrokers.bot.dataSharingManager.requests.post", fake_post):
        assert mgr._fetch_datakeys_turso_http(key_date="2027-01-01") == (None, None)
    assert "WHERE keyDate = ?" in captured["sql"]
    assert "ORDER BY" not in captured["sql"]


def test_env_keys_only_used_for_matching_date(monkeypatch):
    from unittest.mock import MagicMock
    from pkbrokers.bot.dataSharingManager import DataSharingManager

    mgr = DataSharingManager.__new__(DataSharingManager)
    mgr.logger = MagicMock()
    mgr._fetch_datakeys_turso_http = MagicMock(return_value=("tb", "tp"))
    monkeypatch.setenv("PK_DATA_BASE_KEY", "eb")
    monkeypatch.setenv("PK_DATA_PAID_KEY", "ep")
    monkeypatch.delenv("PK_DATA_KEY_DATE", raising=False)
    monkeypatch.setitem(__import__("sys").modules, "PKDevTools.classes.DBManager", MagicMock(DBManager=MagicMock(side_effect=RuntimeError)))

    # No date given: legacy behaviour
    assert mgr._resolve_data_keys(None) == ("eb", "ep")
    # Date given but env has no/other date: ignored, falls through to Turso
    assert mgr._resolve_data_keys("2027-01-01") == ("tb", "tp")
    monkeypatch.setenv("PK_DATA_KEY_DATE", "2026-12-31")
    assert mgr._resolve_data_keys("2027-01-01") == ("tb", "tp")
    # Matching date: used
    monkeypatch.setenv("PK_DATA_KEY_DATE", "2027-01-01")
    assert mgr._resolve_data_keys("2027-01-01") == ("eb", "ep")


def test_refuses_to_create_keys_in_local_fallback_db():
    class _LocalFallback(_FakeDB):
        libsql_available = False
        sqlitePath = None

    db = _LocalFallback()
    with pytest.raises(RuntimeError, match="authoritative"):
        emd.get_or_create_daily_keys("2027-01-01", db=db)
    assert db.store == {}

    class _OwnSqlite(_FakeDB):
        libsql_available = False
        sqlitePath = "/x/pkscreener_data.db"

    assert emd.get_or_create_daily_keys("2027-01-01", db=_OwnSqlite())["baseKey"]


def test_refuses_to_create_keys_during_failover_unless_designated_writer(monkeypatch):
    class _Failover(_FakeDB):
        libsql_available = False
        sqlitePath = "/x/pkscreener_data.db"
        failoverActive = True

    monkeypatch.delenv("PK_SQLITE_WRITER", raising=False)
    with pytest.raises(RuntimeError, match="failover"):
        emd.get_or_create_daily_keys("2027-01-01", db=_Failover())
    monkeypatch.setenv("PK_SQLITE_WRITER", "1")
    assert emd.get_or_create_daily_keys("2027-01-01", db=_Failover())["baseKey"]


def test_default_db_applies_env_credentials_when_dotenv_was_not_found(monkeypatch):
    """A step that cd'd away from .env.dev still has TDU/TAT as env vars: they must be used."""
    import sys
    import types

    from pkbrokers.scripts import encrypt_market_data as em

    class FakeDB:
        libsql_available = False
        sqlitePath = None
        url = token = None

    monkeypatch.setattr(em, "DBManager", FakeDB)
    monkeypatch.setitem(sys.modules, "libsql", types.ModuleType("libsql"))
    monkeypatch.setenv("TDU", "libsql://example")
    monkeypatch.setenv("TAT", "tok")
    db = em._default_db()
    assert db.libsql_available and db.url == "libsql://example" and db.token == "tok"
    assert em._assert_authoritative_db(db) is None

    monkeypatch.delenv("TAT")
    assert em._default_db().libsql_available is False


def test_plaintext_fallback_is_a_short_bounded_search(tmp_path):
    """The branch is encrypted-only now: the legacy plaintext search must stay small."""
    from unittest.mock import patch, MagicMock
    from pkbrokers.bot import dataSharingManager as dsm

    tried = []

    def fake_head(url, *a, **k):
        tried.append(url)
        r = MagicMock()
        r.status_code = 404
        return r

    mgr = dsm.DataSharingManager(data_dir=str(tmp_path))
    with patch.object(dsm.requests, "head", side_effect=fake_head), \
         patch.object(dsm.requests, "get", side_effect=fake_head):
        ok, _, _ = mgr._download_plaintext_from_github(file_type="daily", validate_freshness=False)
    assert ok is False
    # 3 trading days x 1 dated name x 2 locations, plus 2 generic names x 2 locations
    assert 0 < len(tried) <= dsm.PLAINTEXT_FALLBACK_DAYS * 2 + 4

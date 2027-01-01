"""With PK_DB_PROVIDER=sqlite nothing in PKBrokers may reach Turso (tick writers, key reads, candle sync)."""
from unittest.mock import MagicMock, patch

import pytest

from pkbrokers.kite import dbprovider


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv("PK_DB_PROVIDER", raising=False)


def test_force_local_only_when_sqlite_is_primary(monkeypatch):
    assert dbprovider.force_local_if_sqlite("turso") == "turso"
    assert dbprovider.force_local_if_sqlite(None) is None
    for value in ("turso", "auto", ""):
        monkeypatch.setenv("PK_DB_PROVIDER", value)
        assert dbprovider.sqlite_primary() is False
        assert dbprovider.force_local_if_sqlite("turso") == "turso"
    monkeypatch.setenv("PK_DB_PROVIDER", " SQLite ")
    assert dbprovider.sqlite_primary() is True
    assert dbprovider.force_local_if_sqlite("turso") == "local"
    assert dbprovider.force_local_if_sqlite(None) == "local"


def test_direct_turso_key_read_makes_no_network_call_when_sqlite_is_primary(monkeypatch):
    from pkbrokers.bot import dataSharingManager as dsm

    monkeypatch.setenv("PK_DB_PROVIDER", "sqlite")
    monkeypatch.setenv("TDU", "libsql://example.turso.io")
    monkeypatch.setenv("TAT", "tok")
    mgr = dsm.DataSharingManager.__new__(dsm.DataSharingManager)
    mgr.logger = MagicMock()
    with patch.object(dsm.requests, "post") as post:
        assert mgr._fetch_datakeys_turso_http("2027-01-01") == (None, None)
    post.assert_not_called()


def test_direct_turso_key_read_still_works_when_turso_is_primary(monkeypatch):
    from pkbrokers.bot import dataSharingManager as dsm

    monkeypatch.setenv("TDU", "libsql://example.turso.io")
    monkeypatch.setenv("TAT", "tok")
    resp = MagicMock(status_code=200)
    resp.json.return_value = {"results": [{"response": {"result": {"rows": [[{"value": "b"}, {"value": "p"}]]}}}]}
    mgr = dsm.DataSharingManager.__new__(dsm.DataSharingManager)
    mgr.logger = MagicMock()
    with patch.object(dsm.requests, "post", return_value=resp) as post:
        assert mgr._fetch_datakeys_turso_http("2027-01-01") == ("b", "p")
    post.assert_called_once()


def test_candle_sync_is_skipped_when_sqlite_is_primary(monkeypatch, tmp_path):
    from pkbrokers.kite.localCandleDatabase import LocalCandleDatabase

    monkeypatch.setenv("PK_DB_PROVIDER", "sqlite")
    db = LocalCandleDatabase.__new__(LocalCandleDatabase)
    db.logger = MagicMock()
    with patch.dict("sys.modules", {"libsql": MagicMock()}) as _:
        import sys
        assert db.sync_from_turso() is False
        sys.modules["libsql"].connect.assert_not_called()


def test_tick_writer_process_uses_local_sqlite_when_sqlite_is_primary(monkeypatch):
    """DB_TYPE=turso (e.g. a stale host setting) must not make the tick writer open Turso."""
    from pkbrokers.kite import databasewriter as dw

    env = MagicMock(DB_TYPE="turso", TDU="libsql://example.turso.io", TAT="tok")
    with patch.object(dw, "PKEnvironment", return_value=env):
        monkeypatch.delenv("PK_DB_PROVIDER", raising=False)
        assert dw.DatabaseWriterProcess(MagicMock(), MagicMock()).db_type == "turso"
        monkeypatch.setenv("PK_DB_PROVIDER", "sqlite")
        assert dw.DatabaseWriterProcess(MagicMock(), MagicMock()).db_type == "local"


def test_datamanager_db_type_is_local_when_sqlite_is_primary(monkeypatch):
    from pkbrokers.kite import datamanager as dm

    src = open(dm.__file__).read()
    assert "force_local_if_sqlite(PKEnvironment().DB_TYPE" in src  # the wrapped site
    monkeypatch.setenv("PK_DB_PROVIDER", "sqlite")
    assert dm.force_local_if_sqlite("turso") == "local"

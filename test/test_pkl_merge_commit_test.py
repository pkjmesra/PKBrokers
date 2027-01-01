"""Tests that commit_pkl_files merges with branch data instead of overwriting it."""
import base64
import os
import pickle
import tempfile
from unittest.mock import Mock, patch

import pandas as pd
import pytz

from pkbrokers.bot.dataSharingManager import DataSharingManager

IST = pytz.timezone("Asia/Kolkata")


def _frame(times, start=100.0):
    idx = pd.DatetimeIndex([IST.localize(t) for t in times])
    n = len(idx)
    return pd.DataFrame(
        {"Open": [start + i for i in range(n)], "High": [start + i for i in range(n)],
         "Low": [start + i for i in range(n)], "Close": [start + i for i in range(n)],
         "Volume": [1] * n},
        index=idx,
    )


def _ts(h, m, d=23):
    return pd.Timestamp(2026, 12, d, h, m).to_pydatetime()


def test_intraday_merge_keeps_morning_rows_without_duplicates():
    mgr = DataSharingManager(data_dir=tempfile.mkdtemp())
    remote = {"A": _frame([_ts(9, 15), _ts(9, 16), _ts(9, 17)], 100)}
    local = {"A": _frame([_ts(9, 17), _ts(9, 18)], 200), "B": _frame([_ts(9, 18)])}
    merged = mgr.merge_pkl_dicts(remote, local, is_intraday=True)
    a = merged["A"]
    assert [t.strftime("%H:%M") for t in a.index] == ["09:15", "09:16", "09:17", "09:18"]
    assert not a.index.duplicated().any()
    assert a.loc[a.index[2], "Open"] == 200  # local wins on the overlapping minute
    assert "B" in merged


def test_daily_merge_one_row_per_day_latest_wins():
    mgr = DataSharingManager(data_dir=tempfile.mkdtemp())
    remote = {"A": _frame([_ts(0, 0, 22), _ts(11, 0, 23)], 100)}
    local = {"A": _frame([_ts(14, 5, 23)], 300)}
    merged = mgr.merge_pkl_dicts(remote, local, is_intraday=False)["A"]
    assert len(merged) == 2
    assert merged.iloc[-1]["Open"] == 300
    assert merged.index[0].day == 22


def test_commit_merges_with_remote_and_skips_on_remote_error(monkeypatch):
    import requests
    from PKDevTools.classes import Archiver

    import pkbrokers.bot.dataSharingManager as dsm
    monkeypatch.setenv("CI_PAT", "t")
    monkeypatch.setattr(dsm, "INTRADAY_PKL_MIN_SIZE", 0)  # the fixtures are tiny; the size gate has its own tests
    tmp = tempfile.mkdtemp()
    mgr = DataSharingManager(data_dir=tmp)
    monkeypatch.setattr(mgr, "is_commit_window_open", lambda *a, **k: True)
    monkeypatch.setattr(mgr, "_validate_intraday_pkl_dict", lambda d: (True, "ok"))  # fixtures are tiny
    local = {f"S{i}": _frame([_ts(9, 18), _ts(9, 19)], 200) for i in range(3000)}
    remote = {f"S{i}": _frame([_ts(9, 15), _ts(9, 16), _ts(9, 18)], 100) for i in range(3000)}
    with open(mgr.get_intraday_pkl_path(), "wb") as f:
        pickle.dump(local, f)

    from PKDevTools.classes.PKDataCrypto import PKDataCrypto
    keys = {"date": "2026-12-23", "baseKey": PKDataCrypto.generateDEK(), "paidKey": PKDataCrypto.generateDEK()}
    aad = b"2026-12-23:intraday:minute"
    remote_enc = PKDataCrypto.encryptBytes(pickle.dumps(remote), keys["paidKey"], aad=aad)

    def fake_get(url, headers=None, **kw):
        if "raw" in (headers or {}).get("Accept", ""):
            return Mock(status_code=200, content=remote_enc)
        return Mock(status_code=200, json=lambda: {"sha": "abc"})

    fake_db = Mock(libsql_available=True, sqlitePath=None)
    with patch.object(Archiver, "afterMarketStockDataExists",
                      return_value=(True, "stock_data_23122026.pkl")), \
         patch("PKDevTools.classes.DBManager.DBManager", return_value=fake_db), \
         patch("pkbrokers.scripts.encrypt_market_data.get_or_create_daily_keys", return_value=keys), \
         patch.object(requests, "get", side_effect=fake_get), \
         patch.object(requests, "put", return_value=Mock(status_code=200)) as put:
        assert mgr.commit_pkl_files() is True
        body = put.call_args.kwargs["json"]
        assert body["sha"] == "abc"
        pushed = pickle.loads(PKDataCrypto.decryptBytes(base64.b64decode(body["content"]), keys["paidKey"], aad=aad))
        assert [t.strftime("%H:%M") for t in pushed["S0"].index] == ["09:15", "09:16", "09:18", "09:19"]

    # Remote unreadable (500) -> must not overwrite.
    with patch.object(Archiver, "afterMarketStockDataExists",
                      return_value=(True, "stock_data_23122026.pkl")), \
         patch("PKDevTools.classes.DBManager.DBManager", return_value=fake_db), \
         patch("pkbrokers.scripts.encrypt_market_data.get_or_create_daily_keys", return_value=keys), \
         patch.object(requests, "get", return_value=Mock(status_code=500)), \
         patch.object(requests, "put") as put:
        assert mgr.commit_pkl_files() is False
        put.assert_not_called()


# ---- market-window guard and branch_sync helpers ----
from datetime import datetime as _dt

import importlib.util as _ilu
import pathlib as _pl

# branch_sync is a workflow CLI helper that lives in the repo-root scripts/ folder (not in the package)
_spec = _ilu.spec_from_file_location(
    "branch_sync", _pl.Path(__file__).resolve().parents[1] / "scripts" / "branch_sync.py")
branch_sync = _ilu.module_from_spec(_spec)
_spec.loader.exec_module(branch_sync)


def _ist(y, mo, d, h, m):
    return IST.localize(_dt(y, mo, d, h, m))


def test_commit_window_manager(monkeypatch):
    mgr = DataSharingManager(data_dir=tempfile.mkdtemp())
    monkeypatch.setattr(mgr, "is_holiday", lambda d=None: False)
    assert mgr.is_commit_window_open(_ist(2026, 12, 23, 10, 0))      # Wed
    assert mgr.is_commit_window_open(_ist(2026, 12, 23, 15, 40))     # +10 min
    assert not mgr.is_commit_window_open(_ist(2026, 12, 23, 15, 41))
    assert not mgr.is_commit_window_open(_ist(2026, 12, 23, 9, 14))
    assert not mgr.is_commit_window_open(_ist(2026, 12, 26, 10, 0))  # Sat


def test_commit_skipped_outside_window(monkeypatch):
    monkeypatch.setenv("CI_PAT", "t")
    mgr = DataSharingManager(data_dir=tempfile.mkdtemp())
    monkeypatch.setattr(mgr, "is_commit_window_open", lambda *a, **k: False)
    with patch("requests.get") as g, patch("requests.put") as p:
        assert mgr.commit_pkl_files() is False
        g.assert_not_called()
        p.assert_not_called()


def test_script_window():
    assert branch_sync.in_publish_window(_ist(2026, 12, 23, 15, 40), is_holiday=False)
    assert not branch_sync.in_publish_window(_ist(2026, 12, 23, 15, 41), is_holiday=False)
    assert not branch_sync.in_publish_window(_ist(2026, 12, 23, 10, 0), is_holiday=True)
    assert not branch_sync.in_publish_window(_ist(2026, 12, 27, 10, 0), is_holiday=False)


def test_merge_ticks_appends_and_keeps_newer():
    old = {"1": {"last_updated": "2026-12-23T10:00:00+05:30", "v": "old"},
           "2": {"last_updated": "2026-12-23T10:00:00+05:30", "v": "keep"}}
    new = {"1": {"last_updated": "2026-12-23T10:05:00+05:30", "v": "new"},
           "3": {"last_updated": "2026-12-23T10:05:00+05:30", "v": "add"}}
    m = branch_sync.merge_ticks_dicts(old, new)
    assert set(m) == {"1", "2", "3"} and m["1"]["v"] == "new"
    stale = branch_sync.merge_ticks_dicts(new, old)
    assert stale["1"]["v"] == "new"  # older incoming never overwrites newer


def test_merge_pkl_file_dedupes_and_never_overwrites_on_corrupt(tmp_path):
    src, dst = tmp_path / "s.pkl", tmp_path / "d.pkl"
    pickle.dump({"A": _frame([_ts(9, 17), _ts(9, 18)])}, open(src, "wb"))
    pickle.dump({"A": _frame([_ts(9, 15), _ts(9, 17)])}, open(dst, "wb"))
    branch_sync.merge_pkl_files(str(src), str(dst), intraday=True)
    a = pickle.load(open(dst, "rb"))["A"]
    assert len(a) == 3 and not a.index.duplicated().any()
    dst.write_bytes(b"garbage")
    assert branch_sync.main(["merge-pkl", str(src), str(dst)]) == 2
    assert dst.read_bytes() == b"garbage"


def test_undecryptable_remote_intraday_is_replaced_only_when_opted_in(monkeypatch):
    import requests
    import pkbrokers.bot.dataSharingManager as dsm
    from PKDevTools.classes import Archiver
    from PKDevTools.classes.PKDataCrypto import PKDataCrypto

    monkeypatch.setenv("CI_PAT", "t")
    monkeypatch.setattr(dsm, "INTRADAY_PKL_MIN_SIZE", 0)
    mgr = DataSharingManager(data_dir=tempfile.mkdtemp())
    monkeypatch.setattr(mgr, "is_commit_window_open", lambda *a, **k: True)
    monkeypatch.setattr(mgr, "_validate_intraday_pkl_dict", lambda d: (True, "ok"))
    with open(mgr.get_intraday_pkl_path(), "wb") as f:
        pickle.dump({"A": _frame([_ts(9, 18), _ts(9, 19)], 200)}, f)
    keys = {"date": "2026-12-23", "baseKey": PKDataCrypto.generateDEK(), "paidKey": PKDataCrypto.generateDEK()}
    stale = PKDataCrypto.encryptBytes(b"x", PKDataCrypto.generateDEK(), aad=b"2026-12-23:intraday:minute")

    def fake_get(url, headers=None, **kw):
        if "raw" in (headers or {}).get("Accept", ""):
            return Mock(status_code=200, content=stale)  # encrypted with a key we no longer have
        return Mock(status_code=200, json=lambda: {"sha": "abc"})

    def run():
        with patch.object(Archiver, "afterMarketStockDataExists", return_value=(True, "stock_data_23122026.pkl")), \
             patch("PKDevTools.classes.DBManager.DBManager", return_value=Mock(libsql_available=True, sqlitePath=None)), \
             patch("pkbrokers.scripts.encrypt_market_data.get_or_create_daily_keys", return_value=keys), \
             patch.object(requests, "get", side_effect=fake_get), \
             patch.object(requests, "put", return_value=Mock(status_code=200)) as put:
            return mgr.commit_pkl_files(), put

    ok, put = run()
    assert ok is False and not put.called                      # default: never overwrite
    monkeypatch.setenv("PK_REPLACE_UNDECRYPTABLE", "1")
    ok, put = run()
    assert ok is True and put.called

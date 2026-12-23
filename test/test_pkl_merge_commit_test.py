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

    monkeypatch.setenv("CI_PAT", "t")
    tmp = tempfile.mkdtemp()
    mgr = DataSharingManager(data_dir=tmp)
    local = {f"S{i}": _frame([_ts(9, 18), _ts(9, 19)], 200) for i in range(3000)}
    remote = {f"S{i}": _frame([_ts(9, 15), _ts(9, 16), _ts(9, 18)], 100) for i in range(3000)}
    with open(mgr.get_intraday_pkl_path(), "wb") as f:
        pickle.dump(local, f)

    def fake_get(url, headers=None, **kw):
        if "raw" in (headers or {}).get("Accept", ""):
            return Mock(status_code=200, content=pickle.dumps(remote))
        return Mock(status_code=200, json=lambda: {"sha": "abc"})

    with patch.object(Archiver, "afterMarketStockDataExists",
                      return_value=(True, "stock_data_23122026.pkl")), \
         patch.object(requests, "get", side_effect=fake_get), \
         patch.object(requests, "put", return_value=Mock(status_code=200)) as put:
        assert mgr.commit_pkl_files() is True
        body = put.call_args.kwargs["json"]
        assert body["sha"] == "abc"
        pushed = pickle.loads(base64.b64decode(body["content"]))
        assert [t.strftime("%H:%M") for t in pushed["S0"].index] == ["09:15", "09:16", "09:18", "09:19"]

    # Remote unreadable (500) -> must not overwrite.
    with patch.object(Archiver, "afterMarketStockDataExists",
                      return_value=(True, "stock_data_23122026.pkl")), \
         patch.object(requests, "get", return_value=Mock(status_code=500)), \
         patch.object(requests, "put") as put:
        assert mgr.commit_pkl_files() is False
        put.assert_not_called()

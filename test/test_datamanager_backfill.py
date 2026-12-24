"""Unit tests for backfilling instruments that are missing from the pickle.
No network, Kite or database access: everything external is mocked."""
import sys
import unittest
from unittest.mock import MagicMock, patch

from pkbrokers.kite.datamanager import InstrumentDataManager


def _mgr(pickle_data, instruments):
    m = InstrumentDataManager.__new__(InstrumentDataManager)
    m.logger = MagicMock()
    m.pickle_data = pickle_data
    m._db_blocked = False
    cursor = MagicMock()
    cursor.fetchall.return_value = instruments
    m.db_conn = MagicMock()
    m.db_conn.cursor.return_value = cursor
    m._connect_to_database = MagicMock(return_value=True)
    m._save_pickle_file = MagicMock()
    return m


def _sym(ts="2026-12-23T00:00:00+05:30"):
    return {"index": [ts], "columns": ["open", "high", "low", "close", "volume"], "data": [[1, 2, 0, 1, 10]]}


class TestBackfill(unittest.TestCase):
    def test_missing_tokens_ignore_present_and_series_variants(self):
        m = _mgr({"AAA": _sym()}, [("AAA", 1), ("AAA-BE", 2), ("JSWSTEEL", 3), ("BBB-BZ", 4)])
        self.assertEqual(m._get_missing_symbol_tokens(), {"JSWSTEEL": 3, "BBB-BZ": 4})

    def test_candles_conversion_skips_failed_and_bad_rows(self):
        m = _mgr({}, [])
        hist = {
            3: {"status": "success", "data": {"candles": [
                ["2026-12-23T00:00:00+0530", 1, 2, 0.5, 1.5, 100, 0], ["bad"]]}},
            4: {"status": "failed", "error": "x"},
            5: {"status": "success", "data": {"candles": []}},
        }
        out = m._candles_to_symbol_format(hist, {3: "JSWSTEEL", 4: "X", 5: "Y"})
        self.assertEqual(list(out), ["JSWSTEEL"])
        (ts, row), = out["JSWSTEEL"].items()
        self.assertTrue(ts.startswith("2026-12-23T00:00:00") and ts.endswith("+05:30"))
        self.assertEqual(row["close"], 1.5)

    def test_backfill_merges_missing_symbol_into_pickle(self):
        m = _mgr({"AAA": _sym()}, [("AAA", 1), ("JSWSTEEL", 3)])
        fake_hist = MagicMock()
        fake_hist.return_value.get_multiple_instruments_history.return_value = {
            3: {"status": "success", "data": {"candles": [["2026-12-23T00:00:00+0530", 1, 2, 0.5, 1.5, 100, 0]]}}}
        fake_module = MagicMock(KiteTickerHistory=fake_hist)
        with patch.dict(sys.modules, {"pkbrokers.kite.instrumentHistory": fake_module}):
            self.assertEqual(m._backfill_missing_symbols(), 1)
        self.assertIn("JSWSTEEL", m.pickle_data)
        self.assertIn("AAA", m.pickle_data)
        kwargs = fake_hist.return_value.get_multiple_instruments_history.call_args.kwargs
        self.assertEqual(kwargs["instruments"], [3])
        self.assertEqual(kwargs["interval"], "day")
        m._save_pickle_file.assert_called()

    def test_backfill_never_raises_when_kite_unavailable(self):
        m = _mgr({"AAA": _sym()}, [("JSWSTEEL", 3)])
        fake_module = MagicMock(KiteTickerHistory=MagicMock(side_effect=ValueError("no auth")))
        with patch.dict(sys.modules, {"pkbrokers.kite.instrumentHistory": fake_module}):
            self.assertEqual(m._backfill_missing_symbols(), 0)
        self.assertNotIn("JSWSTEEL", m.pickle_data)

    def test_nothing_missing_means_no_kite_call(self):
        m = _mgr({"AAA": _sym()}, [("AAA", 1)])
        fake_module = MagicMock()
        with patch.dict(sys.modules, {"pkbrokers.kite.instrumentHistory": fake_module}):
            self.assertEqual(m._backfill_missing_symbols(), 0)
        fake_module.KiteTickerHistory.assert_not_called()


if __name__ == "__main__":
    unittest.main()

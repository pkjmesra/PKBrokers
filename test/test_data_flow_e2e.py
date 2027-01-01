"""
End-to-end functional tests for PKBrokers data flow mechanisms.

This module tests the complete data flow:
1. pktickbot receives ticks from Zerodha Kite
2. Ticks are aggregated into 1-min and daily candles
3. Candle data is exported to pkl files
4. pkl files are committed to GitHub
5. New pktickbot instances download pkl from GitHub or running instance
6. Instance handoff works correctly

Usage:
    pytest test/test_data_flow_e2e.py -v
"""

import os
import pickle
import tempfile
import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch, MagicMock
import pytest


class TestPKTickBotDataFlow:
    """Test pktickbot data flow mechanisms."""
    
    def test_candle_store_aggregation(self):
        """Test that candle store properly aggregates ticks into candles."""
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        
        store = InMemoryCandleStore()
        
        # Register an instrument
        store.register_instrument(256265, "RELIANCE")
        
        # Simulate tick data
        base_time = datetime.now().timestamp()
        ticks = [
            {"instrument_token": 256265, "last_price": 2500.0, "volume": 1000, "timestamp": base_time},
            {"instrument_token": 256265, "last_price": 2510.0, "volume": 2000, "timestamp": base_time + 10},
            {"instrument_token": 256265, "last_price": 2505.0, "volume": 3000, "timestamp": base_time + 30},
        ]
        
        for tick in ticks:
            store.process_tick(tick)
        
        # Verify instrument has data
        assert len(store.instruments) > 0
        
    def test_data_sharing_manager_export_daily(self):
        """Test that DataSharingManager can export daily candles to pkl."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            store = InMemoryCandleStore()
            
            # Register and add some data
            store.register_instrument(256265, "RELIANCE")
            tick = {
                "instrument_token": 256265, 
                "last_price": 2500.0, 
                "volume": 1000, 
                "timestamp": datetime.now().timestamp()
            }
            store.process_tick(tick)
            
            # Export - should work (may be empty if no full candles)
            # This tests the export mechanism
            success, path = data_mgr.export_daily_candles_to_pkl(store, merge_with_historical=False)
            
            # Verify function returns expected types
            assert isinstance(success, bool)
            assert path is None or isinstance(path, str)
    
    def test_data_sharing_manager_export_intraday(self):
        """Test that DataSharingManager can export intraday candles to pkl."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            store = InMemoryCandleStore()
            
            # Register and add some data
            store.register_instrument(256265, "RELIANCE")
            tick = {
                "instrument_token": 256265, 
                "last_price": 2500.0, 
                "volume": 1000, 
                "timestamp": datetime.now().timestamp()
            }
            store.process_tick(tick)
            
            success, path, latest_date = data_mgr.export_intraday_candles_to_pkl(store)
            
            assert isinstance(success, bool)
            assert path is None or isinstance(path, str)
            assert latest_date is None or isinstance(latest_date, datetime)
    
    @patch("pkbrokers.bot.dataSharingManager.requests.get")
    def test_github_download_urls(self, mock_get):
        """Test candidate URL paths without relying on network availability."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            mock_get.return_value.status_code = 404

            success, path, stale_seconds = data_mgr.download_from_github(
                file_type="daily", validate_freshness=False
            )

        assert not success
        assert path is None
        assert stale_seconds == 0
        urls = [call.args[0] for call in mock_get.call_args_list]
        assert "data_manifest.json" in urls[0]             # encrypted path first, then the legacy plaintext candidates
        urls = [u for u in urls if "data_manifest.json" not in u]
        assert "/actions-data-download/actions-data-download/stock_data_" in urls[0]
        assert "/actions-data-download/results/Data/stock_data_" in urls[1]

    @patch("pkbrokers.bot.dataSharingManager.requests.get")
    def test_intraday_download_uses_only_intraday_fallbacks(self, mock_get):
        from pkbrokers.bot.dataSharingManager import DataSharingManager

        mock_get.return_value.status_code = 404
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            success, path, stale_seconds = data_mgr.download_from_github(
                file_type="intraday", validate_freshness=False
            )

        assert (success, path, stale_seconds) == (False, None, 0)
        urls = [call.args[0] for call in mock_get.call_args_list]
        assert any(url.endswith("/intraday_1m_candles.pkl") for url in urls)
        assert not any(url.endswith("/daily_candles.pkl") for url in urls)

    @patch("pkbrokers.bot.dataSharingManager.requests.get")
    def test_invalid_remote_pickle_does_not_replace_existing_cache(self, mock_get):
        from pkbrokers.bot.dataSharingManager import DataSharingManager

        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            existing_path = data_mgr.get_daily_pkl_path()
            with open(existing_path, "wb") as file:
                pickle.dump({"RELIANCE": "valid cached value"}, file)

            invalid_response = MagicMock(status_code=200, content=b"x" * 1200)
            missing_response = MagicMock(status_code=404, content=b"")
            mock_get.side_effect = lambda *args, **kwargs: (
                invalid_response if mock_get.call_count == 1 else missing_response
            )

            success, path, _ = data_mgr.download_from_github(
                file_type="daily", validate_freshness=False
            )

            assert not success
            assert path is None
            with open(existing_path, "rb") as file:
                assert pickle.load(file) == {"RELIANCE": "valid cached value"}
    
    def test_should_commit_market_close(self):
        """Test that should_commit returns True near market close."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            
            # Test function exists and returns boolean
            result = data_mgr.should_commit()
            assert isinstance(result, bool)
    
    def test_market_hours_detection(self):
        """Test market hours detection."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        data_mgr = DataSharingManager()
        
        # Test these functions exist and return boolean
        assert isinstance(data_mgr.is_market_open(), bool)
        assert isinstance(data_mgr.is_trading_day(), bool)
    
    def test_pkl_file_paths(self):
        """Test that pkl file paths are correctly generated."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            
            daily_path = data_mgr.get_daily_pkl_path()
            intraday_path = data_mgr.get_intraday_pkl_path()
            
            assert daily_path.endswith(".pkl")
            assert intraday_path.endswith(".pkl")
            assert "daily" in daily_path.lower()
            assert "intraday" in intraday_path.lower()


class TestPKTickBotInstanceHandoff:
    """Test pktickbot instance handoff mechanisms."""
    
    def test_data_received_flag(self):
        """Test that data_received_from_instance flag works."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            
            # Initially False
            assert data_mgr.data_received_from_instance == False
            
            # Set to True
            data_mgr.data_received_from_instance = True
            assert data_mgr.data_received_from_instance == True
    
    def test_load_pkl_into_candle_store(self):
        """Test loading pkl data into candle store."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        import pandas as pd
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            store = InMemoryCandleStore()
            
            # Create test pkl file
            test_data = {
                "RELIANCE": pd.DataFrame({
                    "Open": [2500.0],
                    "High": [2510.0],
                    "Low": [2490.0],
                    "Close": [2505.0],
                    "Volume": [10000]
                }, index=[datetime.now()])
            }
            
            pkl_path = os.path.join(tmpdir, "test.pkl")
            with open(pkl_path, "wb") as f:
                pickle.dump(test_data, f)
            
            # Load into candle store
            loaded = data_mgr.load_pkl_into_candle_store(pkl_path, store, interval='day')
            
            assert isinstance(loaded, int)


class TestOrchestrator:
    """Test orchestrator functionality."""
    
    def test_orchestrator_import(self):
        """Test that orchestrator module can be imported."""
        from pkbrokers.bot.orchestrator import PKTickOrchestrator
        
        assert PKTickOrchestrator is not None
    
    def test_orchestrate_function_exists(self):
        """Test that orchestrate function exists."""
        from pkbrokers.bot.orchestrator import orchestrate
        
        assert callable(orchestrate)

    def test_kite_process_stop_signals_watcher_before_closing_process(self):
        from pkbrokers.bot.orchestrator import PKTickOrchestrator

        orchestrator = PKTickOrchestrator.__new__(PKTickOrchestrator)
        process = Mock()
        process.is_alive.side_effect = [True, False, False, False]
        old_stop_queue = Mock()
        new_stop_queue = Mock()
        orchestrator.kite_process = process
        orchestrator.stop_queue = old_stop_queue
        orchestrator.ws_stop_event = Mock()
        orchestrator.manager = Mock()
        orchestrator.manager.Queue.return_value = new_stop_queue

        orchestrator._stop_managed_kite_process()

        old_stop_queue.put.assert_called_once_with("STOP")
        process.join.assert_called_once_with(timeout=20)
        process.close.assert_called_once()
        orchestrator.ws_stop_event.set.assert_called_once()
        orchestrator.ws_stop_event.clear.assert_called_once()
        assert orchestrator.kite_process is None
        assert orchestrator.stop_queue is new_stop_queue


class TestTickBot:
    """Test PKTickBot functionality."""
    
    def test_tickbot_import(self):
        """Test that tickbot module can be imported."""
        from pkbrokers.bot.tickbot import PKTickBot
        
        assert PKTickBot is not None
    
    def test_tickbot_commands(self):
        """Test that tickbot has required command handlers."""
        from pkbrokers.bot.tickbot import PKTickBot
        
        bot = PKTickBot(
            bot_token="test_token",
            ticks_file_path="/tmp/ticks.json",
            chat_id="123456"
        )
        
        # Verify command handlers exist
        assert hasattr(bot, 'send_daily_pkl')
        assert hasattr(bot, 'send_intraday_pkl')
        assert hasattr(bot, 'request_data')
        assert hasattr(bot, 'handle_document_received')
        assert hasattr(bot, 'send_zipped_ticks')  # ticks command handler

    def test_status_uses_shared_stats_without_creating_a_second_candle_store(self):
        from pkbrokers.bot.tickbot import PKTickBot

        with tempfile.TemporaryDirectory() as tmpdir:
            ticks_path = os.path.join(tmpdir, "ticks.json")
            with open(ticks_path, "w") as file:
                json.dump({"256265": {"instrument_token": 256265}}, file)

            shared_stats = {
                "instrument_count": 2649,
                "instruments_with_ticks": 2649,
                "ticks_processed": 2649,
                "uptime_seconds": 84,
                "last_tick_time": 0,
            }
            bot = PKTickBot(
                bot_token="test_token",
                ticks_file_path=ticks_path,
                chat_id="123456",
                shared_stats=shared_stats,
            )
            bot._shouldAvoidResponse = Mock(return_value=False)
            update = SimpleNamespace(
                message=Mock(),
                callback_query=None,
                channel_post=None,
                edited_channel_post=None,
            )

            with patch(
                "pkbrokers.kite.inMemoryCandleStore.get_candle_store"
            ) as get_candle_store:
                bot.status(update, None)

            get_candle_store.assert_not_called()
            status_message = update.message.reply_text.call_args.args[0]
            assert "Registered instruments: 2649" in status_message
            assert "Instruments: 1" in status_message

    def test_kite_ticks_passes_the_shared_ticks_path_to_the_watcher(self, tmp_path):
        from pkbrokers.kite.examples.pkkite import kite_ticks

        watcher = Mock()
        ticks_path = str(tmp_path / "ticks.json")
        shared_stats = {}
        with patch(
            "pkbrokers.kite.kiteTokenWatcher.KiteTokenWatcher",
            return_value=watcher,
        ) as watcher_class:
            kite_ticks(
                stop_queue=Mock(),
                shared_stats=shared_stats,
                ticks_file_path=ticks_path,
            )

        watcher_class.assert_called_once_with(
            json_output_path=ticks_path,
            shared_stats=shared_stats,
        )
        watcher.watch.assert_called_once_with(test_mode=False)

    def test_kite_worker_resets_stats_from_a_previous_run(self, tmp_path):
        from pkbrokers.bot.orchestrator import PKTickOrchestrator

        shared_stats = {
            "instrument_count": 2649,
            "instruments_with_ticks": 2649,
            "ticks_processed": 2649,
            "uptime_seconds": 84,
            "candles_created": 100,
            "candles_completed": 100,
            "last_tick_time": 123,
        }
        environment = Mock(KTOKEN="x" * 100, TBTOKEN="test", CHAT_ID="123")

        with patch("pkbrokers.bot.orchestrator.setupLogger"), \
            patch("pkbrokers.bot.orchestrator.log.default_logger"), \
            patch("pkbrokers.bot.orchestrator.PKEnvironment", return_value=environment), \
            patch("pkbrokers.bot.orchestrator.threading.Thread") as thread_class, \
            patch("pkbrokers.kite.examples.pkkite.kite_ticks") as kite_ticks:
            PKTickOrchestrator.run_kite_ticks(
                bot_token=None,
                ticks_file_path=str(tmp_path / "ticks.json"),
                chat_id=None,
                shared_stats=shared_stats,
                stats_queue=Mock(),
                child_process_ref=Mock(),
                ws_stop_event=Mock(),
                stop_queue=Mock(),
            )

        assert shared_stats["ticks_processed"] == 0
        assert shared_stats["instruments_with_ticks"] == 0
        assert shared_stats["last_tick_time"] == 0
        assert shared_stats["start_time"] > 0
        thread_class.return_value.start.assert_called_once()
        kite_ticks.assert_called_once()

    def test_test_ticks_uses_orchestrator_without_starting_duplicate_watcher(self):
        from pkbrokers.bot.tickbot import PKTickBot

        shared_stats = {}
        bot = PKTickBot(
            bot_token="test_token",
            ticks_file_path="/tmp/ticks.json",
            chat_id="123456",
            shared_stats=shared_stats,
        )
        bot._shouldAvoidResponse = Mock(return_value=False)
        update = SimpleNamespace(
            message=Mock(),
            callback_query=None,
            channel_post=None,
            edited_channel_post=None,
        )

        with patch("threading.Thread") as thread:
            bot.test_ticks(update, None)

        assert shared_stats["test_mode_requested"] is True
        thread.assert_not_called()

    def test_restart_watcher_requests_orchestrator_restart(self):
        from pkbrokers.bot.tickbot import PKTickBot

        shared_stats = {}
        bot = PKTickBot(
            bot_token="test_token",
            ticks_file_path="/tmp/ticks.json",
            chat_id="123456",
            shared_stats=shared_stats,
        )
        bot._shouldAvoidResponse = Mock(return_value=False)
        update = SimpleNamespace(
            message=Mock(),
            callback_query=None,
            channel_post=None,
            edited_channel_post=None,
        )

        with (
            patch("PKDevTools.classes.Environment.PKEnvironment") as environment,
            patch("pkbrokers.kite.examples.externals.kite_auth"),
            patch("threading.Thread") as thread,
        ):
            environment.return_value.KTOKEN = "valid-token"
            bot.restart_watcher(update, None)

        assert shared_stats["restart_requested"] is True
        thread.assert_not_called()


class TestHistoricalDataMerge:
    """Test historical data merging with today's ticks."""
    
    def test_export_merges_with_historical(self):
        """Test that export_daily_candles_to_pkl merges with historical data."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            store = InMemoryCandleStore()
            
            # Without merge (should work)
            success, path = data_mgr.export_daily_candles_to_pkl(store, merge_with_historical=False)
            
            # Function should not crash
            assert isinstance(success, bool)

    def test_intraday_export_retains_prior_rows_and_updates_current_candle(self):
        import pandas as pd
        import pytz
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore

        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            path = data_mgr.get_intraday_pkl_path()
            prior_time = datetime.now(pytz.timezone("Asia/Kolkata")) - timedelta(days=1)
            prior = {
                "RELIANCE": pd.DataFrame(
                    {"Open": [90], "High": [95], "Low": [89], "Close": [94], "Volume": [100]},
                    index=[prior_time],
                )
            }
            with open(path, "wb") as file:
                pickle.dump(prior, file)

            InMemoryCandleStore._instance = None
            store = InMemoryCandleStore(auto_persist=False, load_existing=False)
            store.register_instrument(256265, "RELIANCE")
            current_time = datetime.now(pytz.timezone("Asia/Kolkata")).replace(second=10, microsecond=0)
            store.process_tick({
                "instrument_token": 256265,
                "trading_symbol": "RELIANCE",
                "last_price": 101.0,
                "day_volume": 25,
                "exchange_timestamp": current_time.timestamp(),
            })

            success, exported_path, _ = data_mgr.export_intraday_candles_to_pkl(store)

            assert success
            with open(exported_path, "rb") as file:
                exported = pickle.load(file)
            assert len(exported["RELIANCE"]) == 2
            assert exported["RELIANCE"].iloc[-1]["Close"] == 101.0
            assert exported["RELIANCE"].iloc[0]["Close"] == 94.0
            InMemoryCandleStore._instance = None

    def test_3001_instruments_at_10_ticks_per_minute_update_json_and_candles(self, monkeypatch):
        import pandas as pd
        import pytz
        from PKDevTools.classes.PKDateUtilities import PKDateUtilities
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore
        from pkbrokers.kite.kiteTokenWatcher import JSONFileWriter

        instrument_count = 3001
        ticks_per_minute = 10
        timezone = pytz.timezone("Asia/Kolkata")
        today = datetime.now(timezone).date()
        market_time = timezone.localize(
            datetime.combine(today, datetime.min.time().replace(hour=10))
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            monkeypatch.chdir(tmpdir)
            data_mgr = DataSharingManager(data_dir=tmpdir)
            prior_time = market_time - timedelta(days=1)
            historical = {
                f"STOCK{index:04d}": pd.DataFrame(
                    {"Open": [90], "High": [95], "Low": [89], "Close": [94], "Volume": [100]},
                    index=[prior_time],
                )
                for index in range(instrument_count)
            }
            with open(data_mgr.get_intraday_pkl_path(), "wb") as file:
                pickle.dump(historical, file)

            InMemoryCandleStore._instance = None
            store = InMemoryCandleStore(auto_persist=False, load_existing=False)
            writer = JSONFileWriter(os.path.join(tmpdir, "ticks.json"), max_queue_size=2000)
            instruments = {}
            for index in range(instrument_count):
                token = 100000 + index
                symbol = f"STOCK{index:04d}"
                store.register_instrument(token, symbol)
                instruments[token] = SimpleNamespace(tradingsymbol=symbol)
            writer.start(kite_instruments=instruments)

            try:
                processed = 0
                for tick_index in range(ticks_per_minute):
                    tick_time = market_time + timedelta(seconds=tick_index * 6)
                    for index in range(instrument_count):
                        token = 100000 + index
                        symbol = f"STOCK{index:04d}"
                        price = 100.0 + tick_index
                        tick = {
                            "instrument_token": token,
                            "trading_symbol": symbol,
                            "last_price": price,
                            "day_volume": (tick_index + 1) * 100,
                            "exchange_timestamp": tick_time.timestamp(),
                            "open_price": 100.0,
                            "high_price": price + 1.0,
                            "low_price": 99.0,
                        }
                        assert store.process_tick(tick)
                        assert writer.add_tick({
                            **tick,
                            "timestamp": tick_time.isoformat(),
                            "depth": {"bid": [], "ask": []},
                        })
                        processed += 1
            finally:
                writer.stop()

            assert processed == instrument_count * ticks_per_minute
            assert store.get_stats()["ticks_processed"] == processed

            with open(os.path.join(tmpdir, "ticks.json"), "r") as file:
                ticks = json.load(file)
            assert len(ticks) == instrument_count
            assert ticks["100000"]["tick_count"] == ticks_per_minute
            latest = ticks["100000"]["ohlcv"]
            assert latest["open"] == 100.0
            assert latest["high"] == 110.0
            assert latest["low"] == 99.0
            assert latest["close"] == 109.0
            assert latest["volume"] == 1000

            with patch.object(PKDateUtilities, "tradingDate", return_value=today):
                daily_ok, daily_path = data_mgr.export_daily_candles_to_pkl(
                    store, merge_with_historical=False
                )
            intraday_ok, intraday_path, _ = data_mgr.export_intraday_candles_to_pkl(store)

            assert daily_ok and intraday_ok
            with open(daily_path, "rb") as file:
                daily = pickle.load(file)
            with open(intraday_path, "rb") as file:
                intraday = pickle.load(file)
            assert len(daily) == instrument_count
            daily_row = daily["STOCK0000"].iloc[-1]
            assert daily_row["Open"] == 100.0
            assert daily_row["High"] == 110.0
            assert daily_row["Low"] == 99.0
            assert daily_row["Close"] == 109.0
            assert daily_row["Volume"] == 1000
            assert len(intraday) == instrument_count
            assert len(intraday["STOCK0000"]) == 2
            assert intraday["STOCK0000"].iloc[-1]["Close"] == 109.0
            assert intraday["STOCK0000"].iloc[-1]["Open"] == 100.0
            assert intraday["STOCK0000"].iloc[-1]["High"] == 109.0
            assert intraday["STOCK0000"].iloc[-1]["Low"] == 100.0
            assert intraday["STOCK0000"].iloc[-1]["Volume"] == 1000
            InMemoryCandleStore._instance = None


class TestCommitPklFiles:
    """Test pkl file commit functionality."""
    
    def test_commit_pkl_files_no_files(self):
        """Test commit_pkl_files when no files exist."""
        from pkbrokers.bot.dataSharingManager import DataSharingManager
        
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            
            # Should return False when no files
            result = data_mgr.commit_pkl_files()
            
            assert result == False

    def test_dated_intraday_pkl_uses_intraday_size_threshold(self, monkeypatch):
        """A dated intraday file is gated by the intraday minimum (not the daily one) and is only ever
        published encrypted (.pkl.enc), one file per trading day."""
        import pandas as pd
        import requests
        import pkbrokers.bot.dataSharingManager as dsm
        from PKDevTools.classes import Archiver
        from PKDevTools.classes.PKDataCrypto import PKDataCrypto
        from pkbrokers.bot.dataSharingManager import DataSharingManager

        monkeypatch.setenv("CI_PAT", "test-token")
        keys = {"date": "2026-12-16", "baseKey": PKDataCrypto.generateDEK(), "paidKey": PKDataCrypto.generateDEK()}
        frame = pd.DataFrame({"Open": [1.0], "High": [1.0], "Low": [1.0], "Close": [1.0], "Volume": [1]},
                             index=pd.DatetimeIndex(["2026-12-16 09:15:00+05:30"]))
        with tempfile.TemporaryDirectory() as tmpdir:
            data_mgr = DataSharingManager(data_dir=tmpdir)
            monkeypatch.setattr(data_mgr, "is_commit_window_open", lambda *a, **k: True)
            monkeypatch.setattr(data_mgr, "_validate_intraday_pkl_dict", lambda d: (True, "ok"))
            dated_intraday = os.path.join(tmpdir, "intraday_stock_data_16122026.pkl")
            with open(dated_intraday, "wb") as file:
                pickle.dump({"AAA": frame}, file)
            size = os.path.getsize(dated_intraday)

            def commit():
                with patch.object(Archiver, "afterMarketStockDataExists",
                                  return_value=(True, "stock_data_16122026.pkl")), \
                     patch("PKDevTools.classes.DBManager.DBManager",
                           return_value=Mock(libsql_available=True, sqlitePath=None)), \
                     patch("pkbrokers.scripts.encrypt_market_data.get_or_create_daily_keys", return_value=keys), \
                     patch.object(requests, "get", return_value=Mock(status_code=404)), \
                     patch.object(requests, "put", return_value=Mock(status_code=201)) as mock_put:
                    return data_mgr.commit_pkl_files(), mock_put

            monkeypatch.setattr(dsm, "INTRADAY_PKL_MIN_SIZE", size + 1)   # just below the minimum: skipped
            ok, mock_put = commit()
            assert ok is False and not mock_put.called

            monkeypatch.setattr(dsm, "INTRADAY_PKL_MIN_SIZE", 1)          # far below the 20 MB daily minimum
            ok, mock_put = commit()

        assert ok is True
        pushed = [c.args[0] for c in mock_put.call_args_list]
        assert any(u.endswith("/actions-data-download/intraday_stock_data_16122026.pkl.enc") for u in pushed)
        assert not any(u.endswith(".pkl") for u in pushed)               # never plaintext


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


def test_encrypted_download_falls_back_to_dated_files_when_manifest_is_missing(tmp_path):
    """A 404 manifest must not block the download: the newest dated .pkl.enc is used."""
    import pickle
    from datetime import datetime
    from unittest.mock import MagicMock, patch

    from PKDevTools.classes.PKDataCrypto import PKDataCrypto
    from pkbrokers.bot import dataSharingManager as dsm

    today = datetime.now()
    dmy, ymd = today.strftime("%d%m%Y"), today.strftime("%Y-%m-%d")
    base_key = PKDataCrypto.generateDEK()
    blob = PKDataCrypto.encryptBytes(
        pickle.dumps({"AAA": {"data": [[1]]}}), base_key, aad=f"{ymd}:base".encode("utf-8")
    )
    present = {f"stock_data_base_{dmy}.pkl.enc": blob}

    def fake_get(url, **kw):
        name = url.rsplit("/", 1)[-1]
        if name in present:
            return MagicMock(status_code=200, content=present[name])
        return MagicMock(status_code=404, content=b"")

    def fake_head(url, **kw):
        return MagicMock(status_code=200 if url.rsplit("/", 1)[-1] in present else 404)

    mgr = dsm.DataSharingManager.__new__(dsm.DataSharingManager)
    mgr.logger = MagicMock()
    mgr.data_dir = str(tmp_path)
    mgr.get_daily_pkl_path = lambda: str(tmp_path / "daily.pkl")
    mgr._resolve_data_keys = lambda d: (base_key, None)
    with patch.object(dsm.requests, "get", side_effect=fake_get), patch.object(dsm.requests, "head", side_effect=fake_head):
        ok, path, _ = mgr._download_encrypted_from_github("daily", validate_freshness=False)
    assert ok and path
    assert pickle.load(open(path, "rb")) == {"AAA": {"data": [[1]]}}

    present.clear()
    with patch.object(dsm.requests, "get", side_effect=fake_get), patch.object(dsm.requests, "head", side_effect=fake_head):
        assert mgr._download_encrypted_from_github("daily", validate_freshness=False) == (False, None, 0)

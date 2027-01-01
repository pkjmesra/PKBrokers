# -*- coding: utf-8 -*-
"""
Unit tests for kiteTokenWatcher module classes:
- TickHealthMonitor
- KiteTokenWatcher
- JSONFileWriter
"""

import json
import multiprocessing
import os
import queue
import sys
import pytest
import tempfile
import threading
import time
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock, Mock, patch, call

import pytz

# Mock environment variables before imports
os.environ.setdefault('KTOKEN', 'test_token')
os.environ.setdefault('KUSER', 'test_user')
os.environ.setdefault('DB_TYPE', 'local')
os.environ.setdefault('DB_TICKS', '0')

# Test imports
from pkbrokers.kite.kiteTokenWatcher import (
    TickHealthMonitor,
    KiteTokenWatcher,
    JSONFileWriter,
    OPTIMAL_TOKEN_BATCH_SIZE,
    OPTIMAL_BATCH_TICK_WAIT_TIME_SEC,
    STALE_THRESHOLD_SECONDS,
)


class TestJSONFileWriter:
    """Test suite for JSONFileWriter class"""

    @pytest.fixture
    def temp_json_file(self):
        """Create a temporary JSON file for testing"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            temp_path = f.name
        yield temp_path
        # Cleanup
        for ext in ['', '.lock', '.pid', '.tmp.writer_0']:
            try:
                if os.path.exists(temp_path + ext):
                    os.unlink(temp_path + ext)
            except:
                pass

    @pytest.fixture
    def json_writer(self, temp_json_file):
        """Create a JSONFileWriter instance"""
        return JSONFileWriter(json_file_path=temp_json_file, max_queue_size=100, log_level=0)

    def test_json_file_writer_initialization(self, json_writer, temp_json_file):
        """Test JSONFileWriter initialization"""
        assert json_writer.json_file_path == temp_json_file
        assert json_writer.lock_file == temp_json_file + ".lock"
        assert json_writer._started is False
        assert json_writer.process is None
        assert json_writer.kite_instruments == {}

    def test_check_already_running_no_pid_file(self, json_writer):
        """Test _check_already_running when no PID file exists"""
        result = json_writer._check_already_running()
        assert result is False

    def test_check_already_running_with_stale_pid(self, json_writer):
        """Test _check_already_running with stale PID file"""
        pid_file = json_writer.json_file_path + ".pid"
        # Write a PID that doesn't exist
        with open(pid_file, 'w') as f:
            f.write('9999999')
        
        result = json_writer._check_already_running()
        assert result is False
        assert not os.path.exists(pid_file)  # Stale PID file should be cleaned up

    def test_deduplicate_data_multiple_entries_same_token(self, json_writer):
        """Test deduplication with newer timestamp wins"""
        older_time = '2026-05-12T10:00:00+05:30'
        newer_time = '2026-05-12T10:05:00+05:30'
        data = {
            256265: {'instrument_token': 256265, 'last_updated': older_time},
            '256265': {'instrument_token': 256265, 'last_updated': newer_time},
        }
        result = json_writer._deduplicate_data(data)
        assert result['256265']['last_updated'] == newer_time

    def test_validate_json_structure_valid_data(self, json_writer):
        """Test JSON validation with valid data"""
        data = {
            256265: {
                'instrument_token': 256265,
                'trading_symbol': 'NIFTY50',
                'ohlcv': {
                    'open': 100.0,
                    'high': 105.0,
                    'low': 99.0,
                    'close': 102.0,
                    'volume': 1000,
                    'timestamp': '2026-05-12T10:00:00+05:30'
                }
            }
        }
        
        is_valid, validated_data, error_msg = json_writer._validate_json_structure(data)
        assert is_valid is True
        assert error_msg is None
        assert validated_data is not None

    def test_validate_json_structure_missing_fields(self, json_writer):
        """Test JSON validation with missing required fields"""
        data = {
            256265: {
                'instrument_token': 256265,
                # Missing 'trading_symbol'
                'ohlcv': {
                    'open': 100.0,
                    'high': 105.0,
                    'low': 99.0,
                    'close': 102.0,
                    'volume': 1000,
                    'timestamp': '2026-05-12T10:00:00+05:30'
                }
            }
        }
        
        is_valid, _, error_msg = json_writer._validate_json_structure(data)
        assert is_valid is False
        assert 'trading_symbol' in error_msg

    def test_validate_json_structure_invalid_ohlcv(self, json_writer):
        """Test JSON validation with invalid OHLCV data"""
        data = {
            256265: {
                'instrument_token': 256265,
                'trading_symbol': 'NIFTY50',
                'ohlcv': {
                    'open': 100.0,
                    # Missing required fields
                    'close': 102.0,
                }
            }
        }
        
        is_valid, _, error_msg = json_writer._validate_json_structure(data)
        assert is_valid is False
        assert "timestamp" in error_msg

    def test_write_atomic_creates_file(self, json_writer):
        """Test atomic write creates JSON file"""
        data = {
            256265: {
                'instrument_token': 256265,
                'trading_symbol': 'NIFTY50',
                'ohlcv': {
                    'open': 100.0,
                    'high': 105.0,
                    'low': 99.0,
                    'close': 102.0,
                    'volume': 1000,
                    'timestamp': '2026-05-12T10:00:00+05:30'
                }
            }
        }
        
        json_writer._write_atomic(data)
        
        assert os.path.exists(json_writer.json_file_path)
        with open(json_writer.json_file_path, 'r') as f:
            written_data = json.load(f)
        assert '256265' in written_data

    def test_write_atomic_overwrites_existing(self, json_writer):
        """Test atomic write overwrites existing file"""
        # Write initial data
        initial_data = {256265: {'instrument_token': 256265, 'trading_symbol': 'NIFTY50'}}
        json_writer._write_atomic(initial_data)
        
        # Write new data
        new_data = {265: {'instrument_token': 265, 'trading_symbol': 'SENSEX'}}
        json_writer._write_atomic(new_data)
        
        # Verify new data overwrote old data
        with open(json_writer.json_file_path, 'r') as f:
            result = json.load(f)
        assert '256265' not in result
        assert '265' in result

    def test_update_instrument_data_new_instrument(self, json_writer):
        """Test updating data for new instrument"""
        data = {}
        tick_data = {
            'instrument_token': 256265,
            'open_price': 100.0,
            'high_price': 105.0,
            'low_price': 99.0,
            'last_price': 102.0,
            'day_volume': 1000,
            'timestamp': datetime.now(pytz.timezone('Asia/Kolkata')),
            'prev_day_close': 101.0,
            'buy_quantity': 500,
            'sell_quantity': 300,
            'oi': 0,
            'depth': {'bid': [], 'ask': []}
        }
        
        json_writer.kite_instruments = {
            256265: Mock(tradingsymbol='NIFTY50')
        }
        
        json_writer._update_instrument_data(data, tick_data)
        
        assert '256265' in data
        assert data['256265']['trading_symbol'] == 'NIFTY50'
        assert data['256265']['ohlcv']['close'] == 102.0

    def test_update_instrument_data_update_existing(self, json_writer):
        """Test updating OHLCV for existing instrument"""
        tick_timestamp = datetime.now(pytz.timezone('Asia/Kolkata'))
        existing_timestamp = tick_timestamp - timedelta(minutes=1)
        data = {
            '256265': {
                'instrument_token': 256265,
                'trading_symbol': 'NIFTY50',
                'ohlcv': {
                    'open': 100.0,
                    'high': 105.0,
                    'low': 99.0,
                    'close': 102.0,
                    'volume': 1000,
                    'timestamp': existing_timestamp.isoformat()
                },
                'prev_day_close': 101.0,
                'buy_quantity': 500,
                'sell_quantity': 300,
                'oi': 0,
                'market_depth': {'bid': [], 'ask': []},
                'last_updated': existing_timestamp.isoformat(),
                'tick_count': 1
            }
        }
        
        tick_data = {
            'instrument_token': 256265,
            'open_price': 100.0,
            'high_price': 112.0,
            'low_price': 95.0,
            'last_price': 110.0,
            'day_volume': 2000,
            'timestamp': tick_timestamp,
            'prev_day_close': 101.0,
            'buy_quantity': 600,
            'sell_quantity': 400,
            'oi': 0,
            'depth': {'bid': [], 'ask': []}
        }
        
        json_writer._update_instrument_data(data, tick_data)
        
        assert data['256265']['ohlcv']['high'] == 112.0
        assert data['256265']['ohlcv']['low'] == 95.0
        assert data['256265']['ohlcv']['close'] == 110.0
        assert data['256265']['tick_count'] == 2

    def test_writer_process_drains_queue_and_keeps_one_latest_row(
        self, json_writer, temp_json_file
    ):
        json_writer.kite_instruments = {
            12345: SimpleNamespace(tradingsymbol="RELIANCE")
        }
        json_writer.start(kite_instruments=json_writer.kite_instruments)
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        assert json_writer.add_tick({
            "instrument_token": 12345,
            "last_price": 100,
            "open_price": 95,
            "high_price": 105,
            "low_price": 90,
            "day_volume": 1000,
            "timestamp": now.isoformat(),
        })
        assert json_writer.add_tick({
            "instrument_token": 12345,
            "last_price": 102,
            "open_price": 95,
            "high_price": 110,
            "low_price": 90,
            "day_volume": 1200,
            "timestamp": (now + timedelta(seconds=1)).isoformat(),
        })
        json_writer.stop()

        with open(temp_json_file, encoding="utf-8") as f:
            data = json.load(f)
        assert list(data) == ["12345"]
        row = data["12345"]
        assert row["trading_symbol"] == "RELIANCE"
        assert row["ohlcv"]["open"] == 95
        assert row["ohlcv"]["high"] == 110
        assert row["ohlcv"]["low"] == 90
        assert row["ohlcv"]["close"] == 102
        assert row["ohlcv"]["volume"] == 1200

    def test_out_of_order_tick_does_not_replace_latest_row(self, json_writer):
        data = {}
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        json_writer._update_instrument_data(data, {
            "instrument_token": 12345,
            "last_price": 100,
            "open_price": 95,
            "high_price": 105,
            "low_price": 90,
            "day_volume": 1000,
            "timestamp": now,
        })
        json_writer._update_instrument_data(data, {
            "instrument_token": 12345,
            "last_price": 80,
            "open_price": 95,
            "high_price": 105,
            "low_price": 70,
            "day_volume": 500,
            "timestamp": now - timedelta(seconds=1),
        })

        row = data["12345"]
        assert row["ohlcv"]["close"] == 100
        assert row["ohlcv"]["volume"] == 1000
        assert row["tick_count"] == 1

    def test_writer_backpressure_preserves_ticks(self, json_writer):
        json_writer.data_queue = queue.Queue(maxsize=1)
        json_writer.data_queue.put({"pending": True})
        json_writer.process = Mock()
        json_writer.process.is_alive.return_value = True
        json_writer._started = True
        json_writer.stop_event = threading.Event()
        tick = {"instrument_token": 12345, "last_price": 100}
        result = []

        writer_thread = threading.Thread(
            target=lambda: result.append(json_writer.add_tick(tick))
        )
        writer_thread.start()
        time.sleep(0.05)
        json_writer.data_queue.get_nowait()
        writer_thread.join(timeout=2)

        assert not writer_thread.is_alive()
        assert result == [True]
        assert json_writer.data_queue.get_nowait() == tick

    def test_writer_restarts_after_process_exit(self, json_writer):
        json_writer.data_queue = queue.Queue()
        json_writer.process = Mock()
        json_writer.process.is_alive.side_effect = [False, True]
        json_writer._started = True
        tick = {"instrument_token": 12345, "last_price": 100}

        with patch.object(json_writer, "start") as restart:
            assert json_writer.add_tick(tick)

        restart.assert_called_once_with(kite_instruments=json_writer.kite_instruments)
        assert json_writer.data_queue.get_nowait() == tick

    def test_start_prevents_duplicate_start(self, json_writer):
        json_writer.start()
        process = json_writer.process
        json_writer.start()
        assert json_writer.process is process
        json_writer.stop()

    def test_stop_does_not_remove_another_writers_pid_file(
        self, json_writer, temp_json_file
    ):
        pid_file = temp_json_file + ".pid"
        with open(pid_file, "w") as file:
            file.write(str(os.getpid()))

        json_writer.stop()

        with open(pid_file, "r") as file:
            assert file.read() == str(os.getpid())


class TestTickHealthMonitor:
    """Test suite for TickHealthMonitor class"""

    @pytest.fixture
    def mock_watcher(self):
        """Create a mock KiteTokenWatcher"""
        watcher = Mock()
        watcher.token_batches = [[256265, 265]]
        watcher.client = Mock()
        watcher.logger = Mock()
        return watcher

    @pytest.fixture
    def health_monitor(self, mock_watcher):
        """Create a TickHealthMonitor instance"""
        return TickHealthMonitor(mock_watcher, stale_threshold_seconds=5)

    def test_record_tick_updates_batch_activity(self, health_monitor, mock_watcher):
        health_monitor.record_tick(256265, websocket_index=0, batch_index=0)

        assert health_monitor.last_any_tick_time > 0
        assert 256265 in health_monitor._last_tick_by_instrument
        mock_watcher.client.update_batch_tick_time.assert_called_once_with(0)

    def test_majority_stale_check_requires_more_than_half_for_threshold(
        self, health_monitor, mock_watcher
    ):
        mock_watcher.token_batches = [[1, 2, 3, 4]]
        health_monitor._last_market_open_time = 100
        health_monitor._last_tick_by_instrument = {
            1: 94,
            2: 94,
            3: 99,
            4: 99,
        }

        assert health_monitor._get_stale_instrument_counts(100) == (2, 4)
        with patch.object(health_monitor, "_trigger_recovery") as recover:
            assert not health_monitor._recover_if_majority_stale(100)
            recover.assert_not_called()

            health_monitor._last_tick_by_instrument[3] = 94
            assert health_monitor._recover_if_majority_stale(100)
            recover.assert_called_once()

    def test_queue_backlog_warns_without_restarting_client(self, health_monitor):
        with patch.object(health_monitor, "_trigger_recovery") as recover:
            health_monitor.signal_queue_backlog(1)

        recover.assert_not_called()
        assert health_monitor.stats["warnings_count"] == 1

    def test_record_tick_resets_recovery_attempts(self, health_monitor):
        """Test that recording a tick resets recovery attempts"""
        health_monitor._recovery_attempts = 3
        health_monitor.record_tick(256265)
        
        assert health_monitor._recovery_attempts == 0

    @patch('PKDevTools.classes.PKDateUtilities.PKDateUtilities')
    def test_start_monitor_thread(self, mock_date_utils, health_monitor):
        """Test starting the health monitor thread"""
        health_monitor.start()
        
        assert health_monitor._monitor_thread is not None
        assert health_monitor._monitor_thread.is_alive()
        
        # Cleanup
        health_monitor.stop()

    def test_stop_monitor_thread(self, health_monitor):
        """Test stopping the health monitor thread"""
        health_monitor.start()
        initial_thread = health_monitor._monitor_thread
        
        health_monitor.stop()
        
        # Wait a bit for thread to stop
        time.sleep(0.2)
        assert not initial_thread.is_alive()

    @patch('PKDevTools.classes.PKDateUtilities.PKDateUtilities')
    def test_trigger_recovery_holiday(self, mock_date_utils, health_monitor):
        """Test recovery not triggered on holiday"""
        mock_date_utils.isTodayHoliday.return_value = (True, 'Independence Day')
        
        health_monitor._trigger_recovery()
        
        assert health_monitor._recovering is False

    @patch('PKDevTools.classes.PKDateUtilities.PKDateUtilities')
    def test_trigger_recovery_weekend(self, mock_date_utils, health_monitor):
        """Test recovery not triggered on weekend"""
        mock_date_utils.isTodayHoliday.return_value = (False, None)
        
        # Simulate a Saturday
        with patch('pkbrokers.kite.kiteTokenWatcher.datetime') as mock_datetime:
            mock_datetime.fromtimestamp.return_value.weekday.return_value = 5  # Saturday
            
            health_monitor._trigger_recovery()
            
            assert health_monitor._recovering is False


class TestKiteTokenWatcher:
    """Test suite for KiteTokenWatcher class"""

    @pytest.fixture
    def mock_queue(self):
        """Create a mock queue"""
        return Mock()

    @pytest.fixture
    def mock_client(self):
        """Create a mock WebSocket client"""
        return Mock()

    @pytest.fixture
    def temp_json_file(self):
        """Create a temporary JSON file for testing"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            temp_path = f.name
        yield temp_path
        # Cleanup
        for ext in ['', '.lock', '.pid', '.tmp.writer_0']:
            try:
                if os.path.exists(temp_path + ext):
                    os.unlink(temp_path + ext)
            except:
                pass

    @pytest.fixture
    def watcher(self, mock_queue, mock_client, temp_json_file):
        """Create a KiteTokenWatcher instance"""
        with patch('pkbrokers.kite.kiteTokenWatcher.get_candle_store'):
            watcher = KiteTokenWatcher(
                tokens=[256265, 265],
                watcher_queue=mock_queue,
                client=mock_client,
                json_output_path=temp_json_file
            )
        return watcher

    def test_token_batch_splitting(self):
        """Test that tokens are split into batches correctly"""
        # Create tokens exceeding batch size
        tokens = list(range(1, 1001))  # 1000 tokens
        
        with patch('pkbrokers.kite.kiteTokenWatcher.get_candle_store'):
            watcher = KiteTokenWatcher(tokens=tokens)
        
        assert [len(batch) for batch in watcher.token_batches] == [500, 500]
        total_tokens = sum(len(batch) for batch in watcher.token_batches)
        assert total_tokens == 1000

    def test_get_database_returns_none_when_disabled(self, watcher):
        """Test _get_database returns None when DB_TICKS is disabled"""
        with patch('pkbrokers.kite.kiteTokenWatcher.PKEnvironment') as mock_env:
            mock_env.return_value.DB_TICKS = 0
            
            db = watcher._get_database()
            assert db is None

    def test_shared_stats_initialization(self, mock_queue, mock_client, temp_json_file):
        """Test shared stats are initialized"""
        shared_stats = {}
        
        with patch('pkbrokers.kite.kiteTokenWatcher.get_candle_store'):
            watcher = KiteTokenWatcher(
                tokens=[256265],
                shared_stats=shared_stats,
                json_output_path=temp_json_file
            )
        
        assert 'instrument_count' in shared_stats
        assert 'ticks_processed' in shared_stats
        assert 'uptime_seconds' in shared_stats

    def test_periodic_intraday_export_runs_during_market_hours(
        self, watcher, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        export_completed = threading.Event()
        data_manager = Mock()

        def finish_export(candle_store):
            watcher._shutdown_event.set()
            export_completed.set()
            return True, "intraday.pkl", None

        data_manager.export_intraday_candles_to_pkl.side_effect = finish_export

        with patch(
            "pkbrokers.bot.dataSharingManager.DataSharingManager",
            return_value=data_manager,
        ) as manager_class, patch(
            "pkbrokers.kite.kiteTokenWatcher.PKDateUtilities.isTradingTime",
            side_effect=[False, True],
        ) as is_trading_time, patch(
            "pkbrokers.kite.kiteTokenWatcher.INTRADAY_PKL_EXPORT_INTERVAL_SECONDS",
            0.01,
        ):
            watcher._start_periodic_intraday_export()

            assert export_completed.wait(timeout=1)
            watcher._intraday_export_thread.join(timeout=1)

        # any_call: a daemon thread left behind by an earlier test may also build a (patched) manager
        manager_class.assert_any_call(
            data_dir=os.path.join(str(tmp_path), "results", "Data")
        )
        data_manager.export_intraday_candles_to_pkl.assert_called_once_with(
            watcher._candle_store
        )
        assert is_trading_time.call_count == 2
        assert not watcher._intraday_export_thread.is_alive()

class TestIntegration:
    """Integration tests for the components"""

    @pytest.fixture
    def temp_json_file(self):
        """Create a temporary JSON file for testing"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            temp_path = f.name
        yield temp_path
        # Cleanup
        for ext in ['', '.lock', '.pid', '.tmp.writer_0']:
            try:
                if os.path.exists(temp_path + ext):
                    os.unlink(temp_path + ext)
            except:
                pass

    def test_json_writer_full_lifecycle(self, temp_json_file):
        """Test complete JSON writer lifecycle without multiprocessing"""
        writer = JSONFileWriter(json_file_path=temp_json_file)
        
        # Test data writing
        test_data = {
            256265: {
                'instrument_token': 256265,
                'trading_symbol': 'NIFTY50',
                'ohlcv': {
                    'open': 100.0,
                    'high': 105.0,
                    'low': 99.0,
                    'close': 102.0,
                    'volume': 1000,
                    'timestamp': '2026-05-12T10:00:00+05:30'
                },
                'prev_day_close': 101.0,
                'buy_quantity': 500,
                'sell_quantity': 300,
                'oi': 0,
                'market_depth': {'bid': [], 'ask': []},
                'last_updated': '2026-05-12T10:00:00+05:30',
                'tick_count': 1
            }
        }
        
        writer._save_to_file(test_data)
        
        # Verify file was written
        assert os.path.exists(temp_json_file)
        
        # Verify content
        with open(temp_json_file, 'r') as f:
            written_data = json.load(f)
        
        assert '256265' in written_data
        assert written_data['256265']['trading_symbol'] == 'NIFTY50'

    def test_tokens_split_into_per_socket_batches(self):
        """Test tokens are split at the Kitefront per-socket limit."""
        tokens = list(range(1, 1501))
        
        with patch('pkbrokers.kite.kiteTokenWatcher.get_candle_store'):
            watcher = KiteTokenWatcher(tokens=tokens)
        
        assert [len(batch) for batch in watcher.token_batches] == [500, 500, 500]


if __name__ == '__main__':
    pytest.main([__file__, '-v'])

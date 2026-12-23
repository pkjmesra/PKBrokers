# -*- coding: utf-8 -*-
"""
The MIT License (MIT)

Copyright (c) 2023 pkjmesra

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

"""
# Already self‑healing
# Component	                | Mechanism	                                   | Recovers from
# WebSocket child processes	| _monitor_processes restarts any dead process | Process crash, deadlock, network drop
#                           | individually	                               | 
# Entire WebSocket client	| KiteTokenWatcher._watchdog (every 60s)       | All processes dead
#                           | restarts if no process is alive	
# Stale batches             |                                              | Individual WebSocket connection stuck but process alive
# (no ticks for 5 min)	    | _monitor_processes restarts that batch	   | 
# Health monitor	        | _trigger_recovery restarts entire client if  | Global tick outage
#                           | too many stale instruments or dead processes | 
# Token expiry	            | _refresh_token and callback try to 
#                           | re‑authenticate	                           | 403 / enctoken errors
# JSON writer	            | Runs in separate process; if it dies, parent | Writer crash
#                           | logs but doesn’t restart it (see below)	   | 
# Database writer	        | Similar to JSON writer – not monitored for   | Writer crash
#                           | crashes	

import json
import multiprocessing
import os
import sys
import threading
import time
import pytz
import pickle
import threading
from types import SimpleNamespace

# Define IST timezone once
IST = pytz.timezone('Asia/Kolkata')

from contextlib import contextmanager
from datetime import datetime, timedelta
from queue import Empty, Full
from typing import Any, Dict, List, Optional, Tuple

from PKDevTools.classes import Archiver, log
from PKDevTools.classes.Environment import PKEnvironment
from PKDevTools.classes.log import default_logger
from PKDevTools.classes.PKJoinableQueue import PKJoinableQueue
from PKDevTools.classes.PKDateUtilities import PKDateUtilities
from PKDevTools.classes.SimplePickler import SimplePickler

from pkbrokers.kite.instruments import KiteInstruments
from pkbrokers.kite.zerodhaWebSocketClient import (
    OPTIMAL_TOKEN_BATCH_SIZE,
    ZerodhaWebSocketClient,
)
from pkbrokers.kite.tickSaver import TickSaver
from pkbrokers.kite.inMemoryCandleStore import get_candle_store

try:
    import fcntl
except ImportError:
    fcntl = None

JSON_WRITER_BATCH_SIZE = 1000  # batch size for processing ticks
BATCH_SIZE = 500          # process 500 ticks before flushing
BATCH_INTERVAL = 1.0      # or every second
OPTIMAL_BATCH_TICK_WAIT_TIME_SEC = 30
DB_PROCESS_SPIN_OFF_WAIT_TIME_SEC = 0.5
JSON_PROCESS_SPIN_OFF_WAIT_TIME_SEC = 1
 # With high tick frequency (e.g., 2000+ instruments, each tick 
 # every few hundred ms), 50k ticks can accumulate in seconds.
 # Large queues increase latency and memory pressure. They mask 
 # backpressure instead of solving the root cause. So, let's
 # keep it to 10k
OPTIMAL_MAX_QUEUE_SIZE = 32767 if sys.platform.startswith("darwin") else 100000
JSON_SAVE_INTERVAL = 5
INTRADAY_PKL_EXPORT_INTERVAL_SECONDS = 60
DATA_QUEUE_LOG_INTERVAL = 60
STALE_THRESHOLD_SECONDS = 300
TRIGGER_RECOVERY_STALE_PERCENTAGE_THRESHOLD = 50
# Add absolute stale count trigger (e.g., 300 instruments)
TRIGGER_RECOVERY_STALE_ABSOLUTE = 250
RECOVERY_COOLDOWN_SECONDS = 120  # Don't triggers recovery more than once every 2 minutes
MAX_CONSECUTIVE_FAILURES = 5
INSTRUMENT_COUNT_LOG_INTERVAL = 300
HEALTH_CHECK_INTERVAL = 10
CLIENT_WATCHDOG_HEALTH_CHECK_INTERVAL = 60
THREAD_JOIN_TIMEOUT = 10
MAX_RECOVERY_ATTEMPT = 20
NIFTY_50 = [256265]
BSE_SENSEX = [265]
OTHER_INDICES = [
    264969,
    263433,
    260105,
    257545,
    261641,
    262921,
    257801,
    261897,
    261385,
    259849,
    263945,
    263689,
    262409,
    261129,
    263177,
    260873,
    256777,
    266249,
    289545,
    274185,
    274441,
    275977,
    278793,
    279305,
    291593,
    289801,
    281353,
    281865,
]

# macOS fork safety
if sys.platform.startswith("darwin"):
    os.environ["OBJC_DISABLE_INITIALIZE_FORK_SAFETY"] = "YES"

def ensure_ist_datetime(dt_value):
        """
        Convert any datetime input to IST timezone-aware datetime
        """
        if dt_value is None:
            return datetime.now(IST)
        
        # If it's already a datetime object
        if hasattr(dt_value, 'tzinfo'):
            # If it has timezone, convert to IST
            if dt_value.tzinfo is not None:
                return dt_value.astimezone(IST)
            else:
                # If naive, assume UTC and convert to IST
                return pytz.UTC.localize(dt_value).astimezone(IST)
        
        # If it's a string, try to parse it
        if isinstance(dt_value, str):
            try:
                # Try parsing with fromisoformat
                dt_parsed = datetime.fromisoformat(dt_value.replace('Z', '+00:00'))
                if dt_parsed.tzinfo is None:
                    dt_parsed = pytz.UTC.localize(dt_parsed)
                return dt_parsed.astimezone(IST)
            except (ValueError, TypeError):
                # If parsing fails, return current IST time
                return datetime.now(IST)
        
        # Default fallback
        return datetime.now(IST)


class TickHealthMonitor:
    """
    Monitor aggregate feed activity and recover when all WebSocket batches stall.
    """
    
    def __init__(self, watcher, stale_threshold_seconds: int = STALE_THRESHOLD_SECONDS):
        """
        Initialize the health monitor.
        
        Args:
            watcher: KiteTokenWatcher instance
            stale_threshold_seconds: Maximum silence per instrument during market hours
        """
        self.watcher = watcher
        self.stale_threshold = stale_threshold_seconds
        self.last_any_tick_time = time.time()
        self._monitor_started_at = self.last_any_tick_time
        self._last_market_open_time = None
        self._last_tick_by_instrument = {}
        self._tick_lock = threading.Lock()
        self.ticks_received = 0
        self.logger = default_logger()
        self._monitor_thread = None
        self._stop_event = threading.Event()
        self._recovering = False
        self._recovery_attempts = 0
        self._max_recovery_attempts = MAX_RECOVERY_ATTEMPT
        self._last_recovery_time = 0
        self._recovery_cooldown = RECOVERY_COOLDOWN_SECONDS  # Don't recover more than once per 2 minutes
        self._consecutive_failures = 0
        self._max_consecutive_failures = MAX_CONSECUTIVE_FAILURES
        self._queue_warning_lock = threading.Lock()
        
        # Stats for diagnostics
        self.stats = {
            'start_time': time.time(),
            'recovery_count': 0,
            'warnings_count': 0,
            'last_health_check': 0,
        }
        self._last_queue_warning_time = 0
        self._queue_warning_interval = 30
    
    def signal_queue_backlog(self, queue_size):
        """Called when main queue backlog is critical."""
        with self._queue_warning_lock:
            if time.time() - self._last_queue_warning_time > self._queue_warning_interval:
                self._last_queue_warning_time = time.time()
                # Log a warning; do NOT restart the client for transient backpressure.
                self.logger.warning(
                    f"⚠️ Watcher queue backlog {queue_size}/{OPTIMAL_MAX_QUEUE_SIZE} "
                    f"({queue_size / OPTIMAL_MAX_QUEUE_SIZE:.0%}) — consumers are behind"
                )
                self.stats['warnings_count'] += 1

    def start(self):
        """Start the health monitor thread."""
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            return
        
        self._stop_event.clear()
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            daemon=True,
            name="TickHealthMonitor"
        )
        self._monitor_thread.start()
        self.logger.info(f"TickHealthMonitor started (threshold: {self.stale_threshold}s)")
    
    def stop(self):
        """Stop the health monitor."""
        self._stop_event.set()
        if self._monitor_thread:
            self._monitor_thread.join(timeout=5)

    def record_tick(self, instrument_token: int, websocket_index: int = None, batch_index: int = None):
        """Record that a tick was received for an instrument."""
        current_time = time.time()
        with self._tick_lock:
            self.last_any_tick_time = current_time
            self.ticks_received += 1
            self._last_tick_by_instrument[int(instrument_token)] = current_time
        
        if batch_index is not None:
            client = getattr(self.watcher, "client", None)
            if client and hasattr(client, "update_batch_tick_time"):
                client.update_batch_tick_time(batch_index)
        
        # Reset recovery attempts on successful tick reception
        if self._recovery_attempts > 0:
            self._recovery_attempts = 0
            self._max_recovery_attempts = MAX_RECOVERY_ATTEMPT
            self.logger.debug("✅ Tick received - Recovery attempts reset")
        
        # Reset recovering flag if it was set
        if self._recovering:
            self._recovering = False

    def _get_stale_instrument_counts(self, current_time: float):
        """Count subscribed instruments without a processed tick for the threshold."""
        tokens = {
            int(token)
            for batch in getattr(self.watcher, "token_batches", [])
            for token in batch
        }
        if not tokens:
            return 0, 0

        with self._tick_lock:
            reference_time = self._last_market_open_time or self._monitor_started_at
            last_tick_by_instrument = self._last_tick_by_instrument.copy()

        stale_count = sum(
            current_time
            - last_tick_by_instrument.get(token, reference_time)
            > self.stale_threshold
            for token in tokens
        )
        return stale_count, len(tokens)

    def _recover_if_majority_stale(self, current_time: float) -> bool:
        stale_count, total = self._get_stale_instrument_counts(current_time)
        if total == 0 or stale_count / total <= TRIGGER_RECOVERY_STALE_PERCENTAGE_THRESHOLD / 100:
            return False

        self.logger.error(
            f"More than 50% of subscribed instruments have received no tick for "
            f"{self.stale_threshold}s: {stale_count}/{total} "
            f"({stale_count / total:.1%}); recycling all WebSocket processes."
        )
        self._trigger_recovery()
        return True
    
    def _get_total_instruments(self) -> int:
        """Return the number of subscribed instruments, if known."""
        if hasattr(self.watcher, 'token_batches') and self.watcher.token_batches:
            total = sum(len(batch) for batch in self.watcher.token_batches)
            if total > 0:
                return total
        
        # Try shared_stats next
        if hasattr(self.watcher, 'shared_stats') and self.watcher.shared_stats:
            instrument_count = self.watcher.shared_stats.get('instrument_count', 0)
            if instrument_count > 0:
                return instrument_count
        return 0
    
    def _get_dead_websocket_processes(self) -> List[int]:
        """Check which WebSocket processes are dead."""
        dead = []
        
        if not hasattr(self.watcher, 'client') or not self.watcher.client:
            return dead
        
        # Check each WebSocket process
        if hasattr(self.watcher.client, 'ws_processes'):
            ws_processes = getattr(self.watcher.client, 'ws_processes')
            try:
                for i, proc in enumerate(ws_processes):
                    if proc and not proc.is_alive():
                        dead.append(i)
            except TypeError:
                # If ws_processes is not iterable (e.g. a Mock), ignore it.
                pass

        return dead
    
    def _should_attempt_recovery(self) -> bool:
        """
        Determine if recovery should be attempted.
        Use Cooldown period to prevent recovery spam.
        """
        from PKDevTools.classes.PKDateUtilities import PKDateUtilities
        
        # Check cooldown
        if time.time() - self._last_recovery_time < self._recovery_cooldown:
            return False
        
        # Skip on holidays/weekends
        is_holiday, holiday_name = PKDateUtilities.isTodayHoliday()
        if is_holiday:
            self.logger.info(f"📅 Today is a holiday ({holiday_name}) - No recovery needed")
            return False

        current_time = PKDateUtilities.currentDateTime()
        if hasattr(current_time, "now") and callable(current_time.now):
            current_time = current_time.now()

        weekday = None
        try:
            weekday = int(current_time.weekday())
        except Exception:
            pass

        if weekday is not None and weekday >= 5:
            self.logger.info("📅 Weekend - No recovery needed")
            return False

        # Allow recovery during market hours OR pre-market (9:00-9:15) OR post-market (15:30-16:00)
        if PKDateUtilities.isTradingTime() or PKDateUtilities.ispreMarketTime():
            return True

        # Also allow recovery in the first 15 minutes after market close (to catch any late ticks)
        try:
            market_close = current_time.replace(hour=15, minute=30, second=0, microsecond=0)
            if current_time > market_close and (current_time - market_close).total_seconds() < 900:
                return True
        except Exception:
            pass

        return False
    
    def _trigger_recovery(self):
        """
        Trigger recovery action - restart WebSocket and re-register all instruments.
        
        Enhanced with:
        - Cooldown period
        - Dead process detection
        - Token refresh on authentication errors
        Trigger recovery action - restart WebSocket and re-register all instruments.
        
        Recovery only triggers if:
        1. It's a trading day (not a holiday)
        2. Market is currently open (trading time)
        3. It's a weekday (Monday-Friday)
        
        Recovery Behavior:
        - Stop ALL existing WebSocket processes (clean shutdown)
        - Wait for cleanup
        - Re-initialize the client with the SAME token batches
        - Create the SAME number of new processes (not more)
        """
        if not self._should_attempt_recovery():
            return
        
        # Check consecutive failures
        self._consecutive_failures += 1
        if self._consecutive_failures > self._max_consecutive_failures:
            self.logger.error(f"🛑 🛑 🛑 🛑 ❌ {self._consecutive_failures} consecutive failures! Manual intervention may be needed.")
            # Reset counter after logging
            self._consecutive_failures = 0
        
        self.logger.warning("⚠️ ⚠️ Triggering recovery...")
        self._last_recovery_time = time.time()
        self.stats['recovery_count'] += 1
        if self._recovering:
            return
        self._recovering = True
        self._recovery_attempts += 1
        if self._recovery_attempts < self._max_recovery_attempts:
            self.logger.error(f"🛑 🛑 🛑 🛑 ❌ {self._recovery_attempts} recovery attempt failures! Manual intervention may be needed.")
        else:
            sys.exit(1)  # Exit after max recovery attempts to avoid infinite loop
        try:
            # Step 1: Check if token needs refresh
            if self._is_token_expired():
                self.logger.warning("⚠️ Token may be expired, refreshing...")
                self._refresh_token()
            
            # Step 2: Check which WebSocket processes are dead
            dead_processes = self._get_dead_websocket_processes()
            if dead_processes:
                self.logger.warning(f"⚠️ Dead WebSocket processes: {dead_processes}")
            
            # Also restart the consumer thread if it appears dead
            if hasattr(self.watcher, '_processing_thread') and self.watcher._processing_thread:
                if not self.watcher._processing_thread.is_alive():
                    self.logger.warning("Consumer thread dead – restarting")
                    self.watcher._processing_thread = threading.Thread(
                        target=self.watcher._process_ticks, daemon=True, name="TickProcessor"
                    )
                    self.watcher._processing_thread.start()
                    
            # Step 3: Force restart of WebSocket client
            if hasattr(self.watcher, 'client') and self.watcher.client:
                self.logger.warning("Stopping WebSocket client...")
                client = self.watcher.client
                client.stop_event.set()
                processes = getattr(client, "ws_processes", [])
                shutdown_deadline = time.monotonic() + 12
                for process in processes:
                    if process and process.is_alive():
                        process.join(
                            timeout=max(0, shutdown_deadline - time.monotonic())
                        )

                for index, process in enumerate(processes):
                    if process and process.is_alive():
                        self.logger.warning(
                            f"⚠️ WebSocket process {index} did not stop gracefully; terminating"
                        )
                        process.terminate()
                        process.join(timeout=3)
            
            # Step 4: Recreate client with same token batches
            if hasattr(self.watcher, 'token_batches') and self.watcher.token_batches:
                self.logger.info(f"Recreating WebSocket client with {len(self.watcher.token_batches)} batches")
                
                from PKDevTools.classes.Environment import PKEnvironment
                if self.watcher.ws_stop_event is not None:
                    self.watcher.ws_stop_event.clear()
                self.watcher.client = ZerodhaWebSocketClient(
                    enctoken=PKEnvironment().KTOKEN,
                    user_id=self.watcher.user_id if hasattr(self.watcher, 'user_id') else "",
                    token_batches=self.watcher.token_batches,
                    watcher_queue=self.watcher._watcher_queue,
                    db_conn=self.watcher._get_database(),
                    ws_stop_event=self.watcher.ws_stop_event,
                )
                
                # Keep the health monitor responsive while the client monitors its workers.
                self.watcher._client_start_thread = threading.Thread(
                    target=self.watcher._start_client,
                    daemon=True,
                    name="WebSocketClient",
                )
                self.watcher._client_start_thread.start()
                self.logger.info("✅ WebSocket client restarted successfully")
            else:
                self.logger.error("🛑 🛑 🛑 🛑 Cannot recover - no token batches available")
            
            # Step 5: Reset tracking
            now = time.time()
            with self._tick_lock:
                self.last_any_tick_time = now
                self._last_market_open_time = now
                self._last_tick_by_instrument.clear()
            self._recovery_attempts = 0
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Recovery failed: {e}")
            import traceback
            traceback.print_exc()
        finally:
            self._recovering = False
    
    def _is_token_expired(self) -> bool:
        """Check if the Kite token might be expired."""
        # Try to make a quick API call to check token validity
        try:
            import requests
            from PKDevTools.classes.Environment import PKEnvironment
            
            token = PKEnvironment().KTOKEN
            if not token or len(token) < 20:
                return True
            
            # Quick validation - check if token looks like a valid enctoken
            # enctoken is typically a long base64-like string
            if not any(c in token for c in ['+', '/', '=']):
                # Token might be invalid format
                return True
            
            return False
        except Exception:
            return False
    
    def _refresh_token(self):
        """Refresh the Kite authentication token."""
        try:
            from pkbrokers.kite.examples.externals import kite_auth
            from PKDevTools.classes.Environment import PKEnvironment
            
            kite_auth()
            new_token = PKEnvironment().KTOKEN
            
            if new_token and len(new_token) > 20:
                # Update environment for child processes
                os.environ["KTOKEN"] = new_token
                self.logger.info("✅ Token refreshed successfully")
            else:
                self.logger.warning("⚠️ Token refresh returned invalid token")
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Token refresh failed: {e}")

    def _monitor_loop(self):
        """Recover from feed-wide silence or majority instrument staleness during market hours."""
        last_health_check = time.time()
        health_check_interval = HEALTH_CHECK_INTERVAL  # Check every 10 seconds
        last_instrument_count_log = 0
        instrument_count_log_interval = INSTRUMENT_COUNT_LOG_INTERVAL
        
        while not self._stop_event.is_set():
            try:
                current_time = time.time()
                
                # Log instrument count periodically
                if current_time - last_instrument_count_log > instrument_count_log_interval:
                    total = self._get_total_instruments()
                    self.logger.info(
                        f"Health monitor: {total} instruments registered, "
                        f"{self.ticks_received} ticks processed"
                    )
                    last_instrument_count_log = current_time
                
                # Periodic health check
                if current_time - last_health_check >= health_check_interval:
                    last_health_check = current_time
                    self.stats['last_health_check'] = current_time
                    
                    # =============================================================
                    # Skip health checks when market is closed (no ticks expected)
                    # =============================================================
                    from PKDevTools.classes.PKDateUtilities import PKDateUtilities
                    
                    # Check if we should be receiving ticks
                    is_holiday, holiday_name = PKDateUtilities.isTodayHoliday()
                    is_weekend = datetime.fromtimestamp(current_time).weekday() >= 5
                    is_market_open = PKDateUtilities.isTradingTime()
                    
                    # If market is closed, reset timers and skip checks
                    if is_holiday or is_weekend or not is_market_open:
                        with self._tick_lock:
                            self.last_any_tick_time = current_time
                            self._last_market_open_time = None
                            self._last_tick_by_instrument.clear()
                        if self._recovering:
                            self._recovering = False
                        time.sleep(health_check_interval)
                        continue

                    # Give every instrument a full stale window from market open
                    # (or monitor startup) before evaluating feed health.
                    if self._last_market_open_time is None:
                        with self._tick_lock:
                            self._last_market_open_time = current_time
                            self.last_any_tick_time = current_time
                            self._last_tick_by_instrument.clear()
                        time.sleep(health_check_interval)
                        continue
                    
                    # ========== EXISTING: Check any ticks at all ==========
                    with self._tick_lock:
                        time_since_last_any_tick = (
                            current_time - self.last_any_tick_time
                        )
                    
                    if time_since_last_any_tick > self.stale_threshold:
                        # NO ticks received for any instrument - critical!
                        dead_processes = self._get_dead_websocket_processes()
                        self.logger.error(
                            f"🛑 🛑 🛑 🛑 ❌ CRITICAL: No ticks received for ANY instrument for {time_since_last_any_tick:.1f}s "
                            f"Dead processes: {dead_processes}"
                        )
                        self._trigger_recovery()
                    else:
                        self._recover_if_majority_stale(current_time)
                    # Check for dead WebSocket processes
                    dead_processes = self._get_dead_websocket_processes()
                    if dead_processes and len(dead_processes) == len(self.watcher.client.ws_processes):
                        self.logger.warning(f"⚠️ Dead WebSocket processes detected: {dead_processes}")
                        self._trigger_recovery()
                        
                time.sleep(1)

            except SystemExit as e:
                self.stop()
                self.logger.error(f"🛑 🛑 🛑 🛑 🛑 🛑 🛑 🛑 Health monitor stopped. Forced Exit: {e} 🛑 🛑 🛑 🛑")
                raise  # Allow sys.exit() to propagate and stop the monitor
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Health monitor error: {e}")
                import traceback
                traceback.print_exc()
                time.sleep(5)
        
        self.logger.info("TickHealthMonitor stopped")


class JSONFileWriter:
    """Multiprocessing process to write ticks to JSON file with instrument_token as primary key"""

    def __init__(
        self, json_file_path, max_queue_size=0, log_level=0, writer_id=None
    ):
        self.json_file_path = json_file_path
        self.writer_id = writer_id or f"writer_{os.getpid()}"
        self.lock_file = json_file_path + ".lock"
        self.mp_context = multiprocessing.get_context(
            "spawn" if sys.platform.startswith("darwin") else "spawn"
        )
        self.data_queue = PKJoinableQueue(maxsize=max_queue_size, ctx=self.mp_context)
        self.stop_event = self.mp_context.Event()
        self.process = None
        self.kite_instruments = {}
        self.log_level = log_level
        self._started = False
        self.setupLogger()
        self.logger = default_logger()

    @contextmanager
    def _file_lock(self):
        """
        Context manager for file locking using flock
        Ensures only one process writes to the file at a time
        """
        lock_fd = None
        try:
            # Open lock file for writing (creates if doesn't exist)
            os.makedirs(os.path.dirname(os.path.abspath(self.lock_file)), exist_ok=True)
            lock_fd = open(self.lock_file, 'a+b')
            if fcntl is not None:
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
            elif os.name == "nt":
                import msvcrt

                lock_fd.seek(0)
                if os.fstat(lock_fd.fileno()).st_size == 0:
                    lock_fd.write(b"\0")
                    lock_fd.flush()
                lock_fd.seek(0)
                msvcrt.locking(lock_fd.fileno(), msvcrt.LK_LOCK, 1)
            self.logger.debug(f"Lock acquired by {self.writer_id}")
            yield
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error acquiring lock: {e}")
            raise
        finally:
            if lock_fd:
                try:
                    # Release lock
                    if fcntl is not None:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    elif os.name == "nt":
                        import msvcrt

                        lock_fd.seek(0)
                        msvcrt.locking(lock_fd.fileno(), msvcrt.LK_UNLCK, 1)
                    lock_fd.close()
                    self.logger.debug(f"Lock released by {self.writer_id}")
                except Exception as e:
                    self.logger.error(f"🛑 🛑 🛑 🛑 Error releasing lock: {e}")

    def _check_already_running(self):
        """Check if another writer process is already running using PID file"""
        pid_file = self.json_file_path + ".pid"
        if os.path.exists(pid_file):
            try:
                with open(pid_file, 'r') as f:
                    pid = int(f.read().strip())
                # Check if process with this PID is still running
                try:
                    os.kill(pid, 0)  # Signal 0 just checks if process exists
                    self.logger.warning(f"⚠️ Another JSON writer process (PID: {pid}) is already running!")
                    return True
                except OSError:
                    # Process not running, safe to start
                    self.logger.debug(f"Stale PID file found for PID {pid}, cleaning up")
                    os.unlink(pid_file)
            except (ValueError, IOError) as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Error reading PID file: {e}")
        return False

    def start(self, kite_instruments=None):
        """Start the JSON writer process only once"""
        if self._started and self.process and self.process.is_alive():
            self.logger.warning("⚠️ JSON writer already started, ignoring duplicate start")
            return
        
        # Check if another instance is already running
        if self._check_already_running():
            self.logger.error("🛑 🛑 🛑 🛑 Cannot start - another JSON writer instance is running")
            raise RuntimeError(f"Another JSON writer is already running for {self.json_file_path}")
        
        self.kite_instruments = kite_instruments or {}
        self.stop_event.clear()
        self.process = self.mp_context.Process(target=self._writer_loop)
        self.process.daemon = True
        try:
            self.process.start()
        except Exception:
            self.process = None
            raise
        self._started = True
        
        # Write PID file
        try:
            os.makedirs(os.path.dirname(os.path.abspath(self.json_file_path)), exist_ok=True)
            with open(self.json_file_path + ".pid", 'w') as f:
                f.write(str(self.process.pid))
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error writing PID file: {e}")
        
        self.logger.debug(f"JSON writer started with PID: {self.process.pid}")

    def setupLogger(self):
        if self.log_level > 0:
            os.environ["PKDevTools_Default_Log_Level"] = str(self.log_level)
        log.setup_custom_logger(
            "pkbrokersDB",
            self.log_level,
            trace=False,
            log_file_path="PKBrokers-DBlog.txt",
            filter=None,
        )

    def _deduplicate_data(self, data):
        """
        Deduplicate data by keeping the latest entry for each instrument_token
        based on last_updated timestamp
        """
        clean_data = {}
        
        for token, instrument_data in data.items():
            token_str = str(token)
            
            if token_str in clean_data:
                # Compare last_updated timestamps
                existing = clean_data[token_str].get('last_updated', '1970-01-01T00:00:00+00:00')
                new = instrument_data.get('last_updated', '1970-01-01T00:00:00+00:00')
                
                # Parse and compare timestamps
                try:
                    # Handle ISO format with timezone
                    existing_dt = datetime.fromisoformat(existing.replace('Z', '+00:00'))
                    new_dt = datetime.fromisoformat(new.replace('Z', '+00:00'))
                    
                    if new_dt > existing_dt:
                        clean_data[token_str] = instrument_data
                        self.logger.debug(f"Updated {token_str} with newer data")
                except (ValueError, TypeError) as e:
                    self.logger.debug(f"Error comparing timestamps for {token_str}: {e}")
                    # If can't parse, keep the existing one
                    pass
            else:
                clean_data[token_str] = instrument_data
        
        return clean_data

    def _validate_json_structure(self, data):
        """
        Validate that data can be properly serialized to JSON and has no structural issues
        
        Returns:
            tuple: (is_valid, validated_data, error_message)
        """
        try:
            # Test serialization
            json_str = json.dumps(data, default=str)
            
            # Test that it can be parsed back
            parsed = json.loads(json_str)
            
            # Check for data loss during serialization
            if len(parsed) != len(data):
                self.logger.warning(f"⚠️ Data loss detected: {len(data)} -> {len(parsed)}")
                return False, parsed, "Data loss during serialization"
            
            # Validate each instrument has required fields
            required_fields = ['instrument_token', 'trading_symbol', 'ohlcv' ] # 'last_updated'
            for token, instrument in parsed.items():
                missing_fields = [f for f in required_fields if f not in instrument]
                if missing_fields:
                    self.logger.warning(f"⚠️ Instrument {token} missing fields: {missing_fields}")
                    return False, parsed, f"Missing required fields: {missing_fields}"
                
                # Validate ohlcv has required fields
                ohlcv_fields = ['open', 'high', 'low', 'close', 'volume', 'timestamp']
                if 'ohlcv' in instrument:
                    missing_ohlcv = [f for f in ohlcv_fields if f not in instrument['ohlcv']]
                    if missing_ohlcv:
                        self.logger.warning(f"⚠️ Instrument {token} missing OHLCV fields: {missing_ohlcv}")
                        return False, parsed, f"Missing OHLCV fields: {missing_ohlcv}"
            
            return True, parsed, None
            
        except (TypeError, ValueError, json.JSONDecodeError) as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 JSON validation failed: {e}")
            return False, None, str(e)

    def _write_atomic(self, data):
        """
        Write data to file atomically using a temporary file
        """
        os.makedirs(os.path.dirname(os.path.abspath(self.json_file_path)), exist_ok=True)
        temp_file = self.json_file_path + ".tmp." + self.writer_id
        
        try:
            # Write to temporary file
            with open(temp_file, "w", encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False, default=str)
                f.flush()
                os.fsync(f.fileno())  # Ensure data is written to disk
            
            # Verify the temp file was written correctly
            if not os.path.exists(temp_file) or os.path.getsize(temp_file) == 0:
                raise IOError("Temporary file write failed")
            
            # Atomically replace the original file
            os.replace(temp_file, self.json_file_path)
            
            self.logger.debug(f"Successfully wrote {len(data)} instruments to {self.json_file_path}")
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error in atomic write: {e}")
            # Clean up temp file if it exists
            try:
                if os.path.exists(temp_file):
                    os.unlink(temp_file)
            except:
                pass
            raise

    def _save_to_file(self, data, validate=False):
        """
        Save data to JSON file with:
        1. File locking to prevent concurrent writes
        2. Deduplication to ensure unique instrument tokens
        3. JSON validation to ensure data integrity (optional for speed)
        4. Atomic writes to prevent corruption
        """
        temp_file = None
        try:
            # Step 1: Convert defaultdict to regular dict if needed
            if hasattr(data, 'default_factory'):
                data_dict = dict(data)
            else:
                data_dict = data
            
            self.logger.debug(f"Processing {len(data_dict)} raw entries")
            
            # Step 2: Deduplicate data (always do this)
            deduped_data = self._deduplicate_data(data_dict)
            self.logger.debug(f"After deduplication: {len(deduped_data)} unique instruments")
            
            # Step 3: Validate JSON structure (optional for speed)
            if validate:
                is_valid, validated_data, error_msg = self._validate_json_structure(deduped_data)
                
                if not is_valid:
                    self.logger.warning(f"⚠️ Data validation failed: {error_msg}")
                    if validated_data:
                        self.logger.warning("⚠️ Attempting to salvage by using parsed data")
                        validated_data = self._deduplicate_data(validated_data)
                    else:
                        self.logger.warning("⚠️ Data is corrupted beyond repair, skipping save")
                        return
            else:
                # Skip validation, use deduped data directly
                validated_data = deduped_data
            
            # Step 4: Acquire lock and write atomically
            with self._file_lock():
                self.logger.debug("Lock acquired, proceeding with atomic write")
                self._write_atomic(validated_data)
            
            self.logger.info(f"✅ Successfully saved {len(validated_data)} unique instruments to {self.json_file_path}")
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 ❌ Error saving JSON file: {e}")
            # Clean up temp file if it exists
            try:
                if temp_file and os.path.exists(temp_file):
                    os.unlink(temp_file)
            except:
                pass

    def _writer_loop(self):
        """Main writer loop running in separate process - OPTIMIZED for speed."""
        self.setupLogger()
        self.logger = default_logger()
        self.logger.debug(f"JSON file writer [{self.writer_id}] started for {self.json_file_path}")
        
        # Load existing data if file exists
        data = {}
        if os.path.exists(self.json_file_path):
            try:
                with open(self.json_file_path, "r") as f:
                    loaded_data = json.load(f)
                    data.update(loaded_data)
                self.logger.info(
                    f"Loaded existing data from {self.json_file_path} with {len(data.keys())} instruments."
                )
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Error loading JSON file: {e}")

        if self.kite_instruments:
            valid_tokens = {str(token) for token in self.kite_instruments}
            data = {
                str(token): row
                for token, row in data.items()
                if str(token) in valid_tokens
            }

        last_save_time = time.time()
        save_interval = JSON_SAVE_INTERVAL
        last_log_time = time.time()
        log_interval = DATA_QUEUE_LOG_INTERVAL
        processed_count = 0
        validation_counter = 0  # For periodic validation

        stopping = False
        while not stopping:
            try:
                # Process MULTIPLE ticks per iteration (batch processing)
                ticks_processed_this_loop = 0
                batch_size = JSON_WRITER_BATCH_SIZE
                temp_batch = []
                
                while ticks_processed_this_loop < batch_size:
                    try:
                        tick_data = self.data_queue.get(timeout=0.1)
                        
                        # CRITICAL FIX: Validate tick_data is dict, not tuple
                        if isinstance(tick_data, tuple):
                            self.logger.error(f"🛑 🛑 🛑 🛑 Received tuple instead of dict: {tick_data[:2] if len(tick_data) > 2 else tick_data}")
                            continue  # Skip malformed data
                        
                        if isinstance(tick_data, dict) and 'instrument_token' in tick_data:
                            temp_batch.append(tick_data)
                            processed_count += 1
                            ticks_processed_this_loop += 1
                        else:
                            self.logger.warning(f"⚠️ Skipping invalid tick data type: {type(tick_data)}")
                            
                    except Empty:
                        if self.stop_event.is_set():
                            stopping = True
                        break
                    except Exception as e:
                        self.logger.error(f"🛑 🛑 🛑 🛑 Error getting tick from queue: {e}")
                        break

                # Process batch
                if temp_batch:
                    for tick_data in temp_batch:
                        self._update_instrument_data(data, tick_data)

                # Save to file periodically
                current_time = time.time()
                if current_time - last_save_time >= save_interval:
                    validation_counter += 1
                    # Run full validation only every 5 saves to save CPU
                    validate = (validation_counter % 5 == 0)
                    self._save_to_file(data, validate=validate)
                    last_save_time = current_time
                    
                    if processed_count > 0:
                        self.logger.debug(
                            f"JSON writer processed {processed_count} ticks, total instruments: {len(data)}"
                        )
                        processed_count = 0
                
                # Log queue status periodically
                if current_time - last_log_time >= log_interval:
                    queue_size = self.data_queue.qsize()
                    if queue_size > 5000:
                        self.logger.warning(f"⚠️ JSON writer input queue backlog: {queue_size} items")
                    elif queue_size > 1000:
                        self.logger.debug(f"JSON writer queue size: {queue_size}")
                    last_log_time = current_time

                if not temp_batch and not stopping:
                    time.sleep(0.01)

            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 JSON writer error: {e}")
                import traceback
                traceback.print_exc()
                time.sleep(1)

        # Final save
        self._save_to_file(data, validate=True)
        self.logger.warning("⚠️ JSON writer process stopped")

    def _update_instrument_data(self, data, tick_data):
        """Update instrument data with latest tick information"""
        instrument_token = str(tick_data["instrument_token"])  # Ensure string key
        tick_timestamp = ensure_ist_datetime(
            tick_data.get("timestamp", datetime.now(IST))
        )
        timestamp_iso = tick_timestamp.isoformat()
        last_price = float(tick_data.get("last_price") or 0)
        if last_price <= 0:
            return

        existing = data.get(instrument_token)
        current_timestamp = None
        if existing:
            try:
                current_timestamp = ensure_ist_datetime(
                    existing["ohlcv"]["timestamp"]
                )
            except (KeyError, TypeError, ValueError):
                current_timestamp = None

        if current_timestamp and tick_timestamp.date() < current_timestamp.date():
            return

        new_trading_day = (
            current_timestamp is not None
            and tick_timestamp.date() != current_timestamp.date()
        )
        if new_trading_day:
            data.pop(instrument_token)

        if instrument_token not in data:
            # Initialize new instrument entry            
            try:
                trading_symbol = "NA"
                trading_symbol = self.kite_instruments[int(instrument_token)].tradingsymbol
            except (KeyError, TypeError, ValueError, AttributeError):
                if int(instrument_token) in NIFTY_50:
                    trading_symbol = "NIFTY 50"
                elif int(instrument_token) in BSE_SENSEX:
                    trading_symbol = "SENSEX"
            data[instrument_token] = {
                "instrument_token": int(instrument_token),
                "trading_symbol": trading_symbol,
                "ohlcv": {
                    "open": tick_data.get("open_price") or last_price,
                    "high": tick_data.get("high_price") or last_price,
                    "low": tick_data.get("low_price") or last_price,
                    "close": last_price,
                    "volume": tick_data.get("day_volume", 0),
                    "timestamp": timestamp_iso,
                },
                "prev_day_close": tick_data.get("prev_day_close", 0),
                "buy_quantity": tick_data.get("buy_quantity", 0),
                "sell_quantity": tick_data.get("sell_quantity", 0),
                "oi": tick_data.get("oi", 0),
                "market_depth": tick_data.get("depth", {"bid": [], "ask": []}),
                "last_updated": timestamp_iso,
                "tick_count": 0,
            }

        if current_timestamp and tick_timestamp < current_timestamp:
            return

        # Update OHLCV
        current_ohlcv = data[instrument_token]["ohlcv"]
        current_price = last_price
        open_price = float(tick_data.get("open_price") or 0)
        high_price = float(tick_data.get("high_price") or 0)
        low_price = float(tick_data.get("low_price") or 0)

        if open_price > 0:
            current_ohlcv["open"] = open_price
        current_ohlcv["high"] = max(
            float(current_ohlcv.get("high") or current_price),
            high_price,
            current_price,
        )
        current_ohlcv["low"] = min(
            float(current_ohlcv.get("low") or current_price),
            low_price or current_price,
            current_price,
        )

        # Update close and volume
        current_ohlcv["close"] = current_price
        current_ohlcv["volume"] = max(
            int(current_ohlcv.get("volume") or 0),
            int(tick_data.get("day_volume") or 0),
        )
        current_ohlcv["timestamp"] = timestamp_iso

        # Update OI, buy_quantity, sell_quantity, prev_day_close
        data[instrument_token]["oi"] = tick_data.get("oi", 0)
        data[instrument_token]["buy_quantity"] = tick_data.get("buy_quantity", 0)
        data[instrument_token]["sell_quantity"] = tick_data.get("sell_quantity", 0)
        data[instrument_token]["prev_day_close"] = tick_data.get("prev_day_close", 0)

        # Update market depth (always use latest depth)
        if "depth" in tick_data and tick_data["depth"]:
            data[instrument_token]["market_depth"] = tick_data["depth"]

        # Update metadata
        data[instrument_token]["last_updated"] = timestamp_iso
        data[instrument_token]["tick_count"] += 1

    def add_batch(self, tick_data_list):
        """Add valid ticks while preserving backpressure instead of dropping data."""
        if not tick_data_list:
            return True

        valid_count = 0
        for tick_data in tick_data_list:
            if not isinstance(tick_data, dict) or "instrument_token" not in tick_data:
                self.logger.warning(
                    f"⚠️ Skipping invalid tick in batch: {type(tick_data)}"
                )
                continue
            self.add_tick(tick_data)
            valid_count += 1

        return valid_count > 0

    def add_tick(self, tick_data):
        """Add tick data to the write queue - auto-convert Tick to dict if needed."""
        # If it's a Tick (namedtuple), convert to dict
        if isinstance(tick_data, tuple) and hasattr(tick_data, '_fields') and 'instrument_token' in tick_data._fields:
            tick_data = {
                "instrument_token": tick_data.instrument_token,
                "last_price": tick_data.last_price,
                "day_volume": tick_data.day_volume,
                "oi": tick_data.oi,
                "buy_quantity": tick_data.buy_quantity,
                "sell_quantity": tick_data.sell_quantity,
                "high_price": tick_data.high_price,
                "low_price": tick_data.low_price,
                "open_price": tick_data.open_price,
                "prev_day_close": tick_data.prev_day_close,
                "timestamp": ensure_ist_datetime(
                    tick_data.exchange_timestamp
                    or (
                        datetime.fromtimestamp(tick_data.last_trade_timestamp)
                        if tick_data.last_trade_timestamp
                        else None
                    )
                ).isoformat(),
                "depth": tick_data.depth,
                "websocket_index": getattr(tick_data, 'websocket_index', -1),
                "batch_index": getattr(tick_data, 'batch_index', -1),
            }
        if not isinstance(tick_data, dict) or "instrument_token" not in tick_data:
            self.logger.error("Cannot enqueue invalid tick data")
            return False
        if not self._started or not self.process:
            raise RuntimeError("JSON writer must be running before ticks can be enqueued")
        if not self.process.is_alive():
            self.logger.error("JSON writer process exited; restarting before enqueue")
            self.process.join(timeout=0)
            self._started = False
            self.start(kite_instruments=self.kite_instruments)

        while not self.stop_event.is_set():
            if not self.process.is_alive():
                raise RuntimeError("JSON writer process exited before accepting a tick")
            try:
                self.data_queue.put(tick_data, timeout=1)
                return True
            except Full:
                continue
        raise RuntimeError("JSON writer stopped before accepting a tick")

    def stop(self):
        """Stop the JSON writer"""
        self.stop_event.set()
        if self.process and self.process.is_alive():
            self.process.join(timeout=30)
            if self.process.is_alive():
                self.logger.error("JSON writer did not stop after draining its queue")
                self.process.terminate()
                self.process.join(timeout=5)
        self._started = False
        if self.process is not None and self.process.pid is not None:
            pid_file = self.json_file_path + ".pid"
            try:
                with open(pid_file, "r") as file:
                    owner_pid = int(file.read().strip())
            except FileNotFoundError:
                pass
            except (OSError, ValueError) as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Error reading PID file during cleanup: {e}")
            else:
                if owner_pid == self.process.pid:
                    try:
                        os.unlink(pid_file)
                    except FileNotFoundError:
                        pass
                    except OSError as e:
                        self.logger.error(f"🛑 🛑 🛑 🛑 Error cleaning up PID file: {e}")
        
        self.logger.warning("⚠️ JSON writer stopped")


class KiteTokenWatcher:
    """
    Consume ordered WebSocket ticks, update OHLCV state, and persist the latest
    instrument rows to JSON and optional database storage.

    Attributes:
        _watcher_queue: Queue for receiving raw ticks from WebSocket
        _db_queue: Queue for processed batches ready for database insertion
        _processing_thread: Thread for processing raw ticks
        _shutdown_event (Event): Event signal for graceful shutdown
        token_batches (list): List of token batches for WebSocket subscription
        client (ZerodhaWebSocketClient): WebSocket client instance
        logger (Logger): Logger instance for debugging and monitoring
        _db_instance (ThreadSafeDatabase): Database connection instance
    """

    def __init__(
        self,
        tokens=None,
        watcher_queue=None,
        client=None,
        json_output_path=None,
        shared_stats: dict = None,
    ):
        """
        Initialize the KiteTokenWatcher instance.

        Args:
            tokens (list): List of instrument tokens to watch. If empty, fetches all equities.
            watcher_queue (Queue): Custom queue for tick data. Creates default if not provided.
            client (ZerodhaWebSocketClient): Pre-configured WebSocket client.
            json_output_path (str): Path for JSON output file. If None, uses default.

        """
        self.mp_ctx = multiprocessing.get_context("spawn")
        self._watcher_queue = watcher_queue or PKJoinableQueue(
            maxsize=OPTIMAL_MAX_QUEUE_SIZE, ctx=self.mp_ctx
        )
        self._db_queue = multiprocessing.Queue(maxsize=OPTIMAL_MAX_QUEUE_SIZE)
        self._processing_thread = None
        self._client_start_thread = None
        self._tick_saver = None
        self._intraday_export_thread = None
        self._client_watchdog_thread = None
        self._shutdown_event = threading.Event()
        self._stop_queue = None
        self._stop_listener_thread = None
        self.log_level = (
            0
            if "PKDevTools_Default_Log_Level" not in os.environ.keys()
            else int(os.environ["PKDevTools_Default_Log_Level"])
        )

        tokens = list(tokens or [])
        # Split tokens according to the exchange connection limit.
        self.token_batches = [
            tokens[i : i + OPTIMAL_TOKEN_BATCH_SIZE]
            for i in range(0, len(tokens), OPTIMAL_TOKEN_BATCH_SIZE)
        ]

        self.client = client
        self.logger = default_logger()
        self.pickler = SimplePickler(logger=self.logger)
        self._db_instance = None
        
        # Initialize shared_stats properly
        self.shared_stats = shared_stats if shared_stats is not None else {}
        self.logger.debug(f"KiteTokenWatcher.__init__ received shared_stats: {dict(self.shared_stats) if self.shared_stats else 'None'}")
        
        # Initialize shared_stats with defaults
        if self.shared_stats is not None:
            self.shared_stats.setdefault('instrument_count', 0)
            self.shared_stats.setdefault('instruments_with_ticks', 0)
            self.shared_stats.setdefault('ticks_processed', 0)
            self.shared_stats.setdefault('uptime_seconds', 0)
            self.shared_stats.setdefault('candles_created', 0)
            self.shared_stats.setdefault('candles_completed', 0)
            self.shared_stats.setdefault('last_tick_time', 0)
            self.shared_stats.setdefault('start_time', time.time())

        # JSON file writer
        self.json_output_path = (
            json_output_path
            or os.environ.get("PKBROKERS_TICKS_PATH")
            or os.path.join(Archiver.get_user_data_dir(), "ticks.json")
        )

        self.json_writer = JSONFileWriter(
            json_file_path=self.json_output_path, log_level=self.log_level
        )
        self.json_writer.setupLogger()

        # Initialize in-memory candle store for high-performance candle access
        self._candle_store = get_candle_store(shared_stats=self.shared_stats)
        self._kite_instruments = {}
        self.ws_stop_event = None  # Add this for WebSocket stop signal
        # Add health monitor
        self.health_monitor = None
        self.user_id = None


            
    def set_ws_stop_event(self, event):
        """Set the stop event for WebSocket processes"""
        self.ws_stop_event = event
        self.logger.debug(f"ws_stop_event set to: {event}")
        
    def set_stop_queue(self, stop_queue):
        """
        Set a queue to listen for stop signals from parent process

        Args:
            stop_queue: multiprocessing.Queue instance to listen for stop signals
        """
        self._stop_queue = stop_queue
        self._start_stop_listener()

    def _start_stop_listener(self):
        """Start one thread to handle stop and test commands from the queue."""
        if self._stop_queue is None:
            return

        def listen_for_stop():
            while not self._shutdown_event.is_set():
                try:
                    # Check for stop signal with timeout to avoid blocking indefinitely
                    if self._stop_queue and not self._stop_queue.empty():
                        signal = self._stop_queue.get(timeout=0.1)
                        if signal == "STOP":
                            self.logger.warning(
                                "Received stop signal from launcher/orchestrator"
                            )
                            self.stop()
                            break
                        if signal == "FILL_QUEUE":
                            self._simulate_queue_fill()
                        elif signal == "DEADLOCK_CONSUMER":
                            self._simulate_deadlock()
                        elif signal == "CRASH_CONSUMER":
                            self._simulate_crash()
                    time.sleep(0.1)
                except Empty:
                    continue
                except Exception as e:
                    self.logger.error(f"🛑 🛑 🛑 🛑 Error in stop listener: {e}")
                    break

        self._stop_listener_thread = threading.Thread(
            target=listen_for_stop, daemon=True, name="StopListener"
        )
        self._stop_listener_thread.start()
        self.logger.debug("Started stop signal listener thread")

    def _watchdog(self):
        """Periodically check WebSocket client health and restart if dead."""
        while not self._shutdown_event.is_set():
            if self._shutdown_event.wait(CLIENT_WATCHDOG_HEALTH_CHECK_INTERVAL):
                break
            if self.client and hasattr(self.client, 'ws_processes'):
                alive = any(p.is_alive() for p in self.client.ws_processes)
                client_thread_alive = (
                    self._client_start_thread
                    and self._client_start_thread.is_alive()
                )
                if not alive and not client_thread_alive:
                    self.logger.warning("WebSocket client appears dead. Restarting...")
                    self.client.stop()
                    # Recreate and start
                    local_secrets = PKEnvironment().allSecrets
                    if self.ws_stop_event is not None:
                        self.ws_stop_event.clear()
                    self.client = ZerodhaWebSocketClient(
                        enctoken=os.environ.get("KTOKEN", local_secrets.get("KTOKEN", "")),
                        user_id=os.environ.get("KUSER", local_secrets.get("KUSER", "")),
                        token_batches=self.token_batches,
                        watcher_queue=self._watcher_queue,
                        db_conn=self._db_instance,
                        ws_stop_event=self.ws_stop_event,
                    )
                    self._client_start_thread = threading.Thread(
                        target=self._start_client,
                        daemon=True,
                        name="WebSocketClient",
                    )
                    self._client_start_thread.start()
            if (
                self.json_writer
                and self.json_writer.process
                and not self.json_writer.process.is_alive()
                and not self._shutdown_event.is_set()
            ):
                self.logger.error("JSON writer process died – restarting")
                self.json_writer.stop()
                self.json_writer.start(kite_instruments=self._kite_instruments)

    def _update_candle_store(self, tick):
        """
        Update the in‑memory candle store with a single tick.

        Args:
            tick: A Tick object (namedtuple) from the WebSocket.

        Returns:
            bool: True if the candle store was updated successfully, False otherwise.
        """
        try:
            # Get trading symbol from kite_instruments if available
            trading_symbol = ""
            if tick.instrument_token in self._kite_instruments:
                trading_symbol = getattr(
                    self._kite_instruments[tick.instrument_token], 'tradingsymbol', ''
                )

            # Prepare dictionary in the format expected by CandleStore.process_tick()
            tick_for_candle = {
                'instrument_token': tick.instrument_token,
                'last_price': tick.last_price or 0,
                'day_volume': tick.day_volume or 0,
                'oi': tick.oi or 0,
                'exchange_timestamp': tick.exchange_timestamp
                or (
                    datetime.fromtimestamp(tick.last_trade_timestamp)
                    if tick.last_trade_timestamp
                    else time.time()
                ),
                'trading_symbol': trading_symbol,
                'type': 'tick',
                # Additional fields that process_tick might use
                'last_quantity': tick.last_quantity or 0,
                'avg_price': tick.avg_price or 0,
                'open_price': tick.open_price or 0,
                'high_price': tick.high_price or 0,
                'low_price': tick.low_price or 0,
                'prev_day_close': tick.prev_day_close or 0,
                'last_trade_timestamp': tick.last_trade_timestamp or 0,
                'oi_day_high': tick.oi_day_high or 0,
                'oi_day_low': tick.oi_day_low or 0,
            }

            # Process the tick in candle store
            result = self._candle_store.process_tick(tick_for_candle)

            # Update shared_stats if present
            if result and hasattr(self, 'shared_stats') and self.shared_stats is not None:
                self.shared_stats['ticks_processed'] = self._candle_store.stats.get('ticks_processed', 0)
                self.shared_stats['instruments_with_ticks'] = self._candle_store.stats.get('instruments_with_ticks', 0)
                self.shared_stats['instrument_count'] = len(self._candle_store.instruments)

            if not result:
                self.logger.debug(f"Failed to update candle store for {trading_symbol or tick.instrument_token}")

            return result

        except Exception as e:
            self.logger.debug(f"Error updating candle store for token {tick.instrument_token}: {e}")
            return False
        
    def watch(self, test_mode=False):
        """
        Start watching market data for configured tokens.

        This method:
        1. Fetches tokens if not provided during initialization
        2. Initializes WebSocket client if not provided
        3. Starts processing and database threads
        4. Begins WebSocket connection with 30-second batch intervals

        Raises:
            Exception: If WebSocket connection fails or token fetch fails
        """
        max_token_retries = 5
        for attempt in range(max_token_retries):
            token = PKEnvironment().KTOKEN
            if token and len(token) > 10:
                break
            self.logger.warning(f"⚠️ Token missing (attempt {attempt+1}/{max_token_retries}), refreshing...")
            try:
                from pkbrokers.kite.examples.externals import kite_auth
                kite_auth()
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Token refresh failed: {e}")
                time.sleep(30)
        else:
            self.logger.critical("🛑 🛑 🛑 🛑 Cannot obtain KTOKEN after retries. Exiting.")
            return
        local_secrets = PKEnvironment().allSecrets
        self._db_instance = self._get_database()

        # Auto-fetch tokens if none provided
        if len(self.token_batches) == 0:
            tokens = self._fetch_tokens_with_fallback()
            
            if len(tokens) == 0:
                raise RuntimeError(
                    "No NSE cash-equity instruments were found; refusing to start "
                    "an incomplete or index-only capture."
                )
            
            # Update shared_stats with instrument count
            if self.shared_stats is not None:
                self.shared_stats['instrument_count'] = len(tokens)
                self.logger.debug(f"Updated shared_stats instrument_count = {len(tokens)}")
            
            self.token_batches = [
                tokens[i : i + OPTIMAL_TOKEN_BATCH_SIZE]
                for i in range(0, len(tokens), OPTIMAL_TOKEN_BATCH_SIZE)
            ]
            
            self.logger.info(f"Created {len(self.token_batches)} token batches with {len(tokens)} total instruments")

        # Now start JSON writer with fully populated mapping
        self.json_writer.start(kite_instruments=self._kite_instruments)
        time.sleep(JSON_PROCESS_SPIN_OFF_WAIT_TIME_SEC)
        
        self.logger.debug(
            f"Fetched tokens. Divided into {len(self.token_batches)} batches."
        )

        # Initialize WebSocket client if not provided
        if self.client is None:
            self.logger.debug(f"Creating WebSocket client with ws_stop_event: {self.ws_stop_event}")
            self.client = ZerodhaWebSocketClient(
                enctoken=os.environ.get(
                    "KTOKEN", local_secrets.get("KTOKEN", "You need your Kite token")
                ),
                user_id=os.environ.get(
                    "KUSER", local_secrets.get("KUSER", "You need your Kite user")
                ),
                token_batches=self.token_batches,
                watcher_queue=self._watcher_queue,
                db_conn=self._db_instance,
                ws_stop_event=self.ws_stop_event,
            )

        # Start health monitor after client is initialized
        self.user_id = os.environ.get("KUSER", local_secrets.get("KUSER", ""))
        self.health_monitor = TickHealthMonitor(
            self, stale_threshold_seconds=STALE_THRESHOLD_SECONDS
        )
        self.health_monitor.start()
        
        try:
            # Start tick saver process
            if self._db_instance:
                self._tick_saver = TickSaver(self._db_queue, self._db_instance)
                self._tick_saver.start()
                time.sleep(DB_PROCESS_SPIN_OFF_WAIT_TIME_SEC)
            
            # Start processing threads
            self._processing_thread = threading.Thread(
                target=self._process_ticks, daemon=True, name="TickProcessor"
            )
            self._processing_thread.start()
            self._start_periodic_intraday_export()

            self.logger.debug("Started tick processing and database threads")
            self._client_start_thread = threading.Thread(
                target=self._start_client, daemon=True, name="WebSocketClient"
            )
            self._client_start_thread.start()
            # Start client watchdog threads
            self._client_watchdog_thread = threading.Thread(
                target=self._watchdog, daemon=True, name="client_watchdog"
            )
            self._client_watchdog_thread.start()
            self._client_start_thread.join()
            if not test_mode:
                self._shutdown_event.wait()

        except KeyboardInterrupt:
            self.logger.warning("⚠️ Keyboard interrupt received, shutting down...")
            self.stop()
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error in client: {e}")
            self.stop()

    def _start_periodic_intraday_export(self):
        """Persist the current intraday candles while the exchange is open."""
        if self._intraday_export_thread and self._intraday_export_thread.is_alive():
            return

        def export_intraday_periodically():
            try:
                from pkbrokers.bot.dataSharingManager import DataSharingManager

                results_dir = os.path.join(os.getcwd(), "results", "Data")
                os.makedirs(results_dir, exist_ok=True)
                data_mgr = DataSharingManager(data_dir=results_dir)
            except Exception as e:
                self.logger.error(f"Failed to initialize periodic intraday export: {e}")
                return

            while not self._shutdown_event.wait(
                INTRADAY_PKL_EXPORT_INTERVAL_SECONDS
            ):
                try:
                    if not PKDateUtilities.isTradingTime():
                        continue
                    data_mgr.export_intraday_candles_to_pkl(self._candle_store)
                except Exception as e:
                    self.logger.error(f"Periodic intraday candle export failed: {e}")

        self._intraday_export_thread = threading.Thread(
            target=export_intraday_periodically,
            daemon=True,
            name="IntradayPklExporter",
        )
        self._intraday_export_thread.start()

    def _fetch_tokens_with_fallback(self) -> List[int]:
        """Fetch instrument tokens with multiple fallback strategies."""
        tokens = []
        local_secrets = PKEnvironment().allSecrets
        API_KEY = "kitefront"
        ACCESS_TOKEN = os.environ.get(
            "KTOKEN", local_secrets.get("KTOKEN", "You need your Kite token")
        )
        kite = KiteInstruments(api_key=API_KEY, access_token=ACCESS_TOKEN)

        try:
            if kite.get_instrument_count() == 0:
                kite.sync_instruments(force_fetch=True)
            instruments = kite.fetch_instruments()
            self._kite_instruments = kite.kite_instruments if len(instruments) > 0 else {}
        except Exception as db_error:
            self.logger.warning(f"⚠️ Database unavailable, using fallback: {db_error}")
            self._kite_instruments = {}
            instruments = []
        
        for token, inst in self._kite_instruments.items():
            if hasattr(inst, 'tradingsymbol'):
                self._candle_store.register_instrument(int(token), inst.tradingsymbol)
        try:
            tokens = [int(instrument.instrument_token) for instrument in instruments]
            self.logger.debug(f"Got {len(tokens)} current NSE EQ instruments from Kite")
            if tokens:
                self._register_loaded_tokens(tokens)
        except Exception as db_error:
            self.logger.warning(f"⚠️ Could not use fetched instruments, using cached DB: {db_error}")
            tokens = []

        if not tokens:
            try:
                equities = kite.get_equities(column_names="instrument_token")
                tokens = kite.get_instrument_tokens(equities=equities)
                self.logger.debug(f"Got {len(tokens)} cached NSE EQ tokens")
                if tokens:
                    self._register_loaded_tokens(tokens)
            except Exception as db_error:
                self.logger.warning(f"⚠️ Could not get cached NSE EQ instruments: {db_error}")
                tokens = []
        
        if len(tokens) == 0:
            self.logger.warning("⚠️ No tokens from DB, applying fallback strategies...")
            
            # Fallback 0: Use kite_instruments directly
            if self._kite_instruments and len(self._kite_instruments) > 0:
                tokens = [int(token) for token in self._kite_instruments.keys()]
                self.logger.debug(f"Using {len(tokens)} tokens from kite_instruments")
                if tokens:
                    self._register_loaded_tokens(tokens)
            
            # Fallback 1: Fetch NSE equity symbols from PKScreener
            if len(tokens) == 0:
                try:
                    import pandas as pd
                    import requests
                    from io import StringIO

                    self.logger.debug("Fetching NSE instrument CSV as a final fallback...")
                    kite_url = "https://api.kite.trade/instruments/NSE"
                    kite_response = requests.get(
                        kite_url, headers=kite.headers, timeout=60
                    )
                    kite_response.raise_for_status()
                    kite_df = pd.read_csv(StringIO(kite_response.text))
                    eq_df = kite_df[
                        (kite_df['exchange'] == 'NSE')
                        & (kite_df['segment'] == 'NSE')
                        & (kite_df['instrument_type'] == 'EQ')
                    ]
                    tokens = eq_df['instrument_token'].astype(int).tolist()
                    self.logger.debug(f"Mapped {len(tokens)} NSE EQ instruments")
                    for _, row in eq_df.iterrows():
                        token = int(row['instrument_token'])
                        self._kite_instruments[token] = SimpleNamespace(
                            tradingsymbol=row.get('tradingsymbol', str(token))
                        )
                        self._candle_store.register_instrument(
                            token,
                            row.get('tradingsymbol', str(token)),
                        )
                    if tokens:
                        self._register_loaded_tokens(tokens)
                except Exception as pkscreener_error:
                    self.logger.warning(f"⚠️ NSE instrument CSV fallback failed: {pkscreener_error}")
            
        return sorted(set(int(token) for token in tokens))

    def _get_database(self):
        """
        Get or create the thread-safe database instance.

        Returns:
            ThreadSafeDatabase: Database instance for tick storage

        Note: Uses lazy initialization to avoid unnecessary database connections
        """
        if PKEnvironment().DB_TICKS and int(PKEnvironment().DB_TICKS) > 0:
            if self._db_instance is None:
                from pkbrokers.kite.threadSafeDatabase import ThreadSafeDatabase

                self._db_instance = ThreadSafeDatabase()
            return self._db_instance
        return None

    def _tick_to_dict(self, tick):
        """Convert a Tick object to a dictionary for JSON writer."""
        return {
            "instrument_token": tick.instrument_token,
            "timestamp": ensure_ist_datetime(
                tick.exchange_timestamp
                or (
                    datetime.fromtimestamp(tick.last_trade_timestamp)
                    if tick.last_trade_timestamp
                    else None
                )
            ).isoformat(),
            "last_price": tick.last_price or 0,
            "day_volume": tick.day_volume or 0,
            "oi": tick.oi or 0,
            "buy_quantity": tick.buy_quantity or 0,
            "sell_quantity": tick.sell_quantity or 0,
            "high_price": tick.high_price or 0,
            "low_price": tick.low_price or 0,
            "open_price": tick.open_price or 0,
            "prev_day_close": tick.prev_day_close or 0,
            "depth": self._extract_depth(tick),
            "websocket_index": getattr(tick, 'websocket_index', -1),
            "batch_index": getattr(tick, 'batch_index', -1),
        }
    

            



            
    def _sink_ticks(self, sink_queue):
        """Persist ticks (JSON writer + DB) off the candle-store hot path.

        Slow disk/DB back-pressure used to block the single processing thread
        for up to 1s per tick, delaying candle-store updates for every
        instrument. Sinks now drain here so the candle store stays current.
        """
        from queue import Full

        while True:
            tick = sink_queue.get()
            try:
                if tick is None:
                    break
                try:
                    tick_dict = self._tick_to_dict(tick)
                    self.json_writer.add_tick(tick_dict)
                    if self._db_instance:
                        try:
                            self._db_queue.put(tick_dict, timeout=1)
                        except Full:
                            self.logger.warning("⚠️ DB queue full; tick not persisted to DB")
                except Exception as e:
                    self.logger.error(f"🛑 🛑 🛑 🛑 Tick sink error: {e}")
            finally:
                sink_queue.task_done()

    def _process_ticks(self):
        """
        Process ticks in receive order so candle updates for an instrument cannot race.

        Only the cheap, latency-critical work (health + candle store) runs here.
        Persistence is handed to a dedicated sink thread via a bounded queue.
        """
        import queue as std_queue
        from pkbrokers.kite.ticks import Tick
        from queue import Empty

        sink_queue = std_queue.Queue(maxsize=OPTIMAL_MAX_QUEUE_SIZE)
        sink_thread = threading.Thread(
            target=self._sink_ticks, args=(sink_queue,), daemon=True, name="tick-sink"
        )
        sink_thread.start()
        processed = 0
        dropped = 0
        last_drop_log = 0.0

        try:
            while True:
                try:
                    try:
                        tick = self._watcher_queue.get(timeout=0.05)
                    except Empty:
                        if self._shutdown_event.is_set():
                            break
                        continue
                    except (ValueError, EOFError, OSError):
                        # Queue closed while consumers still running — shutdown in progress
                        break

                    try:
                        if isinstance(tick, Tick):
                            if self.health_monitor:
                                self.health_monitor.record_tick(
                                    tick.instrument_token,
                                    getattr(tick, 'websocket_index', None),
                                    getattr(tick, 'batch_index', None)
                                )

                            self._update_candle_store(tick)
                            try:
                                sink_queue.put_nowait(tick)
                            except std_queue.Full:
                                dropped += 1
                                if time.time() - last_drop_log > 60:
                                    self.logger.warning(
                                        f"⚠️ Persistence sink saturated; {dropped} ticks not persisted "
                                        f"(candle store unaffected)"
                                    )
                                    last_drop_log = time.time()
                        else:
                            self.logger.warning(
                                f"Skipping invalid tick from WebSocket queue: {type(tick)}"
                            )
                    finally:
                        self._watcher_queue.task_done()

                    # qsize() on a multiprocessing queue is a syscall; sample it.
                    processed += 1
                    if processed % 500 == 0 and self.health_monitor:
                        qsize = self._watcher_queue.qsize()
                        if qsize > 20000:
                            self.health_monitor.signal_queue_backlog(qsize)

                except KeyboardInterrupt:
                    self.logger.warning("⚠️ Keyboard interrupt received in processing thread")
                    break
                except Exception as e:
                    self.logger.error(f"🛑 🛑 🛑 🛑 Unexpected error in tick processing: {e}")
                    continue
        finally:
            # Drain persisted ticks, then stop the sink thread.
            try:
                sink_queue.put(None, timeout=5)
                sink_thread.join(timeout=30)
            except Exception:
                pass

    def _start_client(self):
        client = self.client
        try:
            client.start()
        except Exception as e:
            self.logger.error(f"WebSocket client exited with an error: {e}", exc_info=True)
        





    def _prepare_batch_for_insertion(self, tick_batch):
        """
        Simplified batch preparation for database insertion.

        Args:
            tick_batch (dict): Dictionary of instrument tokens to ticks

        Returns:
            list: Processed data ready for database insertion

        Note: This is a fallback method and doesn't include full OHLCV processing
        """
        processed_batch = []

        for instrument_token, ticks in tick_batch.items():
            if not ticks:
                continue

            latest_tick = ticks[0]
            timestamp = datetime.fromtimestamp(latest_tick.exchange_timestamp)

            processed = {
                "instrument_token": latest_tick.instrument_token,
                "timestamp": ensure_ist_datetime(timestamp),
                "last_price": latest_tick.last_price or 0,
                "day_volume": latest_tick.day_volume or 0,
                "oi": latest_tick.oi or 0,
                "buy_quantity": latest_tick.buy_quantity or 0,
                "sell_quantity": latest_tick.sell_quantity or 0,
                "high_price": latest_tick.high_price or 0,
                "low_price": latest_tick.low_price or 0,
                "open_price": latest_tick.open_price or 0,
                "prev_day_close": latest_tick.prev_day_close or 0,
                "depth": self._extract_depth(latest_tick)
                if hasattr(latest_tick, "depth")
                else {},
            }
            processed_batch.append(processed)

        return processed_batch

    def _extract_depth(self, tick):
        """
        Extract market depth data from a tick.

        Args:
            tick: The tick object containing depth information

        Returns:
            dict: Market depth data with bid/ask information
        """
        depth = {"bid": [], "ask": []}

        if not hasattr(tick, "depth"):
            return depth

        for i in range(1, 6):
            # Process bids
            bid_price = getattr(tick.depth, f"buy_{i}_price", 0)
            bid_quantity = getattr(tick.depth, f"buy_{i}_quantity", 0)
            bid_orders = getattr(tick.depth, f"buy_{i}_orders", 0)

            if bid_price and bid_quantity:
                depth["bid"].append(
                    {
                        "price": bid_price,
                        "quantity": bid_quantity,
                        "orders": bid_orders,
                    }
                )

            # Process asks
            ask_price = getattr(tick.depth, f"sell_{i}_price", 0)
            ask_quantity = getattr(tick.depth, f"sell_{i}_quantity", 0)
            ask_orders = getattr(tick.depth, f"sell_{i}_orders", 0)

            if ask_price and ask_quantity:
                depth["ask"].append(
                    {
                        "price": ask_price,
                        "quantity": ask_quantity,
                        "orders": ask_orders,
                    }
                )

        return depth

    def _atomic_pickle_dump(self, data: Dict, filepath: str):
        """Atomically write pickle file using temporary file."""
        import tempfile
        import shutil
        
        temp_fd, temp_path = tempfile.mkstemp(
            suffix='.pkl.tmp',
            prefix=os.path.basename(filepath) + '.',
            dir=os.path.dirname(filepath)
        )
        
        try:
            with os.fdopen(temp_fd, 'wb') as f:
                pickle.dump(data, f, protocol=pickle.HIGHEST_PROTOCOL)
                f.flush()
                os.fsync(f.fileno())
            
            # Verify the temp file is valid
            with open(temp_path, 'rb') as f:
                test_data = pickle.load(f)
            
            # Replace original with temp file
            shutil.move(temp_path, filepath)
            self.logger.info(f"Atomically saved pickle to {filepath}")
            
        except Exception as e:
            os.unlink(temp_path)
            self.logger.error(f"🛑 🛑 🛑 🛑 Failed to atomically save pickle: {e}")
            raise
    
    def _register_loaded_tokens(self, tokens: List[int]):
        """Helper method to update shared_stats and candle_store when tokens are loaded."""
        if not tokens:
            return
        
        # Update shared_stats
        if self.shared_stats is not None:
            self.shared_stats['instrument_count'] = len(tokens)
            self.logger.info(f"Updated shared_stats: instrument_count = {len(tokens)}")
        
        # Register instruments with candle store
        for token in tokens:
            symbol = "N/A"
            if self._kite_instruments and token in self._kite_instruments:
                symbol = getattr(self._kite_instruments[token], 'tradingsymbol', 'N/A')
            self._candle_store.register_instrument(int(token), symbol)
            if hasattr(self, 'health_monitor') and self.health_monitor:
                self.health_monitor.last_any_tick_time = time.time()
                
    def get_candles(
        self,
        symbol: str = None,
        instrument_token: int = None,
        interval: str = '5m',
        count: int = 50,
    ):
        """
        Get candles for an instrument from the in-memory store.
        
        Args:
            symbol: Trading symbol (e.g., "RELIANCE")
            instrument_token: Instrument token (alternative to symbol)
            interval: Candle interval ('1m', '2m', '3m', '4m', '5m', '10m', '15m', '30m', '60m', 'day')
            count: Number of candles to return
            
        Returns:
            List of candle dictionaries
        """
        return self._candle_store.get_candles(
            instrument_token=instrument_token,
            trading_symbol=symbol,
            interval=interval,
            count=count,
        )
    
    def get_candles_df(
        self,
        symbol: str = None,
        instrument_token: int = None,
        interval: str = '5m',
        count: int = 50,
    ):
        """
        Get candles as a pandas DataFrame.
        
        Args:
            symbol: Trading symbol
            instrument_token: Instrument token
            interval: Candle interval
            count: Number of candles
            
        Returns:
            DataFrame with OHLCV columns
        """
        return self._candle_store.get_ohlcv_dataframe(
            instrument_token=instrument_token,
            trading_symbol=symbol,
            interval=interval,
            count=count,
        )
    
    def get_day_ohlcv(self, symbol: str = None, instrument_token: int = None):
        """Get today's OHLCV data for an instrument."""
        return self._candle_store.get_day_ohlcv(
            instrument_token=instrument_token,
            trading_symbol=symbol,
        )
    
    def get_all_day_ohlcv(self):
        """Get today's OHLCV for all instruments."""
        return self._candle_store.get_all_instruments_ohlcv(interval='day')
    
    def get_candle_store_stats(self):
        """Get statistics from the candle store."""
        return self._candle_store.get_stats()
    
    def export_candle_store(self, pickle_path: str = None, json_path: str = None):
        """
        Export candle store data to files.
        
        Args:
            pickle_path: Path for pickle file (optional)
            json_path: Path for ticks.json file (optional)
        """
        if json_path:
            self._candle_store.save_ticks_json(json_path)
        elif json_path is None:
            self._candle_store.save_ticks_json(self.json_output_path)
        
        if pickle_path:
            data = self._candle_store.export_to_pickle_format()
            import pickle
            with open(pickle_path, 'wb') as f:
                pickle.dump(data, f, protocol=pickle.HIGHEST_PROTOCOL)
            self.logger.info(f"Exported candle store to {pickle_path}")

    def stop(self):
        """
        Graceful shutdown of all components.

        This method ensures:
        - Proper signaling to all threads
        - Cleanup of remaining data
        - Timeout-based thread termination
        - Resource cleanup
        """
        self.logger.info("Initiating graceful shutdown...")
        
        # Stop health monitor
        if self.health_monitor:
            self.health_monitor.stop()

        # Signal WebSocket processes to stop if we have the event
        if self.ws_stop_event:
            self.logger.info("Signaling WebSocket processes to stop...")
            self.ws_stop_event.set()
        
        # Stop WebSocket client first to stop receiving new ticks
        if self.client:
            try:
                self.client.stop()
                self.logger.warning("⚠️ WebSocket client stopped")
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Error stopping client: {e}")

        self._shutdown_event.set()
        thread_timeout = THREAD_JOIN_TIMEOUT
        if self._processing_thread and self._processing_thread.is_alive():
            self._processing_thread.join(timeout=thread_timeout)
            if self._processing_thread.is_alive():
                self.logger.warning("⚠️ Processing thread did not terminate gracefully")

        if self._intraday_export_thread and self._intraday_export_thread.is_alive():
            self._intraday_export_thread.join()

        if self.json_writer:
            self.json_writer.stop()

        if self._tick_saver:
            self._tick_saver.stop()
        
        # Save candle store data before shutdown
        try:
            self._candle_store.save_ticks_json(self.json_output_path)
            self.logger.info("Saved candle store to ticks.json")
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error saving candle store: {e}")
        
        # Export pkl files with candle data
        try:
            from pkbrokers.bot.dataSharingManager import DataSharingManager
            from datetime import datetime
            import os
            import shutil
            
            # Use results/Data directory relative to cwd for workflow compatibility
            results_dir = os.path.join(os.getcwd(), "results", "Data")
            os.makedirs(results_dir, exist_ok=True)
            
            # Create data manager with the correct directory
            data_mgr = DataSharingManager(data_dir=results_dir)
            
            # Export daily candles to pkl (with historical merge)
            self.logger.info("Starting daily pkl export with historical merge...")
            success_daily, daily_path = data_mgr.export_daily_candles_to_pkl(self._candle_store, merge_with_historical=True)
            
            if success_daily and daily_path:
                file_size = os.path.getsize(daily_path) / (1024 * 1024)
                self.logger.info(f"Exported daily candles to: {daily_path} ({file_size:.2f} MB)")
                
                # USE ATOMIC WRITE for the date-suffixed copy
                _, file_name = Archiver.afterMarketStockDataExists()
                if file_name is not None and len(file_name) > 0:
                    today_suffix = file_name.replace('.pkl','').replace('stock_data_','')
                else:
                    today_suffix = datetime.now().strftime('%d%m%Y')
                
                dest_daily = os.path.join(results_dir, f"stock_data_{today_suffix}.pkl")
                if daily_path != dest_daily:
                    # Read the file and write atomically
                    with open(daily_path, 'rb') as src:
                        data = pickle.load(src)
                    self._atomic_pickle_dump(data, dest_daily)
                    self.logger.info(f"Created date-suffixed copy using atomic write: stock_data_{today_suffix}.pkl")
            else:
                self.logger.warning("⚠️ Daily pkl export failed or no data")
            
            # Export intraday candles to pkl
            self.logger.info("Starting intraday pkl export...")
            success_intraday, intraday_path, latest_date = data_mgr.export_intraday_candles_to_pkl(self._candle_store)
            if success_intraday and intraday_path:
                file_size = os.path.getsize(intraday_path) / (1024 * 1024)
                self.logger.info(f"Exported intraday candles for date {latest_date} to: {intraday_path} ({file_size:.2f} MB)")
                
                # Also create date-suffixed copy
                dest_intraday = os.path.join(results_dir, f"intraday_stock_data_{today_suffix}.pkl")
                if intraday_path != dest_intraday:
                    shutil.copy(intraday_path, dest_intraday)
                    self.logger.info(f"Created date-suffixed copy: intraday_stock_data_{today_suffix}.pkl")
            else:
                self.logger.warning("⚠️ Intraday pkl export from candle store failed, trying ticks.json fallback...")
                
                # Fallback: convert ticks.json directly to intraday pkl
                ticks_json_path = os.path.join(results_dir, "ticks.json")
                if not os.path.exists(ticks_json_path):
                    ticks_json_path = self.json_output_path
                
                if os.path.exists(ticks_json_path):
                    self.logger.info(f"Converting ticks.json from {ticks_json_path} to intraday pkl...")
                    success_ticks, ticks_pkl_path = data_mgr.convert_ticks_json_to_pkl(ticks_json_path)
                    if success_ticks:
                        self.logger.info(f"Successfully converted ticks.json to pkl: {ticks_pkl_path}")
                    else:
                        self.logger.warning("⚠️ Failed to convert ticks.json to pkl")
                else:
                    self.logger.warning(f"⚠️ No ticks.json found at {ticks_json_path}")
                
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error exporting pkl files: {e}")

        # Wait for threads with reasonable timeouts
        if self._client_watchdog_thread and self._client_watchdog_thread.is_alive():
            self._client_watchdog_thread.join(timeout=thread_timeout)
            if self._client_watchdog_thread.is_alive():
                self.logger.warning("⚠️ Client Watchdog thread did not terminate gracefully")

        self.logger.info("Shutdown complete")

    def __del__(self):
        """
        Ensure cleanup on object destruction.

        Serves as safety net for resource cleanup if stop() wasn't called.
        """
        if not self._shutdown_event.is_set():
            self.logger.debug("Auto-cleanup in destructor")
            self.stop()

    def _simulate_queue_fill(self):
        """Fill the _watcher_queue with dummy ticks to cause backpressure."""
        from pkbrokers.kite.ticks import Tick
        dummy_tick = Tick(
            instrument_token=999999,
            last_price=100,
            exchange_timestamp=time.time(),
            # other fields can be default
        )
        for _ in range(50000):  # 50k dummy ticks
            self._watcher_queue.put(dummy_tick)
        self.logger.warning("Simulated queue fill: 50k dummy ticks inserted")

    def _simulate_deadlock(self):
        """Acquire a lock and never release, causing the consumer thread to hang."""
        self._deadlock_lock = threading.Lock()
        self._deadlock_lock.acquire()
        self.logger.warning("Simulated deadlock – consumer will hang")
        # The deadlock will affect the next time the lock is needed; we can put a blocking get on a queue as well.

    def _simulate_crash(self):
        """Raise an unhandled exception inside the consumer thread."""
        self.logger.warning("Simulated crash – raising exception")
        raise RuntimeError("Simulated crash for testing recovery")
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

from asyncio.log import logger
import multiprocessing
import os
import json
import signal
import sys
import time
import pytz
import pickle
from datetime import datetime
import shutil
from datetime import time as dt_time
from typing import Optional
from pkbrokers.kite.inMemoryCandleStore import get_candle_store
from PKDevTools.classes import Archiver
from PKDevTools.classes.PKDateUtilities import PKDateUtilities
from datetime import timezone
import requests
from PKDevTools.classes.log import default_logger
from PKDevTools.classes import log
import threading
import queue
from pkbrokers.kite.examples.pkkite import setupLogger
from PKDevTools.classes.Environment import PKEnvironment

# macOS fork safety
if sys.platform.startswith("darwin"):
    os.environ["OBJC_DISABLE_INITIALIZE_FORK_SAFETY"] = "YES"
    os.environ["NO_FORK_SAFETY"] = "YES"

if __name__ == "__main__":
    multiprocessing.freeze_support()

WAIT_TIME_SEC_CLOSING_ANOTHER_RUNNING_INSTANCE = 10
MAX_STALE_SECONDS = 120  # 2 minutes
MAX_REFRESH_INTERVAL = 60  # 1 minute
KOLKATA_TZ = pytz.timezone("Asia/Kolkata")
MAX_NETWORK_TIMEOUT = 5
# NSE calendar: holidays, and special sessions on weekends (see PKTickOrchestrator.is_nse_trading_day)
NSE_CALENDAR_URL = "https://raw.githubusercontent.com/pkjmesra/PKScreener/main/.github/dependencies/nse-holidays.json"

class StatsCollector:
    """Dedicated process to collect and serve stats"""
    
    def __init__(self):
        self.manager = multiprocessing.Manager()
        self.stats = self.manager.dict({
            'instrument_count': 0,
            'instruments_with_ticks': 0,
            'ticks_processed': 0,
            'uptime_seconds': 0,
            'candles_created': 0,
            'candles_completed': 0,
            'last_updated': time.time()
        })
        self.update_queue = self.manager.Queue()
        self.stop_event = self.manager.Event()
        self.process = None
    
    def start(self):
        """Start the stats collector process"""
        self.process = multiprocessing.Process(target=self._run)
        self.process.daemon = True
        self.process.start()
    
    def _run(self):
        """Main collector loop"""
        logger = default_logger()
        logger.info("Stats collector started")
        
        while not self.stop_event.is_set():
            try:
                # Process any updates from the queue
                while not self.update_queue.empty():
                    update = self.update_queue.get_nowait()
                    if isinstance(update, dict):
                        for key, value in update.items():
                            if key in self.stats:
                                self.stats[key] = value
                
                # Update uptime
                self.stats['uptime_seconds'] = time.time() - self.stats.get('start_time', time.time())
                
                time.sleep(1)
                
            except Exception as e:
                logger.error(f"🛑 🛑 🛑 🛑 Stats collector error: {e}")
    
    def get_stats(self):
        """Get current stats (safe to call from any process)"""
        return dict(self.stats)
    
    def update(self, updates: dict):
        """Send updates to the collector"""
        try:
            self.update_queue.put(updates)
        except Exception:
            pass
    
    def stop(self):
        """Stop the collector"""
        self.stop_event.set()
        if self.process:
            self.process.join(timeout=5)

class PKTickOrchestrator:
    """Orchestrates PKTickBot and kite_ticks in separate processes"""

    def __init__(
        self,
        bot_token: Optional[str] = None,
        bridge_bot_token: Optional[str] = None,
        ticks_file_path: Optional[str] = None,
        chat_id: Optional[str] = None,
    ):
        # Set spawn context globally
        multiprocessing.set_start_method("spawn", force=True)

        # Store only primitive data types that can be pickled
        self.bot_token = bot_token
        self.bridge_bot_token = bridge_bot_token
        self.ticks_file_path = os.path.abspath(
            ticks_file_path
            or os.environ.get("PKBROKERS_TICKS_PATH")
            or os.path.join(Archiver.get_user_data_dir(), "ticks.json")
        )
        self.chat_id = chat_id
        self.bot_process = None
        self.kite_process = None
        # Create stats collector
        # self.stats_collector = StatsCollector()
        self.mp_context = multiprocessing.get_context("spawn")
        self.manager = multiprocessing.Manager()
        self.shared_stats = self.manager.dict()
        # Initialize with some values to verify
        self.shared_stats['orchestrator_created'] = True
        self.shared_stats['orchestrator_pid'] = os.getpid()
        self.shared_stats['instrument_count'] = 0
        self.shared_stats['instruments_with_ticks'] = 0
        self.shared_stats['ticks_processed'] = 0
        self.shared_stats['uptime_seconds'] = 0
        self.shared_stats['candles_created'] = 0
        self.shared_stats['candles_completed'] = 0
        self.shared_stats['last_tick_time'] = 0
        self.shared_stats['start_time'] = time.time()
        # # For backward compatibility, provide a dict-like interface
        # self.shared_stats = self.stats_collector.stats
        
        logger = default_logger()
        logger.debug(f"Orchestrator shared_stats created: {dict(self.shared_stats)}")
        self.child_process_ref = self.mp_context.Value("i", 0)
        self.stop_queue = self.manager.Queue()
        self.ws_stop_event = self.manager.Event()

        self.shutdown_requested = False
        self.token_generated_at_least_once = False
        self.test_mode = False
        self.ws_processes = []
        self.stats_queue = self.manager.Queue()

        # Don't initialize logger or other complex objects here
        # They will be initialized in each process separately

    def __getstate__(self):
        """Control what gets pickled - explicitly define only known pickleable attributes"""
        state = {}
        # Primitive attributes
        state['bot_token'] = self.bot_token
        state['bridge_bot_token'] = self.bridge_bot_token
        state['ticks_file_path'] = self.ticks_file_path
        state['chat_id'] = self.chat_id
        state['shutdown_requested'] = self.shutdown_requested
        state['token_generated_at_least_once'] = self.token_generated_at_least_once
        state['test_mode'] = self.test_mode
        state['ws_processes'] = self.ws_processes # Should be an empty list

        # Multiprocessing objects managed by Manager - these are pickleable by reference
        state['manager'] = self.manager
        state['shared_stats'] = self.shared_stats
        state['child_process_ref'] = self.child_process_ref
        state['stop_queue'] = self.stop_queue
        state['ws_stop_event'] = self.ws_stop_event
        
        return state

    def __setstate__(self, state):
        """Restore state after unpickling"""
        self.bot_token = state['bot_token']
        self.bridge_bot_token = state['bridge_bot_token']
        self.ticks_file_path = state['ticks_file_path']
        self.chat_id = state['chat_id']
        self.shutdown_requested = state['shutdown_requested']
        self.token_generated_at_least_once = state['token_generated_at_least_once']
        self.test_mode = state['test_mode']
        self.ws_processes = state['ws_processes']

        self.manager = state['manager']
        self.shared_stats = state['shared_stats']
        self.child_process_ref = state['child_process_ref']
        self.stop_queue = state['stop_queue']
        self.ws_stop_event = state['ws_stop_event']

        # Re-initialize multiprocessing context and processes as they are not pickled
        self.mp_context = multiprocessing.get_context("spawn")
        self.bot_process = None
        self.kite_process = None

    def set_child_pid(self, pid):
        """Method to set the child process PID from the child process"""
        self.child_process_ref.value = pid
        logger = default_logger()
        logger.debug(f"Child process PID set to: {pid}")

    def _nse_calendar_entry(self, day):
        """Entry for ``day`` in nse-holidays.json: ``{}`` if the day is not listed, ``None`` if the calendar
        cannot be read. Every ``CM*`` list is searched (``CM`` and the year lists such as ``CM2026``)."""
        try:
            response = requests.get(NSE_CALENDAR_URL, timeout=10)
            response.raise_for_status()
            calendar = response.json()
        except Exception as e:
            default_logger().debug(f"Error reading the NSE calendar: {e}")
            return None
        key = day.strftime("%d-%b-%Y")  # e.g. 26-Jan-2027; day is the IST date
        for listName, entries in calendar.items():
            if not str(listName).startswith("CM") or not isinstance(entries, list):
                continue
            for entry in entries:
                if isinstance(entry, dict) and entry.get("tradingDate") == key:
                    return entry
        return {}

    def is_nse_trading_day(self, now_ist):
        """Whether the NSE cash market trades on the IST date of ``now_ist``.

        Weekdays trade unless listed as a holiday. Weekends trade only when listed as a special session,
        i.e. a listed entry with a morning or evening session set (NSE opens on a few weekends a year).
        If the calendar cannot be read, weekdays are treated as trading days and weekends as closed.
        """
        is_weekend = now_ist.weekday() >= 5  # Saturday=5, Sunday=6
        entry = self._nse_calendar_entry(now_ist.date())
        if entry is None:
            return not is_weekend
        if entry:  # listed: a holiday, unless it carries a special session
            return bool(entry.get("morning_session") or entry.get("evening_session"))
        return not is_weekend

    @staticmethod
    def _within_market_window(now_ist):
        """True between 09:15 and 15:30 IST on ``now_ist``'s clock, whatever the weekday."""
        market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
        market_close = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
        return market_open <= now_ist < market_close

    def is_market_hours(self):
        """True on a Monday-Friday between 09:15 and 15:30 IST. Never True on Saturday or Sunday.

        Special weekend sessions are not market hours here; should_run_kite_process() handles them through
        is_nse_trading_day(), which reads nse-holidays.json.
        """
        try:
            now_ist = PKDateUtilities.currentDateTime()
            return now_ist.weekday() < 5 and self._within_market_window(now_ist)
        except Exception as e:
            default_logger().error(f"is_market_hours error: {e}")
            return False

    def should_run_kite_process(self):
        """Run the kite process inside market hours on a day NSE trades (see is_nse_trading_day).

        A weekend is a trading day only when nse-holidays.json lists a special session for it."""
        logger = default_logger()
        now_ist = PKDateUtilities.currentDateTime()
        logger.info(f"should_run_kite_process called – IST: {now_ist}")

        is_market = self.is_market_hours()
        logger.info(f"is_market_hours = {is_market}")
        # Special weekend sessions fall outside is_market_hours, so check the clock window alone here.
        # The calendar is fetched only inside that window, not on every 30-second check.
        in_window = self._within_market_window(now_ist)
        is_trading_day = in_window and self.is_nse_trading_day(now_ist)
        logger.info(f"should_run_kite_process result = {is_trading_day}")
        return is_trading_day

    @staticmethod
    def run_kite_ticks(bot_token: Optional[str], ticks_file_path: Optional[str], chat_id: Optional[str], shared_stats: dict, stats_queue, child_process_ref, ws_stop_event, stop_queue):
        """Run kite_ticks in a separate process"""
        # Initialize logger in this process
        setupLogger()
        logger = log.default_logger()
        if shared_stats is not None:
            shared_stats.update(
                {
                    "instrument_count": 0,
                    "instruments_with_ticks": 0,
                    "ticks_processed": 0,
                    "uptime_seconds": 0,
                    "candles_created": 0,
                    "candles_completed": 0,
                    "last_tick_time": 0,
                    "start_time": time.time(),
                }
            )
        # Debug - log the shared_stats at entry
        logger.debug(f"run_kite_ticks received shared_stats: {dict(shared_stats) if shared_stats else 'None'}")
        logger.debug(f"shared_stats type: {type(shared_stats)}")

        env = PKEnvironment()
        bot_token = bot_token or env.TBTOKEN # this is not used here but for consistency
        chat_id = chat_id or env.CHAT_ID # this is not used here but for consistency
        token = PKEnvironment().KTOKEN
        logger.info(f"KTOKEN length: {len(token) if token else 0}")
        if not token or len(token) < 80:
            logger.error(f"Invalid or missing KTOKEN: {token} – kite process will fail")
        ticks_file_path = os.path.abspath(
            ticks_file_path
            or os.environ.get("PKBROKERS_TICKS_PATH")
            or os.path.join(Archiver.get_user_data_dir(), "ticks.json")
        )
        
        try:
            # Ensure we have a valid token before starting kite_ticks
            token = PKEnvironment().KTOKEN
            if not token or token == "None" or len(str(token).strip()) < 10:
                logger.info("No valid KTOKEN found, authenticating with Kite...")
                try:
                    from pkbrokers.kite.examples.externals import kite_auth
                    kite_auth()
                    logger.info("Kite authentication successful")
                except Exception as auth_e:
                    logger.error(f"🛑 🛑 🛑 🛑 Kite authentication failed: {auth_e}")
                    logger.warning("⚠️ Proceeding without valid token - WebSocket will fail")
            
            from pkbrokers.kite.examples.pkkite import kite_ticks
            
            logger.debug(f"Starting kite_ticks process with ws_stop_event: {ws_stop_event}")
            # If shared_stats is None, try to recreate it
            if shared_stats is None:
                logger.warning("⚠️ shared_stats is None, creating new manager dict")
                from multiprocessing import Manager
                manager = Manager()
                shared_stats = manager.dict()
                shared_stats['instrument_count'] = 0
                shared_stats['instruments_with_ticks'] = 0
                shared_stats['ticks_processed'] = 0
                shared_stats['uptime_seconds'] = 0
                shared_stats['candles_created'] = 0
                shared_stats['candles_completed'] = 0
                shared_stats['last_tick_time'] = 0
                shared_stats['start_time'] = time.time()
            # Start a thread to send stats updates to the queue
            def stats_sender():
                last_send = time.time()
                last_ticks_commit = time.time()
                logger.info("stats_sender started successfully!")
                CYCLE_TIME_SEC = 30
                commit_count = 0
                error_count = 0
                
                while True:
                    try:
                        time.sleep(CYCLE_TIME_SEC)
                        
                        # Send stats updates
                        if time.time() - last_send >= CYCLE_TIME_SEC:
                            stats_queue.put(shared_stats.copy())
                            last_send = time.time()
                        
                        # Check if it's time to commit ticks (every 60 seconds)
                        current_time = time.time()
                        time_since_last_commit = current_time - last_ticks_commit
                        
                        if time_since_last_commit >= 2*CYCLE_TIME_SEC:  # 60 seconds
                            logger.debug(f"Commit check: {time_since_last_commit:.1f}s since last commit")
                            
                            from pkbrokers.kite.examples.pkkite import commit_ticks
                            
                            cur_ist = PKDateUtilities.currentDateTime()
                            
                            # Market hours: 9:15 AM to 3:30 PM on non-holiday weekdays
                            is_market_open = (
                                cur_ist.weekday() < 5 and  # Monday=0, Friday=4
                                not PKDateUtilities.isTodayHoliday()[0] and
                                (
                                    (cur_ist.hour == 9 and cur_ist.minute >= 15) or  # 9:15 AM to 9:59 AM
                                    (cur_ist.hour > 9 and cur_ist.hour < 15) or      # 10:00 AM to 2:59 PM
                                    (cur_ist.hour == 15 and cur_ist.minute <= 30)    # 3:00 PM to 3:30 PM
                                )
                            )
                            
                            # Force commit if market is open AND if it's been more than 4 cycles (2 minutes) since last commit
                            should_commit = is_market_open and (time_since_last_commit >= 4*CYCLE_TIME_SEC)
                            
                            logger.debug(f"Commit decision: should_commit={should_commit}, is_market_open={is_market_open}, time_since={time_since_last_commit:.1f}s")
                            
                            if should_commit:
                                try:
                                    commit_count += 1
                                    logger.debug(f"Attempting commit #{commit_count} at {cur_ist.strftime('%H:%M:%S')}")
                                    commit_ticks(file_name="ticks.json")
                                    last_ticks_commit = current_time
                                    logger.debug(f"✓ Commit #{commit_count} successful")
                                except Exception as commit_err:
                                    error_count += 1
                                    logger.error(f"🛑 🛑 🛑 🛑 ✗ Commit #{commit_count} failed (error #{error_count}): {commit_err}", exc_info=True)
                                    # Don't update last_ticks_commit on failure, so it will retry
                    except Exception as e:
                        logger.error(f"🛑 🛑 🛑 🛑 Fatal error in stats_sender: {e}", exc_info=True)
                        time.sleep(5)  # Brief pause before retrying
            threading.Thread(target=stats_sender, daemon=True).start()
            kite_ticks(
                stop_queue=stop_queue,
                ws_stop_event=ws_stop_event,
                shared_stats=shared_stats,
                child_process_ref=child_process_ref,
                ticks_file_path=ticks_file_path,
            )
        except KeyboardInterrupt:
            logger.info("kite_ticks process interrupted")
        except Exception as e:
            logger.error(f"🛑 🛑 🛑 🛑 kite_ticks error: {e}")
            logger.error(f"🛑 🛑 🛑 🛑 kite_ticks crashed: {e}", exc_info=True)
            raise   # re-raise so the process exits with non‑zero code

    @staticmethod
    def run_telegram_bot(bot_token: Optional[str], ticks_file_path: Optional[str], chat_id: Optional[str], shared_stats: dict):
        """Run Telegram bot in a separate process"""
        # Initialize logger in this process
        setupLogger()
        logger = log.default_logger()

        # Initialize environment variables
        env = PKEnvironment()
        bot_token = bot_token or env.TBTOKEN
        chat_id = chat_id or env.CHAT_ID
        ticks_file_path = os.path.abspath(
            ticks_file_path
            or os.environ.get("PKBROKERS_TICKS_PATH")
            or os.path.join(Archiver.get_user_data_dir(), "ticks.json")
        )
        
        try:
            from pkbrokers.bot.tickbot import PKTickBot

            logger.info("Starting PKTickBot process...")

            # Create and run the bot
            bot = PKTickBot(bot_token, ticks_file_path, chat_id, shared_stats=shared_stats)
            bot.run()

        except Exception as e:
            logger.error(f"🛑 🛑 🛑 🛑 Telegram bot error: {e}")

    def bot_callback(self):
        if hasattr(self, "test_mode"):
            self.test_mode = True

    def _launch_kite_process(self):
        self.kite_process = self.mp_context.Process(
            target=PKTickOrchestrator.run_kite_ticks,
            args=(
                self.bot_token,
                self.ticks_file_path,
                self.chat_id,
                self.shared_stats,
                self.stats_queue,
                self.child_process_ref,
                self.ws_stop_event,
                self.stop_queue,
            ),
            name="KiteTicksProcess",
        )
        self.kite_process.daemon = False
        self.kite_process.start()

    def _stop_managed_kite_process(self):
        process = self.kite_process
        if process is None:
            return

        if process.is_alive():
            self.ws_stop_event.set()
            try:
                self.stop_queue.put("STOP")
            except Exception as e:
                default_logger().warning(f"Could not request graceful Kite shutdown: {e}")
            process.join(timeout=20)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
            if process.is_alive():
                process.kill()
                process.join(timeout=5)
            if process.is_alive():
                raise RuntimeError("Kite process could not be stopped")

        process.close()
        self.kite_process = None
        self.ws_stop_event.clear()
        self.stop_queue = self.manager.Queue()

    def restart_kite_process(self):
        self._stop_managed_kite_process()
        self._launch_kite_process()

    def start(self):
        """Start both processes based on market conditions"""
        # Initialize logger in main process
        logger = default_logger()
        logger.info("Starting PKTick Orchestrator...")
        # self.stats_collector.start()
        # Always start Telegram bot process
        self.bot_process = self.mp_context.Process(
            target=PKTickOrchestrator.run_telegram_bot, 
            args=(self.bot_token, self.ticks_file_path, self.chat_id, self.shared_stats,), 
            name="PKTickBotProcess"
        )
        self.bot_process.daemon = False
        self.bot_process.start()
        logger.info("Telegram bot process started")
        time.sleep(WAIT_TIME_SEC_CLOSING_ANOTHER_RUNNING_INSTANCE)
        from pkbrokers.bot.tickbot import conflict_detected

        while True:
            if conflict_detected:
                conflict_detected = False
                time.sleep(WAIT_TIME_SEC_CLOSING_ANOTHER_RUNNING_INSTANCE)
            else:
                break

        # Start kite_ticks process only during market hours and non-holidays
        if self.should_run_kite_process():
            self._launch_kite_process()
            logger.debug(f"start: Orchestrator shared_stats id: {id(self.shared_stats)}")
            logger.debug(f"start: Orchestrator shared_stats type: {type(self.shared_stats)}")
            logger.info("Kite ticks process started (market hours)")
            from pkbrokers.kite.examples.pkkite import commit_ticks
            commit_ticks(file_name="ticks.json")
        else:
            logger.warning(
                "Kite ticks process not started (outside market hours or holiday)"
            )
            kite_running = self.kite_process and self.kite_process.is_alive()
            if kite_running:
                processes = [(self.kite_process, "kite process")]
                self.stop(processes=processes)
            self.kite_process = None

    def stop(self, processes=[]):
        """Stop both processes gracefully with proper resource cleanup"""
        logger = default_logger()
        logger.warning("⚠️ Stopping processes...")
        # self.stats_collector.stop()
        # Set WebSocket stop event if it exists
        if self.ws_stop_event:
            logger.warning("⚠️ Signaling WebSocket processes to stop...")
            self.ws_stop_event.set()

        # Try to stop watcher through queue for a graceful shutdown
        try:
            self.stop_queue.put("STOP")
            time.sleep(2)  # Give time to process
        except Exception as e:
            logger.error(f"🛑 🛑 🛑 🛑 Error sending stop signal to KiteTokenWatcher: {e}")

        # Stop processes with proper cleanup
        processes = (
            [(self.kite_process, "kite process"), (self.bot_process, "bot process")]
            if len(processes) == 0
            else processes
        )

        for process, name in processes:
            if process and process.is_alive():
                try:
                    logger.warning(f"⚠️ Stopping {name} (PID: {process.pid})...")
                    # Give more time for kite_process to shutdown gracefully
                    join_timeout = 10
                    kill_timeout = 5
                    
                    process.terminate()  # Sends SIGTERM
                    process.join(timeout=join_timeout)

                    if process.is_alive():
                        logger.warning(
                            f"{name} did not terminate gracefully after {join_timeout}s, forcing..."
                        )
                        process.kill() # Sends SIGKILL
                        process.join(timeout=kill_timeout)

                    # Close to release resources
                    process.close()

                except Exception as e:
                    logger.error(f"🛑 🛑 🛑 🛑 Error stopping {name}: {e}")
                finally:
                    if name == "kite process":
                        self.kite_process = None
                    else:
                        self.bot_process = None

        # Force resource cleanup
        self._cleanup_multiprocessing_resources()
        logger.info("All processes stopped and resources cleaned up")

    def _cleanup_multiprocessing_resources(self):
        """Clean up multiprocessing resources"""
        try:
            import gc

            gc.collect()

            # Clean up any remaining semaphores
            import multiprocessing.synchronize

            for obj in gc.get_objects():
                if isinstance(obj, multiprocessing.synchronize.Semaphore):
                    try:
                        obj._semaphore.close()
                    except BaseException:
                        pass
        except Exception as e:
            logger = default_logger()
            logger.debug(f"Resource cleanup note: {e}")

    def restart_kite_process_if_needed(self):
        """Restart kite process if market conditions change"""
        logger = default_logger()
        if self.test_mode:
            logger.info("Running Kite watcher for a test request")
        current_should_run = self.should_run_kite_process() or self.test_mode
        kite_running = self.kite_process and self.kite_process.is_alive()

        # If kite should run but isn't running, start it
        if current_should_run and not kite_running:
            logger.info("Market hours started - starting kite process")
            self._launch_kite_process()
            logger.debug(f"restart_kite_process_if_needed: Orchestrator shared_stats id: {id(self.shared_stats)}")
            logger.debug(f"restart_kite_process_if_needed: Orchestrator shared_stats type: {type(self.shared_stats)}")

        # If kite is running but shouldn't be, stop it
        elif not current_should_run and kite_running:
            logger.warning("⚠️ Market hours ended - stopping kite process")
            self._stop_managed_kite_process()

    def run(self):
        """Main run method with graceful shutdown handling and periodic data refresh."""
        try:
            logger = default_logger()
            
            # Start a thread to read from stats_queue and update shared_stats
            def stats_reader():
                logger = default_logger()
                while not self.shutdown_requested:
                    try:
                        stats_update = self.stats_queue.get(timeout=1)
                        # Update the shared_stats with values from the child process
                        for key, value in stats_update.items():
                            self.shared_stats[key] = value
                        logger.debug(f"Updated shared_stats from queue: {stats_update}")
                    except queue.Empty:
                        continue
                    except Exception as e:
                        logger.error(f"🛑 🛑 🛑 🛑 Error in stats reader: {e}")
            
            threading.Thread(target=stats_reader, daemon=True).start()
            
            # Start a thread for periodic data refresh during market hours
            def data_refresher():
                """Periodically check and refresh pkl data during market hours."""
                logger = default_logger()
                refresh_interval = MAX_REFRESH_INTERVAL  # Check every 60 seconds
                max_stale_seconds = MAX_STALE_SECONDS  # 2 minutes
                
                while not self.shutdown_requested:
                    try:
                        time.sleep(refresh_interval)

                        from pkbrokers.bot.dataSharingManager import get_data_sharing_manager
                        
                        # Only refresh during trading hours
                        if not PKDateUtilities.isTradingTime():
                            continue
                        
                        data_mgr = get_data_sharing_manager()
                        candle_store = get_candle_store()
                        
                        # Check and refresh daily pkl if stale
                        daily_pkl_path = data_mgr.get_daily_pkl_path()
                        is_fresh, _, missing_days, _, _, stale_seconds = data_mgr.validate_pkl_freshness(daily_pkl_path)
                        
                        if not is_fresh and (stale_seconds > max_stale_seconds or missing_days > 0):
                            logger.info(f"Periodic refresh: Daily pkl stale by {stale_seconds}s or missing {missing_days} days")
                            
                            # If kite process is not running, we need to get fresh data
                            if not self.kite_process or not self.kite_process.is_alive():
                                logger.warning("⚠️ Kite process not running – attempting to start it now")
                                self.restart_kite_process_if_needed()
                                # Download fresh ticks.json from GitHub
                                logger.warning("⚠️ Kite process not running - attempting to refresh from GitHub")
                                try:
                                    # Try to download fresh ticks.json
                                    urls = [
                                        "https://raw.githubusercontent.com/pkjmesra/PKBrokers/refs/heads/main/pkbrokers/kite/examples/results/Data/ticks.json",
                                        "https://raw.githubusercontent.com/pkjmesra/PKScreener/actions-data-download/results/Data/ticks.json"
                                    ]
                                    
                                    for url in urls:
                                        response = requests.get(url, timeout=30)
                                        if response.status_code == 200:
                                            fresh_ticks = response.json()
                                            logger.info(f"Downloaded fresh ticks.json from {url} with {len(fresh_ticks)} instruments")
                                            
                                            # Reprocess these ticks into candle store
                                            processed_count = 0
                                            for token_str, tick_info in fresh_ticks.items():
                                                try:
                                                    instrument_token = int(token_str)
                                                    trading_symbol = tick_info.get('trading_symbol', '')
                                                    ohlcv = tick_info.get('ohlcv', {})
                                                    
                                                    close_price = ohlcv.get('close', 0)
                                                    if close_price == 0:
                                                        continue
                                                    
                                                    # Register instrument
                                                    if trading_symbol:
                                                        candle_store.register_instrument(instrument_token, trading_symbol)
                                                    
                                                    # Get timestamp - could be string or number
                                                    timestamp_str = ohlcv.get('timestamp')
                                                    exchange_timestamp = timestamp_str if timestamp_str else time.time()
                                                    
                                                    # Create tick data
                                                    tick_for_candle = {
                                                        'instrument_token': instrument_token,
                                                        'trading_symbol': trading_symbol,
                                                        'last_price': close_price,
                                                        'day_volume': ohlcv.get('volume', 0),
                                                        'oi': tick_info.get('oi', 0),
                                                        'exchange_timestamp': exchange_timestamp,
                                                        'type': 'tick',
                                                        'open_price': ohlcv.get('open', close_price),
                                                        'high_price': ohlcv.get('high', close_price),
                                                        'low_price': ohlcv.get('low', close_price),
                                                        'prev_day_close': tick_info.get('prev_day_close', close_price),
                                                    }
                                                    
                                                    if candle_store.process_tick(tick_for_candle):
                                                        processed_count += 1
                                                        
                                                except Exception as e:
                                                    continue
                                            
                                            logger.info(f"Refreshed candle store with {processed_count} instruments from GitHub")
                                            break
                                            
                                except Exception as e:
                                    logger.error(f"🛑 🛑 🛑 🛑 Failed to refresh from GitHub: {e}")
                            
                            # Now try to refresh pkl with updated candle store
                            data_mgr.refresh_pkl_if_stale(candle_store, max_stale_seconds)
                        
                        # Check and refresh intraday pkl if stale (based on file age during market hours)
                        if data_mgr.is_market_open():
                            intraday_path = data_mgr.get_intraday_pkl_path()
                            if os.path.exists(intraday_path):
                                mod_time = datetime.fromtimestamp(os.path.getmtime(intraday_path), tz=KOLKATA_TZ)
                                now = datetime.now(KOLKATA_TZ)
                                seconds_old = (now - mod_time).total_seconds()
                                
                                if seconds_old > max_stale_seconds:
                                    logger.info(f"Periodic refresh: Intraday pkl is {seconds_old:.0f}s old")
                                    data_mgr.export_intraday_candles_to_pkl(candle_store)
                    
                    except Exception as e:
                        logger.error(f"🛑 🛑 🛑 🛑 Error in data refresher thread: {e}")
            
            threading.Thread(target=data_refresher, daemon=True).start()
            
            # Start a thread to listen for simulated failure commands
            def failure_listener():
                import tempfile
                signal_file = os.path.join(tempfile.gettempdir(), "pkbrokers_failure_signal")
                last_content = ""
                while not self.shutdown_requested:
                    try:
                        if os.path.exists(signal_file):
                            with open(signal_file, "r") as f:
                                content = f.read().strip()
                            if content and content != last_content:
                                last_content = content
                                logger.warning(f"⚠️ SIMULATED FAILURE COMMAND RECEIVED: {content}")
                                self._inject_failure(content)
                                # Remove the file after processing to avoid re‑triggering
                                os.remove(signal_file)
                    except Exception as e:
                        logger.error(f"Failure listener error: {e}")
                    time.sleep(1)

            threading.Thread(target=failure_listener, daemon=True).start()

            if __name__ == "__main__":
                signal.signal(signal.SIGINT, self.signal_handler)
                signal.signal(signal.SIGTERM, self.signal_handler)
            self.start()

            # Keep main process alive and monitor child processes
            logger = default_logger()            
            last_market_check = time.time()
            from PKDevTools.classes.GitHubSecrets import PKGitHubSecretsManager

            gh_manager = PKGitHubSecretsManager(repo="pkbrokers")
            gh_manager.test_encryption()
            test_mode_counter = 0
            
            while True:
                time.sleep(1)

                # Check if shutdown was requested (e.g., due to conflict)
                if self.shutdown_requested:
                    logger.warning(
                        "Shutdown requested due to conflict. Stopping processes..."
                    )
                    break

                # Check if bot process died
                if self.bot_process and not self.bot_process.is_alive():
                    # Check if bot died due to conflict
                    if self._check_bot_exit_status():
                        logger.warning(
                            "Bot process died due to conflict. Shutting down orchestrator..."
                        )
                        break
                    else:
                        logger.warning("⚠️ Bot process died, restarting...")
                        self.bot_process = self.mp_context.Process(
                            target=PKTickOrchestrator.run_telegram_bot, 
                            args=(self.bot_token, self.ticks_file_path, self.chat_id, self.shared_stats,), 
                            name="PKTickBotProcess"
                        )
                        self.bot_process.daemon = False
                        self.bot_process.start()

                # Check for test mode request from bot
                if 'test_mode_requested' in self.shared_stats and self.shared_stats['test_mode_requested']:
                    logger.info("Test mode requested by bot")
                    self.test_mode = True
                    test_mode_counter = 0
                    self.shared_stats['test_mode_requested'] = False # Reset the flag

                if self.shared_stats.get('restart_requested', False):
                    self.shared_stats['restart_requested'] = False
                    self.test_mode = True
                    test_mode_counter = 0
                    self.restart_kite_process()

                # Check market conditions every 30 seconds for kite process
                current_time = time.time()
                if (
                    current_time - last_market_check > 30
                    and not self.shutdown_requested
                ):
                    self.restart_kite_process_if_needed()
                    if self.test_mode:
                        test_mode_counter += 1
                    if test_mode_counter >= 7:
                        self.test_mode = False
                        test_mode_counter = 0
                    last_market_check = current_time
                    
                    # Check if we should commit pkl files (market close detection or periodic during trading)
                    try:
                        from pkbrokers.bot.dataSharingManager import get_data_sharing_manager                        
                        data_mgr = get_data_sharing_manager()
                        
                        # Check for market close commit
                        if data_mgr.should_commit():
                            logger.info("Market close detected or recent data was received from previous running instance - committing pkl files")
                            candle_store = get_candle_store()
                            
                            # Ensure data is fresh before committing
                            data_mgr.ensure_data_freshness(candle_store)
                            
                            # Export and commit daily pkl
                            data_mgr.export_daily_candles_to_pkl(candle_store)
                            
                            # Export and commit intraday pkl
                            data_mgr.export_intraday_candles_to_pkl(candle_store)
                            
                            # Commit to GitHub (will refresh if needed)
                            data_mgr.commit_pkl_files(candle_store=candle_store)
                        
                        # Periodic commit during trading hours (every 30 minutes)
                        elif PKDateUtilities.isTradingTime():
                            cur_ist = PKDateUtilities.currentDateTime()
                            # Commit at minute 0 and 30 of each hour during trading
                            if cur_ist.minute in [0, 30] and cur_ist.second < 35:
                                last_commit = getattr(data_mgr, 'last_periodic_commit', None)
                                if last_commit is None or (cur_ist - last_commit).total_seconds() > 1500:  # 25 min gap
                                    logger.info(f"Periodic commit during trading hours ({cur_ist.hour}:{cur_ist.minute:02d})")
                                    candle_store = get_candle_store()
                                    
                                    # Ensure data is fresh before committing
                                    data_mgr.ensure_data_freshness(candle_store)
                                    
                                    # Export pkl files with current aggregated data
                                    data_mgr.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
                                    data_mgr.export_intraday_candles_to_pkl(candle_store)
                                    
                                    # Commit to GitHub
                                    data_mgr.commit_pkl_files(candle_store=candle_store)
                                    data_mgr.last_periodic_commit = cur_ist
                            
                    except Exception as commit_e:
                        logger.debug(f"Pkl commit check: {commit_e}")
                    
                    # If it's around 7:30AM IST, let's re-generate the kite token once a day each morning
                    # https://kite.trade/forum/discussion/7759/access-token-validity

                    cur_ist = PKDateUtilities.currentDateTime()
                    is_token_generation_hour = (
                        cur_ist.hour >= 7 and cur_ist.minute >= 30
                    ) and (cur_ist.hour <= 8 and cur_ist.minute <= 30)
                    if (
                        not self.token_generated_at_least_once
                        and is_token_generation_hour
                    ):
                        from PKDevTools.classes.GitHubSecrets import (
                            PKGitHubSecretsManager,
                        )

                        logger.debug(
                            f"CI_PAT length:{len(PKEnvironment().CI_PAT)}. Value: {PKEnvironment().CI_PAT[:10]}"
                        )
                        secrets_manager = PKGitHubSecretsManager(
                            repo="pkbrokers", token=PKEnvironment().CI_PAT
                        )
                        try:
                            secret_info = secrets_manager.get_secret("KTOKEN")
                            if secret_info:
                                last_updated_utc = secret_info["updated_at"]
                                last_updated_ist = PKDateUtilities.utc_str_to_ist(
                                    last_updated_utc
                                )
                                if last_updated_ist.date() != cur_ist.date():
                                    from pkbrokers.kite.examples.externals import kite_auth

                                    kite_auth()
                                    self.token_generated_at_least_once = True
                        except Exception as e:
                            logger.error(f"🛑 🛑 🛑 🛑 Error while updating token: {e}")

            self.stop()

        except KeyboardInterrupt:
            logger.warning("⚠️ Keyboard interrupt received")
        except Exception as e:
            logger.error(f"🛑 🛑 🛑 🛑 Unexpected error in orchestrator: {e}")
        finally:
            self.stop()
            logger.info("Orchestrator stopped completely")

    def _check_bot_exit_status(self):
        """Check if bot process exited due to conflict"""
        from pkbrokers.bot.tickbot import conflict_detected

        if conflict_detected:
            self.shutdown_requested = True
            return True
        if self.bot_process and self.bot_process.exitcode is not None:
            # If bot exited with non-zero code, it might be due to conflict
            if self.bot_process.exitcode != 0:
                self.shutdown_requested = True
                return True
        return False

    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger = default_logger()
        logger.warning(f"⚠️ Received signal {signum}. Shutting down gracefully...")
        self.shutdown_requested = True

    def get_consumer(self):
        """Get a consumer instance to interact with the bot"""
        env = PKEnvironment()
        bot_token = self.bot_token or env.TBTOKEN
        bridge_bot_token = self.bridge_bot_token or env.BBTOKEN
        chat_id = self.chat_id or env.CHAT_ID
        
        from pkbrokers.bot.consumer import PKTickBotConsumer

        if not chat_id:
            raise ValueError("chat_id is required for consumer functionality")
        return PKTickBotConsumer(bot_token, bridge_bot_token, chat_id)

    # DEBUG CRASH TEST REGION BELOW THIS LINE - USE WITH CAUTION - ONLY FOR TESTING RECOVERY AND RESILIENCE OF THE ORCHESTRATOR
    def _inject_failure(self, failure_type: str):
        """Inject a simulated failure into the running system."""
        logger = default_logger()
        logger.warning(f"🚨 INJECTING SIMULATED FAILURE: {failure_type}")
        
        if failure_type == "kill_ws":
            self._kill_websocket_processes()
        elif failure_type == "fill_queue":
            self._fill_data_queue()
        elif failure_type == "deadlock_consumer":
            self._deadlock_consumer()
        elif failure_type == "crash_consumer":
            self._crash_consumer()
        elif failure_type == "corrupt_token":
            self._corrupt_token()
        elif failure_type == "stop_kite":
            self._stop_kite_process()
        elif failure_type == "full_panic":
            # Trigger all failures sequentially (with small delay between)
            for ft in ["kill_ws", "fill_queue", "deadlock_consumer", "corrupt_token"]:
                self._inject_failure(ft)
                time.sleep(2)
        else:
            logger.warning(f"Unknown failure type: {failure_type}")

    def _kill_websocket_processes(self):
        """Kill all WebSocket child processes (ZerodhaWebSocketClient)."""
        if hasattr(self, 'kite_process') and self.kite_process and self.kite_process.is_alive():
            # Send a signal to the kite_ticks process to kill its WebSocket processes
            # We need a reference to the KiteTokenWatcher inside the child process.
            # Simpler: kill the entire kite_ticks process – the watchdog will restart it.
            logger.warning("Killing entire kite_ticks process to simulate WebSocket death")
            self.kite_process.terminate()
            self.kite_process.join(timeout=5)
        else:
            logger.warning("kite_ticks process not running, cannot kill WebSockets")

    def _fill_data_queue(self):
        """Fill the multiprocessing queue in ZerodhaWebSocketClient to cause drops."""
        # This requires access to the data_queue inside the WebSocket client.
        # We can send a message to the kite_ticks process to simulate queue overload.
        # For simplicity, we can use a shared queue and push many dummy ticks.
        if hasattr(self, 'stop_queue'):
            # Send a special command to the kite_ticks process
            self.stop_queue.put("FILL_QUEUE")
            logger.warning("Requested queue fill simulation")

    def _deadlock_consumer(self):
        """Cause the consumer thread (_process_ticks) to deadlock."""
        # Send command to kite_ticks process to acquire a lock and never release.
        self.stop_queue.put("DEADLOCK_CONSUMER")
        logger.warning("Requested consumer deadlock simulation")

    def _crash_consumer(self):
        """Cause the consumer thread to crash (unhandled exception)."""
        self.stop_queue.put("CRASH_CONSUMER")
        logger.warning("Requested consumer crash simulation")

    def _corrupt_token(self):
        """Set an invalid KTOKEN to force token refresh failure."""
        os.environ["KTOKEN"] = "INVALID_TOKEN_FOR_TESTING"
        # Also update PKEnvironment cache
        try:
            from PKDevTools.classes.Environment import PKEnvironment
            PKEnvironment().KTOKEN = "INVALID_TOKEN_FOR_TESTING"
        except:
            pass
        logger.warning("KTOKEN corrupted – next WebSocket reconnection will fail")

    def _stop_kite_process(self):
        """Stop the kite_ticks process if it's running (simulate crash)."""
        if self.kite_process and self.kite_process.is_alive():
            self.kite_process.terminate()
            self.kite_process.join(timeout=5)
            logger.warning("kite_ticks process terminated (simulated crash)")
            
def orchestrate():
    # Initialize with None values, they will be set from environment when needed
    orchestrator = PKTickOrchestrator(None, None, None, None)
    
    # Try to get data from running instance before starting
    setupLogger()
    logger = default_logger()
    
    # =========================================================================
    # STEP 1: FORCE POPULATE CANDLE STORE FROM GITHUB (ALWAYS TRY)
    # =========================================================================
    try:
        candle_store = get_candle_store()
        
        # ALWAYS try to populate from GitHub, regardless of current state
        logger.info("=" * 60)
        logger.info("ATTEMPTING TO POPULATE CANDLE STORE FROM GITHUB TICKS.JSON")
        logger.info("=" * 60)
        
        # Try multiple possible URLs for ticks.json
        urls_to_try = [
            "https://raw.githubusercontent.com/pkjmesra/PKBrokers/refs/heads/main/pkbrokers/kite/examples/results/Data/ticks.json",
            "https://raw.githubusercontent.com/pkjmesra/PKBrokers/main/pkbrokers/kite/examples/results/Data/ticks.json",
            "https://raw.githubusercontent.com/pkjmesra/PKScreener/actions-data-download/results/Data/ticks.json",
        ]
        
        ticks_data = None
        used_url = None
        
        for url in urls_to_try:
            try:
                logger.info(f"Trying to download ticks.json from: {url}")
                response = requests.get(url, timeout=30)
                
                if response.status_code == 200:
                    ticks_data = response.json()
                    used_url = url
                    logger.info(f"✅ Successfully downloaded ticks.json from {url} with {len(ticks_data)} instruments")
                    break
                else:
                    logger.warning(f"⚠️ Failed to download from {url}: HTTP {response.status_code}")
            except Exception as e:
                logger.warning(f"⚠️ Error downloading from {url}: {e}")
        
        if ticks_data:
            # After downloading ticks.json, check if it's recent enough
            # Check the timestamps in the data to see if it's recent
            import random
            
            # Sample a few instruments to check timestamps
            sample_tokens = list(ticks_data.keys())[:10]
            has_recent = False
            latest_timestamp = None
            
            for token in sample_tokens:
                tick_info = ticks_data[token]
                ohlcv = tick_info.get('ohlcv', {})
                timestamp_str = ohlcv.get('timestamp')
                if timestamp_str:
                    try:
                        dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
                        if latest_timestamp is None or dt > latest_timestamp:
                            latest_timestamp = dt
                    except:
                        pass
            
            if latest_timestamp:
                now = datetime.now(pytz.UTC)
                age_seconds = (now - latest_timestamp).total_seconds()
                logger.info(f"Downloaded ticks.json latest timestamp: {latest_timestamp} ({age_seconds/60:.1f} minutes old)")
                
                if age_seconds > 3600:  # Older than 1 hour
                    logger.warning(f"⚠️ ⚠️ Downloaded ticks.json is {age_seconds/60:.1f} minutes old - data may be stale!")

            # Save locally for future use
            ticks_path = os.path.join(Archiver.get_user_data_dir(), "ticks.json")
            try:
                with open(ticks_path, 'w') as f:
                    json.dump(ticks_data, f)
                logger.info(f"✅ Saved ticks.json locally to {ticks_path}")
            except Exception as e:
                logger.warning(f"⚠️ Could not save ticks.json locally: {e}")
            
            # Process ticks and populate candle store
            logger.info(f"Processing {len(ticks_data)} instruments into candle store...")
            processed_count = 0
            error_count = 0
            
            for idx, (token_str, tick_info) in enumerate(ticks_data.items()):
                try:
                    # Extract data with proper error handling
                    instrument_token = int(token_str)
                    trading_symbol = tick_info.get('trading_symbol', '')
                    ohlcv = tick_info.get('ohlcv', {})
                    
                    # Skip if no valid price data
                    close_price = ohlcv.get('close', 0)
                    if close_price == 0:
                        continue

                    # Parse timestamp - preserve the original format
                    timestamp_str = ohlcv.get('timestamp')
                    if timestamp_str:
                        try:
                            # Keep it as a string for now, let the candle store handle conversion
                            exchange_timestamp = timestamp_str
                            # We don't convert to Unix timestamp here - preserve original format
                        except:
                            exchange_timestamp = time.time()
                    else:
                        exchange_timestamp = time.time()

                    # CRITICAL: Register instrument first
                    if trading_symbol:
                        candle_store.register_instrument(instrument_token, trading_symbol)

                    # Create tick data - preserve timestamp as string if that's what we received
                    tick_for_candle = {
                        'instrument_token': instrument_token,
                        'trading_symbol': trading_symbol,
                        'last_price': close_price,
                        'day_volume': ohlcv.get('volume', 0),
                        'oi': tick_info.get('oi', 0),
                        'exchange_timestamp': exchange_timestamp,  # Keep as string, don't convert
                        'type': 'tick',
                        'open_price': ohlcv.get('open', close_price),
                        'high_price': ohlcv.get('high', close_price),
                        'low_price': ohlcv.get('low', close_price),
                        'prev_day_close': tick_info.get('prev_day_close', close_price),
                        'last_quantity': 0,
                        'avg_price': close_price,
                    }
                    
                    # Process the tick
                    if candle_store.process_tick(tick_for_candle):
                        processed_count += 1
                        
                except Exception as e:
                    error_count += 1
                    if error_count < 10:  # Log only first 10 errors
                        logger.debug(f"Error processing tick for {token_str}: {e}")
                    continue
                
                # Log progress every 500 instruments
                if (idx + 1) % 500 == 0:
                    logger.info(f"Progress: {idx + 1}/{len(ticks_data)} instruments processed")
            
            logger.info("=" * 60)
            logger.info(f"✅ SUCCESS: Populated candle store with {processed_count} instruments from GitHub")
            logger.info(f"   Errors: {error_count}")
            logger.info("=" * 60)
            
            # Force a persist to save the populated data
            try:
                candle_store._persist_to_disk()
                logger.info("✅ Persisted candle store to disk")
            except Exception as e:
                logger.warning(f"⚠️ Could not persist candle store: {e}")
            
            # VERIFY the population worked
            stats = candle_store.get_stats()
            instruments_with_ticks = stats.get('instruments_with_ticks', 0)
            logger.info(f"📊 VERIFICATION: After GitHub population - {instruments_with_ticks} instruments with ticks")
            
            # If still empty, something went wrong
            if instruments_with_ticks == 0:
                logger.error("🛑 🛑 🛑 🛑 ❌ CRITICAL: Candle store still empty after GitHub population!")
            else:
                # Test that timestamps are correct
                sample_symbols = list(candle_store.symbol_to_token.keys())[:5]
                logger.info(f"Sample symbols in candle store: {sample_symbols}")
                
        else:
            logger.error("🛑 🛑 🛑 🛑 ❌ CRITICAL: Could not download ticks.json from any GitHub source")
            logger.error("🛑 🛑 🛑 🛑 Candle store will remain empty - data will be stale!")
        
    except Exception as e:
        logger.error(f"🛑 🛑 🛑 🛑 FATAL ERROR in GitHub population: {e}")
        import traceback
        traceback.print_exc()
    
    # =========================================================================
    # STEP 2: NOW PROCEED WITH NORMAL ORCHESTRATION
    # =========================================================================
    
    logger.info("Attempting to request data from running PKTickBot instance...")
    response = None
    try:
        from pkbrokers.bot.consumer import try_get_command_response_from_bot
        from pkbrokers.bot.dataSharingManager import get_data_sharing_manager
        
        data_mgr = get_data_sharing_manager()
        
        if data_mgr.data_received_from_instance:
            logger.info("Data was already received from instance, skipping request")
        else:
            # Request data from running instance
            response = try_get_command_response_from_bot(command="/request_data", timeout = MAX_NETWORK_TIMEOUT)
        
        if data_mgr.data_received_from_instance or (response and response.get("success")):
            logger.info("Successfully received data from running instance")
            data_mgr.data_received_from_instance = True
            
            # Commit the received data immediately during market hours
            try:
                if PKDateUtilities.isTradingTime():
                    logger.info("Market is trading - committing received pkl files...")
                    candle_store = get_candle_store()
                    
                    # Export and commit pkl files
                    data_mgr.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
                    data_mgr.export_intraday_candles_to_pkl(candle_store)
                    data_mgr.commit_pkl_files()
                    logger.info("Successfully committed received data to GitHub")
            except Exception as commit_e:
                logger.debug(f"Error committing received data: {commit_e}")
        else:
            logger.warning("⚠️ No running instance or no data received, will try GitHub fallback")
            
            # Try GitHub fallback
            success_daily, daily_path, _ = data_mgr.download_from_github(file_type="daily")
            success_intraday, intraday_path, _ = data_mgr.download_from_github(file_type="intraday")
            
            # After downloading or loading pkl files, validate them
            if success_daily and daily_path and os.path.exists(daily_path):
                # Validate the downloaded pkl before using
                try:
                    with open(daily_path, 'rb') as f:
                        test_data = pickle.load(f)
                    if test_data and len(test_data) > 0:
                        logger.info(f"✅ Validated daily pkl: {daily_path} with {len(test_data)} instruments")
                    else:
                        logger.warning(f"⚠️ ⚠️ Daily pkl is empty or invalid: {daily_path}")
                        success_daily = False
                except Exception as val_err:
                    logger.error(f"🛑 🛑 🛑 🛑 ❌ Daily pkl validation failed: {val_err}")
                    success_daily = False
            
            # Similar validation for intraday pkl
            if success_intraday and intraday_path and os.path.exists(intraday_path):
                try:
                    with open(intraday_path, 'rb') as f:
                        test_data = pickle.load(f)
                    if test_data and len(test_data) > 0:
                        logger.info(f"✅ Validated intraday pkl: {intraday_path} with {len(test_data)} instruments")
                    else:
                        logger.warning(f"⚠️ ⚠️ Intraday pkl is empty or invalid: {intraday_path}")
                        success_intraday = False
                except Exception as val_err:
                    logger.error(f"🛑 🛑 🛑 🛑 ❌ Intraday pkl validation failed: {val_err}")
                    success_intraday = False

            if success_daily or success_intraday:
                logger.info("Downloaded data from GitHub actions-data-download branch")
                
                # Copy downloaded pkl files to results/Data for workflow to commit
                # This ensures the data is available even if candle store loading fails
                results_dir = os.path.join(os.getcwd(), "results", "Data")
                os.makedirs(results_dir, exist_ok=True)
                
                _, file_name = Archiver.afterMarketStockDataExists()
                if file_name is not None and len(file_name) > 0:
                    today_suffix = file_name.replace(".pkl", "").replace("stock_data_", "")
                else:
                    today_suffix = datetime.now().strftime('%d%m%Y')
                
                if success_daily and daily_path and os.path.exists(daily_path):
                    # Copy as date-specific file
                    dest_daily = os.path.join(results_dir, f"stock_data_{today_suffix}.pkl")
                    shutil.copy(daily_path, dest_daily)
                    logger.info(f"Copied daily pkl to: {dest_daily}")
                    
                    # Also copy as generic name
                    shutil.copy(daily_path, os.path.join(results_dir, "daily_candles.pkl"))
                
                if success_intraday and intraday_path and os.path.exists(intraday_path):
                    dest_intraday = os.path.join(results_dir, f"intraday_stock_data_{today_suffix}.pkl")
                    shutil.copy(intraday_path, dest_intraday)
                    logger.info(f"Copied intraday pkl to: {dest_intraday}")
                    
                    shutil.copy(intraday_path, os.path.join(results_dir, "intraday_1m_candles.pkl"))
                
                # Load the downloaded pkl data into the candle store
                try:
                    candle_store = get_candle_store()
                    
                    if success_daily and daily_path:
                        loaded = data_mgr.load_pkl_into_candle_store(daily_path, candle_store, interval='day')
                        logger.info(f"Loaded {loaded} instruments from daily pkl into candle store")
                    
                    if success_intraday and intraday_path:
                        loaded = data_mgr.load_pkl_into_candle_store(intraday_path, candle_store, interval='1m')
                        logger.info(f"Loaded {loaded} instruments from intraday pkl into candle store")
                        
                except Exception as load_err:
                    logger.warning(f"⚠️ Error loading pkl into candle store: {load_err}")
            else:
                logger.warning("⚠️ No fallback data available, starting fresh")
                
    except Exception as e:
        logger.warning(f"⚠️ Could not get data from running instance or GitHub: {e}")
    
    orchestrator.run()


def orchestrate_consumer(command: str = "/ticks", timeout = MAX_NETWORK_TIMEOUT):
    from pkbrokers.bot.consumer import try_get_command_response_from_bot

    # Programmatic usage with zip handling
    # orchestrator = PKTickOrchestrator(None, None, None, None)
    # consumer = orchestrator.get_consumer()
    # success, json_path = consumer.get_ticks(output_dir=os.path.join(Archiver.get_user_data_dir()))
    response = try_get_command_response_from_bot(command=command, timeout = timeout)
    success = response["success"]
    if response["type"] in ["file"]:
        file_name = "ticks.json" if command == "/ticks" else "ticks.db"
        file_path = os.path.join(Archiver.get_user_data_dir(), file_name)
        if success and os.path.exists(file_path):
            print(f"✅ Downloaded and extracted {file_name} to: {file_path}")
            if file_name.endswith(".json"):
                # Now you can use the JSON file
                with open(file_path, "r") as f:
                    data = json.load(f)
                print(f"Found {len(data)} instruments")
        else:
            print("❌ Failed to get ticks file")
    elif response["type"] in ["photo"]:
        print("We can also get photo")
    elif response["type"] in ["text"]:
        if command in ["/token", "/refresh_token", "refresh_token"]:

            from pkbrokers.envupdater import env_update_context

            prev_token = PKEnvironment().KTOKEN
            if len(response["content"]) > 0 and response["content"].strip() != "N/A":
                with env_update_context(os.path.join(os.getcwd(), ".env.dev")) as updater:
                    updater.update_values({"KTOKEN": response["content"]})
                    updater.reload_env()
            new_token = PKEnvironment().KTOKEN
            print(f"Token updated:{prev_token != new_token and len(new_token) > 0} New token length: {len(new_token)}")
        return response["content"]

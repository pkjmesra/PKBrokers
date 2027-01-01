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

DataSharingManager - Manages data sharing between PKTickBot instances
=====================================================================

This module handles:
- Requesting data (pkl files, SQLite DBs) from running bot instances
- Downloading fallback data from GitHub actions-data-download branch
- Committing updated pkl files when market closes
- Holiday and market hours awareness
- Automatic data freshness validation and refresh before sending/committing

"""

import gzip
import json
import logging
import os
import pickle
import shutil
import tempfile
import time as time_module
import zipfile
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pytz
import requests
from PKDevTools.classes import Archiver
from PKDevTools.classes.log import default_logger
from PKDevTools.classes.SimplePickler import SimplePickler

# Maximum rows to keep for daily stock data (approximately 1 year of trading data)
MAX_DAILY_ROWS = 251
MAX_INTRADAY_ROWS = 390

# Constants
KOLKATA_TZ = pytz.timezone("Asia/Kolkata")
STALE_INSTRUMENT_THRESHOLD_SECONDS = 5 * 60
DEFAULT_PATH = Archiver.get_user_data_dir()

# GitHub URLs for fallback data
PKSCREENER_RAW_BASE = "https://raw.githubusercontent.com/pkjmesra/PKScreener"
ACTIONS_DATA_BRANCH = "actions-data-download"

# File names
DAILY_PKL_FILE = "daily_candles.pkl"
INTRADAY_PKL_FILE = "intraday_1m_candles.pkl"
DAILY_DB_FILE = "daily_candles.db"
INTRADAY_DB_FILE = "intraday_candles.db"

USE_ENHANCED_FRESHNESS_VALIDATION = os.environ.get("PK_USE_ENHANCED_FRESHNESS", "false").lower() == "true"

# Market hours (IST)
MARKET_OPEN_HOUR = 9
MARKET_OPEN_MINUTE = 15
MARKET_CLOSE_HOUR = 15
MARKET_CLOSE_MINUTE = 30
# Commits to the data branch are allowed until this many minutes after close
COMMIT_GRACE_MINUTES = 10

# Staleness threshold (seconds)
MAX_STALE_SECONDS = 300  # 5 minutes
MAX_NETWORK_TIMEOUT = 20 # 20 seconds for network operations
SECONDS_IN_1_MINUTE = 60  # 60 seconds

# Define minimum file sizes (in bytes)
DAILY_PKL_MIN_SIZE = 20 * 1024 * 1024  # 20 MB
INTRADAY_PKL_MIN_SIZE = 5 * 1024 * 1024  # 5 MB
INTRADAY_MIN_INSTRUMENTS = 500
INTRADAY_MIN_ROWS_PER_INSTRUMENT = 10


# Holiday cache
_holiday_cache: Optional[Dict[str, List[str]]] = None
_holiday_cache_date: Optional[str] = None


# The actions-data-download branch now carries only encrypted artifacts, so the
# legacy plaintext search is a short last resort (recent trading days, the
# canonical DDMMYYYY name only) instead of 10 days x 3 formats x 2 locations.
PLAINTEXT_FALLBACK_DAYS = 3

class DataSharingManager:
    """
    Manages data sharing between PKTickBot instances.
    
    Features:
    - Request pkl/db files from running bot instance via Telegram
    - Download fallback data from GitHub when no running instance available
    - Detect market close and auto-commit pkl files
    - Track trading holidays from NSE holiday list
    - Automatic freshness validation with 5-minute staleness threshold
    - Auto-refresh before sending or committing stale data
    """
    
    def __init__(self, data_dir: str = None):
        """
        Initialize the DataSharingManager.
        
        Args:
            data_dir: Directory for storing data files (defaults to user data dir)
        """
        self.data_dir = data_dir or DEFAULT_PATH
        self.logger = default_logger()
        self.pickler = SimplePickler(logger=self.logger)
        # Ensure data directory exists
        os.makedirs(self.data_dir, exist_ok=True)
        
        # Track state
        self.data_received_from_instance = False
        self.last_commit_time = None
        self.last_periodic_commit = None  # Track last periodic commit time
        self._refresh_count = 0  # Counter for debugging
        
    def get_daily_pkl_path(self) -> str:
        """Get path to daily candle pkl file."""
        return os.path.join(self.data_dir, DAILY_PKL_FILE)
    
    def get_intraday_pkl_path(self) -> str:
        """Get path to intraday 1-min candle pkl file."""
        return os.path.join(self.data_dir, INTRADAY_PKL_FILE)
    
    def get_date_suffixed_pkl_path(self, base_name: str, date: datetime = None) -> str:
        """
        Get path to date-suffixed pkl file.
        
        Args:
            base_name: Base file name (e.g., 'stock_data' or 'intraday_stock_data')
            date: Date for suffix (defaults to today)
            
        Returns:
            Path like stock_data_26122025.pkl
        """
        _, file_name = Archiver.afterMarketStockDataExists()
        if file_name is not None and len(file_name) > 0:
            date_str = file_name.replace(".pkl", "").replace("stock_data_", "")
        else:
            if date is None:
                date = datetime.now(KOLKATA_TZ)
            date_str = date.strftime("%d%m%Y")
        return os.path.join(self.data_dir, f"{base_name}_{date_str}.pkl")
    
    def is_market_open(self) -> bool:
        """Check if market is currently open."""
        now = datetime.now(KOLKATA_TZ)
        
        # Check if today is a trading day
        if not self.is_trading_day(now):
            return False
        
        # Check market hours
        market_open = now.replace(
            hour=MARKET_OPEN_HOUR,
            minute=MARKET_OPEN_MINUTE,
            second=0,
            microsecond=0
        )
        market_close = now.replace(
            hour=MARKET_CLOSE_HOUR,
            minute=MARKET_CLOSE_MINUTE,
            second=0,
            microsecond=0
        )
        
        return market_open <= now <= market_close
    
    def is_trading_day(self, date: datetime = None) -> bool:
        """
        Check if the given date is a trading day.
        
        Args:
            date: Date to check (defaults to today)
            
        Returns:
            True if it's a trading day (weekday and not a holiday)
        """
        if date is None:
            date = datetime.now(KOLKATA_TZ)
        
        # Check if weekend
        if date.weekday() >= 5:  # Saturday = 5, Sunday = 6
            return False
        
        # Check if holiday
        if self.is_holiday(date):
            return False
        
        return True
    
    def is_holiday(self, date: datetime = None) -> bool:
        """
        Check if the given date is a market holiday.
        
        Args:
            date: Date to check (defaults to today)
            
        Returns:
            True if it's a holiday
        """
        if date is None:
            date = datetime.now(KOLKATA_TZ)
        
        holidays = self._get_holidays()
        if not holidays:
            return False
        
        # Format date to match holiday JSON format: DD-MMM-YYYY
        date_str = date.strftime("%d-%b-%Y")
        
        return date_str in holidays
    
    def _get_holidays(self) -> List[str]:
        """
        Get list of trading holidays for current year.
        
        Returns:
            List of holiday dates in DD-MMM-YYYY format
        """
        global _holiday_cache, _holiday_cache_date
        
        today = datetime.now(KOLKATA_TZ).strftime("%Y-%m-%d")
        
        # Return cached if available and recent
        if _holiday_cache is not None and _holiday_cache_date == today:
            return _holiday_cache.get("dates", [])
        
        try:
            # Download holidays JSON
            url = f"{PKSCREENER_RAW_BASE}/main/.github/dependencies/nse-holidays.json"
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            
            holidays_data = response.json()
            
            # Extract dates from CM2025 key (or CM{year} for current year)
            current_year = datetime.now(KOLKATA_TZ).year
            cm_key = f"CM{current_year}"
            
            trading_holidays = holidays_data.get(cm_key, [])
            holiday_dates = [h.get("tradingDate", "") for h in trading_holidays if h.get("tradingDate")]
            
            # Cache the result
            _holiday_cache = {"dates": holiday_dates}
            _holiday_cache_date = today
            
            self.logger.debug(f"Loaded {len(holiday_dates)} holidays for {current_year}")
            return holiday_dates
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error fetching holidays: {e}")
            return []
    
    def is_commit_window_open(self, now: datetime = None) -> bool:
        """True on a trading day from market open until COMMIT_GRACE_MINUTES after close."""
        now = now or datetime.now(KOLKATA_TZ)
        if not self.is_trading_day(now):
            return False
        start = now.replace(hour=MARKET_OPEN_HOUR, minute=MARKET_OPEN_MINUTE, second=0, microsecond=0)
        end = now.replace(
            hour=MARKET_CLOSE_HOUR, minute=MARKET_CLOSE_MINUTE, second=0, microsecond=0
        ) + timedelta(minutes=COMMIT_GRACE_MINUTES)
        return start <= now <= end

    def is_market_about_to_close(self, minutes_before: int = 5) -> bool:
        """
        Check if market is about to close within given minutes.
        
        Args:
            minutes_before: Minutes before market close to trigger
            
        Returns:
            True if within minutes_before of market close
        """
        now = datetime.now(KOLKATA_TZ)
        
        if not self.is_trading_day(now):
            return False
        
        market_close = now.replace(
            hour=MARKET_CLOSE_HOUR,
            minute=MARKET_CLOSE_MINUTE,
            second=0,
            microsecond=0
        )
        
        time_to_close = (market_close - now).total_seconds() / SECONDS_IN_1_MINUTE
        
        return 0 <= time_to_close <= minutes_before
    
    def refresh_pkl_if_stale(self, candle_store, max_stale_seconds: int = MAX_STALE_SECONDS) -> bool:
        """
        Refresh the daily pkl file if it's stale by more than max_stale_seconds.
        
        This method checks the current pkl freshness and regenerates it using the
        latest candle store data if it's stale. This ensures that any data request
        or commit operation always works with the most recent data.
        
        Args:
            candle_store: InMemoryCandleStore instance
            max_stale_seconds: Maximum allowed staleness in seconds (default: 120)
            
        Returns:
            True if pkl was refreshed, False if already fresh or refresh failed
        """
        pkl_path = self.get_daily_pkl_path()
        self._refresh_count += 1
        
        # Check freshness
        is_fresh, latest_date, missing_days, last_trading_date, latest_time, stale_seconds = self.validate_pkl_freshness(pkl_path)
        
        if is_fresh and stale_seconds <= max_stale_seconds:
            self.logger.debug(f"[Refresh #{self._refresh_count}] Daily pkl is fresh (stale: {stale_seconds}s < {max_stale_seconds}s)")
            return False
        
        # Log staleness details
        if stale_seconds > max_stale_seconds:
            self.logger.warning(
                f"[Refresh #{self._refresh_count}] Daily pkl is stale by {stale_seconds} seconds "
                f"(>{max_stale_seconds}s). Latest data from {latest_date} {latest_time or ''}. Refreshing..."
            )
        elif missing_days > 0:
            self.logger.warning(
                f"[Refresh #{self._refresh_count}] Daily pkl is missing {missing_days} trading days. "
                f"Latest data from {latest_date}. Refreshing..."
            )
        
        # CRITICAL: Check if candle store itself has recent data
        candle_stats = candle_store.get_stats()
        last_tick_time = candle_stats.get('last_tick_time', 0)
        if last_tick_time > 0:
            last_tick_datetime = datetime.fromtimestamp(last_tick_time, tz=KOLKATA_TZ)
            now = datetime.now(KOLKATA_TZ)
            candle_stale_seconds = (now - last_tick_datetime).total_seconds()
            self.logger.info(f"Candle store last tick: {last_tick_datetime} ({candle_stale_seconds:.0f}s ago)")    
            # Force refresh if candle store has newer data than pkl
            pkl_latest = None
            if os.path.exists(pkl_path):
                try:
                    with open(pkl_path, 'rb') as f:
                        pkl_data = pickle.load(f)
                    for symbol, df in pkl_data.items():
                        if hasattr(df, 'index') and len(df.index) > 0:
                            if pkl_latest is None or df.index[-1] > pkl_latest:
                                pkl_latest = df.index[-1]
                except:
                    pass
            
            if pkl_latest:
                pkl_latest_dt = pkl_latest if hasattr(pkl_latest, 'tzinfo') else pytz.UTC.localize(pkl_latest)
                if last_tick_datetime > pkl_latest_dt:
                    self.logger.info(f"REFRESH: Candle store has newer data ({last_tick_datetime} > {pkl_latest_dt}) - forcing refresh")
                    is_fresh = False  # Force refresh
        
        if is_fresh and stale_seconds <= max_stale_seconds:
            self.logger.debug(f"REFRESH: Daily pkl is fresh (stale: {stale_seconds}s < {max_stale_seconds}s)")
            return False
        
        # Force refresh by exporting from candle store
        self.logger.info(f"REFRESH: Exporting daily candles from candle store...")
        start_time = datetime.now()
        success, _ = self.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
        elapsed = (datetime.now() - start_time).total_seconds()
        
        if success:
            self.logger.info(f"[Refresh #{self._refresh_count}] ✅ Daily pkl refreshed successfully in {elapsed:.2f}s")
            
            # Verify freshness after refresh
            is_fresh, latest_date, missing_days, last_trading_date, latest_time, stale_seconds = self.validate_pkl_freshness(pkl_path)
            if is_fresh and stale_seconds <= max_stale_seconds:
                self.logger.info(f"[Refresh #{self._refresh_count}] ✓ Post-refresh validation: Fresh - {latest_date} {latest_time} (stale: {stale_seconds}s)")
            elif stale_seconds >= max_stale_seconds:
                self.logger.warning(f"⚠️ [Refresh #{self._refresh_count}] ⚠ Post-refresh validation: Still stale by {stale_seconds}s")
            
            return True
        else:
            self.logger.error(f"🛑 🛑 🛑 🛑 [Refresh #{self._refresh_count}] ❌ Failed to refresh daily pkl")
            return False
    
    def refresh_intraday_pkl_if_stale(self, candle_store, max_stale_seconds: int = MAX_STALE_SECONDS) -> bool:
        """
        Refresh the intraday pkl file if it's stale by more than max_stale_seconds.
        
        Args:
            candle_store: InMemoryCandleStore instance
            max_stale_seconds: Maximum allowed staleness in seconds (default: 120)
            
        Returns:
            True if pkl was refreshed, False if already fresh or refresh failed
        """
        pkl_path = self.get_intraday_pkl_path()
        
        # Check if file exists and get its last modified time as proxy for freshness
        # For intraday, we want it updated frequently during market hours
        if not os.path.exists(pkl_path):
            self.logger.info("Intraday pkl does not exist, creating...")
            success, _, _ = self.export_intraday_candles_to_pkl(candle_store)
            return success
        
        # Check last modified time
        mod_time = datetime.fromtimestamp(os.path.getmtime(pkl_path), tz=KOLKATA_TZ)
        now = datetime.now(KOLKATA_TZ)
        seconds_old = (now - mod_time).total_seconds()
        
        # During market hours, refresh if older than max_stale_seconds
        is_market_open = self.is_market_open()
        
        if is_market_open and seconds_old > max_stale_seconds:
            self.logger.info(f"Intraday pkl is {seconds_old:.0f}s old (> {max_stale_seconds}s). Refreshing...")
            success, _, _ = self.export_intraday_candles_to_pkl(candle_store)
            return success
        
        return False
    
    def ensure_data_freshness(self, candle_store, max_stale_seconds: int = MAX_STALE_SECONDS) -> Tuple[bool, bool]:
        """
        Ensure both daily and intraday pkl files are fresh.
        
        This is a convenience method to refresh both data files if needed.
        
        Args:
            candle_store: InMemoryCandleStore instance
            max_stale_seconds: Maximum allowed staleness in seconds
            
        Returns:
            Tuple of (daily_refreshed, intraday_refreshed)
        """
        daily_refreshed = self.refresh_pkl_if_stale(candle_store, max_stale_seconds)
        intraday_refreshed = self.refresh_intraday_pkl_if_stale(candle_store, max_stale_seconds)
        
        if daily_refreshed or intraday_refreshed:
            self.logger.info(f"Data freshness ensured - Daily: {daily_refreshed}, Intraday: {intraday_refreshed}")
        
        return daily_refreshed, intraday_refreshed
    
    def download_from_github(self, file_type: str = "daily", validate_freshness: bool = True, 
                            candle_store=None, max_stale_seconds: int = MAX_STALE_SECONDS) -> Tuple[bool, Optional[str], int]:
        """
        Download pkl file from GitHub actions-data-download branch.
        Prefers encrypted .pkl.enc artifacts (decrypted locally for CandleStore)
        and falls back to legacy plaintext .pkl files if unavailable.
        """
        enc_ok, enc_path, enc_stale = self._download_encrypted_from_github(
            file_type=file_type,
            validate_freshness=validate_freshness,
            candle_store=candle_store,
            max_stale_seconds=max_stale_seconds,
        )
        if enc_ok:
            return True, enc_path, enc_stale
        return self._download_plaintext_from_github(
            file_type=file_type,
            validate_freshness=validate_freshness,
            candle_store=candle_store,
            max_stale_seconds=max_stale_seconds,
        )

    def _fetch_datakeys_turso_http(self, key_date: str = None) -> Tuple[Optional[str], Optional[str]]:
        """Query (baseKey, paidKey) from Turso over HTTPS (works even when libsql is not installed).

        Returns ``(None, None)`` without any network call when ``PK_DB_PROVIDER=sqlite``.
        """
        from pkbrokers.kite.dbprovider import sqlite_primary

        if sqlite_primary():
            return None, None  # SQLite is primary: never reach out to Turso
        try:
            from PKDevTools.classes.Environment import PKEnvironment
            secrets = PKEnvironment().allSecrets or {}
            tdu = (os.environ.get("TDU") or secrets.get("TDU") or "").strip().strip("'\"")
            tat = (os.environ.get("TAT") or secrets.get("TAT") or "").strip().strip("'\"")
            if not tdu or not tat:
                self.logger.warning("⚠️ Turso TDU/TAT credentials not found in env or .env.dev")
                return None, None
            http_url = tdu.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
            if key_date:
                stmt = {
                    # Exact date only: falling back to another day's keys cannot decrypt
                    # this day's blobs and only produces a misleading "Decryption failed".
                    "sql": "SELECT baseKey, paidKey FROM datakeys WHERE keyDate = ? LIMIT 1",
                    "args": [{"type": "text", "value": str(key_date)}],
                }
            else:
                stmt = {
                    "sql": "SELECT baseKey, paidKey FROM datakeys ORDER BY keyDate DESC LIMIT 1"
                }
            resp = requests.post(
                http_url,
                json={"requests": [{"type": "execute", "stmt": stmt}, {"type": "close"}]},
                headers={"Authorization": f"Bearer {tat}", "Content-Type": "application/json"},
                timeout=15,
            )
            if resp.status_code != 200:
                self.logger.warning(f"⚠️ Turso HTTP datakeys lookup failed with status {resp.status_code}")
                return None, None
            rows = resp.json().get("results", [{}])[0].get("response", {}).get("result", {}).get("rows", [])
            if rows and len(rows[0]) >= 2:
                return rows[0][0].get("value"), rows[0][1].get("value")
            self.logger.warning(f"⚠️ No datakeys row found in Turso for {key_date or 'latest'}")
        except Exception as exc:
            self.logger.warning(f"⚠️ Turso HTTP datakeys lookup error: {exc}")
        return None, None

    def _resolve_data_keys(self, key_date: str = None) -> Tuple[Optional[str], Optional[str]]:
        """Resolve (baseKey, paidKey) from env, remote DBManager, or Turso HTTPS."""
        env_base = os.environ.get("PK_DATA_BASE_KEY")
        env_paid = os.environ.get("PK_DATA_PAID_KEY")
        # Env keys carry no date. Honor them only for the date they were issued for
        # (PK_DATA_KEY_DATE, YYYY-MM-DD); otherwise stale keys would break every later day.
        env_date = (os.environ.get("PK_DATA_KEY_DATE") or "").strip()
        if (env_base or env_paid) and (not key_date or env_date == str(key_date)):
            return env_base, env_paid
        if env_base or env_paid:
            self.logger.warning(
                f"⚠️ Ignoring PK_DATA_*_KEY env keys: PK_DATA_KEY_DATE={env_date or 'unset'} "
                f"does not match required key date {key_date}"
            )
        try:
            from PKDevTools.classes.DBManager import DBManager
            db = DBManager()
            if db.libsql_available or db.sqlitePath:
                keys = db.getDataKeys(key_date) or {}
                if keys.get("baseKey") or keys.get("paidKey"):
                    return keys.get("baseKey"), keys.get("paidKey")
        except Exception as exc:
            self.logger.debug(f"DBManager.getDataKeys unavailable: {exc}")
        return self._fetch_datakeys_turso_http(key_date=key_date)

    def _manifest_from_dated_files(self, base_url: str, file_type: str = "daily", lookback_days: int = 10) -> Optional[dict]:
        """Rebuild a manifest from dated filenames when ``data_manifest.json`` is missing.

        Probes the newest ``stock_data_base_DDMMYYYY.pkl.enc`` (daily) or
        ``intraday_stock_data_DDMMYYYY.pkl.enc`` (intraday) within ``lookback_days``.  The key date
        is the file's own date, which is how the producer writes the manifest.  Returns ``None``
        when nothing is found; decryption still fails safely if the stored key does not match.
        """
        today = datetime.now()
        for back in range(lookback_days + 1):
            day = today - timedelta(days=back)
            dmy = day.strftime("%d%m%Y")
            base_name = f"stock_data_base_{dmy}.pkl.enc" if file_type == "daily" else f"intraday_stock_data_{dmy}.pkl.enc"
            try:
                probe = requests.head(f"{base_url}/{base_name}", timeout=MAX_NETWORK_TIMEOUT, allow_redirects=True)
            except Exception as exc:
                self.logger.debug(f"Dated file probe failed for {base_name}: {exc}")
                continue
            if probe.status_code != 200:
                continue
            manifest = {"latest_date": day.strftime("%Y-%m-%d"), "target_date_dmy": dmy}
            if file_type == "daily":
                manifest["base_file"] = base_name
                delta_name = f"stock_data_delta_{dmy}.pkl.enc"
                try:
                    delta_probe = requests.head(f"{base_url}/{delta_name}", timeout=MAX_NETWORK_TIMEOUT, allow_redirects=True)
                    if delta_probe.status_code == 200:
                        manifest["delta_file"] = delta_name
                except Exception:
                    pass
            return manifest
        return None

    def _download_encrypted_from_github(
        self,
        file_type: str = "daily",
        validate_freshness: bool = True,
        candle_store=None,
        max_stale_seconds: int = MAX_STALE_SECONDS,
    ) -> Tuple[bool, Optional[str], int]:
        """Download and decrypt .pkl.enc market data from actions-data-download."""
        try:
            from PKDevTools.classes.PKDataCrypto import PKDataCrypto

            output_path = self.get_daily_pkl_path() if file_type == "daily" else self.get_intraday_pkl_path()
            base_url = f"{PKSCREENER_RAW_BASE}/{ACTIONS_DATA_BRANCH}/actions-data-download"
            mr = requests.get(f"{base_url}/data_manifest.json", timeout=MAX_NETWORK_TIMEOUT)
            if mr.status_code == 200:
                manifest = mr.json()
            else:
                manifest = self._manifest_from_dated_files(base_url, file_type)
                if not manifest:
                    self.logger.warning(
                        f"⚠️ data_manifest.json not available (HTTP {mr.status_code}) and no dated "
                        f"{file_type} .pkl.enc file found on the branch"
                    )
                    return False, None, 0
                self.logger.info(
                    f"data_manifest.json not available (HTTP {mr.status_code}); using the newest dated "
                    f"{file_type} file for {manifest['target_date_dmy']}"
                )
            latest_date = manifest.get("latest_date", "")
            target_dmy = manifest.get("target_date_dmy", "")
            if not latest_date:
                return False, None, 0

            base_key, paid_key = self._resolve_data_keys(latest_date)

            if file_type == "daily":
                if not base_key:
                    self.logger.warning(f"⚠️ No baseKey available to decrypt daily .pkl.enc for {latest_date}")
                    return False, None, 0
                base_resp = requests.get(f"{base_url}/{manifest['base_file']}", timeout=60)
                if base_resp.status_code != 200 or len(base_resp.content) <= 64:
                    return False, None, 0
                data = PKDataCrypto.decryptPickle(
                    base_resp.content, base_key, aad=f"{latest_date}:base".encode("utf-8")
                )
                if paid_key and manifest.get("delta_file"):
                    delta_resp = requests.get(f"{base_url}/{manifest['delta_file']}", timeout=60)
                    if delta_resp.status_code == 200 and len(delta_resp.content) > 64:
                        delta_dict = PKDataCrypto.decryptPickle(
                            delta_resp.content, paid_key, aad=f"{latest_date}:delta".encode("utf-8")
                        )
                        data = PKDataCrypto.mergeBaseAndDelta(data, delta_dict)
            else:
                if not paid_key:
                    self.logger.warning(f"⚠️ No paidKey available to decrypt intraday .pkl.enc for {latest_date}")
                    return False, None, 0
                blob = b""
                for candidate in (f"intraday_stock_data_{target_dmy}.pkl.enc", "intraday_1m_candles.pkl.enc"):
                    resp = requests.get(f"{base_url}/{candidate}", timeout=60)
                    if resp.status_code == 200 and len(resp.content) > 64:
                        blob = resp.content
                        break
                if not blob:
                    return False, None, 0
                raw = PKDataCrypto.decryptBytes(
                    blob, paid_key, aad=f"{latest_date}:intraday:minute".encode("utf-8")
                )
                data = pickle.loads(raw)

            if not isinstance(data, dict) or not data:
                return False, None, 0

            temp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode='wb', dir=self.data_dir, prefix='.pkl-enc-download-', suffix='.tmp', delete=False
                ) as temp_file:
                    temp_path = temp_file.name
                    pickle.dump(data, temp_file, protocol=pickle.HIGHEST_PROTOCOL)
                os.replace(temp_path, output_path)
                temp_path = None
            finally:
                if temp_path and os.path.exists(temp_path):
                    os.unlink(temp_path)

            self.logger.info(
                f"Downloaded and decrypted {file_type} .pkl.enc from GitHub ({len(data)} instruments)"
            )
            stale_seconds = 0
            if validate_freshness and candle_store and file_type == "daily":
                is_fresh, _, missing_days, _, _, stale_seconds = self.validate_pkl_freshness(output_path)
                if not is_fresh and (missing_days > 0 or stale_seconds > max_stale_seconds):
                    self.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
                    _, _, _, _, _, stale_seconds = self.validate_pkl_freshness(output_path)
            return True, output_path, stale_seconds
        except Exception as e:
            self.logger.warning(f"⚠️ Encrypted GitHub download failed for {file_type}: {e}")
            return False, None, 0

    def _download_plaintext_from_github(self, file_type: str = "daily", validate_freshness: bool = True,
                            candle_store=None, max_stale_seconds: int = MAX_STALE_SECONDS) -> Tuple[bool, Optional[str], int]:
        """
        Download pkl file from GitHub actions-data-download branch.
        
        Searches for pkl files in multiple locations and date formats:
        - actions-data-download/stock_data_DDMMYYYY.pkl
        - results/Data/stock_data_DDMMYYYY.pkl
        - Also tries recent dates going back up to 10 days
        
        If the downloaded data is stale and candle_store is provided, it will be
        refreshed automatically.
        
        Args:
            file_type: "daily" or "intraday"
            validate_freshness: If True, check if data is fresh
            candle_store: If provided, refresh stale data
            max_stale_seconds: Maximum allowed staleness in seconds
            
        Returns:
            Tuple of (success, file_path, stale_seconds)
        """
        try:
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities
            
            if file_type == "daily":
                output_path = self.get_daily_pkl_path()
                file_prefix = "stock_data"
            else:
                output_path = self.get_intraday_pkl_path()
                file_prefix = "intraday_stock_data"
            
            # Build list of URLs to try - multiple dates and locations
            urls_to_try = []
            
            # Start at the most recent market session, then walk trading dates
            # so weekends and exchange holidays do not consume the lookback.
            check_date = PKDateUtilities.tradingDate()
            self.logger.info(
                f"Searching dated {file_type} PKLs from last market open date "
                f"{check_date:%Y-%m-%d}"
            )
            for _ in range(PLAINTEXT_FALLBACK_DAYS):
                date_str_full = check_date.strftime('%d%m%Y')  # e.g., 29122025
                # Short format without leading zero - compatible across platforms
                day_no_zero = str(int(check_date.strftime('%d')))
                date_str_short = f"{day_no_zero}{check_date.strftime('%m%y')}"  # e.g., 171225
                # Also try YYMMDD format (used by localCandleDatabase)
                date_str_yymmdd = check_date.strftime('%y%m%d')  # e.g., 251229
                
                # Try all date formats in both locations
                for date_str in [date_str_full]:
                    date_file = f"{file_prefix}_{date_str}.pkl"
                    
                    # Location 1: actions-data-download/actions-data-download/
                    urls_to_try.append(
                        f"{PKSCREENER_RAW_BASE}/{ACTIONS_DATA_BRANCH}/actions-data-download/{date_file}"
                    )
                    # Location 2: actions-data-download/results/Data/
                    urls_to_try.append(
                        f"{PKSCREENER_RAW_BASE}/{ACTIONS_DATA_BRANCH}/results/Data/{date_file}"
                    )
                check_date = PKDateUtilities.previousTradingDate(check_date)
            
            # Keep daily and intraday fallbacks separate so one interval can
            # never be mistaken for the other.
            generic_names = (
                ("stock_data.pkl", "daily_candles.pkl")
                if file_type == "daily"
                else ("intraday_stock_data.pkl", "intraday_1m_candles.pkl")
            )
            for generic_name in generic_names:
                urls_to_try.append(f"{PKSCREENER_RAW_BASE}/{ACTIONS_DATA_BRANCH}/actions-data-download/{generic_name}")
                urls_to_try.append(f"{PKSCREENER_RAW_BASE}/{ACTIONS_DATA_BRANCH}/results/Data/{generic_name}")
            
            # Try each URL
            for url in urls_to_try:
                try:
                    self.logger.debug(f"Trying to download from: {url}")
                    response = requests.get(url, timeout=MAX_NETWORK_TIMEOUT)
                    
                    if response.status_code == 200 and len(response.content) > 1000:
                        temp_path = None
                        try:
                            with tempfile.NamedTemporaryFile(
                                mode='wb',
                                dir=self.data_dir,
                                prefix='.pkl-download-',
                                suffix='.tmp',
                                delete=False,
                            ) as temp_file:
                                temp_path = temp_file.name
                                temp_file.write(response.content)

                            with open(temp_path, 'rb') as f:
                                data = pickle.load(f)
                            if isinstance(data, dict) and data:
                                os.replace(temp_path, output_path)
                                temp_path = None
                                self.logger.info(f"Downloaded {file_type} pkl from GitHub: {url} ({len(data)} instruments)")
                                
                                # Validate freshness and refresh if needed
                                stale_seconds = 0
                                if validate_freshness and candle_store and file_type == "daily":
                                    is_fresh, _, missing_days, _, _, stale_seconds = self.validate_pkl_freshness(output_path)
                                    
                                    if not is_fresh and (missing_days > 0 or stale_seconds > max_stale_seconds):
                                        self.logger.warning(
                                            f"Downloaded pkl is stale by {missing_days} trading days or "
                                            f"{stale_seconds} seconds. Refreshing with current candle store..."
                                        )
                                        
                                        # Refresh with current candle store data
                                        refresh_success, _ = self.export_daily_candles_to_pkl(
                                            candle_store, merge_with_historical=True
                                        )
                                        
                                        if refresh_success:
                                            self.logger.info("✅ Stale data refreshed successfully")
                                            # Re-check freshness
                                            is_fresh, _, missing_days, _, _, stale_seconds = self.validate_pkl_freshness(output_path)
                                            if is_fresh:
                                                self.logger.info("✅ Data is now fresh after refresh")
                                        
                                        # If still stale, trigger history download
                                        if not is_fresh and missing_days > 0:
                                            self.trigger_history_download_workflow(missing_days)
                                
                                return True, output_path, stale_seconds
                            self.logger.debug(f"Invalid pkl data shape from {url}")
                        except (OSError, pickle.UnpicklingError, EOFError, ValueError, TypeError, AttributeError, ImportError) as e:
                            self.logger.debug(f"Invalid pkl file from {url}: {e}")
                            continue
                        finally:
                            if temp_path and os.path.exists(temp_path):
                                os.unlink(temp_path)
                        
                except requests.RequestException as e:
                    self.logger.debug(f"Failed to download from {url}: {e}")
                    continue
            
            self.logger.warning(f"⚠️ Could not download {file_type} pkl from GitHub after trying {len(urls_to_try)} URLs")
            return False, None, 0
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error downloading from GitHub: {e}")
            return False, None, 0
    
    def validate_pkl_freshness(self, pkl_path: str) -> Tuple[bool, Optional[datetime], int, Optional[datetime], Optional[datetime.time], int]:
        """
        Validate if pkl file data is fresh (has data up to current market time).
        
        This method checks the latest timestamp in the pkl file and compares it
        with the expected reference time (current time during market hours, or
        last market close outside market hours). Data is considered fresh if it's
        within the acceptable staleness threshold (handled by caller).
        Set environment variable PK_USE_ENHANCED_FRESHNESS=true to use enhanced timestamp parsing.
        Args:
            pkl_path: Path to pkl file
            
        Returns:
            Tuple of (is_fresh, latest_data_date, missing_trading_days, last_trading_date, latest_time, stale_seconds)
            - is_fresh: True if data includes recent ticks (within caller's threshold)
            - latest_data_date: Date of most recent data point
            - missing_trading_days: Number of trading days missing (0 if fresh)
            - last_trading_date: Last trading date for comparison
            - latest_time: Time of most recent data point
            - stale_seconds: Number of seconds the data is stale (0 if fresh)
        """
        if USE_ENHANCED_FRESHNESS_VALIDATION:
            return self._validate_pkl_freshness_enhanced(pkl_path)
        else:
            return self._validate_pkl_freshness_original(pkl_path)
    
    def _validate_pkl_freshness_original(self, pkl_path: str) -> Tuple[bool, Optional[datetime], int, Optional[datetime], Optional[datetime.time], int]:
        """
        Original validation logic - preserve exactly as it was.
        """
        try:
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities
            from datetime import datetime, time, timedelta
            import pytz
            
            if not os.path.exists(pkl_path):
                return False, None, 0, None, None, 0
            
            # Check file size first - if too small, it's definitely corrupted
            file_size = os.path.getsize(pkl_path)
            if file_size < 1024:  # Less than 1KB - likely corrupted or empty
                self.logger.warning(f"⚠️ Pkl file too small ({file_size} bytes): {pkl_path}")
                return False, None, 0, None, None, 0
            
            # Try to load with error handling and recovery attempts
            data = None
            load_error = None
            
            # Attempt 1: Normal load
            try:
                with open(pkl_path, 'rb') as f:
                    data = pickle.load(f)
                # Debug: Print first few symbols' last timestamps
                self.logger.info("=== PKL Timestamp Debug ===")
                for symbol, df in list(data.items())[:5]:
                    if hasattr(df, 'index') and len(df.index) > 0:
                        last_idx = df.index[-1]
                        self.logger.info(f"{symbol}: last index = {last_idx} (type: {type(last_idx)})")
                self.logger.info("==========================")
            except (pickle.UnpicklingError, EOFError, ValueError) as e:
                load_error = e
                self.logger.warning(f"⚠️ Failed to load pkl (attempt 1): {e}")
                
                # Attempt 2: Try to load with protocol auto-detection
                try:
                    with open(pkl_path, 'rb') as f:
                        # Try reading with different pickle protocols
                        import pickletools
                        # First, check if we can at least read the header
                        header = f.read(10)
                        f.seek(0)
                        
                        # If file looks like it might be recoverable, try to load
                        if header.startswith(b'\x80'):
                            data = pickle.load(f)
                            self.logger.info("Successfully loaded pkl on second attempt")
                except Exception as e2:
                    self.logger.warning(f"⚠️ Failed to load pkl (attempt 2): {e2}")
                    
                    # Attempt 3: Try to load as gzipped pickle (some files might be compressed)
                    try:
                        import gzip
                        with gzip.open(pkl_path, 'rb') as f:
                            data = pickle.load(f)
                        self.logger.info("Successfully loaded pkl as gzipped file")
                    except Exception as e3:
                        self.logger.warning(f"⚠️ Failed to load as gzipped: {e3}")
            
            # If still no data, try to recover from backup or recreate
            if data is None:
                self.logger.error(f"🛑 🛑 🛑 🛑 ❌ Pkl file is corrupted and unrecoverable: {pkl_path}")
                self.logger.error(f"🛑 🛑 🛑 🛑    Error: {load_error}")
                
                # Try to find a backup or dated version
                backup_path = self._find_backup_pkl(pkl_path)
                if backup_path and os.path.exists(backup_path):
                    self.logger.info(f"Attempting to use backup: {backup_path}")
                    try:
                        with open(backup_path, 'rb') as f:
                            data = pickle.load(f)
                        # Debug: Print first few symbols' last timestamps
                        self.logger.info("=== Backup PKL Timestamp Debug ===")
                        for symbol, df in list(data.items())[:5]:
                            if hasattr(df, 'index') and len(df.index) > 0:
                                last_idx = df.index[-1]
                                self.logger.info(f"{symbol}: last index = {last_idx} (type: {type(last_idx)})")
                        self.logger.info(f"✅ Successfully loaded backup pkl from {backup_path}")
                        self.logger.info("==========================")
                        # Copy backup to original location for future use
                        import shutil
                        shutil.copy2(backup_path, pkl_path)
                        self.logger.info(f"Restored corrupted pkl from backup")
                    except Exception as backup_e:
                        self.logger.error(f"🛑 🛑 🛑 🛑 Backup also corrupted: {backup_e}")
                        return False, None, 0, None, None, 0
                else:
                    # No backup found - return stale so it will be regenerated
                    self.logger.warning(f"⚠️ No backup found for corrupted pkl. Will regenerate.")
                    return False, None, 0, None, None, 0
            
            if not data:
                return False, None, 0, None, None, 0
            
            # Rest of your existing validation logic...
            # (Keep your existing code for finding latest dates, etc.)
            
            # Find the latest date and time across all stocks
            latest_date = None
            latest_datetime = None  # Full datetime with timezone
            latest_time = None
            
            for symbol, df in data.items():
                if hasattr(df, 'index') and len(df.index) > 0:
                    stock_last_idx = df.index[-1]
                    stock_datetime = None
                    
                    # Extract full datetime based on index type
                    if hasattr(stock_last_idx, 'to_pydatetime'):
                        # Pandas Timestamp
                        stock_datetime = stock_last_idx.to_pydatetime()
                    elif hasattr(stock_last_idx, 'tz'):
                        # Timezone-aware datetime
                        stock_datetime = stock_last_idx
                    elif isinstance(stock_last_idx, (datetime, str)):
                        # Convert string or datetime
                        if isinstance(stock_last_idx, str):
                            try:
                                stock_datetime = datetime.fromisoformat(stock_last_idx)
                            except:
                                continue
                        else:
                            stock_datetime = stock_last_idx
                    
                    if stock_datetime is None:
                        continue
                    
                    if stock_datetime.tzinfo is None:
                        stock_datetime = KOLKATA_TZ.localize(stock_datetime)
                    else:
                        stock_datetime = stock_datetime.astimezone(KOLKATA_TZ)
                    
                    # Get date and time
                    stock_date = stock_datetime.date()
                    stock_time = stock_datetime.time()
                    
                    if latest_datetime is None or stock_datetime > latest_datetime:
                        latest_datetime = stock_datetime
                        latest_date = stock_date
                        latest_time = stock_time
                    elif stock_date == latest_date and stock_time and latest_time and stock_time > latest_time:
                        latest_datetime = stock_datetime
                        latest_time = stock_time
            
            if latest_datetime is None:
                return False, None, 0, None, None, 0
            
            # Get current time in IST
            now = datetime.now(KOLKATA_TZ)
            
            # Define market hours
            MARKET_OPEN_TIME = time(9, 15, 0)
            MARKET_CLOSE_TIME = time(15, 30, 0)
            current_time = now.time()
            current_date = now.date()
            
            # Check if market is CURRENTLY open
            is_market_open_now = self.is_market_open()  # 9:15-15:30 on trading days

            if is_market_open_now:
                # During market hours - data should be up to current time
                reference_datetime = now
                self.logger.info(f"Market open - comparing against current time: {reference_datetime}")
            else:
                # Outside market hours - data should be up to last market close
                last_trading_date = PKDateUtilities.tradingDate()
                if hasattr(last_trading_date, 'date'):
                    last_trading_date = last_trading_date.date()
                
                reference_datetime = KOLKATA_TZ.localize(datetime.combine(
                    last_trading_date, 
                    MARKET_CLOSE_TIME  # 15:30
                ))
                self.logger.info(f"Market closed - comparing against last close: {reference_datetime}")
            
            # Calculate stale seconds
            if latest_datetime >= reference_datetime:
                # Data is fresh (includes current time or last close)
                is_fresh = True
                stale_seconds = 0
                self.logger.info(f"Pkl data is fresh. Latest: {latest_datetime}, Reference: {reference_datetime}")
            else:
                # Data is stale
                is_fresh = False
                stale_seconds = int((reference_datetime - latest_datetime).total_seconds())
                
                # Calculate missing trading days for historical context
                last_trading_date = PKDateUtilities.tradingDate()
                if hasattr(last_trading_date, 'date'):
                    last_trading_date = last_trading_date.date()
                
                if latest_date < last_trading_date:
                    missing_days = PKDateUtilities.trading_days_between(latest_date, last_trading_date)
                else:
                    missing_days = 0
                
                # Detailed logging based on scenario
                if is_market_open_now:
                    # During market hours
                    self.logger.warning(f"⚠️ Pkl data is stale during market hours. "
                                    f"Latest: {latest_datetime}, Current: {now}, "
                                    f"Stale by {stale_seconds} seconds ({stale_seconds/SECONDS_IN_1_MINUTE:.1f} minutes)")
                elif latest_date == current_date and not is_market_open_now:
                    # Today is holiday, data from today (shouldn't happen)
                    self.logger.debug(f"Pkl data is from today ({current_date}) which is a holiday. "
                                    f"Last trading day was {last_trading_date}")
                else:
                    # Outside market hours
                    self.logger.warning(f"⚠️ Pkl data is stale. Latest: {latest_datetime}, "
                                    f"Reference: {reference_datetime}, "
                                    f"Missing {missing_days} trading days, Stale by {stale_seconds} seconds")
            
            # Get last trading date for return value
            last_trading_date = PKDateUtilities.tradingDate()
            if hasattr(last_trading_date, 'date'):
                last_trading_date = last_trading_date.date()
            
            return is_fresh, latest_date, missing_days if not is_fresh else 0, last_trading_date, latest_time, stale_seconds
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error validating pkl freshness: {e}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False, None, 0, None, None, 0
    
    def _validate_pkl_freshness_enhanced(self, pkl_path: str) -> Tuple[bool, Optional[datetime], int, Optional[datetime], Optional[datetime.time], int]:
        """
        Enhanced validation logic with proper timestamp parsing for current candles.
        
        This version correctly handles:
        - ISO format strings with timezone
        - Current candle timestamps (using last_tick_time from export)
        - Pandas Timestamp objects
        """
        try:
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities
            from datetime import datetime, time, timedelta
            import pytz
            import pandas as pd
            
            if not os.path.exists(pkl_path):
                return False, None, 0, None, None, 0
            
            # Check file size first - if too small, it's definitely corrupted
            file_size = os.path.getsize(pkl_path)
            if file_size < 1024:
                self.logger.warning(f"⚠️ Pkl file too small ({file_size} bytes): {pkl_path}")
                return False, None, 0, None, None, 0
            
            # Use safe_load; provide a fallback loader that regenerates from candle_store
            def fallback():
                # This would call export_daily_candles_to_pkl and return the data
                success, _ = self.export_daily_candles_to_pkl(self._candle_store)
                if success:
                    with open(pkl_path, 'rb') as f:
                        return pickle.load(f)
                return None
            # Load data with error handling
            data = None
            try:
                data, ok = self.pickler.safe_load(pkl_path, fallback_loader=fallback)
                if not ok or data is None:
                    return False, None, 0, None, None, 0
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Failed to load pkl: {e}")
                return False, None, 0, None, None, 0
            
            if not data:
                return False, None, 0, None, None, 0
            
            # ENHANCED: Debug logging to see what we're getting
            self.logger.info("=== ENHANCED FRESHNESS VALIDATION ===")
            
            # Find the latest timestamp across all stocks with proper parsing
            latest_datetime = None
            latest_date = None
            latest_time = None
            instrument_latest_datetimes = {}
            
            sample_count = 0
            for symbol, df in data.items():
                if hasattr(df, 'index') and len(df.index) > 0:
                    last_idx = df.index[-1]
                    
                    # ENHANCED: Parse timestamp correctly
                    dt = None
                    
                    if isinstance(last_idx, str):
                        # Parse ISO format string to datetime
                        try:
                            # Handle ISO format with timezone
                            dt = datetime.fromisoformat(last_idx.replace('Z', '+00:00'))
                            # Ensure it's timezone-aware
                            if dt.tzinfo is None:
                                dt = KOLKATA_TZ.localize(dt)
                            else:
                                dt = dt.astimezone(KOLKATA_TZ)
                            self.logger.debug(f"Parsed string timestamp for {symbol}: {dt}")
                        except (ValueError, TypeError) as e:
                            # Try other formats
                            try:
                                dt = pd.to_datetime(last_idx).to_pydatetime()
                                if dt.tzinfo is None:
                                    dt = KOLKATA_TZ.localize(dt)
                                self.logger.debug(f"Parsed via pandas for {symbol}: {dt}")
                            except Exception as e2:
                                self.logger.debug(f"Failed to parse timestamp for {symbol}: {e2}")
                                continue
                    elif hasattr(last_idx, 'to_pydatetime'):
                        # Pandas Timestamp
                        dt = last_idx.to_pydatetime()
                        if dt.tzinfo is None:
                            dt = KOLKATA_TZ.localize(dt)
                        else:
                            dt = dt.astimezone(KOLKATA_TZ)
                        self.logger.debug(f"Pandas Timestamp for {symbol}: {dt}")
                    elif isinstance(last_idx, datetime):
                        dt = last_idx
                        if dt.tzinfo is None:
                            dt = KOLKATA_TZ.localize(dt)
                        else:
                            dt = dt.astimezone(KOLKATA_TZ)
                        self.logger.debug(f"Datetime for {symbol}: {dt}")
                    else:
                        self.logger.debug(f"Unknown timestamp type for {symbol}: {type(last_idx)}")
                        continue
                    
                    if dt and (latest_datetime is None or dt > latest_datetime):
                        latest_datetime = dt
                        latest_date = dt.date()
                        latest_time = dt.time()
                        sample_count += 1
                        
                        if sample_count <= 5:  # Log first 5 symbols
                            self.logger.info(f"Latest from {symbol}: {dt}")
                    if dt:
                        instrument_latest_datetimes[symbol] = dt
            
            if latest_datetime is None:
                self.logger.warning(f"⚠️ No valid timestamps found in pkl: {pkl_path}")
                return False, None, 0, None, None, 0
            
            self.logger.info(f"Overall latest timestamp: {latest_datetime}")
            
            # Get current time in IST
            now = datetime.now(KOLKATA_TZ)
            current_date = now.date()
            
            # Define market hours
            MARKET_OPEN_TIME = time(9, 15, 0)
            MARKET_CLOSE_TIME = time(15, 30, 0)
            
            # Determine reference time for comparison
            is_market_open_now = self.is_market_open()
            is_trading_day = self.is_trading_day(now)
            
            if is_market_open_now:
                stale_instruments = [
                    symbol
                    for symbol, instrument_latest in instrument_latest_datetimes.items()
                    if (
                        now - instrument_latest
                    ).total_seconds() > STALE_INSTRUMENT_THRESHOLD_SECONDS
                ]
                stale_instrument_summary = (
                    f"Latest per-instrument ticks stale > "
                    f"{STALE_INSTRUMENT_THRESHOLD_SECONDS}s: "
                    f"{len(stale_instruments)}/{len(instrument_latest_datetimes)}"
                )
                self.logger.warning(stale_instrument_summary)

                # DURING MARKET HOURS:
                # For data from today, we only expect it to be up to the current time
                # But we should allow a reasonable buffer (e.g., 5 minutes) for processing delay
                reference_datetime = now
                self.logger.info(f"Market open - comparing latest data {latest_datetime} against current time {reference_datetime}")
                if latest_date == current_date and is_trading_day:
                    # Data is from today during market hours
                    # Calculate seconds since latest data point
                    seconds_since_last_tick = int((now - latest_datetime).total_seconds())
                    
                    # If data is within 10 minutes, consider it fresh (allows for processing delays)
                    if seconds_since_last_tick < MAX_STALE_SECONDS:  # 5 minutes buffer
                        is_fresh = True
                        stale_seconds = 0
                        self.logger.info(
                            f"✅ Data is fresh (market hours). Latest: {latest_datetime}, "
                            f"Current: {now}, Gap: {seconds_since_last_tick}s; "
                            f"{stale_instrument_summary}"
                        )
                    else:
                        is_fresh = False
                        stale_seconds = seconds_since_last_tick
                        self.logger.warning(
                            f"⚠️ ⚠️ Data is stale during market hours. Latest: {latest_datetime}, "
                            f"Current: {now}, Gap: {seconds_since_last_tick}s; "
                            f"{stale_instrument_summary}"
                        )
                else:
                    # Data from a previous day - stale
                    is_fresh = False
                    stale_seconds = int((now - latest_datetime).total_seconds())
                    self.logger.warning(
                        f"⚠️ ⚠️ Data from previous day ({latest_date}) during market hours. "
                        f"Stale by {stale_seconds}s; {stale_instrument_summary}"
                    )
            else:
                # OUTSIDE MARKET HOURS:
                # Data should be up to the last market close
                last_trading_date = PKDateUtilities.tradingDate()
                if hasattr(last_trading_date, 'date'):
                    last_trading_date = last_trading_date.date()
                
                reference_datetime = KOLKATA_TZ.localize(datetime.combine(
                    last_trading_date, 
                    MARKET_CLOSE_TIME
                ))
                self.logger.info(f"Market closed - comparing against last close: {reference_datetime}")
                
                if latest_datetime >= reference_datetime:
                    is_fresh = True
                    stale_seconds = 0
                    self.logger.info(f"✅ Data is fresh. Latest: {latest_datetime}, Reference: {reference_datetime}")
                else:
                    is_fresh = False
                    stale_seconds = int((reference_datetime - latest_datetime).total_seconds())
                    if stale_seconds > SECONDS_IN_1_MINUTE:
                        self.logger.warning(
                            f"⚠️ ⚠️ Data is stale outside market hours. Latest: {latest_datetime}, "
                            f"Reference: {reference_datetime}, Stale by {stale_seconds}s"
                        )
            
            # Calculate missing trading days
            last_trading_date = PKDateUtilities.tradingDate()
            if hasattr(last_trading_date, 'date'):
                last_trading_date = last_trading_date.date()
            
            if latest_date and latest_date < last_trading_date:
                missing_days = PKDateUtilities.trading_days_between(latest_date, last_trading_date)
            else:
                missing_days = 0
            
            self.logger.info(f"=== ENHANCED VALIDATION COMPLETE: Fresh={is_fresh}, Stale={stale_seconds}s, MissingDays={missing_days} ===")
            
            return is_fresh, latest_date, missing_days, last_trading_date, latest_time, stale_seconds
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error in enhanced validation: {e}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False, None, 0, None, None, 0

    def _find_backup_pkl(self, pkl_path: str) -> Optional[str]:
        """
        Find a backup pickle file when the primary is corrupted.
        
        Looks for:
        1. Dated versions of the same file (stock_data_*.pkl)
        2. Previous day's file
        3. Generic fallback files (daily_candles.pkl)
        """
        try:
            from PKDevTools.classes import Archiver
            import glob
            
            directory = os.path.dirname(pkl_path)
            basename = os.path.basename(pkl_path)
            
            # Look for dated versions (stock_data_*.pkl)
            pattern = os.path.join(directory, "stock_data_*.pkl")
            dated_files = glob.glob(pattern)
            
            if dated_files:
                # Sort by modification time (newest first)
                dated_files.sort(key=os.path.getmtime, reverse=True)
                for backup in dated_files:
                    if backup != pkl_path and os.path.getsize(backup) > 1024 * 1024:  # > 1MB
                        # Verify it's loadable
                        try:
                            with open(backup, 'rb') as f:
                                pickle.load(f)
                            self.logger.info(f"Found valid backup: {backup}")
                            return backup
                        except:
                            continue
            
            # Look for generic daily_candles.pkl
            generic_path = os.path.join(directory, "daily_candles.pkl")
            if os.path.exists(generic_path) and generic_path != pkl_path:
                try:
                    with open(generic_path, 'rb') as f:
                        pickle.load(f)
                    self.logger.info(f"Found valid generic backup: {generic_path}")
                    return generic_path
                except:
                    pass
            
            return None
            
        except Exception as e:
            self.logger.debug(f"Error finding backup: {e}")
            return None
    
    def trigger_history_download_workflow(self, past_offset: int = 1) -> bool:
        """
        Trigger the w1-workflow-history-data-child.yml workflow to download missing OHLCV data.
        
        Args:
            past_offset: Number of days of historical data to fetch
            
        Returns:
            True if workflow was triggered successfully
        """
        try:
            import os
            
            github_token = os.environ.get('GITHUB_TOKEN') or os.environ.get('CI_PAT')
            if not github_token:
                self.logger.error("🛑 🛑 🛑 🛑 GITHUB_TOKEN or CI_PAT not found. Cannot trigger workflow.")
                return False
            
            # Trigger PKBrokers history workflow
            url = "https://api.github.com/repos/pkjmesra/PKBrokers/actions/workflows/w1-workflow-history-data-child.yml/dispatches"
            
            headers = {
                "Authorization": f"token {github_token}",
                "Accept": "application/vnd.github.v3+json"
            }
            
            payload = {
                "ref": "main",
                "inputs": {
                    "period": "day",
                    "pastoffset": str(past_offset),
                    "logLevel": "20"
                }
            }
            
            self.logger.info(f"Triggering history download workflow with past_offset={past_offset}")
            response = requests.post(url, headers=headers, json=payload, timeout=30)
            
            if response.status_code == 204:
                self.logger.info("Successfully triggered history download workflow")
                return True
            else:
                self.logger.error(f"🛑 🛑 🛑 🛑 Failed to trigger workflow: {response.status_code} - {response.text}")
                return False
                
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error triggering history download workflow: {e}")
            return False
    
    def ensure_data_freshness_and_commit(self, pkl_path: str = None, candle_store=None) -> bool:
        """
        Ensure pkl data is fresh. If stale, refresh it and commit updated data.
        
        This is the main entry point for the freshness check workflow.
        
        Args:
            pkl_path: Path to pkl file (defaults to daily pkl)
            candle_store: InMemoryCandleStore instance (required for refresh)
            
        Returns:
            True if data is fresh or was successfully updated
        """
        try:
            if pkl_path is None:
                pkl_path = self.get_daily_pkl_path()
            
            is_fresh, data_date, missing_days, trading_date, latest_time, stale_seconds = self.validate_pkl_freshness(pkl_path)
            
            if is_fresh:
                self.logger.info("Data is already fresh")
                return True
            
            if missing_days > 0 or stale_seconds > 0:
                self.logger.warning(f"⚠️ Data is stale by {missing_days} trading days or {stale_seconds} seconds. ")
                
                # If we have candle_store, try to refresh immediately
                if candle_store:
                    self.logger.info("Attempting to refresh data with current candle store...")
                    success, _ = self.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
                    
                    if success:
                        self.logger.info("Data refreshed successfully")
                        return True
                
                # If refresh failed or no candle_store, trigger history download
                self.logger.info("Triggering history download workflow...")
                triggered = self.trigger_history_download_workflow(missing_days)
                
                if triggered:
                    self.logger.info("History download workflow triggered. Fresh data will be available after workflow completes.")
                    return True
                else:
                    self.logger.warning("⚠️ Failed to trigger history download workflow")
                    return False
            
            return True
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error ensuring data freshness: {e}")
            return False
    
    def prepare_daily_pkl_for_sending(self, candle_store, max_stale_seconds: int = MAX_STALE_SECONDS) -> bool:
        """
        Ensures the daily_candles.pkl file is fresh, updating it if necessary.
        
        This method should be called before sending the pkl file to ensure the
        recipient gets the most recent data available.
        
        Args:
            candle_store: InMemoryCandleStore instance
            max_stale_seconds: Maximum allowed staleness before refresh
            
        Returns:
            True if the PKL is fresh or was successfully updated, False otherwise.
        """
        pkl_path = self.get_daily_pkl_path()
        
        # Check freshness of the existing daily_candles.pkl
        is_fresh, data_date, missing_days, trading_date, latest_time, stale_seconds = self.validate_pkl_freshness(pkl_path)
        
        # If fresh and within threshold, use as-is
        if is_fresh and stale_seconds <= max_stale_seconds and os.path.exists(pkl_path):
            self.logger.info(f"daily_candles.pkl is fresh (stale: {stale_seconds}s <= {max_stale_seconds}s). Ready to send.")
            return True
        
        # Otherwise, regenerate
        if stale_seconds > max_stale_seconds:
            self.logger.info(f"daily_candles.pkl is stale by {stale_seconds}s (>{max_stale_seconds}s). Regenerating...")
        elif missing_days > 0:
            self.logger.warning(f"⚠️ daily_candles.pkl is missing {missing_days} trading days. Regenerating...")
        else:
            self.logger.debug(
                "Local daily_candles.pkl is missing or invalid; attempting to seed it "
                "from the latest dated stock_data PKL on PKScreener before merging "
                "current candle data."
            )
        
        # Regenerate/update the daily PKL with current data from candle_store
        success, _ = self.export_daily_candles_to_pkl(candle_store, merge_with_historical=True)
        
        if success:
            self.logger.info("✅ Successfully regenerated daily_candles.pkl.")
            
            # Verify after regeneration
            is_fresh, data_date, missing_days, trading_date, latest_time, stale_seconds = self.validate_pkl_freshness(pkl_path)
            self.logger.info(f"Post-regeneration: Fresh={is_fresh}, Date={data_date} {latest_time}, Stale={stale_seconds}s")
            
            return True
        else:
            self.logger.error("🛑 🛑 🛑 🛑 ❌ Failed to regenerate daily_candles.pkl.")
            return False

    def export_daily_candles_to_pkl(self, candle_store, merge_with_historical: bool = True) -> Tuple[bool, Optional[str]]:
        """
        Export daily candles from InMemoryCandleStore to pkl file.
        Merges with historical data from GitHub to create complete ~35MB+ pkl files.
        All timestamps are stored as timezone-aware IST (Asia/Kolkata).
        
        Args:
            candle_store: InMemoryCandleStore instance
            merge_with_historical: Whether to merge with historical pkl from GitHub
            
        Returns:
            Tuple of (success, file_path)
        """
        try:
            import pandas as pd
            from pandas.api.types import is_datetime64_any_dtype
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities
            
            output_path = self.get_daily_pkl_path()
            data = {}
            today_trading_date = PKDateUtilities.tradingDate()
            
            # DEBUG: Check what's in candle store before export
            candle_stats = candle_store.get_stats()
            self.logger.info(f"EXPORT: Candle store has {candle_stats.get('instrument_count', 0)} instruments, last_tick_time: {candle_stats.get('last_tick_time', 0)}")
            # Helper function to normalize timestamps to IST (timezone-aware)
            def normalize_to_ist(df):
                """Convert DataFrame index to timezone-aware IST."""
                if df is None or not hasattr(df, 'index'):
                    return df
                
                try:
                    if hasattr(df.index, 'tz'):
                        # If it has timezone, convert to IST
                        if df.index.tz is not None:
                            df = df.copy()
                            df.index = df.index.tz_convert(KOLKATA_TZ)
                        else:
                            # If naive, assume UTC and convert to IST
                            df = df.copy()
                            df.index = pd.DatetimeIndex(df.index).tz_localize('UTC').tz_convert(KOLKATA_TZ)
                    else:
                        # Not a DatetimeIndex, try to convert
                        df = df.copy()
                        df.index = pd.DatetimeIndex(df.index).tz_localize('UTC').tz_convert(KOLKATA_TZ)
                except Exception as e:
                    self.logger.debug(f"Error normalizing timezone: {e}")
                    # Fallback: try to set as IST directly
                    try:
                        df = df.copy()
                        df.index = pd.DatetimeIndex(df.index).tz_localize(KOLKATA_TZ)
                    except:
                        pass
                return df
            
            # First, try to load existing historical data from GitHub
            # Historical data is immutable intraday: reuse the parsed copy for
            # up to an hour instead of re-downloading/unpickling ~35MB per refresh.
            cache = getattr(self, "_historical_daily_cache", None)
            if merge_with_historical and cache and time_module.time() - cache[0] < 3600 and cache[2] == today_trading_date:
                data = dict(cache[1])
                self.logger.info(f"Reusing cached historical pkl ({len(data)} instruments)")
            elif merge_with_historical:
                try:
                    self.logger.info("Attempting to download historical pkl from GitHub for merge...")
                    success, historical_path, _ = self.download_from_github(file_type="daily", validate_freshness=False)
                    if success and historical_path and os.path.exists(historical_path):
                        with open(historical_path, 'rb') as f:
                            historical_data = pickle.load(f)
                        
                        self.logger.info(f"Downloaded historical pkl with {len(historical_data)} instruments")
                        
                        # Convert historical data to proper format and normalize to IST
                        for symbol, df_or_dict in historical_data.items():
                            if isinstance(df_or_dict, dict):
                                # Convert split dict format to DataFrame
                                if 'data' in df_or_dict and 'columns' in df_or_dict and 'index' in df_or_dict:
                                    df = pd.DataFrame(
                                        df_or_dict['data'],
                                        columns=df_or_dict['columns'],
                                        index=pd.to_datetime(df_or_dict['index'])
                                    )
                                    # Rename columns to standard format
                                    col_map = {'open': 'Open', 'high': 'High', 'low': 'Low', 'close': 'Close', 'volume': 'Volume'}
                                    df.rename(columns=col_map, inplace=True)
                                    # Normalize to IST
                                    df = normalize_to_ist(df)
                                    data[symbol] = df
                            elif hasattr(df_or_dict, 'index'):
                                # Normalize to IST for DataFrame
                                data[symbol] = normalize_to_ist(df_or_dict)
                        
                        self.logger.info(f"Loaded {len(data)} instruments from historical pkl into merge buffer")
                        self._historical_daily_cache = (time_module.time(), dict(data), today_trading_date)
                    else:
                        self.logger.warning("⚠️ Could not download historical pkl from GitHub - will export only today's candle data")
                except Exception as he:
                    self.logger.warning(f"⚠️ Could not load historical data: {he}")
            
            # Now add today's candles from the candle store
            today_count = 0
            latest_timestamp_any = None  # Track the absolute latest timestamp across all instruments

            with candle_store.lock:
                for token, instrument in candle_store.instruments.items():
                    symbol = candle_store.instrument_symbols.get(token, str(token))
                    
                    # Get all daily candles including current
                    day_candles = list(instrument.candles.get('day', []))
                    current_day = instrument.current_candle.get('day')
                    
                    # Determine the most recent daily candle data
                    latest_candle = None
                    latest_candle_time = None
                    
                    if current_day and current_day.tick_count > 0:
                        latest_candle = current_day
                        latest_candle_time = datetime.fromtimestamp(current_day.timestamp, tz=KOLKATA_TZ)
                    
                    # Also check completed candles for any more recent ones
                    for candle in day_candles:
                        candle_time = datetime.fromtimestamp(candle.timestamp, tz=KOLKATA_TZ)
                        if latest_candle_time is None or candle_time > latest_candle_time:
                            latest_candle = candle
                            latest_candle_time = candle_time
                    
                    if latest_candle is None:
                        continue
                    
                    # Use last_tick_time for current candles, timestamp for completed
                    if latest_candle.is_complete or latest_candle.last_tick_time == 0:
                        dt_ist = datetime.fromtimestamp(latest_candle.timestamp, tz=KOLKATA_TZ)
                    else:
                        dt_ist = datetime.fromtimestamp(latest_candle.last_tick_time, tz=KOLKATA_TZ)
                    
                    # Track the absolute latest timestamp across all instruments
                    if latest_timestamp_any is None or dt_ist > latest_timestamp_any:
                        latest_timestamp_any = dt_ist
                    
                    # Only include today's data from InMemoryCandleStore
                    if dt_ist.date() == today_trading_date:
                        # For the daily export, we want to use the most recent candle data
                        # This means using the current candle's close price as the latest price
                        rows = [{
                            'Date': dt_ist,
                            'Open': latest_candle.open,
                            'High': latest_candle.high,
                            'Low': latest_candle.low if latest_candle.low != float('inf') else latest_candle.open,
                            'Close': latest_candle.close,
                            'Volume': latest_candle.volume,
                        }]
                        
                        new_df = pd.DataFrame(rows)
                        new_df.set_index('Date', inplace=True)
                        
                        # Ensure index is timezone-aware IST
                        if not hasattr(new_df.index, 'tz') or new_df.index.tz is None:
                            new_df.index = new_df.index.tz_localize(KOLKATA_TZ)
                        elif new_df.index.tz != KOLKATA_TZ:
                            new_df.index = new_df.index.tz_convert(KOLKATA_TZ)
                        
                        # Merge with historical data if exists
                        if symbol in data:
                            existing_df = data[symbol]
                            # Ensure existing data is also IST-aware
                            existing_df = normalize_to_ist(existing_df)
                            
                            # Remove today's data from historical_data if present (we'll replace it with fresh candle_store data)
                            existing_df = existing_df[existing_df.index.date != today_trading_date]
                            
                            # Combine and remove duplicates (keep latest)
                            combined = pd.concat([existing_df, new_df])
                            combined = combined[~combined.index.duplicated(keep='last')]
                            # Sort index - all timestamps are IST-aware now
                            combined.sort_index(inplace=True)
                            data[symbol] = combined
                        else:
                            data[symbol] = new_df
                        today_count += 1

            # After processing all symbols, update the pkl modification time to match the latest tick
            if latest_timestamp_any and os.path.exists(output_path):
                # Update the file's modification time to match the latest tick time
                # This helps with freshness checks that look at file mtime
                mod_time = latest_timestamp_any.timestamp()
                os.utime(output_path, (mod_time, mod_time))
                self.logger.debug(f"Updated pkl mtime to {latest_timestamp_any}")
            
            if data:
                # Trim each stock to most recent 251 rows before saving
                trimmed_count = 0
                for symbol in list(data.keys()):
                    try:
                        df = data[symbol]
                        if hasattr(df, '__len__') and len(df) > MAX_DAILY_ROWS:
                            # Ensure index is sorted before taking tail
                            df = df.sort_index()
                            data[symbol] = df.tail(MAX_DAILY_ROWS)
                            trimmed_count += 1
                    except Exception as e:
                        self.logger.debug(f"Error trimming {symbol}: {e}")
                        continue
                
                if trimmed_count > 0:
                    self.logger.info(f"Trimmed {trimmed_count} stocks to {MAX_DAILY_ROWS} rows each")
                # DEBUG: Check the latest timestamp in the data being saved
                latest_timestamp = None
                for symbol, df in data.items():
                    if hasattr(df, 'index') and len(df.index) > 0:
                        last_idx = df.index[-1]
                        if latest_timestamp is None or last_idx > latest_timestamp:
                            latest_timestamp = last_idx
                
                self.logger.info(f"EXPORT: Saving data with latest timestamp: {latest_timestamp}")
                if not self.pickler.atomic_dump(data, output_path):
                    self.logger.error("🛑 🛑 🛑 🛑 Failed to write daily pkl")
                
                file_size = os.path.getsize(output_path) / (1024 * 1024)  # MB
                self.logger.info(f"Exported {len(data)} instruments ({today_count} with today's data) to {output_path} ({file_size:.2f} MB)")
                
                # Verify timezone of first few symbols (debug)
                for symbol in list(data.keys())[:3]:
                    df = data[symbol]
                    if hasattr(df.index, 'tz'):
                        self.logger.info(f"{symbol} timezone: {df.index.tz}")
                
                return True, output_path
            else:
                self.logger.warning("⚠️ No daily candle data to export")
                return False, None
                
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error exporting daily candles: {e}")
            import traceback
            self.logger.error(traceback.format_exc())
            return False, None
    
    def export_intraday_candles_to_pkl(self, candle_store) -> Tuple[bool, Optional[str], Optional[datetime]]:
        """
        Export 1-minute candles from InMemoryCandleStore to pkl file.
        
        Args:
            candle_store: InMemoryCandleStore instance
            
        Returns:
            Tuple of (success, file_path, latest_date)
        """
        try:
            import pandas as pd
            
            latest_date = None
            output_path = self.get_intraday_pkl_path()
            data = {}

            if os.path.exists(output_path):
                try:
                    with open(output_path, 'rb') as f:
                        historical_data = pickle.load(f)
                    if isinstance(historical_data, dict):
                        data.update(historical_data)
                    else:
                        self.logger.warning("Previous intraday pkl has an invalid data shape; replacing with available candles")
                except (OSError, EOFError, pickle.UnpicklingError, AttributeError, ImportError, ValueError, TypeError) as e:
                    self.logger.warning(f"Could not load previous intraday pkl; exporting available candles only: {e}")

            def normalize_intraday_frame(frame):
                if isinstance(frame, dict) and 'data' in frame and 'columns' in frame:
                    frame = pd.DataFrame(
                        frame['data'],
                        columns=frame['columns'],
                        index=frame.get('index'),
                    )
                if not isinstance(frame, pd.DataFrame):
                    return None

                frame = frame.copy()
                frame.index = pd.to_datetime(frame.index)
                if frame.index.tz is None:
                    frame.index = frame.index.tz_localize(KOLKATA_TZ)
                else:
                    frame.index = frame.index.tz_convert(KOLKATA_TZ)
                column_names = {
                    str(column).lower(): column
                    for column in frame.columns
                }
                frame.rename(
                    columns={
                        column_names[name]: name.title()
                        for name in ('open', 'high', 'low', 'close', 'volume')
                        if name in column_names
                    },
                    inplace=True,
                )
                return frame

            # Keep one full session so early-session scans retain prior candles
            # without producing an oversized GitHub Actions data file.
            for symbol, frame in list(data.items()):
                normalized = normalize_intraday_frame(frame)
                if normalized is not None:
                    data[symbol] = normalized.tail(MAX_INTRADAY_ROWS)
                else:
                    data.pop(symbol)

            with candle_store.lock:
                for token, instrument in candle_store.instruments.items():
                    symbol = candle_store.instrument_symbols.get(token, str(token))
                    
                    # Get all 1-min candles including current
                    candles = list(instrument.candles.get('1m', []))
                    current = instrument.current_candle.get('1m')
                    if current and current.tick_count > 0:
                        candles.append(current)
                    
                    if not candles:
                        continue
                    
                    # Convert to DataFrame
                    rows = []
                    for candle in candles:
                        dt = datetime.fromtimestamp(candle.timestamp, tz=KOLKATA_TZ)
                        rows.append({
                            'Date': dt,
                            'Open': candle.open,
                            'High': candle.high,
                            'Low': candle.low if candle.low != float('inf') else candle.open,
                            'Close': candle.close,
                            'Volume': candle.volume,
                        })
                        if latest_date is None or dt > latest_date:
                            latest_date = dt
                    
                    if rows:
                        df = pd.DataFrame(rows)
                        df.set_index('Date', inplace=True)
                        previous = data.get(symbol)
                        if previous is not None:
                            previous = normalize_intraday_frame(previous)
                        if previous is not None:
                            df = pd.concat([previous, df])
                            df = df[~df.index.duplicated(keep='last')]
                            df.sort_index(inplace=True)
                        data[symbol] = df.tail(MAX_INTRADAY_ROWS)
            
            if data:
                if not self.pickler.atomic_dump(data, output_path):
                    self.logger.error("Failed to atomically write intraday pkl")
                    return False, None, latest_date
                
                file_size = os.path.getsize(output_path) / (1024 * 1024)  # MB
                self.logger.info(f"Exported {len(data)} intraday instruments to {output_path} ({file_size:.2f} MB), latest: {latest_date}")
                return True, output_path, latest_date
            else:
                self.logger.warning("⚠️ No intraday candle data to export")
                return False, None, latest_date
                
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error exporting intraday candles: {e}")
            return False, None, None
    
    def convert_ticks_json_to_pkl(self, ticks_json_path: str = None) -> Tuple[bool, Optional[str]]:
        """
        Convert ticks.json file directly to intraday pkl file.
        
        This is useful when the candle store is empty but ticks.json has data
        (e.g., downloaded from GitHub or another running instance).
        
        Args:
            ticks_json_path: Path to ticks.json file. Defaults to data_dir/ticks.json
            
        Returns:
            Tuple of (success, output_pkl_path)
        """
        try:
            import json
            import pandas as pd
            
            if ticks_json_path is None:
                ticks_json_path = os.path.join(self.data_dir, "ticks.json")
            
            if not os.path.exists(ticks_json_path):
                self.logger.warning(f"⚠️ ticks.json not found at: {ticks_json_path}")
                return False, None
            
            with open(ticks_json_path, 'r') as f:
                ticks_data = json.load(f)
            
            if not ticks_data:
                self.logger.warning("⚠️ Empty ticks.json file")
                return False, None
            
            self.logger.info(f"Converting {len(ticks_data)} instruments from ticks.json to pkl")
            
            data = {}
            for token_str, tick_info in ticks_data.items():
                try:
                    symbol = tick_info.get('trading_symbol', str(token_str))
                    ohlcv = tick_info.get('ohlcv', {})
                    
                    if not ohlcv:
                        continue
                    
                    # Parse timestamp
                    timestamp_str = ohlcv.get('timestamp', '')
                    if timestamp_str:
                        try:
                            dt = pd.to_datetime(timestamp_str)
                        except:
                            dt = datetime.now(KOLKATA_TZ)
                    else:
                        dt = datetime.now(KOLKATA_TZ)
                    
                    # Create single-row DataFrame with OHLCV data
                    df = pd.DataFrame([{
                        'Date': dt,
                        'Open': float(ohlcv.get('open', 0)),
                        'High': float(ohlcv.get('high', 0)),
                        'Low': float(ohlcv.get('low', 0)),
                        'Close': float(ohlcv.get('close', 0)),
                        'Volume': int(ohlcv.get('volume', 0)),
                    }])
                    df.set_index('Date', inplace=True)
                    
                    if df['Close'].iloc[0] > 0:
                        data[symbol] = df
                        
                except Exception as e:
                    self.logger.debug(f"Error processing tick for {token_str}: {e}")
                    continue
            
            if data:
                output_path = self.get_intraday_pkl_path()
                with open(output_path, 'wb') as f:
                    pickle.dump(data, f, protocol=pickle.HIGHEST_PROTOCOL)
                
                file_size = os.path.getsize(output_path) / (1024 * 1024)
                self.logger.info(f"Converted {len(data)} instruments from ticks.json to {output_path} ({file_size:.2f} MB)")
                
                # Also create dated copy
                _, today_suffix = Archiver.afterMarketStockDataExists()
                dated_path = os.path.join(self.data_dir, f"intraday_stock_data_{today_suffix}.pkl")
                with open(dated_path, 'wb') as f:
                    pickle.dump(data, f, protocol=pickle.HIGHEST_PROTOCOL)
                self.logger.info(f"Also saved as: {dated_path}")
                
                return True, output_path
            else:
                self.logger.warning("⚠️ No valid data in ticks.json to convert")
                return False, None
                
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error converting ticks.json to pkl: {e}")
            return False, None
    
    def load_pkl_into_candle_store(self, pkl_path: str, candle_store, interval: str = 'day') -> int:
        """
        Load pkl file data into InMemoryCandleStore.
        
        This method loads historical candle data from pkl files and populates
        the candle store so that ticks can be properly aggregated on top of
        existing historical data.
        
        Args:
            pkl_path: Path to pkl file
            candle_store: InMemoryCandleStore instance
            interval: Candle interval ('day' or '1m')
            
        Returns:
            Number of instruments loaded
        """
        try:
            if not os.path.exists(pkl_path):
                self.logger.warning(f"⚠️ Pkl file not found: {pkl_path}")
                return 0
            
            with open(pkl_path, 'rb') as f:
                data = pickle.load(f)
            
            if not data:
                self.logger.warning(f"⚠️ Empty pkl file: {pkl_path}")
                return 0
            
            loaded = 0
            total_candles = 0
            
            for symbol, df_or_dict in data.items():
                try:
                    # Convert dict to DataFrame if needed
                    if isinstance(df_or_dict, dict):
                        import pandas as pd
                        if 'data' in df_or_dict and 'columns' in df_or_dict:
                            df = pd.DataFrame(df_or_dict['data'], columns=df_or_dict['columns'])
                            if 'index' in df_or_dict:
                                df.index = df_or_dict['index']
                        else:
                            continue
                    else:
                        df = df_or_dict
                    
                    if not hasattr(df, 'iterrows') or len(df) == 0:
                        continue
                    
                    # Generate a token for this symbol (use hash if not in lookup)
                    token = candle_store.symbol_to_token.get(symbol, hash(symbol) % (10 ** 9))
                    
                    # Register the instrument
                    candle_store.register_instrument(token, symbol)
                    
                    # Process each row as a simulated tick to build candles
                    for idx, row in df.iterrows():
                        try:
                            # Get price and volume
                            close_price = float(row.get('Close', row.get('close', 0)))
                            volume = int(row.get('Volume', row.get('volume', 0)))
                            
                            if close_price <= 0:
                                continue
                            
                            # Get timestamp
                            if hasattr(idx, 'timestamp'):
                                timestamp = idx.timestamp()
                            elif hasattr(idx, 'to_pydatetime'):
                                timestamp = idx.to_pydatetime().timestamp()
                            else:
                                timestamp = datetime.now(KOLKATA_TZ).timestamp()
                            
                            # Create a tick-like data structure and process it
                            tick_data = {
                                'instrument_token': token,
                                'trading_symbol': symbol,
                                'last_price': close_price,
                                'volume': volume,
                                'exchange_timestamp': timestamp,
                                'ohlc': {
                                    'open': float(row.get('Open', row.get('open', close_price))),
                                    'high': float(row.get('High', row.get('high', close_price))),
                                    'low': float(row.get('Low', row.get('low', close_price))),
                                    'close': close_price,
                                }
                            }
                            
                            # Process the tick to build candles
                            candle_store.process_tick(tick_data)
                            total_candles += 1
                            
                        except Exception as row_err:
                            self.logger.debug(f"Error processing row for {symbol}: {row_err}")
                            continue
                    
                    loaded += 1
                    
                except Exception as sym_err:
                    self.logger.debug(f"Error loading symbol {symbol}: {sym_err}")
                    continue
            
            self.logger.info(f"Loaded {loaded} instruments ({total_candles} candles) from {pkl_path}")
            return loaded
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error loading pkl file: {e}")
            return 0
    
    def zip_file(self, file_path: str) -> Tuple[bool, Optional[str]]:
        """
        Create a zip file from the given file.
        
        Args:
            file_path: Path to file to zip
            
        Returns:
            Tuple of (success, zip_path)
        """
        try:
            if not os.path.exists(file_path):
                return False, None
            
            zip_path = file_path + ".zip"
            with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
                zipf.write(file_path, os.path.basename(file_path))
            
            return True, zip_path
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error zipping file: {e}")
            return False, None
    
    def _normalize_frame_to_ist(self, frame):
        """Return a DataFrame with a tz-aware IST DatetimeIndex, or None if not a frame."""
        import pandas as pd

        if isinstance(frame, dict) and 'data' in frame and 'columns' in frame:
            frame = pd.DataFrame(frame['data'], columns=frame['columns'], index=frame.get('index'))
        if not isinstance(frame, pd.DataFrame):
            return None
        frame = frame.copy()
        frame.index = pd.to_datetime(frame.index)
        if frame.index.tz is None:
            frame.index = frame.index.tz_localize(KOLKATA_TZ)
        else:
            frame.index = frame.index.tz_convert(KOLKATA_TZ)
        names = {str(c).lower(): c for c in frame.columns}
        frame.rename(
            columns={names[n]: n.title() for n in ('open', 'high', 'low', 'close', 'volume') if n in names},
            inplace=True,
        )
        return frame

    def merge_pkl_dicts(self, remote_data: dict, local_data: dict, is_intraday: bool) -> dict:
        """
        Merge two {symbol: DataFrame} pkl payloads without duplicate rows.

        Symbols are unioned. Per symbol, rows are concatenated (remote first, local
        last so local wins) and de-duplicated: intraday by exact timestamp, daily by
        calendar date (the daily row for the current day is re-stamped with each
        tick time, so timestamp equality would leave several rows for one day).
        """
        import pandas as pd

        max_rows = MAX_INTRADAY_ROWS if is_intraday else MAX_DAILY_ROWS
        merged = {}
        for symbol in list(dict.fromkeys([*remote_data.keys(), *local_data.keys()])):
            parts = []
            for source in (remote_data, local_data):
                frame = self._normalize_frame_to_ist(source.get(symbol))
                if frame is not None and len(frame.index) > 0:
                    parts.append(frame)
            if not parts:
                continue
            combined = parts[0] if len(parts) == 1 else pd.concat(parts)
            # Stable sort keeps remote-before-local order for equal keys.
            combined = combined.sort_index(kind="stable")
            if is_intraday:
                combined = combined[~combined.index.duplicated(keep='last')]
            else:
                # Latest timestamp within a calendar day wins.
                days = combined.index.normalize()
                combined = combined[~days.duplicated(keep='last')]
            merged[symbol] = combined.tail(max_rows)
        return merged

    def merge_pkl_bytes(self, remote_bytes: bytes, local_path: str, is_intraday: bool) -> Optional[bytes]:
        """
        Merge the pkl already on the branch (remote_bytes) with the local pkl file.

        Returns pickled merged bytes, or None if either side cannot be read, so the
        caller can skip the commit instead of overwriting existing data.
        """
        try:
            remote_data = pickle.loads(remote_bytes)
            with open(local_path, 'rb') as f:
                local_data = pickle.load(f)
            if not isinstance(remote_data, dict) or not isinstance(local_data, dict):
                self.logger.warning("⚠️ pkl payload is not a dict; cannot merge")
                return None
            merged = self.merge_pkl_dicts(remote_data, local_data, is_intraday)
            if not merged:
                return None
            self.logger.info(
                f"Merged pkl: remote={len(remote_data)} local={len(local_data)} -> {len(merged)} instruments"
            )
            return pickle.dumps(merged, protocol=pickle.HIGHEST_PROTOCOL)
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error merging pkl data: {e}")
            return None

    def _validate_intraday_pkl_dict(self, data: dict) -> Tuple[bool, str]:
        """Validate that an intraday pkl dict has enough instruments and candle depth."""
        import pandas as pd
        if not isinstance(data, dict) or len(data) < INTRADAY_MIN_INSTRUMENTS:
            count = len(data) if isinstance(data, dict) else 0
            return False, f"instrument count {count} < {INTRADAY_MIN_INSTRUMENTS}"
        max_rows = 0
        for v in data.values():
            if isinstance(v, pd.DataFrame):
                rows = len(v)
            elif isinstance(v, dict):
                rows = len(v.get("data", []))
            else:
                rows = 0
            if rows > max_rows:
                max_rows = rows
                if max_rows >= INTRADAY_MIN_ROWS_PER_INSTRUMENT:
                    break
        if max_rows < INTRADAY_MIN_ROWS_PER_INSTRUMENT:
            return False, f"max rows per instrument {max_rows} < {INTRADAY_MIN_ROWS_PER_INSTRUMENT}"
        return True, f"{len(data)} instruments, max_rows>={max_rows}"

    @staticmethod
    def _replace_undecryptable_allowed() -> bool:
        """Opt-in (PK_REPLACE_UNDECRYPTABLE=1): overwrite a published .pkl.enc that no current key opens.

        Off by default so a transient wrong-key lookup can never destroy good data. Use it once to
        repair a day whose keys were lost (the old file is unrecoverable anyway).
        """
        return os.environ.get("PK_REPLACE_UNDECRYPTABLE", "").strip() == "1"

    def _fetch_remote_github_file(self, api_base: str, branch_name: str, headers: dict, remote_path: str) -> Tuple[Optional[str], Optional[bytes], int]:
        """Return (sha, raw_bytes, status_code) for a file on GitHub without overwriting."""
        get_url = f"{api_base}/contents/{remote_path}?ref={branch_name}"
        resp = requests.get(get_url, headers=headers, timeout=30)
        if resp.status_code == 404:
            return None, None, 404
        if resp.status_code != 200:
            return None, None, resp.status_code
        sha = resp.json().get("sha")
        raw_resp = requests.get(
            get_url,
            headers={**headers, "Accept": "application/vnd.github.v3.raw"},
            timeout=60,
        )
        if raw_resp.status_code != 200:
            return sha, None, raw_resp.status_code
        return sha, raw_resp.content, 200

    def _put_github_file(self, api_base: str, branch_name: str, headers: dict, remote_path: str, payload: bytes, commit_msg: str) -> bool:
        """Create or update a file on GitHub via Contents API (fetches latest SHA first)."""
        import base64
        get_url = f"{api_base}/contents/{remote_path}?ref={branch_name}"
        resp = requests.get(get_url, headers=headers, timeout=30)
        sha = None
        if resp.status_code == 200:
            sha = resp.json().get("sha")
        elif resp.status_code != 404:
            self.logger.warning(f"⚠️ Unexpected response checking {remote_path}: {resp.status_code}; skipping")
            return False

        put_url = f"{api_base}/contents/{remote_path}"
        data = {
            "message": commit_msg,
            "content": base64.b64encode(payload).decode("utf-8"),
            "branch": branch_name,
        }
        if sha:
            data["sha"] = sha
        put_resp = requests.put(put_url, headers=headers, json=data, timeout=90)
        if put_resp.status_code in (200, 201):
            self.logger.info(
                f"✅ Committed {remote_path} ({len(payload)/(1024*1024):.2f} MB) to PKScreener/{branch_name}"
            )
            return True
        self.logger.warning(
            f"⚠️ Failed to commit {remote_path}: {put_resp.status_code} {put_resp.text[:200]}"
        )
        return False

    def commit_pkl_files(self, branch_name: str = "actions-data-download", candle_store=None, max_stale_seconds: int = MAX_STALE_SECONDS, retry = False) -> bool:

        """
        Commit encrypted .pkl.enc market data files to PKScreener's GitHub repository
        (actions-data-download branch). Never commits plaintext .pkl files.

        Ensures data is fresh before committing by refreshing if needed.
        """
        try:
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities
            from PKDevTools.classes.PKDataCrypto import PKDataCrypto
            from pkbrokers.scripts.encrypt_market_data import (
                _dmy_to_ymd,
                encrypt_day_pkl,
                get_or_create_daily_keys,
            )            
            if not self.is_commit_window_open():
                self.logger.info(
                    f"Skipping commit: outside market hours (+{COMMIT_GRACE_MINUTES} min after close)"
                )
                return False

            # Get GitHub token
            github_token = os.environ.get('CI_PAT') or os.environ.get('GITHUB_TOKEN')
            if not github_token:
                self.logger.warning("⚠️ No GitHub token found, cannot commit pkl files")
                return False
            
            # Refresh data if needed before committing
            if candle_store:
                self.logger.info("Refreshing data before commit...")
                daily_refreshed, intraday_refreshed = self.ensure_data_freshness(candle_store, max_stale_seconds)
                if daily_refreshed or intraday_refreshed:
                    self.logger.info(f"Data refreshed before commit - Daily: {daily_refreshed}, Intraday: {intraday_refreshed}")
            from PKDevTools.classes import Archiver
            _ , cache_file_name = Archiver.afterMarketStockDataExists()
            today_suffix = cache_file_name.replace(".pkl", "").replace("stock_data_", "")
            key_date_ymd = _dmy_to_ymd(today_suffix)

            # Fail closed: never commit plaintext .pkl if daily DEKs are unavailable
            try:
                from PKDevTools.classes.DBManager import DBManager
                db = DBManager()
                if db.libsql_available or db.sqlitePath:
                    keys = get_or_create_daily_keys(key_date_ymd, db=db)
                else:
                    b_key, p_key = self._resolve_data_keys(key_date_ymd)
                    if not b_key or not p_key:
                        raise RuntimeError("Turso unavailable and no existing data keys found via HTTPS")
                    keys = {"date": key_date_ymd, "baseKey": b_key, "paidKey": p_key}
            except Exception as key_err:
                self.logger.error(
                    f"🛑 Could not resolve daily encryption keys for {key_date_ymd}: {key_err}; "
                    "skipping commit (will not push plaintext .pkl)"
                )
                return False

            headers = {
                "Authorization": f"token {github_token}",
                "Accept": "application/vnd.github.v3+json",
            }
            
            repo = "pkjmesra/PKScreener"
            api_base = f"https://api.github.com/repos/{repo}"
            committed_files = []
            # --- 1. Daily encrypted Base + Delta + data_manifest.json ---
            daily_candidates = [
                self.get_daily_pkl_path(),
                os.path.join(self.data_dir, f"stock_data_{today_suffix}.pkl"),
            ]
            daily_src = next(
                (p for p in daily_candidates if os.path.exists(p) and os.path.getsize(p) >= DAILY_PKL_MIN_SIZE),
                None,
            )
            if daily_src:
                try:
                    with open(daily_src, "rb") as f:
                        local_daily = pickle.load(f)
                    # Merge with existing encrypted remote daily data if present
                    base_remote = f"actions-data-download/stock_data_base_{today_suffix}.pkl.enc"
                    delta_remote = f"actions-data-download/stock_data_delta_{today_suffix}.pkl.enc"
                    _, remote_base_bytes, base_status = self._fetch_remote_github_file(
                        api_base, branch_name, headers, base_remote
                    )
                    if base_status == 200 and remote_base_bytes:
                        try:
                            remote_daily = PKDataCrypto.decryptPickle(
                                remote_base_bytes, keys["baseKey"], aad=f"{key_date_ymd}:base".encode("utf-8")
                            )
                            _, remote_delta_bytes, delta_status = self._fetch_remote_github_file(
                                api_base, branch_name, headers, delta_remote
                            )
                            if delta_status == 200 and remote_delta_bytes:
                                remote_delta = PKDataCrypto.decryptPickle(
                                    remote_delta_bytes, keys["paidKey"], aad=f"{key_date_ymd}:delta".encode("utf-8")
                                )
                                remote_daily = PKDataCrypto.mergeBaseAndDelta(remote_daily, remote_delta)
                            local_daily = self.merge_pkl_dicts(remote_daily, local_daily, is_intraday=False)
                        except Exception as dec_err:
                            if not self._replace_undecryptable_allowed():
                                raise
                            self.logger.warning(
                                f"⚠️ Existing {base_remote} cannot be decrypted ({dec_err}); "
                                "PK_REPLACE_UNDECRYPTABLE=1, replacing it with today's local data"
                            )
                    elif base_status not in (200, 404):
                        self.logger.warning(
                            f"⚠️ Unexpected status {base_status} checking {base_remote}; skipping daily commit"
                        )
                        local_daily = None

                    if isinstance(local_daily, dict) and local_daily:
                        with tempfile.TemporaryDirectory(prefix="dsm-daily-enc-") as tmpdir:
                            merged_pkl = os.path.join(tmpdir, f"stock_data_{today_suffix}.pkl")
                            with open(merged_pkl, "wb") as f:
                                pickle.dump(local_daily, f, protocol=pickle.HIGHEST_PROTOCOL)
                            if os.path.getsize(merged_pkl) >= DAILY_PKL_MIN_SIZE:
                                enc_dir = os.path.join(tmpdir, "enc")
                                manifest = encrypt_day_pkl(merged_pkl, enc_dir, today_suffix)
                                for fname in (
                                    manifest["base_file"],
                                    manifest["generic_base_file"],
                                    manifest["delta_file"],
                                    manifest["generic_delta_file"],
                                    "data_manifest.json",
                                ):
                                    fpath = os.path.join(enc_dir, fname)
                                    with open(fpath, "rb") as f:
                                        blob = f.read()
                                    rpath = f"actions-data-download/{fname}"
                                    msg = f"[DataSharingManager] Update {fname} - {PKDateUtilities.currentDateTime()}"
                                    if self._put_github_file(api_base, branch_name, headers, rpath, blob, msg):
                                        committed_files.append(rpath)
                except Exception as e:
                    self.logger.error(f"🛑 Error encrypting/committing daily data: {e}")
            else:
                self.logger.warning(
                    f"⚠️ Daily pkl missing or below minimum ({DAILY_PKL_MIN_SIZE/(1024*1024):.0f} MB) - skipping"
                )

            # --- 2. Intraday encrypted .pkl.enc (never plaintext) ---
            intraday_candidates = [
                self.get_intraday_pkl_path(),
                os.path.join(self.data_dir, f"intraday_stock_data_{today_suffix}.pkl"),
            ]
            intraday_src = next(
                (p for p in intraday_candidates if os.path.exists(p) and os.path.getsize(p) >= INTRADAY_PKL_MIN_SIZE),
                None,
            )
            if intraday_src:
                try:
                    with open(intraday_src, "rb") as f:
                        local_intraday = pickle.load(f)
                    intraday_remote = f"actions-data-download/intraday_stock_data_{today_suffix}.pkl.enc"
                    aad = f"{key_date_ymd}:intraday:minute".encode("utf-8")
                    _, remote_enc_bytes, status = self._fetch_remote_github_file(
                        api_base, branch_name, headers, intraday_remote
                    )
                    if status == 200 and remote_enc_bytes:
                        try:
                            remote_raw = PKDataCrypto.decryptBytes(remote_enc_bytes, keys["paidKey"], aad=aad)
                            remote_intraday = pickle.loads(remote_raw)
                            local_intraday = self.merge_pkl_dicts(
                                remote_intraday, local_intraday, is_intraday=True
                            )
                        except Exception as merge_err:
                            if self._replace_undecryptable_allowed():
                                self.logger.warning(
                                    f"⚠️ Existing {intraday_remote} cannot be decrypted ({merge_err}); "
                                    "PK_REPLACE_UNDECRYPTABLE=1, replacing it with today's local data"
                                )
                            else:
                                self.logger.warning(
                                    f"⚠️ Could not decrypt/merge existing {intraday_remote}: {merge_err}; "
                                    "skipping intraday commit to avoid overwriting existing data "
                                    "(set PK_REPLACE_UNDECRYPTABLE=1 to replace a file that no key can open)"
                                )
                                local_intraday = None
                    elif status not in (200, 404):
                        self.logger.warning(
                            f"⚠️ Unexpected status {status} checking {intraday_remote}; skipping intraday commit"
                        )
                        local_intraday = None

                    if local_intraday is not None:
                        valid, detail = self._validate_intraday_pkl_dict(local_intraday)
                        if not valid:
                            self.logger.warning(f"⚠️ Intraday pkl failed validation ({detail}) - skipping commit")
                        else:
                            raw_bytes = pickle.dumps(local_intraday, protocol=pickle.HIGHEST_PROTOCOL)
                            if len(raw_bytes) < INTRADAY_PKL_MIN_SIZE:
                                self.logger.warning(
                                    f"⚠️ Merged intraday pkl size ({len(raw_bytes)/(1024*1024):.2f} MB) below minimum - skipping"
                                )
                            else:
                                enc_blob = PKDataCrypto.encryptBytes(raw_bytes, keys["paidKey"], aad=aad)
                                for fname in (
                                    f"intraday_stock_data_{today_suffix}.pkl.enc",
                                    "intraday_1m_candles.pkl.enc",
                                ):
                                    rpath = f"actions-data-download/{fname}"
                                    msg = f"[DataSharingManager] Update {fname} - {PKDateUtilities.currentDateTime()}"
                                    if self._put_github_file(api_base, branch_name, headers, rpath, enc_blob, msg):
                                        committed_files.append(rpath)
                except Exception as e:
                    self.logger.error(f"🛑 Error encrypting/committing intraday data: {e}")
            else:
                self.logger.warning(
                    f"⚠️ Intraday pkl missing or below minimum ({INTRADAY_PKL_MIN_SIZE/(1024*1024):.0f} MB) - skipping"
                )
            if committed_files:
                self.last_commit_time = datetime.now(KOLKATA_TZ)
                self.logger.info(f"✅ Successfully committed {len(committed_files)} encrypted files to PKScreener")
                return True

            if not retry:
                self.logger.info(f"Retrying encrypted commit into {branch_name}!")
                return self.commit_pkl_files(
                    branch_name=branch_name,
                    candle_store=candle_store,
                    max_stale_seconds=max_stale_seconds,
                    retry=True,
                )
            self.logger.warning("⚠️ No files were successfully committed")
            return False
            
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Error committing pkl files: {e}")
            return False
    
    def should_commit(self) -> bool:
        """
        Determine if we should commit pkl files now.
        
        Returns:
            True if we should commit
        """
        # Commit if market is about to close (within 5 minutes)
        if self.is_market_about_to_close(minutes_before=5):
            return True
        
        # Commit if we just received data from another instance
        if self.data_received_from_instance:
            self.data_received_from_instance = False
            return True
        
        return False


# Singleton instance
_data_sharing_manager: Optional[DataSharingManager] = None


def get_data_sharing_manager() -> DataSharingManager:
    """Get the global DataSharingManager instance."""
    global _data_sharing_manager
    if _data_sharing_manager is None:
        _data_sharing_manager = DataSharingManager()
    return _data_sharing_manager

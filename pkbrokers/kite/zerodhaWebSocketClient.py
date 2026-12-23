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

import asyncio
import json
import multiprocessing
import os
import queue
import sys
import threading
import time
from urllib.parse import quote
from typing import List

import websockets
from PKDevTools.classes import log
from PKDevTools.classes.log import default_logger
from PKDevTools.classes.Environment import PKEnvironment

from pkbrokers.kite.ticks import Tick
from pkbrokers.kite.zerodhaWebSocketParser import ZerodhaWebSocketParser

if __name__ == "__main__":
    multiprocessing.freeze_support()

try:
    # Python 3.4+
    if sys.platform.startswith("win"):
        import multiprocessing.popen_spawn_win32 as forking
    else:
        import multiprocessing.popen_fork as forking
except ImportError:
    print("Contact developer! Your platform does not support multiprocessing!")


PING_INTERVAL = 15
PING_TIMEOUT = 5
 # With high tick frequency (e.g., 2000+ instruments, each tick 
 # every few hundred ms), 50k ticks can accumulate in seconds.
 # Large queues increase latency and memory pressure. They mask 
 # backpressure instead of solving the root cause. So, let's
 # keep it to 10k
HTTP_400_429_WAIT_TIME = 120
STALE_THRESHOLD_SECONDS = 300
FULL_RESTART_STALE_THRESHOLD = 600
NETWORK_WAIT_TIME = 5
GENERAL_WAIT_TIME = 1
OPTIMAL_TOKEN_BATCH_SIZE = 500  # Kite web sockets reject subscriptions above 500 instruments.

# Indices that must always be subscribed: NIFTY 50 and BSE SENSEX.
NIFTY_50_TOKEN = 256265
BSE_SENSEX_TOKEN = 265
MUST_HAVE_INDEX_TOKENS = (NIFTY_50_TOKEN, BSE_SENSEX_TOKEN)


def build_token_batches(token_batches_or_tokens):
    """Flatten, de-duplicate and batch tokens, always including the mandatory indices.

    Index tokens are placed first so they land in the first batch and are never
    pushed out by the per-connection instrument limit.
    """
    items = list(token_batches_or_tokens or [])
    flat = []
    for item in items:
        if isinstance(item, (list, tuple, set)):
            flat.extend(item)
        else:
            flat.append(item)
    tokens = list(dict.fromkeys(
        [*MUST_HAVE_INDEX_TOKENS, *(int(t) for t in flat)]
    ))
    return [
        tokens[i : i + OPTIMAL_TOKEN_BATCH_SIZE]
        for i in range(0, len(tokens), OPTIMAL_TOKEN_BATCH_SIZE)
    ]


# At module level in zerodhaWebSocketClient.py
def _global_token_refresh_callback(refresh_lock, shared_token, current_token):
    """Refresh once across workers and share the new token with sibling processes."""
    try:
        from PKDevTools.classes.Environment import PKEnvironment

        with refresh_lock:
            shared = shared_token.value.decode("utf-8")
            if shared and shared != current_token:
                return shared

            from pkbrokers.kite.examples.externals import kite_auth

            kite_auth()
            new_token = PKEnvironment().KTOKEN
            if not new_token or len(new_token) <= 20:
                return None
            encoded = new_token.encode("utf-8")
            if len(encoded) >= len(shared_token):
                raise ValueError("Refreshed Kite token exceeds shared token buffer")
            shared_token.value = encoded
            return new_token
    except Exception as e:
        from PKDevTools.classes.log import default_logger

        default_logger().error(f"Token refresh failed: {e}")
        return None

class WebSocketProcess:
    """
    Individual WebSocket connection process that handles its own token batch.
    """

    def __init__(self, enctoken, user_id, api_key, token_batch, websocket_index,
                 data_queue, stop_event, log_level=None, watcher_queue=None, 
                 token_refresh_callback=None, ws_stop_event=None,
                 token_refresh_lock=None, shared_token=None):
        self.enctoken = enctoken
        self.token_refresh_callback = token_refresh_callback
        self.user_id = user_id
        self.api_key = api_key
        self.token_batch = token_batch
        self.websocket_index = websocket_index
        self.data_queue = data_queue
        self.stop_event = stop_event
        self.watcher_queue = watcher_queue
        self.last_consume_time = None
        self.log_level = log_level
        self.logger = None
        self.websocket = None
        self.encToken_invalidated = False
        self.ws_stop_event = ws_stop_event
        self.token_refresh_lock = token_refresh_lock
        self.shared_token = shared_token
        self._shutdown_requested = False
        self.multiprocessingForWindows()

    def _is_stop_requested(self):
        """Safely check if stop is requested without risking BrokenPipeError."""
        try:
            if self.stop_event and self.stop_event.is_set():
                return True
            if self.ws_stop_event:
                # Use a timeout to avoid hanging on broken pipe
                try:
                    return self.ws_stop_event.is_set()
                except (BrokenPipeError, EOFError, AttributeError, OSError):
                    # Parent process likely terminated
                    return True
        except (BrokenPipeError, EOFError, AttributeError, OSError):
            # Parent process likely terminated
            return True
        return False

    def _build_websocket_url(self):
        """Build WebSocket URL for this process."""
        if self.api_key is None or len(self.api_key) == 0:
            raise ValueError("API Key must not be blank")
        if self.user_id is None or len(self.user_id) == 0:
            raise ValueError("user_id must not be blank")
        # CRITICAL FIX: Try multiple sources for token
        enctoken = self.enctoken
        
        # If stored token is empty, try environment
        if not enctoken or len(enctoken) == 0:
            import os
            enctoken = os.environ.get("KTOKEN", "")
            
            # If still empty, try PKEnvironment
            if not enctoken or len(enctoken) == 0:
                try:
                    from PKDevTools.classes.Environment import PKEnvironment
                    enctoken = PKEnvironment().KTOKEN
                except:
                    pass
            
            # Update stored token if found
            if enctoken and len(enctoken) > 0:
                self.enctoken = enctoken
        
        if not enctoken or len(enctoken) == 0:
            # Log helpful debug info
            import os
            self.logger.error(f"🛑 🛑 🛑 🛑 KTOKEN in env: {bool(os.environ.get('KTOKEN'))}")
            try:
                from PKDevTools.classes.Environment import PKEnvironment
                self.logger.error(f"🛑 🛑 🛑 🛑 KTOKEN in PKEnvironment: {bool(PKEnvironment().KTOKEN)}")
            except:
                pass
            raise ValueError("enctoken must not be blank")

        base_params = {
            "api_key": self.api_key,
            "user_id": self.user_id,
            "enctoken": quote(enctoken),  # Use the resolved token
            "uid": str(int(time.time() * 1000)),
            "user-agent": "kite3-web",
            "version": "3.0.0",
        }
        query_string = "&".join([f"{k}={v}" for k, v in base_params.items()])
        return f"wss://ws.zerodha.com/?{query_string}"

    def _build_headers(self):
        """Return application headers; the WebSocket library builds protocol headers."""
        return {
            "Pragma": "no-cache",
            "Cache-Control": "no-cache",
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36",
            "Origin": "https://kite.zerodha.com",
            "Accept-Encoding": "gzip, deflate, br, zstd",
            "Accept-Language": "en-US,en;q=0.9",
        }

    async def _subscribe_instruments(self, websocket, subscribe_all_indices=False):
        """Subscribe to instruments for this process."""
        if self._is_stop_requested():
            return

        # Subscribe to the token batch for this process
        if self.token_batch:
            if len(self.token_batch) > OPTIMAL_TOKEN_BATCH_SIZE:
                raise ValueError(
                    f"WebSocket batch has {len(self.token_batch)} instruments; "
                    f"Kitefront allows at most {OPTIMAL_TOKEN_BATCH_SIZE}."
                )
            subscribe_msg = {"a": "subscribe", "v": self.token_batch}
            mode_msg = {"a": "mode", "v": ["full", self.token_batch]}

            self.logger.debug(
                f"Websocket_index:{self.websocket_index}: Batch size: {len(self.token_batch)}. Sending subscribe message: {subscribe_msg}"
            )
            await websocket.send(json.dumps(subscribe_msg))
            self.logger.debug(
                f"Websocket_index:{self.websocket_index}: Sending mode message: {mode_msg}"
            )
            await websocket.send(json.dumps(mode_msg))
            await asyncio.sleep(GENERAL_WAIT_TIME)

    async def _unsubscribe_instruments(self, websocket):
        """Release this process's token subscriptions before reconnecting."""
        if self.token_batch:
            await websocket.send(
                json.dumps({"a": "unsubscribe", "v": self.token_batch})
            )

    async def _enqueue_tick(self, tick):
        """Preserve received ticks by waiting for queue capacity instead of dropping."""
        if self.watcher_queue is None:
            return False

        # Fast path: no thread-pool hop per tick when the queue has room.
        try:
            self.watcher_queue.put_nowait(tick)
            return True
        except queue.Full:
            pass
        except (AttributeError, NotImplementedError):
            pass

        loop = asyncio.get_running_loop()
        while not self._is_stop_requested():
            try:
                await loop.run_in_executor(
                    None, self.watcher_queue.put, tick, True, 1
                )
                return True
            except queue.Full:
                if (
                    not hasattr(self, "_last_queue_full_log")
                    or time.time() - self._last_queue_full_log > 600
                ):
                    self.logger.warning(
                        "Watcher queue is full; applying backpressure until capacity is available"
                    )
                    self._last_queue_full_log = time.time()
        return False

    async def _connect_websocket(self):
        """Establish and maintain WebSocket connection for this process."""
        while not self._is_stop_requested():
            connection_stage = "connecting"
            total_ticks_received = 0
            server_rejected = False
            subscriptions_released = False
            try:
                async with websockets.connect(
                    self._build_websocket_url(),
                    extra_headers=self._build_headers(),
                    ping_interval=PING_INTERVAL,
                    ping_timeout=PING_TIMEOUT,
                    close_timeout=5,
                    compression="deflate",
                    max_size=2**17,
                ) as websocket:
                    self.logger.debug(
                        f"Websocket_index:{self.websocket_index}: Connected successfully"
                    )
                    self.websocket = websocket
                    connection_stage = "connected"
                    
                    # Wait for initial messages
                    initial_messages = []
                    max_wait_counter = 2
                    wait_counter = 0
                    while len(initial_messages) < 2 and wait_counter < max_wait_counter and not self._is_stop_requested():
                        wait_counter += 1
                        try:
                            message = await asyncio.wait_for(websocket.recv(), timeout=10)
                        except asyncio.TimeoutError:
                            continue
                            
                        if isinstance(message, str):
                            data = json.loads(message)
                            if data.get("type") in ["instruments_meta", "app_code"]:
                                initial_messages.append(data)
                                self.logger.info(
                                    f"Websocket_index:{self.websocket_index}: Received initial message: {data}"
                                )
                            elif data.get("type") == "error":
                                connection_stage = "server_error"
                                server_rejected = True
                                raise RuntimeError(
                                    f"Kite websocket rejected connection: {data.get('data')}"
                                )
                            await asyncio.sleep(GENERAL_WAIT_TIME)

                    # Subscribe to instruments
                    connection_stage = f"initial_messages={len(initial_messages)}"
                    await self._subscribe_instruments(websocket)
                    connection_stage = "subscribed"

                    # Main message loop
                    last_tick_log = time.time()
                    tick_batch = 0
                    
                    while not self._is_stop_requested():
                        try:
                            message = await asyncio.wait_for(
                                websocket.recv(), timeout=10
                            )

                            if isinstance(message, bytes):
                                if len(message) == 1:
                                    continue  # Heartbeat, ignore

                                # Process market data
                                ticks = ZerodhaWebSocketParser.parse_binary_message(
                                    message,
                                    websocket_index=self.websocket_index,
                                    batch_index=self.websocket_index
                                )
                                total_ticks_received += len(ticks)
                                tick_batch += len(ticks)
                                
                                if time.time() - last_tick_log > 4 * PING_INTERVAL:
                                    self.logger.info(
                                        f"Websocket_index:{self.websocket_index}: Total Running Count of Ticks:{total_ticks_received}"
                                    )
                                    tick_batch = 0
                                    last_tick_log = time.time()

                                for tick in ticks:
                                    await self._enqueue_tick(tick)

                            elif isinstance(message, str):
                                try:
                                    data = json.loads(message)
                                    if data.get("type") == "error":
                                        self.logger.error(
                                            f"Websocket_index:{self.websocket_index}: "
                                            f"Kite websocket error at stage={connection_stage}: "
                                            f"{data.get('data')}"
                                        )
                                        server_rejected = True
                                        await self._unsubscribe_instruments(websocket)
                                        subscriptions_released = True
                                        break
                                except json.JSONDecodeError:
                                    self.logger.warning(
                                        f"Websocket_index:{self.websocket_index}: Invalid JSON message: {message}"
                                    )

                        except asyncio.TimeoutError:
                            await websocket.ping()
                            continue
                        except asyncio.exceptions.IncompleteReadError:
                            self.logger.warning(
                                f"Websocket_index:{self.websocket_index}: Connection lost (IncompleteReadError)"
                            )
                            break
                        except websockets.exceptions.ConnectionClosedError as e:
                            self.logger.warning(
                                f"Websocket_index:{self.websocket_index}: Connection closed "
                                f"at stage={connection_stage}, ticks_received={total_ticks_received}: "
                                f"{e.code} - {e.reason}"
                            )
                            break
                        except Exception as e:
                            if not self._is_stop_requested():
                                self.logger.error(
                                    f"🛑 🛑 🛑 🛑 Websocket_index:{self.websocket_index}: Message processing error: {str(e)}"
                                )
                            break
                            
                    if (
                        self._is_stop_requested()
                        and connection_stage == "subscribed"
                        and not subscriptions_released
                    ):
                        try:
                            await self._unsubscribe_instruments(websocket)
                            subscriptions_released = True
                        except websockets.exceptions.ConnectionClosed as e:
                            self.logger.debug(
                                f"Websocket_index:{self.websocket_index}: "
                                f"Socket closed before unsubscribe completed: {e}"
                            )
                    await self._async_cleanup()
                if not self._is_stop_requested():
                    retry_delay = (
                        HTTP_400_429_WAIT_TIME
                        if server_rejected
                        else NETWORK_WAIT_TIME
                    )
                    await asyncio.sleep(retry_delay)
            except websockets.exceptions.ConnectionClosedError as e:
                if not self._is_stop_requested():
                    self.logger.warning(
                        f"Websocket_index:{self.websocket_index}: Connection closed "
                        f"at stage={connection_stage}, ticks_received={total_ticks_received}: "
                        f"{e.code} - {e.reason}"
                    )
                await asyncio.sleep(NETWORK_WAIT_TIME)
            except Exception as e:
                if not self._is_stop_requested():
                    self.logger.error(
                        f"🛑 🛑 🛑 🛑 Websocket_index:{self.websocket_index}: "
                        f"WebSocket connection error at stage={connection_stage}: {str(e)}"
                    )
                if server_rejected:
                    retry_delay = HTTP_400_429_WAIT_TIME
                elif "http 400" in str(e).lower() or "http 429" in str(e).lower():
                    self.logger.warning(
                        f"Websocket_index:{self.websocket_index}: Hit rate limit or bad request. Waiting longer before reconnecting..."
                    )
                    retry_delay = HTTP_400_429_WAIT_TIME
                else:
                    retry_delay = NETWORK_WAIT_TIME
                if ("http 403" in str(e).lower() or "enctoken" in str(e).lower()) and not self.encToken_invalidated:
                    self.encToken_invalidated = True
                    # Try callback first (if available)
                    if self.token_refresh_callback:
                        try:
                            new_token = self.token_refresh_callback(
                                self.token_refresh_lock,
                                self.shared_token,
                                self.enctoken,
                            )
                            if new_token and len(new_token) > 0:
                                self.enctoken = new_token
                                self.logger.info("Token refreshed via callback")
                                self.encToken_invalidated = False  # Reset on success
                                continue  # Retry with new token
                        except Exception as callback_err:
                            self.logger.error(f"🛑 🛑 🛑 🛑 Token refresh callback failed: {callback_err}")
                    
                    self.encToken_invalidated = False
                await asyncio.sleep(retry_delay)

    def setupLogger(self):
        if self.log_level > 0:
            os.environ["PKDevTools_Default_Log_Level"] = str(self.log_level)
        log.setup_custom_logger(
            "pkbrokers",
            self.log_level,
            trace=False,
            log_file_path="PKBrokers-log.txt",
            filter=None,
        )

    def close(self):
        """Synchronous cleanup method."""
        self._shutdown_requested = True
        try:
            asyncio.run(self._async_cleanup())
        except Exception:
            pass

    async def _async_cleanup(self):
        """Async cleanup tasks."""
        if hasattr(self, "websocket") and self.websocket:
            try:
                await self.websocket.close()
                self.logger.warning(f"⚠️ Websocket_index:{self.websocket_index} closed!")
            except BaseException:
                pass

    def run(self):
        """Main process entry point."""
        # Initialize process-specific logger
        self.setupLogger()
        self.logger = default_logger()
        self.logger.setLevel(self.log_level)
        self.logger.debug(
            f"Websocket_index:{self.websocket_index}: Starting WebSocket process."
        )
        try:
            asyncio.run(self._connect_websocket())
        except KeyboardInterrupt:
            self.logger.warning("⚠️ Keyboard interrupt received")
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 WebSocket process error: {e}")
        finally:
            self.logger.warning(f"⚠️ Websocket_index:{self.websocket_index}: Process exiting")

    def multiprocessingForWindows(self):
        if sys.platform.startswith("win"):
            # First define a modified version of Popen.
            class _Popen(forking.Popen):
                def __init__(self, *args, **kw):
                    if hasattr(sys, "frozen"):
                        # We have to set original _MEIPASS2 value from sys._MEIPASS
                        # to get --onefile mode working.
                        os.putenv("_MEIPASS2", sys._MEIPASS)
                    try:
                        super(_Popen, self).__init__(*args, **kw)
                    finally:
                        if hasattr(sys, "frozen"):
                            # On some platforms (e.g. AIX) 'os.unsetenv()' is not
                            # available. In those cases we cannot delete the variable
                            # but only set it to the empty string. The bootloader
                            # can handle this case.
                            if hasattr(os, "unsetenv"):
                                os.unsetenv("_MEIPASS2")
                            else:
                                os.putenv("_MEIPASS2", "")

            # Second override 'Popen' class with our modified version.
            forking.Popen = _Popen


def websocket_process_worker(args):
    """Worker function for multiprocessing that creates and runs WebSocketProcess."""
    (
        enctoken,
        user_id,
        api_key,
        token_batch,
        websocket_index,
        data_queue,
        stop_event,
        log_level,
        token_refresh_callback,
        token_refresh_lock,
        shared_token,
        ws_stop_event,
    ) = args

    process = WebSocketProcess(
        enctoken=enctoken,
        user_id=user_id,
        api_key=api_key,
        token_batch=token_batch,
        websocket_index=websocket_index,
        data_queue=data_queue,
        watcher_queue=data_queue,
        stop_event=stop_event,
        log_level=log_level,
        token_refresh_callback=token_refresh_callback,
        ws_stop_event=ws_stop_event,
        token_refresh_lock=token_refresh_lock,
        shared_token=shared_token,
    )
    try:
        process.run()
    except Exception as e:
        from PKDevTools.classes.log import default_logger
        default_logger().error(f"🛑 🛑 🛑 🛑 WebSocket process {websocket_index} error: {e}")
    finally:
        if hasattr(process, "close"):
            try:
                process.close()
            except BaseException:
                pass


class ZerodhaWebSocketClient:
    """WebSocket client for Zerodha's trading API with multiprocessing support."""

    def __init__(self, enctoken, user_id, api_key="kitefront", token_batches=None,
                 watcher_queue=None, db_conn=None, ws_stop_event=None):
        self.watcher_queue = watcher_queue
        self.watcher_queue = watcher_queue
        self.data_queue = watcher_queue
        self.enctoken = enctoken
        self.user_id = user_id
        self.api_key = api_key
        self.logger = default_logger()
        self.ws_stop_event = ws_stop_event
        self.ws_url = self._build_websocket_url()
        self.logger.debug(f"ZerodhaWebSocketClient initialized")
        self._restart_counter = {}

        self.mp_context = multiprocessing.get_context("spawn")
        # self.manager = self.mp_context.Manager()

        self.stop_event = self.mp_context.Event()
        self.token_refresh_lock = self.mp_context.Lock()
        self.shared_token = self.mp_context.Array("c", 8192)

        self.db_conn = db_conn
        self.token_batches = build_token_batches(token_batches)
        self.ws_processes = []
        self._stop_requested = False
        self.token_refresh_callback = _global_token_refresh_callback

        # Track last tick time for each batch
        self.batch_last_tick_time = {}  # batch_index -> last tick timestamp
        self.batch_lock = threading.Lock()  # Thread-safe updates

    def _refresh_token(self):
        """Callback function to refresh token - runs in parent context"""
        try:
            from pkbrokers.kite.examples.externals import kite_auth
            from PKDevTools.classes.Environment import PKEnvironment
            
            with self.token_refresh_lock:
                shared = self.shared_token.value.decode("utf-8")
                if shared and shared != self.enctoken:
                    self.enctoken = shared
                    os.environ["KTOKEN"] = shared
                    return shared

                kite_auth()
                new_token = PKEnvironment().KTOKEN

                if new_token and len(new_token) > 20:
                    encoded = new_token.encode("utf-8")
                    if len(encoded) >= len(self.shared_token):
                        raise ValueError("Refreshed Kite token exceeds shared token buffer")
                    self.shared_token.value = encoded
                    self.enctoken = new_token
                    os.environ["KTOKEN"] = new_token
                    return new_token
        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Token refresh failed: {e}")
        
        return None
    
    def _build_tokens(self):
        """Build token batches by fetching available instruments."""
        import os
        from PKDevTools.classes.Environment import PKEnvironment
        from pkbrokers.kite.instruments import KiteInstruments

        API_KEY = "kitefront"
        ACCESS_TOKEN = ""
        try:
            local_secrets = PKEnvironment().allSecrets
            ACCESS_TOKEN = os.environ.get(
                "KTOKEN", local_secrets.get("KTOKEN", "You need your Kite token")
            )
        except BaseException:
            raise ValueError(
                ".env.dev file missing in the project root folder or values not set.\nYou need your Kite token."
            )
        self.enctoken = ACCESS_TOKEN
        kite = KiteInstruments(api_key=API_KEY, access_token=ACCESS_TOKEN)
        equities_count = kite.get_instrument_count()
        if equities_count == 0:
            kite.sync_instruments(force_fetch=True)
        equities = kite.get_equities(column_names="instrument_token")
        tokens = list(kite.get_instrument_tokens(equities=equities))
        if not tokens:
            raise RuntimeError("Instrument database contains no NSE EQ instruments")
        self.token_batches = build_token_batches([tokens])



    def _build_websocket_url(self):
        """Build WebSocket URL - delegates to WebSocketProcess for testing."""
        if self.api_key is None or len(self.api_key) == 0:
            raise ValueError("API Key must not be blank")
        if self.user_id is None or len(self.user_id) == 0:
            raise ValueError("user_id must not be blank")
        if self.enctoken is None or len(self.enctoken) == 0:
            raise ValueError("enctoken must not be blank")

        base_params = {
            "api_key": self.api_key,
            "user_id": self.user_id,
            "enctoken": quote(self.enctoken),
            "uid": str(int(time.time() * 1000)),
            "user-agent": "kite3-web",
            "version": "3.0.0",
        }
        query_string = "&".join([f"{k}={v}" for k, v in base_params.items()])
        return f"wss://ws.zerodha.com/?{query_string}"

    def _build_headers(self):
        """Return application headers; the WebSocket library builds protocol headers."""
        return {
            "Pragma": "no-cache",
            "Cache-Control": "no-cache",
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36",
            "Origin": "https://kite.zerodha.com",
            "Accept-Encoding": "gzip, deflate, br, zstd",
            "Accept-Language": "en-US,en;q=0.9",
        }





    def _restart_all_processes(self, process_args):
        self.logger.warning("🛑 Full restart of all WebSocket processes")
        # Stop old processes
        for i, p in enumerate(self.ws_processes):
            if p and p.is_alive():
                p.terminate()
                p.join(timeout=5)
        # Refresh token once in the parent before restarting all workers.
        refreshed_token = self._refresh_token()
        if refreshed_token:
            self.enctoken = refreshed_token
        # Rebuild process arguments with the refreshed token.
        new_process_args = []
        for base in process_args:
            base_list = list(base)
            base_list[0] = self.enctoken
            new_process_args.append(tuple(base_list))
        # Restart all processes
        for i, base_args in enumerate(new_process_args):
            full_args = base_args + (self.ws_stop_event,)
            p = self.mp_context.Process(target=websocket_process_worker, args=(full_args,))
            p.daemon = True
            p.start()
            self.ws_processes[i] = p
            self.update_batch_tick_time(i)
        return new_process_args
            
    def _monitor_processes(self, process_args):
        """Monitor and restart failed processes."""
        try:
            while not self.stop_event.is_set():
                # --- Check external stop event safely ---
                try:
                    if self.ws_stop_event and self.ws_stop_event.is_set():
                        self.logger.warning("⚠️ External stop requested, shutting down WebSocket processes...")
                        self.stop_event.set()
                        break
                except (BrokenPipeError, EOFError, ConnectionError, AttributeError) as e:
                    self.logger.warning(f"⚠️ Ignoring broken pipe while checking ws_stop_event: {e}")
                    # Do NOT break – continue monitoring
                except Exception as e:
                    self.logger.error(f"🛑 🛑 🛑 🛑 Unexpected error checking ws_stop_event: {e}", exc_info=True)
                # --- Restart dead processes ---
                for i, p in enumerate(self.ws_processes):
                    if p and not p.is_alive():
                        # Restart counter logic
                        now = time.time()
                        last = getattr(self, '_restart_counter', {}).get(i, 0)
                        if now - last < 60:
                            count = getattr(self, '_restart_counter', {}).get(f'{i}_count', 0) + 1
                            if count > 3:
                                self.logger.error(f"Process {i} restarting too often – triggering full restart")
                                process_args = self._restart_all_processes(process_args)
                                continue
                            self._restart_counter[f'{i}_count'] = count
                        else:
                            self._restart_counter[f'{i}_count'] = 1
                        self._restart_counter[i] = now

                        # Now restart the process
                        exitcode = p.exitcode
                        self.logger.warning(f"⚠️ Websocket_index:{i} died (exitcode: {exitcode}), restarting...")
                        base_args = process_args[i]
                        full_args = base_args + (self.ws_stop_event,)
                        new_p = self.mp_context.Process(target=websocket_process_worker, args=(full_args,))
                        new_p.daemon = True
                        new_p.start()
                        self.ws_processes[i] = new_p
                        self.update_batch_tick_time(i)

                current_time = time.time()
                if current_time < self._initial_grace_period:
                    # Skip stale checks during initial grace period
                    time.sleep(NETWORK_WAIT_TIME)
                    continue
                # A quiet instrument is normal; monitor batch-level tick activity only
                # during market hours and restart a connection only after a long outage.
                market_is_open = self._is_market_open()
                for i, batch_tokens in enumerate(self.token_batches):
                    if not market_is_open:
                        break
                    last_tick = self.batch_last_tick_time.get(i, 0)
                    stale_duration = current_time - last_tick
                    if stale_duration > STALE_THRESHOLD_SECONDS:
                        self.logger.warning(
                            f"⚠️ Batch {i} is stale (no ticks for {stale_duration:.0f}s, "
                            f"threshold {STALE_THRESHOLD_SECONDS}s) → restarting process"
                        )
                        # Track how long this batch has been continuously stale
                        if not hasattr(self, '_batch_stale_start'):
                            self._batch_stale_start = {}
                        if i not in self._batch_stale_start:
                            self._batch_stale_start[i] = current_time
                        else:
                            total_stale = current_time - self._batch_stale_start[i]
                            if total_stale > FULL_RESTART_STALE_THRESHOLD:
                                self.logger.error(
                                    f"🛑 Batch {i} has been stale for {total_stale:.0f}s "
                                    f"(>{FULL_RESTART_STALE_THRESHOLD}s) → triggering full restart"
                                )
                                process_args = self._restart_all_processes(process_args)
                                continue  # skip remaining checks this iteration

                        # Restart individual process
                        if i < len(self.ws_processes) and self.ws_processes[i] and self.ws_processes[i].is_alive():
                            self.logger.info(f"Terminating stale batch process {i} (PID {self.ws_processes[i].pid})")
                            self.ws_processes[i].terminate()
                            self.ws_processes[i].join(timeout=5)
                        # Restart the process
                        base_args = process_args[i]
                        full_args = base_args + (self.ws_stop_event,)
                        new_p = self.mp_context.Process(target=websocket_process_worker, args=(full_args,))
                        new_p.daemon = True
                        new_p.start()
                        self.ws_processes[i] = new_p
                        self.update_batch_tick_time(i)   # reset after restart
                        self.logger.info(f"✅ Restarted batch {i} process (new PID {new_p.pid})")
                    else:
                        # Batch is healthy, clear stale start marker if any
                        if hasattr(self, '_batch_stale_start') and i in self._batch_stale_start:
                            del self._batch_stale_start[i]
                time.sleep(NETWORK_WAIT_TIME)

        except Exception as e:
            self.logger.error(f"🛑 🛑 🛑 🛑 Monitor loop fatal error ❌❌❌❌: {e}", exc_info=True)
        finally:
            self.stop()

    def get_batch_last_tick_times(self):
        """Return copy of batch_last_tick_time dictionary."""
        with self.batch_lock:
            return self.batch_last_tick_time.copy()

    def get_unhealthy_batches(self, current_time: float, stale_threshold: int) -> List[int]:
        """Return list of batch indices that haven't received ticks recently."""
        unhealthy = []
        with self.batch_lock:
            for batch_idx, last_time in self.batch_last_tick_time.items():
                if current_time - last_time > stale_threshold:
                    unhealthy.append(batch_idx)
        return unhealthy

    def update_batch_tick_time(self, batch_index: int):
        """Update the last tick time for a specific batch."""
        with self.batch_lock:
            self.batch_last_tick_time[batch_index] = time.time()

    @staticmethod
    def _is_market_open():
        try:
            from PKDevTools.classes.PKDateUtilities import PKDateUtilities

            is_holiday, _ = PKDateUtilities.isTodayHoliday()
            return (
                not is_holiday
                and PKDateUtilities.currentDateTime().weekday() < 5
                and PKDateUtilities.isTradingTime()
            )
        except Exception:
            return False
    
    def start(self):
        """Start WebSocket client with multiprocessing."""
        self.logger.debug("Starting Zerodha WebSocket client")
        self._initial_grace_period = time.time() + STALE_THRESHOLD_SECONDS
        # Validate token before starting any processes
        from PKDevTools.classes.Environment import PKEnvironment
        token = PKEnvironment().KTOKEN
        
        if not token or len(token) < 10:
            self.logger.warning("⚠️ Token invalid, refreshing...")
            try:
                from pkbrokers.kite.examples.externals import kite_auth
                kite_auth()
                token = PKEnvironment().KTOKEN
                if not token or len(token) < 10:
                    self.logger.error("🛑 🛑 🛑 🛑 No valid KTOKENeven after kite_auth – cannot start WebSocket client")
                    raise ValueError("STILL Missing KTOKEN")
            except Exception as e:
                self.logger.error(f"🛑 🛑 🛑 🛑 Failed to refresh token: {e}")
                raise
        
        # Pass token to all child processes
        self.enctoken = token  # Store in parent
        encoded_token = token.encode("utf-8")
        if len(encoded_token) >= len(self.shared_token):
            raise ValueError("Kite token exceeds shared token buffer")
        self.shared_token.value = encoded_token
        if len(self.token_batches) == 0:
            self._build_tokens()
        if not self.token_batches:
            raise RuntimeError("No NSE EQ instruments available for WebSocket subscription")
        num_batches = len(self.token_batches)
        total_instruments = sum(len(batch) for batch in self.token_batches)
        self.logger.info(
            f"Starting {num_batches} WebSocket processes for {total_instruments} "
            f"instruments (maximum {OPTIMAL_TOKEN_BATCH_SIZE} per socket)"
        )



        # Prepare arguments for each batch - one process per batch
        # Each Kitefront WebSocket gets its own process and at most 500 instruments.
        process_args = []
        for i in range(num_batches):
            token_batch = self.token_batches[i]
            self.logger.info(f"WebSocket batch {i}: {len(token_batch)} instruments")
            
            base_args = (
                self.enctoken,
                self.user_id,
                self.api_key,
                token_batch,
                i,
                self.data_queue,
                self.stop_event,
                0 if "PKDevTools_Default_Log_Level" not in os.environ.keys()
                else int(os.environ["PKDevTools_Default_Log_Level"]),
                self.token_refresh_callback,
                self.token_refresh_lock,
                self.shared_token,
            )
            process_args.append(base_args)

        self.ws_processes = []
        for base_args in process_args:
            full_args = base_args + (self.ws_stop_event,)
            p = self.mp_context.Process(
                target=websocket_process_worker, 
                args=(full_args,)
            )
            p.daemon = True
            p.start()
            self.ws_processes.append(p)

        # Initialize batch_last_tick_time for all batches to current time
        for i in range(num_batches):
            self.update_batch_tick_time(i)
        self._monitor_processes(process_args)

    def stop(self):
        """Graceful shutdown of the WebSocket client."""
        if self._stop_requested:
            return
        self._stop_requested = True
        
        self.logger.warning("⚠️ Stopping WebSocket client")
        try:
            self.stop_event.set()
        except:
            pass

        # # Close the queue to unblock any waiting gets
        # try:
        #     self.data_queue.close()
        #     self.data_queue.join_thread()
        # except Exception:
        #     pass
        for i, p in enumerate(self.ws_processes):
            if p and p.is_alive():
                p.join(timeout=10)
                if p.is_alive():
                    self.logger.warning(f"⚠️ Process {i} not responding, terminating...")
                    p.terminate()
                    p.join(timeout=5)

        if self.db_conn:
            self.db_conn.close_all()



        if hasattr(self, "watcher_queue") and self.watcher_queue is not None:
            self.watcher_queue = None

        # # Close the manager
        # if hasattr(self, "manager"):
        #     self.manager.shutdown()

        self.logger.warning("⚠️ Shutdown complete")

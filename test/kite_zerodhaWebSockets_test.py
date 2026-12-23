import asyncio
import json
import multiprocessing
import queue
import struct
import threading
import unittest
from urllib.parse import parse_qs, urlparse
from unittest.mock import AsyncMock, MagicMock, patch

from pkbrokers.kite.zerodhaWebSocketClient import (
    WebSocketProcess,
    ZerodhaWebSocketClient,
    _global_token_refresh_callback,
)
from pkbrokers.kite.zerodhaWebSocketParser import ZerodhaWebSocketParser


def _frame(*packets):
    return struct.pack(">H", len(packets)) + b"".join(
        struct.pack(">H", len(packet)) + packet for packet in packets
    )


class TestWebSocketSubscriptions(unittest.TestCase):
    def test_build_url_encodes_credentials(self):
        client = ZerodhaWebSocketClient(
            enctoken="token+with/special=",
            user_id="AB12345",
            api_key="kitefront",
        )

        parsed = urlparse(client._build_websocket_url())
        query = parse_qs(parsed.query)

        self.assertEqual(parsed.scheme, "wss")
        self.assertEqual(parsed.netloc, "ws.zerodha.com")
        self.assertEqual(query["enctoken"], ["token+with/special="])
        self.assertEqual(query["user_id"], ["AB12345"])

    def test_websocket_library_owns_protocol_handshake_headers(self):
        client = ZerodhaWebSocketClient(
            enctoken="valid-enctoken",
            user_id="AB12345",
            token_batches=[],
        )
        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=[],
            websocket_index=0,
            data_queue=None,
            stop_event=threading.Event(),
        )
        protocol_headers = {
            "host",
            "connection",
            "upgrade",
            "sec-websocket-key",
            "sec-websocket-version",
            "sec-websocket-extensions",
        }

        for headers in (client._build_headers(), process._build_headers()):
            self.assertTrue(protocol_headers.isdisjoint(key.lower() for key in headers))
            self.assertEqual(headers["Origin"], "https://kite.zerodha.com")

    def test_client_deduplicates_and_splits_tokens_into_500_token_batches(self):
        tokens = list(range(6000)) + [0]
        client = ZerodhaWebSocketClient(
            enctoken="valid-enctoken",
            user_id="AB12345",
            token_batches=[tokens],
        )

        self.assertEqual([len(batch) for batch in client.token_batches], [500] * 12 + [1])
        all_tokens = {token for batch in client.token_batches for token in batch}
        # range(6000) already has 265; 256265 is added => 6001 unique.
        self.assertEqual(len(all_tokens), 6001)
        self.assertTrue({265, 256265} <= set(client.token_batches[0]))

    @patch("PKDevTools.classes.Environment.PKEnvironment")
    def test_start_creates_one_process_for_every_batch_over_3000_instruments(
        self, mock_environment
    ):
        mock_environment.return_value.KTOKEN = "valid-enctoken"
        client = ZerodhaWebSocketClient(
            enctoken="valid-enctoken",
            user_id="AB12345",
            token_batches=[list(range(3001))],
        )
        client.mp_context = MagicMock()
        client._monitor_processes = MagicMock()

        client.start()

        process_calls = client.mp_context.Process.call_args_list
        self.assertEqual(len(process_calls), 7)
        process_batches = [call.kwargs["args"][0][3] for call in process_calls]
        self.assertEqual([len(batch) for batch in process_batches], [500] * 6 + [2])
        self.assertEqual(
            {token for batch in process_batches for token in batch},
            set(range(3001)) | {256265},
        )
        self.assertEqual(client.mp_context.Process.return_value.start.call_count, 7)

    @patch("pkbrokers.kite.examples.externals.kite_auth")
    @patch("PKDevTools.classes.Environment.PKEnvironment")
    def test_token_refresh_is_shared_between_workers(self, mock_environment, mock_auth):
        context = multiprocessing.get_context("spawn")
        shared_token = context.Array("c", 8192)
        shared_token.value = b"old-token"
        mock_environment.return_value.KTOKEN = "new-token-that-is-long-enough"
        lock = threading.Lock()

        first = _global_token_refresh_callback(lock, shared_token, "old-token")
        second = _global_token_refresh_callback(lock, shared_token, "old-token")

        self.assertEqual(first, "new-token-that-is-long-enough")
        self.assertEqual(second, first)
        mock_auth.assert_called_once()

    def test_subscribes_only_its_equity_batch(self):
        tokens = [101, 202]
        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=tokens,
            websocket_index=0,
            data_queue=None,
            stop_event=threading.Event(),
        )
        process.logger = MagicMock()
        websocket = AsyncMock()

        asyncio.run(process._subscribe_instruments(websocket))

        self.assertEqual(
            [json.loads(call.args[0]) for call in websocket.send.call_args_list],
            [
                {"a": "subscribe", "v": tokens},
                {"a": "mode", "v": ["full", tokens]},
            ],
        )

    def test_subscription_rejects_batches_above_kitefront_limit(self):
        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=list(range(501)),
            websocket_index=0,
            data_queue=None,
            stop_event=threading.Event(),
        )
        process.logger = MagicMock()

        with self.assertRaisesRegex(ValueError, "at most 500"):
            asyncio.run(process._subscribe_instruments(AsyncMock()))

    def test_unsubscribe_releases_its_current_batch(self):
        tokens = [101, 202]
        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=tokens,
            websocket_index=0,
            data_queue=None,
            stop_event=threading.Event(),
        )
        websocket = AsyncMock()

        asyncio.run(process._unsubscribe_instruments(websocket))

        websocket.send.assert_awaited_once_with(
            json.dumps({"a": "unsubscribe", "v": tokens})
        )

    def test_uses_websocket_control_ping_without_json_ping_action(self):
        stop_event = threading.Event()

        class FakeWebSocket:
            def __init__(self):
                self.messages = iter(
                    [
                        json.dumps({"type": "instruments_meta"}),
                        json.dumps({"type": "app_code"}),
                        json.dumps({"type": "status"}),
                        json.dumps({"type": "error", "data": "Unrecognized message."}),
                    ]
                )
                self.sent = []

            async def recv(self):
                message = next(self.messages)
                if '"type": "error"' in message:
                    stop_event.set()
                return message

            async def send(self, message):
                self.sent.append(json.loads(message))

            async def ping(self):
                return None

            async def close(self):
                return None

        websocket = FakeWebSocket()

        class FakeConnection:
            async def __aenter__(self):
                return websocket

            async def __aexit__(self, exc_type, exc_value, traceback):
                return False

        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=[101],
            websocket_index=0,
            data_queue=None,
            stop_event=stop_event,
        )
        process.logger = MagicMock()

        with patch(
            "pkbrokers.kite.zerodhaWebSocketClient.websockets.connect",
            return_value=FakeConnection(),
        ), patch(
            "pkbrokers.kite.zerodhaWebSocketClient.asyncio.sleep",
            new=AsyncMock(),
        ), patch(
            "pkbrokers.kite.zerodhaWebSocketClient.time.time",
            side_effect=[0, 0, 20, 20],
        ):
            asyncio.run(process._connect_websocket())

        self.assertEqual(
            websocket.sent,
            [
                {"a": "subscribe", "v": [101]},
                {"a": "mode", "v": ["full", [101]]},
                {"a": "unsubscribe", "v": [101]},
            ],
        )
        self.assertFalse(any(message.get("a") == "ping" for message in websocket.sent))

    def test_queue_backpressure_does_not_drop_ticks(self):
        tick_queue = queue.Queue(maxsize=1)
        tick_queue.put({"instrument_token": 1})
        process = WebSocketProcess(
            enctoken="valid-enctoken",
            user_id="AB12345",
            api_key="kitefront",
            token_batch=[],
            websocket_index=0,
            data_queue=tick_queue,
            watcher_queue=tick_queue,
            stop_event=threading.Event(),
        )
        process.logger = MagicMock()

        async def exercise_backpressure():
            tick = {"instrument_token": 2}
            enqueue = asyncio.create_task(process._enqueue_tick(tick))
            await asyncio.sleep(0.05)
            tick_queue.get_nowait()
            self.assertTrue(await asyncio.wait_for(enqueue, timeout=2))
            self.assertEqual(tick_queue.get_nowait(), tick)

        asyncio.run(exercise_backpressure())


class TestWebSocketParser(unittest.TestCase):
    def test_parses_latest_price_packet(self):
        packet = struct.pack(">ii", 12345, 12345)

        ticks = ZerodhaWebSocketParser.parse_binary_message(_frame(packet), 2, 1)

        self.assertEqual(len(ticks), 1)
        self.assertEqual(ticks[0].instrument_token, 12345)
        self.assertEqual(ticks[0].last_price, 123.45)
        self.assertEqual(ticks[0].websocket_index, 2)
        self.assertEqual(ticks[0].batch_index, 1)

    def test_depth_entries_skip_protocol_padding(self):
        quote_fields = struct.pack(
            ">16i",
            12345,
            12345,
            10,
            12000,
            1000,
            500,
            400,
            11000,
            13000,
            10000,
            10500,
            1,
            0,
            0,
            0,
            2,
        )
        depth_entries = b"".join(
            struct.pack(">iih", index + 1, (100 + index) * 100, index + 1)
            + b"\x00\x00"
            for index in range(10)
        )

        ticks = ZerodhaWebSocketParser.parse_binary_message(
            _frame(quote_fields + depth_entries)
        )

        self.assertEqual(len(ticks), 1)
        self.assertEqual(len(ticks[0].depth["bid"]), 5)
        self.assertEqual(len(ticks[0].depth["ask"]), 5)
        self.assertEqual(ticks[0].depth["bid"][1].quantity, 2)
        self.assertEqual(ticks[0].depth["ask"][0].quantity, 6)
        self.assertEqual(ticks[0].depth["ask"][0].price, 105.0)

    def test_ignores_truncated_packets_and_heartbeats(self):
        truncated = struct.pack(">HH", 1, 100) + b"short"

        self.assertEqual(ZerodhaWebSocketParser.parse_binary_message(b"\x00"), [])
        self.assertEqual(ZerodhaWebSocketParser.parse_binary_message(truncated), [])


if __name__ == "__main__":
    unittest.main()


def test_build_token_batches_always_includes_indices():
    from pkbrokers.kite.zerodhaWebSocketClient import (
        OPTIMAL_TOKEN_BATCH_SIZE,
        build_token_batches,
    )

    for src in (None, [], [[1, 2, 3]], [list(range(1000, 1000 + 1200))], [[265, 256265, 5]]):
        batches = build_token_batches(src)
        flat = [t for b in batches for t in b]
        assert 265 in flat and 256265 in flat
        assert len(flat) == len(set(flat))
        assert all(len(b) <= OPTIMAL_TOKEN_BATCH_SIZE for b in batches)
        assert {265, 256265} <= set(batches[0])

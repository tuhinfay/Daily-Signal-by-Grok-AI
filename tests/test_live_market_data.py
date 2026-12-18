import asyncio
import unittest
from unittest.mock import patch

from scanner.live_market_data import LiveMarketDataManager


class FakePublicExchange:
    def __init__(self):
        self.closed = False
        self.markets = {
            "BTC/USDT:USDT": {
                "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT",
                "settle": "USDT", "swap": True, "active": True,
            }
        }

    def load_markets(self):
        return self.markets

    def fetch_ticker(self, symbol):
        self.requested_symbol = symbol
        return {"last": 100.0, "bid": 99.9, "ask": 100.1, "timestamp": None}

    def close(self):
        self.closed = True


class FakeWebSocketExchange:
    def load_markets(self):
        return {
            "BTC/USDT:USDT": {
                "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT",
                "settle": "USDT", "swap": True, "active": True,
            }
        }

    async def watch_ticker(self, symbol):
        return {"last": 101.0, "timestamp": 1890000000000}


class LiveMarketDataTests(unittest.TestCase):
    def test_websocket_ticker_is_preferred_when_fresh(self):
        manager = LiveMarketDataManager()
        manager._websocket_clients["bybit"] = FakeWebSocketExchange()
        result = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
        self.assertEqual(result["source"], "websocket")
        self.assertEqual(result["last"], 101.0)
        self.assertEqual(result["symbol"], "BTC/USDT:USDT")

    def test_rest_fallback_is_used_when_websocket_fails(self):
        class BrokenWebSocket(FakeWebSocketExchange):
            async def watch_ticker(self, symbol):
                raise RuntimeError("stream disconnected")

        manager = LiveMarketDataManager()
        manager._websocket_clients["bybit"] = BrokenWebSocket()
        rest = FakePublicExchange()
        with patch("scanner.live_market_data.create_public_market_data_client", return_value=rest):
            result = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
        self.assertEqual(result["source"], "rest_fallback")
        self.assertEqual(result["last"], 100.0)
        self.assertIn("stream disconnected", result["websocket_error"])
        self.assertTrue(rest.closed)


    def test_failed_websocket_uses_exponential_backoff_before_retry(self):
        class BrokenWebSocket(FakeWebSocketExchange):
            calls = 0
            async def watch_ticker(self, symbol):
                self.calls += 1
                raise RuntimeError("stream disconnected")

        manager = LiveMarketDataManager()
        ws = BrokenWebSocket()
        manager._websocket_clients["bybit"] = ws
        rest = FakePublicExchange()
        clock = {"now": 100.0}
        with (
            patch("scanner.live_market_data.time.monotonic", side_effect=lambda: clock["now"]),
            patch("scanner.live_market_data.create_public_market_data_client", return_value=rest),
        ):
            first = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
            second = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
            self.assertEqual(first["source"], "rest_fallback")
            self.assertEqual(second["source"], "rest_fallback")
            self.assertEqual(ws.calls, 1)
            self.assertGreaterEqual(second["websocket_retry_in_seconds"], 2.0)
            clock["now"] += 2.1
            third = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
            self.assertEqual(third["source"], "rest_fallback")
            self.assertEqual(ws.calls, 2)

    def test_unavailable_websocket_and_rest_return_explicit_unavailable_status(self):
        class BrokenWebSocket(FakeWebSocketExchange):
            async def watch_ticker(self, symbol):
                raise RuntimeError("stream down")

        manager = LiveMarketDataManager()
        manager._websocket_clients["bybit"] = BrokenWebSocket()
        with patch("scanner.live_market_data.create_public_market_data_client",
                   side_effect=RuntimeError("REST down")):
            result = asyncio.run(manager.get_ticker("bybit", "BTCUSDT"))
        self.assertEqual(result["status"], "unavailable")
        self.assertIsNone(result["last"])
        self.assertIn("REST down", result["rest_error"])


if __name__ == "__main__":
    unittest.main()

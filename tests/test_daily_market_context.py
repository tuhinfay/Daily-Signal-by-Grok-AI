import unittest
from datetime import datetime, timezone

from scanner.binance_client import BinanceClient
from scanner.movers_analysis import select_mover_batch


class FakeBinanceFutures:
    def __init__(self, candles):
        self.candles = candles
        self.requested_symbol = None
        self.requested_interval = None

    def fapiPublicGetTicker24hr(self, params):
        return {
            "symbol": params["symbol"],
            "openPrice": "95.0",
            "highPrice": "135.0",
            "lowPrice": "88.0",
            "priceChangePercent": "12.5",
        }

    def fetch_ohlcv(self, symbol, timeframe, limit):
        self.requested_symbol = symbol
        self.requested_interval = timeframe
        return self.candles[-limit:]


class DailyMarketContextTests(unittest.TestCase):
    def make_client(self):
        candles = []
        start = int(datetime(2025, 12, 1, tzinfo=timezone.utc).timestamp() * 1000)
        for index in range(370):
            close = 100.0 + index
            candles.append([start + index * 86_400_000, close - 1, close + 5, close - 5, close, 1000])
        # Explicit historical anchors for 2D, 7D, 30D and 1Y calculations.
        candles[-3][1:5] = [101.0, 104.0, 100.0, 103.0]
        candles[-8][1:5] = [105.0, 109.0, 103.0, 107.0]
        candles[-31][1:5] = [128.0, 132.0, 126.0, 130.0]
        candles[-366][1:5] = [48.0, 52.0, 46.0, 50.0]
        # The last row represents the currently-forming UTC daily candle.
        candles[-1][1:5] = [120.0, 130.0, 115.0, 125.0]
        client = BinanceClient.__new__(BinanceClient)
        client.exchange = FakeBinanceFutures(candles)
        client.futures = True
        client.rate_limited = False
        client.rate_limit_until = 0.0
        return client

    def test_gainers_and_losers_can_be_analyzed_independently(self):
        gainers = [{"symbol": "BTCUSDT"}, {"symbol": "ETHUSDT"}, {"symbol": "SOLUSDT"}]
        losers = [{"symbol": "XRPUSDT"}, {"symbol": "SOLUSDT"}, {"symbol": "ADAUSDT"}]
        self.assertEqual(select_mover_batch(gainers, [], offset=0, limit=2), ["BTCUSDT", "ETHUSDT"])
        self.assertEqual(select_mover_batch([], losers, offset=1, limit=2), ["SOLUSDT", "ADAUSDT"])

    def test_combined_mover_batch_deduplicates_coins_on_both_sides(self):
        gainers = [{"symbol": "BTCUSDT"}, {"symbol": "SOLUSDT"}]
        losers = [{"symbol": "SOLUSDT"}, {"symbol": "ETHUSDT"}]
        self.assertEqual(select_mover_batch(gainers, losers, offset=0, limit=2), ["BTCUSDT", "SOLUSDT", "ETHUSDT"])
    def test_rolling_24h_range_is_separate_from_utc_daily_candle(self):
        client = self.make_client()
        result = client.get_daily_market_context("BTCUSDT", current_price=126.0)

        self.assertEqual(result["rolling_24h_open"], 95.0)
        self.assertEqual(result["rolling_24h_high"], 135.0)
        self.assertEqual(result["rolling_24h_low"], 88.0)
        self.assertEqual(result["change_24h_pct"], 12.5)
        self.assertEqual(result["daily_open"], 120.0)
        self.assertEqual(result["daily_high"], 130.0)
        self.assertEqual(result["daily_low"], 115.0)
        self.assertEqual(result["change_1d_pct"], 5.0)
        self.assertEqual(client.exchange.requested_interval, "1d")
        self.assertEqual(client.exchange.requested_symbol, "BTC/USDT:USDT")

    def test_lookback_returns_use_daily_close_from_requested_days_ago(self):
        client = self.make_client()
        result = client.get_daily_market_context("BTCUSDT", current_price=126.0)

        self.assertAlmostEqual(result["change_2d_pct"], (126.0 / 103.0 - 1) * 100, places=2)
        self.assertAlmostEqual(result["change_7d_pct"], (126.0 / 107.0 - 1) * 100, places=2)
        self.assertAlmostEqual(result["change_30d_pct"], (126.0 / 130.0 - 1) * 100, places=2)
        self.assertAlmostEqual(result["change_1y_pct"], (126.0 / 50.0 - 1) * 100, places=2)


if __name__ == "__main__":
    unittest.main()

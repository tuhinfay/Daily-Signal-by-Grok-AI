import time
import unittest
from unittest.mock import patch

from scanner import multi_exchange_data as data


class MultiExchangeAggregationTests(unittest.TestCase):
    def setUp(self):
        data._cache.clear()
        data._marketlight_cache.clear()
        data._oi_history.clear()
        data._refreshing.clear()

    def _wait_for_refresh(self, symbol):
        data.get_multi_exchange_context(symbol)
        base = data._base(symbol)
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline:
            with data._lock:
                result = data._cache.get(base)
            if result is not None:
                return result
            time.sleep(0.01)
        self.fail(f"Background multi-exchange refresh did not finish for {base}")

    def test_aggregates_only_available_venue_trade_samples(self):
        def venue(exchange_id, base):
            return {
                "exchange": exchange_id, "status": "ok" if exchange_id in ("binanceusdm", "bybit") else "unavailable",
                "timeframes": {
                    "5m": {"buy_usdt": 120.0, "sell_usdt": 80.0, "total_volume_usdt": 200.0, "trades_count": 5}
                } if exchange_id in ("binanceusdm", "bybit") else {},
                "bid_usdt": 1000.0 if exchange_id in ("binanceusdm", "bybit") else None,
                "ask_usdt": 500.0 if exchange_id in ("binanceusdm", "bybit") else None,
            }

        with patch.object(data, "_venue_snapshot", side_effect=venue), patch.object(
            data, "_marketlight", return_value={"status": "unavailable", "liquidations": {}}
        ):
            result = self._wait_for_refresh("BTCUSDT")

        self.assertEqual(result["exchange_count"], 2)
        self.assertEqual(result["timeframes"]["5m"]["buy_usdt"], 240.0)
        self.assertEqual(result["timeframes"]["5m"]["sell_usdt"], 160.0)
        self.assertEqual(result["timeframes"]["5m"]["total_volume_usdt"], 400.0)
        self.assertEqual(result["timeframes"]["5m"]["exchange_count"], 2)
        self.assertAlmostEqual(result["book_imbalance_pct"], 33.333, places=2)

    def test_official_venue_oi_is_primary_and_marketlight_is_crosscheck(self):
        def venue(exchange_id, base):
            value = {"binanceusdm": 100.0, "bybit": 200.0}.get(exchange_id)
            return {
                "exchange": exchange_id, "status": "ok" if value is not None else "unavailable",
                "timeframes": {}, "bid_usdt": None, "ask_usdt": None,
                "open_interest_usd": value,
            }

        with patch.object(data, "_venue_snapshot", side_effect=venue), patch.object(
            data, "_marketlight", return_value={
                "status": "ok", "open_interest_usd": 999.0,
                "oi_change_24h_pct": 8.0, "liquidations": {},
            }
        ):
            result = self._wait_for_refresh("ETHUSDT")

        self.assertEqual(result["open_interest_usd"], 300.0)
        self.assertEqual(result["oi_venue_count"], 2)
        self.assertEqual(result["oi_source_mode"], "official_venues")
        self.assertEqual(set(result["oi_sources"]), {"binanceusdm", "bybit"})
        self.assertEqual(result["oi_crosscheck_usd"], 999.0)
        self.assertEqual(result["oi_change_24h_pct"], 8.0)

    def test_oi_history_uses_only_common_venues_for_change(self):
        data._oi_history["BTC"] = [{
            "timestamp_ms": 1_000_000,
            "venues": {"binance": 100.0, "bybit": 100.0},
        }]
        result = data._oi_history_changes(
            "BTC", [("binance", 110.0), ("okx", 900.0)], 4_600_000
        )
        self.assertEqual(result["1h"], 10.0)
        self.assertEqual(result["coverage"]["1h"], 1)

    def test_no_available_venue_keeps_missing_metrics_null(self):
        with patch.object(data, "_venue_snapshot", return_value={
            "exchange": "offline", "status": "unavailable", "timeframes": {},
            "bid_usdt": None, "ask_usdt": None,
        }), patch.object(data, "_marketlight", return_value={"status": "unavailable", "liquidations": {}}):
            result = self._wait_for_refresh("UNKNOWNUSDT")

        self.assertEqual(result["exchange_count"], 0)
        self.assertIsNone(result["timeframes"]["5m"]["buy_usdt"])
        self.assertIsNone(result["timeframes"]["5m"]["total_volume_usdt"])
        self.assertIsNone(result["book_imbalance_pct"])


if __name__ == "__main__":
    unittest.main()
import unittest
from unittest.mock import patch

from scanner import liquidation_feed, multi_exchange_data


class MemoryBoundTests(unittest.TestCase):
    def test_symbol_cache_evicts_oldest_entries(self):
        cache = {}
        multi_exchange_data._bounded_cache_put(cache, "BTC", {"v": 1}, limit=2)
        multi_exchange_data._bounded_cache_put(cache, "ETH", {"v": 2}, limit=2)
        multi_exchange_data._bounded_cache_put(cache, "SOL", {"v": 3}, limit=2)
        self.assertEqual(list(cache), ["ETH", "SOL"])
        multi_exchange_data._bounded_cache_put(cache, "ETH", {"v": 4}, limit=2)
        multi_exchange_data._bounded_cache_put(cache, "XRP", {"v": 5}, limit=2)
        self.assertEqual(list(cache), ["ETH", "XRP"])

    def test_oi_history_samples_at_five_minute_intervals_and_stays_bounded(self):
        base = "MEMORYTEST"
        multi_exchange_data._oi_history.pop(base, None)
        rows = [("binance", 100.0)]
        multi_exchange_data._oi_history_changes(base, rows, 1_000_000)
        multi_exchange_data._oi_history_changes(base, [("binance", 101.0)], 1_060_000)
        self.assertEqual(len(multi_exchange_data._oi_history[base]), 1)
        multi_exchange_data._oi_history_changes(base, [("binance", 102.0)], 1_300_000)
        self.assertEqual(len(multi_exchange_data._oi_history[base]), 2)
        with patch.object(multi_exchange_data, "_MAX_OI_HISTORY_POINTS", 2):
            multi_exchange_data._oi_history_changes(base, [("binance", 103.0)], 1_600_000)
        self.assertLessEqual(len(multi_exchange_data._oi_history[base]), 2)
        multi_exchange_data._oi_history.pop(base, None)

    def test_liquidation_buffer_has_hard_cap_and_24h_expiry(self):
        target = {
            "old": {"timestamp_ms": 1, "symbol": "BTCUSDT"},
            "fresh1": {"timestamp_ms": 200_000_000, "symbol": "BTCUSDT"},
            "fresh2": {"timestamp_ms": 200_000_001, "symbol": "BTCUSDT"},
            "fresh3": {"timestamp_ms": 200_000_002, "symbol": "BTCUSDT"},
        }
        liquidation_feed._last_prune_at.pop(id(target), None)
        with patch.object(liquidation_feed, "_MAX_EVENTS_PER_FEED", 2), \
             patch.object(liquidation_feed.time, "monotonic", return_value=1000.0), \
             patch.object(liquidation_feed.time, "time", return_value=200_000.0):
            liquidation_feed._prune_orders(target)
        self.assertLessEqual(len(target), 2)
        self.assertNotIn("old", target)
        liquidation_feed._last_prune_at.pop(id(target), None)


if __name__ == "__main__":
    unittest.main()

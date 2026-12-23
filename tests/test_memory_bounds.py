import unittest
from unittest.mock import patch

from scanner import liquidation_feed, multi_exchange_data
import api


class MemoryBoundTests(unittest.TestCase):
    def test_dashboard_cache_evicts_oldest_and_refreshes_lru_order(self):
        cache = {}
        api._bounded_cache_put(cache, "BTC", {"v": 1}, limit=2)
        api._bounded_cache_put(cache, "ETH", {"v": 2}, limit=2)
        api._bounded_cache_put(cache, "BTC", {"v": 3}, limit=2)
        api._bounded_cache_put(cache, "SOL", {"v": 4}, limit=2)
        self.assertEqual(list(cache), ["BTC", "SOL"])
        self.assertEqual(cache["BTC"]["v"], 3)
        self.assertLessEqual(len(cache), 2)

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


    def test_order_flow_symbol_state_is_bounded_and_evicts_old_symbols(self):
        from scanner import order_flow

        with order_flow._lock:
            order_flow._events.clear()
            order_flow._last_agg_id.clear()
            order_flow._coverage_start.clear()
            order_flow._funding_cache.clear()
            order_flow._funding_refresh_at.clear()
            order_flow._cvd_seeded.clear()
            order_flow._cvd_seed_attempt_at.clear()
            order_flow._symbol_state_lru.clear()
            order_flow._events["OLDUSDT"] = __import__("collections").deque([(1, 1.0)])
            order_flow._funding_cache["OLDUSDT"] = {"rate": 0.01}
            order_flow._touch_symbol_state_locked("OLDUSDT")
            with patch.object(order_flow, "_MAX_STATE_SYMBOLS", 2):
                order_flow._touch_symbol_state_locked("BTCUSDT")
                order_flow._touch_symbol_state_locked("ETHUSDT")
                self.assertNotIn("OLDUSDT", order_flow._events)
                self.assertNotIn("OLDUSDT", order_flow._funding_cache)
                self.assertEqual(list(order_flow._symbol_state_lru), ["BTCUSDT", "ETHUSDT"])
                self.assertLessEqual(len(order_flow._symbol_state_lru), 2)
            order_flow._events.clear()
            order_flow._last_agg_id.clear()
            order_flow._coverage_start.clear()
            order_flow._funding_cache.clear()
            order_flow._funding_refresh_at.clear()
            order_flow._cvd_seeded.clear()
            order_flow._cvd_seed_attempt_at.clear()
            order_flow._symbol_state_lru.clear()


    def test_order_flow_cache_does_not_evict_inflight_symbol_state(self):
        from scanner import order_flow

        with order_flow._lock:
            order_flow._events.clear()
            order_flow._last_agg_id.clear()
            order_flow._coverage_start.clear()
            order_flow._funding_cache.clear()
            order_flow._funding_refresh_at.clear()
            order_flow._cvd_seeded.clear()
            order_flow._cvd_seed_attempt_at.clear()
            order_flow._symbol_state_lru.clear()
            order_flow._cvd_seed_inflight.clear()
            order_flow._funding_inflight.clear()
            order_flow._events["INFLIGHTUSDT"] = __import__("collections").deque([(1, 1.0)])
            order_flow._events["OLDESTUSDT"] = __import__("collections").deque([(2, 2.0)])
            order_flow._touch_symbol_state_locked("INFLIGHTUSDT")
            order_flow._touch_symbol_state_locked("OLDESTUSDT")
            order_flow._cvd_seed_inflight.add("INFLIGHTUSDT")
            try:
                with patch.object(order_flow, "_MAX_STATE_SYMBOLS", 2):
                    order_flow._touch_symbol_state_locked("NEWUSDT")
                    self.assertIn("INFLIGHTUSDT", order_flow._events)
                    self.assertNotIn("OLDESTUSDT", order_flow._events)
                    self.assertEqual(list(order_flow._symbol_state_lru),
                                     ["INFLIGHTUSDT", "NEWUSDT"])
            finally:
                order_flow._cvd_seed_inflight.discard("INFLIGHTUSDT")
                order_flow._events.clear()
                order_flow._last_agg_id.clear()
                order_flow._coverage_start.clear()
                order_flow._funding_cache.clear()
                order_flow._funding_refresh_at.clear()
                order_flow._cvd_seeded.clear()
                order_flow._cvd_seed_attempt_at.clear()
                order_flow._symbol_state_lru.clear()


if __name__ == "__main__":
    unittest.main()

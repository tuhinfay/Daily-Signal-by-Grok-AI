import unittest
import time

from scanner import order_flow


class OrderFlowTests(unittest.TestCase):
    def setUp(self):
        with order_flow._lock:
            order_flow._events.clear()
            order_flow._cvd_current_candle_state.clear()
            order_flow._footprint_events.clear()
            order_flow._footprint_step.clear()
            order_flow._footprint_coverage_start.clear()
            order_flow._footprint_dropped_before.clear()
            order_flow._last_agg_id.clear()
            order_flow._coverage_start.clear()
            order_flow._funding_cache.clear()
            order_flow._funding_refresh_at.clear()
            order_flow._funding_inflight.clear()
            order_flow._cvd_seeded.clear()
            order_flow._cvd_seed_attempt_at.clear()
            order_flow._cvd_seed_inflight.clear()
            order_flow._symbol_state_lru.clear()

    def test_aggtrade_buyer_taker_is_positive_and_buyer_maker_negative(self):
        now = int(time.time() * 1000)
        self.assertTrue(order_flow._record_agg_trade({
            "s": "BTCUSDT", "T": now - 360_000, "a": 1,
            "p": "100", "q": "2", "m": False,
        }))
        self.assertTrue(order_flow._record_agg_trade({
            "s": "BTCUSDT", "T": now - 60_000, "a": 2,
            "p": "100", "q": "1", "m": True,
        }))
        snapshot = order_flow._cvd_snapshot("BTCUSDT", now)
        self.assertEqual(snapshot["values_usdt"]["5m"], -100.0)
        self.assertIsNone(snapshot["values_usdt"]["24h"])
        self.assertEqual(snapshot["updated_at_ms"], now - 60_000)
        self.assertEqual(snapshot["age_seconds"], 60)
        self.assertTrue(snapshot["stale"])

    def test_rolling_cvd_includes_one_minute_window(self):
        # Place the synthetic events near the end of a 5m candle so both
        # historical and current-minute flow belong to the same live candle.
        now = (int(time.time() * 1000) // 300_000) * 300_000 + 290_000
        open_ms = now - 180_000
        close_ms = now - 120_000
        candle = [open_ms, "1", "1", "1", "1", "0", close_ms,
                  "1000", 10, "0", "600", "0"]
        order_flow._merge_cvd_kline_history("XRPUSDT", [candle], now)
        self.assertTrue(order_flow._record_agg_trade({
            "s": "XRPUSDT", "T": now - 90_000, "a": 1,
            "p": "10", "q": "3", "m": False,
        }))
        self.assertTrue(order_flow._record_agg_trade({
            "s": "XRPUSDT", "T": now - 20_000, "a": 2,
            "p": "10", "q": "5", "m": True,
        }))
        snapshot = order_flow._cvd_snapshot("XRPUSDT", now)
        self.assertEqual(snapshot["values_usdt"]["1m"], -50.0)
        # Rolling 5m remains unavailable until the full 5m lookback is covered.
        self.assertIsNone(snapshot["values_usdt"]["5m"])
        self.assertEqual(snapshot["candle_timeframes"]["5m"]["delta_usdt"], 180.0)
        self.assertIn("1m", snapshot["candle_timeframes"])
        self.assertIn("15m", snapshot["candle_timeframes"])
        self.assertIn("1h", snapshot["candle_timeframes"])
        self.assertIn("4h", snapshot["candle_timeframes"])
        self.assertIn("1d", snapshot["candle_timeframes"])
        self.assertFalse(snapshot["candle_timeframes"]["5m"]["baseline_ready"])

    def test_duplicate_or_out_of_order_aggregate_trade_ids_are_ignored(self):
        now = int(time.time() * 1000)
        event = {"s": "ETHUSDT", "T": now - 10_000, "a": 7,
                 "p": "10", "q": "1", "m": False}
        self.assertTrue(order_flow._record_agg_trade(event))
        self.assertFalse(order_flow._record_agg_trade(event))
        older = dict(event, a=6, T=now - 1_000)
        self.assertFalse(order_flow._record_agg_trade(older))

    def test_historical_one_minute_bars_seed_full_day_cvd(self):
        now = int(time.time() * 1000)
        open_ms = now - 24 * 60 * 60 * 1000 - 60_000
        close_ms = now - 24 * 60 * 60 * 1000 + 1_000
        candle = [open_ms, "1", "1", "1", "1", "0", close_ms,
                  "1000", 10, "0", "600", "0"]
        count = order_flow._merge_cvd_kline_history("SOLUSDT", [candle], now)
        self.assertEqual(count, 1)
        snapshot = order_flow._cvd_snapshot("SOLUSDT", now)
        self.assertEqual(snapshot["values_usdt"]["24h"], 200.0)

    def test_funding_refresh_is_queued_only_once_per_symbol(self):
        class FakeExecutor:
            def __init__(self):
                self.calls = []

            def submit(self, fn, *args):
                self.calls.append((fn, *args))

        original = order_flow._funding_executor
        fake = FakeExecutor()
        order_flow._funding_executor = fake
        try:
            self.assertTrue(order_flow._queue_funding_refresh("SOLUSDT"))
            self.assertFalse(order_flow._queue_funding_refresh("SOLUSDT"))
            self.assertEqual(len(fake.calls), 1)
            self.assertEqual(fake.calls[0][1], "SOLUSDT")
            with order_flow._lock:
                order_flow._funding_inflight.discard("SOLUSDT")
            self.assertTrue(order_flow._queue_funding_refresh("SOLUSDT"))
            self.assertEqual(len(fake.calls), 2)
        finally:
            with order_flow._lock:
                order_flow._funding_inflight.clear()
            order_flow._funding_executor = original

    def test_cvd_history_seed_is_queued_only_once_per_symbol(self):
        class FakeExecutor:
            def __init__(self):
                self.calls = []

            def submit(self, fn, *args):
                self.calls.append((fn, *args))

        original = order_flow._history_executor
        fake = FakeExecutor()
        order_flow._history_executor = fake
        try:
            self.assertTrue(order_flow._queue_cvd_seed("SOLUSDT"))
            self.assertFalse(order_flow._queue_cvd_seed("SOLUSDT"))
            self.assertEqual(len(fake.calls), 1)
            self.assertEqual(fake.calls[0][1], "SOLUSDT")
            with order_flow._lock:
                order_flow._cvd_seed_inflight.discard("SOLUSDT")
            self.assertTrue(order_flow._queue_cvd_seed("SOLUSDT"))
            self.assertEqual(len(fake.calls), 2)
        finally:
            with order_flow._lock:
                order_flow._cvd_seed_inflight.clear()
            order_flow._history_executor = original

    def test_cvd_seed_submit_failure_releases_inflight_marker(self):
        class FailedExecutor:
            def submit(self, fn, *args):
                raise RuntimeError("queue unavailable")

        original = order_flow._history_executor
        order_flow._history_executor = FailedExecutor()
        try:
            with self.assertRaises(RuntimeError):
                order_flow._queue_cvd_seed("ETHUSDT")
            with order_flow._lock:
                self.assertNotIn("ETHUSDT", order_flow._cvd_seed_inflight)
        finally:
            order_flow._history_executor = original

    def test_reconnect_backoff_doubles_and_caps(self):
        self.assertEqual(order_flow._next_reconnect_delay(3), 6)
        self.assertEqual(order_flow._next_reconnect_delay(6), 12)
        self.assertEqual(order_flow._next_reconnect_delay(30), 60)
        self.assertEqual(order_flow._next_reconnect_delay(60), 60)


    def test_cvd_reconnect_forced_seed_bypasses_success_and_retry_cooldown(self):
        class FakeExecutor:
            def __init__(self):
                self.calls = []

            def submit(self, fn, *args):
                self.calls.append((fn, *args))

        original = order_flow._history_executor
        fake = FakeExecutor()
        order_flow._history_executor = fake
        try:
            with order_flow._lock:
                order_flow._cvd_seeded.add("SOLUSDT")
                order_flow._cvd_seed_attempt_at["SOLUSDT"] = time.monotonic()
            self.assertFalse(order_flow._queue_cvd_seed("SOLUSDT"))
            self.assertTrue(order_flow._queue_cvd_seed("SOLUSDT", force=True))
            self.assertEqual(len(fake.calls), 1)
            self.assertEqual(fake.calls[0][1:], ("SOLUSDT", True))
            self.assertFalse(order_flow._queue_cvd_seed("SOLUSDT", force=True))
        finally:
            with order_flow._lock:
                order_flow._cvd_seed_inflight.clear()
                order_flow._cvd_seeded.clear()
                order_flow._cvd_seed_attempt_at.clear()
            order_flow._history_executor = original

    def test_reseed_merges_closed_bars_and_preserves_newer_live_ticks(self):
        now = int(time.time() * 1000)
        open_ms = now - 120_000
        close_ms = now - 60_000
        candle = [open_ms, "1", "1", "1", "1", "0", close_ms,
                  "1000", 10, "0", "600", "0"]
        self.assertTrue(order_flow._record_agg_trade({
            "s": "SOLUSDT", "T": now - 10_000, "a": 99,
            "p": "2", "q": "3", "m": False,
        }))
        order_flow._merge_cvd_kline_history("SOLUSDT", [candle], now)
        with order_flow._lock:
            rows = list(order_flow._events["SOLUSDT"])
        self.assertIn((close_ms, 200.0), rows)
        self.assertIn((now - 10_000, 6.0), rows)

    def test_footprint_aggregates_aggressor_delta_and_price_levels(self):
        now = int(time.time() * 1000)
        events = [
            {"s": "BTCUSDT", "T": now - 5_000, "a": 101, "p": "100", "q": "2", "m": False},
            {"s": "BTCUSDT", "T": now - 4_000, "a": 102, "p": "100", "q": "1", "m": True},
        ]
        for event in events:
            self.assertTrue(order_flow._record_agg_trade(event))
        snap = order_flow._footprint_snapshot("BTCUSDT", now)
        self.assertEqual(snap["trade_count"], 2)
        self.assertEqual(snap["buy_usdt"], 200.0)
        self.assertEqual(snap["sell_usdt"], 100.0)
        self.assertEqual(snap["delta_usdt"], 100.0)
        self.assertIsNotNone(snap["poc"])
        self.assertEqual(snap["status"], "warming_up")

    def test_footprint_reports_microstructure_diagnostics(self):
        now = int(time.time() * 1000)
        for i in range(30):
            self.assertTrue(order_flow._record_agg_trade({
                "s":"SOLUSDT","T":now-300_000+i*10_000,"a":1000+i,
                "p":str(100+i*0.1),"q":"20","m":bool(i<15)}))
        snap=order_flow._footprint_snapshot("SOLUSDT","5m",now)
        self.assertIn("stacked_buy_imbalance_levels",snap)
        self.assertIn("delta_divergence",snap)
        self.assertIn("absorption_candidate",snap)
        self.assertEqual(snap["window"],"5m")

    def test_footprint_windows_report_warmup_without_full_coverage(self):
        now=int(time.time()*1000)
        order_flow._record_agg_trade({"s":"ADAUSDT","T":now-60_000,"a":1,"p":"1","q":"100","m":False})
        for window in ("5m","15m","1h"):
            snap=order_flow._footprint_snapshot("ADAUSDT",window,now)
            self.assertEqual(snap["status"],"warming_up")
            self.assertEqual(snap["window"],window)

    def test_footprint_expires_old_events_and_is_bounded(self):
        now = int(time.time() * 1000)
        self.assertTrue(order_flow._record_agg_trade({
            "s": "ETHUSDT", "T": now - 16 * 60_000, "a": 1,
            "p": "10", "q": "1", "m": False,
        }))
        snap = order_flow._footprint_snapshot("ETHUSDT", now)
        self.assertEqual(snap["trade_count"], 0)
        self.assertEqual(snap["status"], "warming_up")

    def test_funding_signs_are_normalized(self):
        self.assertEqual(order_flow._sign(0.0001), "+")
        self.assertEqual(order_flow._sign(-0.0001), "-")
        self.assertEqual(order_flow._sign(0), "0")
        self.assertIsNone(order_flow._sign(None))


    def test_aggtrade_stream_uses_current_binance_market_route(self):
        url = order_flow._aggtrade_stream_url(["BTCUSDT", "ETHUSDT"])
        self.assertEqual(
            url,
            "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade",
        )
        self.assertNotIn("fstream.binance.com/stream?", url)


if __name__ == "__main__":
    unittest.main()

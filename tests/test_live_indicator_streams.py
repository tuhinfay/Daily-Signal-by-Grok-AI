import math
import unittest

import pandas as pd

import api


class FakeBinanceClient:
    rate_limited = False

    def __init__(self, frames):
        self.frames = frames

    def fetch_ohlcv(self, symbol, timeframe, limit=120):
        return self.frames[timeframe].copy()


class LiveIndicatorStreamTests(unittest.TestCase):
    def setUp(self):
        self.saved = {
            "_trades": api._trades,
            "_cache": api._cache,
            "_trade_indicator_frames": api._trade_indicator_frames,
            "_trade_indicator_ws_calc_at": api._trade_indicator_ws_calc_at,
            "_trade_indicator_ws_last_at": api._trade_indicator_ws_last_at,
            "_trade_indicator_binance_last_at": api._trade_indicator_binance_last_at,
            "_trade_indicator_refresh_at": api._trade_indicator_refresh_at,
            "_trade_indicator_rest_candle_at": api._trade_indicator_rest_candle_at,
            "_market_structure_cache": api._market_structure_cache,
            "_daily_market_context_cache": api._daily_market_context_cache,
        }
        self.original_save_trade = api.db.save_trade
        api._trades = {}
        api._cache = dict(api._cache)
        api._cache["signals"] = []
        api._trade_indicator_frames = {}
        api._trade_indicator_ws_calc_at = {}
        api._trade_indicator_ws_last_at = {}
        api._trade_indicator_binance_last_at = {}
        api._trade_indicator_refresh_at = {}
        api._trade_indicator_rest_candle_at = {}
        api._market_structure_cache = {}
        api._daily_market_context_cache = {}
        api.db.save_trade = lambda *args, **kwargs: None

        end = pd.Timestamp.utcnow().tz_localize(None).floor("min")
        self.frames = {}
        self.deltas = {"5m": "5min", "15m": "15min", "1h": "1h", "4h": "4h", "1d": "1D"}
        for timeframe, frequency in self.deltas.items():
            index = pd.date_range(end=end, periods=100, freq=frequency)
            close = [100.0 + i * 0.08 + math.sin(i / 4.0) * 0.35 for i in range(100)]
            self.frames[timeframe] = pd.DataFrame({
                "open": [value - 0.03 for value in close],
                "high": [value + 0.45 for value in close],
                "low": [value - 0.42 for value in close],
                "close": close,
                "volume": [1000.0 + i for i in range(100)],
            }, index=index)
        self.position = {
            "id": "trade-1", "symbol": "BTCUSDT", "side": "LONG",
            "status": "OPEN", "trade_style": "scalp", "entry_timeframe": "5m",
        }
        self.signal = {
            "symbol": "BTCUSDT", "side": "LONG", "trade_style": "scalp",
            "styles": ["scalp"], "entry_timeframe": "5m",
        }

    def tearDown(self):
        for name, value in self.saved.items():
            setattr(api, name, value)
        api.db.save_trade = self.original_save_trade

    def _candle(self, timeframe, closed=False):
        frame = self.frames[timeframe]
        candle_time = frame.index[-1] + pd.Timedelta(self.deltas[timeframe])
        last = float(frame["close"].iloc[-1])
        return {
            "t": int(candle_time.timestamp() * 1000),
            "o": last, "h": last + 0.5, "l": last - 0.4,
            "c": last + 0.15, "v": 1500.0, "x": closed,
        }

    def test_binance_stream_updates_adx_di_rsi_and_atr_for_signal_and_trade(self):
        api._trades = {"trade-1": self.position}
        api._cache["signals"] = [self.signal]
        api._trade_indicator_frames = {
            "BTCUSDT": {tf: frame.copy() for tf, frame in self.frames.items()}
        }

        api._apply_trade_indicator_kline("BTCUSDT", "1h", self._candle("1h"), source="BINANCE")
        api._apply_trade_indicator_kline("BTCUSDT", "15m", self._candle("15m"), source="BINANCE")
        api._apply_trade_indicator_kline("BTCUSDT", "5m", self._candle("5m", closed=True), source="BINANCE")

        for field in ("signal_adx", "signal_di_plus", "signal_di_minus", "signal_rsi", "signal_atr"):
            self.assertIsNotNone(self.position.get(field), field)
        for field in ("adx", "di_plus", "di_minus", "rsi", "atr"):
            self.assertIsNotNone(self.signal.get(field), field)
        self.assertEqual(self.signal.get("indicator_source"), "WEBSOCKET")
        self.assertIn(("BTCUSDT", "5m"), api._trade_indicator_binance_last_at)

    def test_rest_candle_fallback_updates_signal_indicators_without_open_trade(self):
        api._cache["signals"] = [self.signal]
        api._trade_indicator_refresh_at = {}
        client = FakeBinanceClient(self.frames)

        api._refresh_open_trade_indicators(client, "BTCUSDT", [])

        for field in ("adx", "di_plus", "di_minus", "rsi", "atr"):
            self.assertIsNotNone(self.signal.get(field), field)
        self.assertEqual(self.signal.get("indicator_source"), "REST_CANDLE_CLOSE")
        self.assertEqual(self.signal.get("indicator_exchange"), "BINANCE_FUTURES")
        self.assertTrue(self.signal.get("indicator_updated_at"))

    def test_bybit_backup_never_confirms_or_masks_binance_candle_close_fallback(self):
        api._cache["signals"] = [self.signal]
        api._trade_indicator_frames = {
            "BTCUSDT": {tf: frame.copy() for tf, frame in self.frames.items()}
        }
        saved = []
        api.db.save_trade = lambda trade: saved.append(trade)

        api._apply_trade_indicator_kline(
            "BTCUSDT", "5m", self._candle("5m", closed=True), source="BYBIT"
        )

        self.assertEqual(saved, [])
        self.assertNotIn(("BTCUSDT", "5m"), api._trade_indicator_binance_last_at)
        self.assertNotIn(("BTCUSDT", "5m"), api._trade_indicator_ws_last_at)
        self.assertEqual(self.signal.get("indicator_source"), "WEBSOCKET_BACKUP")

        client = FakeBinanceClient(self.frames)
        api._refresh_open_trade_indicators(client, "BTCUSDT", [])

        for field in ("adx", "di_plus", "di_minus", "rsi", "atr"):
            self.assertIsNotNone(self.signal.get(field), field)
        self.assertEqual(self.signal.get("indicator_source"), "REST_CANDLE_CLOSE")
        self.assertEqual(self.signal.get("indicator_exchange"), "BINANCE_FUTURES")

    def test_swing_adx_and_rsi_share_the_same_rest_close_without_skipping_either(self):
        swing_signal = {
            "symbol": "BTCUSDT", "side": "LONG", "trade_style": "swing",
            "styles": ["swing"], "entry_timeframe": "1h",
        }
        api._cache["signals"] = [swing_signal]
        client = FakeBinanceClient(self.frames)

        api._refresh_open_trade_indicators(client, "BTCUSDT", [])

        for field in ("adx", "di_plus", "di_minus", "rsi", "atr"):
            self.assertIsNotNone(swing_signal.get(field), field)

    def test_rest_fallback_with_fresh_binance_websocket_does_not_crash_management_atr(self):
        import time
        api._trades = {"trade-1": self.position}
        self.position["timeframe_trends"] = {}
        api._trade_indicator_binance_last_at = {
            ("BTCUSDT", tf): time.monotonic()
            for tf in ("1h", "15m", "5m")
        }
        client = FakeBinanceClient(self.frames)

        # Fresh WS frames suppress REST indicator writes; management ATR still
        # needs a timeframe even when no REST indicator field changed.
        api._refresh_open_trade_indicators(client, "BTCUSDT", [self.position])

        self.assertEqual(self.position.get("management_indicator_timeframe"), "15m")
        self.assertIsNotNone(self.position.get("management_atr"))


    def test_signal_stream_subscription_includes_daily_atr_timeframe(self):
        api._cache["signals"] = [self.signal]
        streams = api._active_trade_indicator_streams()
        for timeframe in ("5m", "15m", "1h", "4h", "1d"):
            self.assertIn("btcusdt@kline_" + timeframe, streams)


if __name__ == "__main__":
    unittest.main()

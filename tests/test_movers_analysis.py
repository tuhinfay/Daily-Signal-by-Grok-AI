from scanner.movers_analysis import analyze_daily_history


def _rows(count=25, start=100.0, step=1.0):
    rows = []
    for i in range(count):
        close = start + i * step
        rows.append([i * 86400000, close - 0.5, close + 1, close - 1, close, 1000])
    return rows


def test_daily_history_returns_all_requested_horizons_and_range():
    result = analyze_daily_history(_rows(), 126.0)
    assert result["available"] is True
    for key in ("1d_pct", "2d_pct", "3d_pct", "4d_pct", "7d_pct"):
        assert result[key] is not None
    assert result["high_7d"] >= result["low_7d"]
    assert result["range_position_pct"] is not None
    assert result["candle_timezone"].startswith("UTC+6")


def test_insufficient_history_is_explicit_not_fabricated():
    result = analyze_daily_history(_rows(8), 110.0)
    assert result["available"] is False
    assert result["reason"]


def test_abnormal_breakout_is_flagged():
    result = analyze_daily_history(_rows(), 150.0)
    assert result["abnormal_move"] is True
    assert result["range_status"] == "Above 7D high"


def test_mover_batch_selects_requested_page_from_both_sides_and_deduplicates():
    from scanner.movers_analysis import select_mover_batch

    gainers = [{"symbol": f"G{i}USDT"} for i in range(30)]
    losers = [{"symbol": f"L{i}USDT"} for i in range(30)]
    losers[0] = {"symbol": "G20USDT"}
    assert select_mover_batch(gainers, losers, offset=0, limit=20) == (
        ["G0USDT", "G20USDT"] +
        [symbol for i in range(1, 20) for symbol in (f"G{i}USDT", f"L{i}USDT")]
    )
    assert select_mover_batch(gainers, losers, offset=20, limit=20) == [
        symbol for i in range(10) for symbol in (f"G{i + 20}USDT", f"L{i + 20}USDT")
    ]


def test_mover_batch_limits_large_requests_and_handles_missing_symbols():
    from scanner.movers_analysis import select_mover_batch

    assert select_mover_batch([{}, {"symbol": " btcusdt "}], [], limit=5000) == ["BTCUSDT"]



def test_daily_history_exposes_display_only_atr_adx_and_directional_indicators():
    result = analyze_daily_history(_rows(40), 141.0)
    assert result["available"] is True
    assert result["atr14"] is not None and result["atr14"] > 0
    assert result["atr14_pct"] is not None
    assert result["adx14"] is not None
    assert result["di_plus14"] is not None
    assert result["di_minus14"] is not None


def test_independent_movers_signal_scan_is_separate_and_processes_a_small_batch(monkeypatch):
    import pandas as pd
    from unittest.mock import patch
    import api

    class FakeClient:
        rate_limited = False

        def __init__(self):
            self.top_n_requests = []

        def get_movers(self, top_n=100, min_volume=0):
            self.top_n_requests.append(top_n)
            return {
                "gainers": [
                    {"symbol": f"G{i}USDT", "change": 5 - i, "volume": 50_000_000, "price": 100}
                    for i in range(5)
                ] + [{"symbol": "NOVOLUMEUSDT", "change": 99, "volume": 0, "price": 1}],
                "losers": [
                    {"symbol": f"L{i}USDT", "change": -5 + i, "volume": 50_000_000, "price": 100}
                    for i in range(5)
                ],
            }

        def fetch_ohlcv(self, symbol, timeframe="15m", limit=120):
            return pd.DataFrame({
                "open": [100.0] * 40, "high": [102.0] * 40,
                "low": [98.0] * 40, "close": [100.0] * 40,
                "volume": [1000.0] * 40,
            })

        def get_current_price(self, symbol):
            return 100.0

    class FakeEngine:
        def analyze_pair(self, symbol, data, volume_24h=0, style="day"):
            return {
                "symbol": symbol, "side": "LONG", "score": 80,
                "entry": 100.0, "stop_loss": 95.0, "tp1": 110.0, "tp2": 120.0,
                "rr": 2.0, "setup": "Test setup", "reasons": [],
                "bias_1d": "bull", "bias_4h": "bull",
            }

    fake_client = FakeClient()
    original_state = dict(api._movers_signal_state)
    original_cache = dict(api._cache)
    try:
        api._movers_signal_state.update({
            "enabled": True, "scanning": False, "signals": [], "last_error": None,
            "last_batch_symbols": [], "last_batch_signal_count": 0,
            "candidate_count": 0, "processed_batches": 0, "batch_offset": 0,
            "next_scan_at": 0.0,
        })
        api._cache["signals"] = [{"symbol": "MAINUSDT", "side": "SHORT"}]
        api._cache["gainers"] = []
        api._cache["losers"] = []
        api._cache["movers_updated_at"] = 0.0
        with patch.object(api, "BinanceClient", return_value=fake_client), \
             patch.object(api, "SignalEngine", return_value=FakeEngine()), \
             patch.object(api.config, "V5_ENABLED", False), \
             patch.object(api.config, "MIN_SCORE", 50):
            assert api.run_movers_signal_scan(force=True) is True

        assert api._movers_signal_state["last_batch_symbols"] == [
            "G0USDT", "L0USDT", "G1USDT", "L1USDT"
        ]
        assert len(api._movers_signal_state["signals"]) == 12
        assert all(item["signal_source"] == "TOP_GAINER_LOSER"
                   for item in api._movers_signal_state["signals"])
        assert api._cache["signals"] == [{"symbol": "MAINUSDT", "side": "SHORT"}]

        assert api._movers_signal_state["enabled"] is True
        assert api._movers_signal_state["processed_batches"] == 1
        assert api._movers_signal_state["candidate_count"] == 10
        assert fake_client.top_n_requests == [1000]

        # A second scheduled batch advances independently on both ranking lists.
        assert api.run_movers_signal_scan(force=True) is True
        assert api._movers_signal_state["last_batch_symbols"] == [
            "G2USDT", "L2USDT", "G3USDT", "L3USDT"
        ]
        assert api._movers_signal_state["processed_batches"] == 2
        assert api._cache["signals"] == [{"symbol": "MAINUSDT", "side": "SHORT"}]

    finally:
        api._movers_signal_state.clear()
        api._movers_signal_state.update(original_state)
        api._cache.clear()
        api._cache.update(original_cache)


def test_independent_movers_signal_scan_stays_off_by_default():
    import api
    assert api._movers_signal_state["enabled"] is False


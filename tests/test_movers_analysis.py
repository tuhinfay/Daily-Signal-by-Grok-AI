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

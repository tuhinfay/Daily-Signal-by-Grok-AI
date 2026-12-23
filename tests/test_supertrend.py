import numpy as np
import pandas as pd

from scanner.indicators import add_indicators, calculate_supertrend


def _candles(count=80):
    close = np.linspace(100, 140, count)
    return pd.DataFrame({
        "open": close - 0.2,
        "high": close + 1.0,
        "low": close - 1.0,
        "close": close,
        "volume": np.full(count, 1000.0),
    })


def test_supertrend_returns_finite_line_and_bullish_direction_on_rising_market():
    frame = _candles()
    line, direction = calculate_supertrend(frame)
    assert line.notna().any()
    assert direction.iloc[-1] == 1
    assert np.isfinite(line.iloc[-1])


def test_add_indicators_exposes_supertrend_columns():
    result = add_indicators(_candles())
    assert "supertrend" in result.columns
    assert "supertrend_direction" in result.columns
    assert result["supertrend_direction"].iloc[-1] in (-1, 1)


def test_supertrend_does_not_use_future_candles():
    frame = _candles()
    full_line, full_direction = calculate_supertrend(frame)
    partial_line, partial_direction = calculate_supertrend(frame.iloc[:60])
    assert full_line.iloc[59] == partial_line.iloc[-1]
    assert full_direction.iloc[59] == partial_direction.iloc[-1]

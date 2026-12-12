"""Historical daily-candle analytics for the on-demand Movers advanced view.

Binance USD-M 1d candles open at 00:00 UTC, which is 06:00 Bangladesh time.
The caller must pass completed candles only; the current live price is evaluated
against their closes/highs/lows.
"""
from __future__ import annotations

import math
import pandas as pd
from ta.trend import ADXIndicator
from typing import Any, Dict, Iterable, List, Optional


def _pct(current: float, reference: float) -> Optional[float]:
    if current <= 0 or reference <= 0:
        return None
    return round((current / reference - 1.0) * 100.0, 2)


def _rsi(closes: List[float], period: int = 14) -> Optional[float]:
    if len(closes) <= period:
        return None
    gains, losses = [], []
    for previous, current in zip(closes[-period-1:-1], closes[-period:]):
        delta = current - previous
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))
    avg_gain, avg_loss = sum(gains) / period, sum(losses) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    return round(100.0 - (100.0 / (1.0 + avg_gain / avg_loss)), 1)


def analyze_daily_history(rows: Iterable[Iterable[Any]], current_price: float) -> Dict[str, Any]:
    """Summarize 1/2/3/4/7-day returns, range, volatility and reversal clues."""
    candles = []
    for row in rows or []:
        try:
            _, op, high, low, close, volume = row[:6]
            values = [float(op), float(high), float(low), float(close), float(volume or 0)]
            if all(math.isfinite(v) for v in values) and min(values[:4]) > 0:
                candles.append(values)
        except (TypeError, ValueError, IndexError):
            continue
    price = float(current_price or 0)
    if not math.isfinite(price) or price <= 0 or len(candles) < 15:
        return {"available": False, "reason": "Insufficient completed daily candles"}

    # Data passed by API excludes the still-forming daily candle.
    closes = [c[3] for c in candles]
    highs, lows = [c[1] for c in candles], [c[2] for c in candles]
    changes = {}
    for days in (1, 2, 3, 4, 7):
        changes[f"{days}d_pct"] = _pct(price, closes[-days])

    recent7_high, recent7_low = max(highs[-7:]), min(lows[-7:])
    recent20_high, recent20_low = max(highs[-20:]), min(lows[-20:])
    range20 = ((recent20_high / recent20_low) - 1.0) * 100.0 if recent20_low else None
    range_position = ((price - recent20_low) / (recent20_high - recent20_low) * 100.0) if recent20_high > recent20_low else None

    true_ranges = []
    for i in range(1, len(candles)):
        _, high, low, close, _ = candles[i]
        previous_close = closes[i - 1]
        true_ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))
    atr14 = sum(true_ranges[-14:]) / min(14, len(true_ranges)) if true_ranges else 0
    atr_pct = round(atr14 / price * 100.0, 2) if price else None
    rsi14 = _rsi(closes, 14)
    adx14 = di_plus14 = di_minus14 = None
    try:
        adx_indicator = ADXIndicator(
            high=pd.Series(highs, dtype=float),
            low=pd.Series(lows, dtype=float),
            close=pd.Series(closes, dtype=float),
            window=14,
        )
        def _latest_finite(series):
            value = float(series.iloc[-1])
            return round(value, 1) if math.isfinite(value) else None
        adx14 = _latest_finite(adx_indicator.adx())
        di_plus14 = _latest_finite(adx_indicator.adx_pos())
        di_minus14 = _latest_finite(adx_indicator.adx_neg())
    except (TypeError, ValueError, IndexError, ZeroDivisionError):
        pass

    last = candles[-1]
    previous = candles[-2]
    last_body = last[3] - last[0]
    previous_body = previous[3] - previous[0]
    last_range = max(last[1] - last[2], 1e-12)
    upper_wick = last[1] - max(last[0], last[3])
    lower_wick = min(last[0], last[3]) - last[2]
    reversal = "No clear reversal clue"
    reversal_score = 0
    if rsi14 is not None and rsi14 >= 72 and last_body < 0 and upper_wick / last_range >= 0.35:
        reversal, reversal_score = "Bearish reversal risk", 2
    elif rsi14 is not None and rsi14 <= 28 and last_body > 0 and lower_wick / last_range >= 0.35:
        reversal, reversal_score = "Bullish reversal risk", 2
    elif previous_body > 0 and last_body < 0 and abs(last_body) >= abs(previous_body) * 0.6:
        reversal, reversal_score = "Upside momentum weakening", 1
    elif previous_body < 0 and last_body > 0 and abs(last_body) >= abs(previous_body) * 0.6:
        reversal, reversal_score = "Downside momentum weakening", 1

    change1 = changes["1d_pct"]
    change3 = changes["3d_pct"]
    momentum = "Neutral"
    if change1 is not None and change3 is not None:
        if change1 > 0 and change3 > 0 and change1 >= change3 / 3:
            momentum = "Bullish · strengthening"
        elif change1 > 0 and change3 > 0:
            momentum = "Bullish · slowing"
        elif change1 < 0 and change3 < 0 and abs(change1) >= abs(change3) / 3:
            momentum = "Bearish · strengthening"
        elif change1 < 0 and change3 < 0:
            momentum = "Bearish · slowing"

    outside = "Within 7D range"
    abnormal = False
    if price > recent7_high:
        outside, abnormal = "Above 7D high", True
    elif price < recent7_low:
        outside, abnormal = "Below 7D low", True
    elif atr_pct and abs(changes["1d_pct"] or 0) >= max(2.0, atr_pct * 2.5):
        outside, abnormal = "Abnormal daily move", True

    # Conditional 7-day watch plan, separate from Movers ranking and Signals.
    # This is a scenario to monitor, not an automatic entry or a forecast.
    plan_side, plan_reason = "WAIT", "Direction is unclear; wait for confirmation"
    plan_entry_low = plan_entry_high = plan_stop = plan_target_1 = plan_target_2 = None
    if atr14 > 0 and change1 is not None and change3 is not None:
        if momentum == "Bullish · strengthening" and (rsi14 or 50) < 68 and (range_position or 50) < 82:
            plan_side = "LONG"
            plan_entry_low, plan_entry_high = price - atr14 * 0.35, price + atr14 * 0.05
            plan_stop = plan_entry_low - atr14 * 1.2
            plan_target_1, plan_target_2 = price + atr14 * 1.5, price + atr14 * 2.5
            plan_reason = "Momentum is bullish; wait for a confirmed pullback into the entry zone"
        elif momentum == "Bearish · strengthening" and (rsi14 or 50) > 32 and (range_position or 50) > 18:
            plan_side = "SHORT"
            plan_entry_low, plan_entry_high = price - atr14 * 0.05, price + atr14 * 0.35
            plan_stop = plan_entry_high + atr14 * 1.2
            plan_target_1, plan_target_2 = price - atr14 * 1.5, price - atr14 * 2.5

    return {
        "available": True, **changes,
        "plan_side": plan_side, "plan_reason": plan_reason,
        "plan_entry_low": round(plan_entry_low, 10) if plan_entry_low and plan_entry_low > 0 else None,
        "plan_entry_high": round(plan_entry_high, 10) if plan_entry_high and plan_entry_high > 0 else None,
        "plan_stop": round(plan_stop, 10) if plan_stop and plan_stop > 0 else None,
        "plan_target_1": round(plan_target_1, 10) if plan_target_1 and plan_target_1 > 0 else None,
        "plan_target_2": round(plan_target_2, 10) if plan_target_2 and plan_target_2 > 0 else None,
        "high_7d": round(recent7_high, 10), "low_7d": round(recent7_low, 10),
        "high_20d": round(recent20_high, 10), "low_20d": round(recent20_low, 10),
        "range_20d_pct": round(range20, 2) if range20 is not None else None,
        "range_position_pct": round(max(0.0, min(100.0, range_position)), 1) if range_position is not None else None,
        "atr14": round(atr14, 10) if atr14 > 0 else None,
        "atr14_pct": atr_pct, "rsi14": rsi14,
        "adx14": adx14, "di_plus14": di_plus14, "di_minus14": di_minus14,
        "momentum": momentum,
        "reversal": reversal, "reversal_score": reversal_score,
        "range_status": outside, "abnormal_move": abnormal,
        "candle_timezone": "UTC+6 (Bangladesh 06:00 daily boundary)",
        "history_days": len(candles),
    }


def select_mover_batch(gainers: Iterable[Dict[str, Any]], losers: Iterable[Dict[str, Any]],
                       offset: int = 0, limit: int = 20) -> List[str]:
    """Select a stable, bounded page from both Movers lists without duplicate symbols."""
    start = max(0, int(offset))
    size = max(1, min(1000, int(limit)))
    gain_page = list(gainers or [])[start:start + size]
    loss_page = list(losers or [])[start:start + size]
    # Interleave both sides so each background batch can populate gainers and
    # losers together instead of leaving one entire side waiting behind the other.
    selected = []
    for index in range(max(len(gain_page), len(loss_page))):
        if index < len(gain_page): selected.append(gain_page[index])
        if index < len(loss_page): selected.append(loss_page[index])
    symbols = []
    seen = set()
    for row in selected:
        symbol = str((row or {}).get("symbol") or "").strip().upper()
        if symbol and symbol not in seen:
            seen.add(symbol)
            symbols.append(symbol)
    return symbols

"""V5 evidence extraction and final qualification for completed USDT-M candles."""
from __future__ import annotations

from typing import Dict, Optional
import math

from .indicators import add_indicators, get_latest
from .market_regime import classify_regime
from .scoring import score_candidate, qualify_candidate
from .data_validator import is_fresh
from .market_structure import analyze_structure
import config


def _num(row, key, default=None):
    try:
        value = float(row.get(key))
        return value if math.isfinite(value) else default
    except (TypeError, ValueError, AttributeError):
        return default


def _frame_row(data, timeframe):
    frame = data.get(timeframe)
    if frame is None or len(frame) < 50:
        return {}
    try:
        return get_latest(add_indicators(frame))
    except (KeyError, ValueError, TypeError):
        return {}


def _supertrend_alignment(four_h: Dict, fifteen: Dict, side: str) -> float:
    """Average directional Supertrend agreement across 4H structure and 15M entry."""
    expected = 1 if str(side).upper() == "LONG" else -1
    directions = (_num(four_h, "supertrend_direction"), _num(fifteen, "supertrend_direction"))
    # Missing timeframe evidence earns no credit; it is never assumed neutral/aligned.
    return sum(1.0 for value in directions if value is not None and (1 if value > 0 else -1 if value < 0 else 0) == expected) / 2.0



def validate_v5_frames(data: Dict) -> bool:
    """Require all V5 timeframes to be recent timestamped frames from the closed-candle client."""
    intervals = {"1d": 86400, "4h": 14400, "1h": 3600, "15m": 900}
    from .data_validator import has_consistent_intervals
    for timeframe, seconds in intervals.items():
        frame = data.get(timeframe)
        if (frame is None or len(frame) < 50
                or not is_fresh(frame, seconds * 2)
                or not has_consistent_intervals(frame, seconds, lookback=100)):
            return False
    return True


def build_v5_evidence(data: Dict, side: str, bias_1d: str, bias_4h: str,
                      rr: float, volume_24h: float = 0) -> Dict[str, float]:
    """Create six independent, bounded evidence values (0..1); unavailable data gets no credit."""
    daily = _frame_row(data, "1d")
    four_h = _frame_row(data, "4h")
    one_h = _frame_row(data, "1h")
    fifteen = _frame_row(data, "15m")
    one_h_frame = data.get("1h")
    price_change_1h_pct = None
    try:
        if one_h_frame is not None and len(one_h_frame) >= 2:
            previous_close = float(one_h_frame["close"].iloc[-2])
            current_close = float(one_h_frame["close"].iloc[-1])
            if previous_close > 0 and math.isfinite(previous_close) and math.isfinite(current_close):
                price_change_1h_pct = (current_close / previous_close - 1.0) * 100.0
    except (TypeError, ValueError, KeyError, IndexError, OverflowError):
        price_change_1h_pct = None
    direction = str(side).upper()
    regime = classify_regime(daily)
    aligned_1d = (direction == "LONG" and bias_1d == "bull") or (direction == "SHORT" and bias_1d == "bear")
    aligned_4h = (direction == "LONG" and bias_4h == "bull") or (direction == "SHORT" and bias_4h == "bear")
    htf = (int(aligned_1d) + int(aligned_4h)) / 2.0

    regime_match = (regime["bias"] == "bull" and direction == "LONG") or (regime["bias"] == "bear" and direction == "SHORT")
    regime_score = min(1.0, float(regime.get("confidence", 0)) / 70.0) if regime_match else 0.0

    structure_data = analyze_structure(data.get("4h"))
    ema9, ema21 = _num(four_h, "ema9"), _num(four_h, "ema21")
    ema_aligned = None
    if ema9 is not None and ema21 is not None:
        ema_bull = ema9 > ema21
        ema_aligned = ema_bull if direction == "LONG" else not ema_bull
    structure_base = _num(
        structure_data,
        "long_score" if direction == "LONG" else "short_score",
        0.0,
    ) or 0.0
    # Missing EMA values do not silently become bearish; available structure is
    # re-normalized instead of losing or gaining points from a fabricated value.
    structure_score = (0.30 * float(ema_aligned) + 0.70 * structure_base
                       if ema_aligned is not None else structure_base)

    rsi = _num(one_h, "rsi")
    macd = _num(one_h, "macd")
    macd_signal = _num(one_h, "macd_signal")
    momentum_observations = []
    if rsi is not None:
        momentum_observations.append(
            (direction == "LONG" and rsi >= 50) or (direction == "SHORT" and rsi <= 50)
        )
    if macd is not None and macd_signal is not None:
        momentum_observations.append(
            (direction == "LONG" and macd > macd_signal) or
            (direction == "SHORT" and macd < macd_signal)
        )
    momentum_score = (sum(momentum_observations) / len(momentum_observations)
                      if momentum_observations else 0.0)

    vol_ratio = _num(fifteen, "vol_ratio")
    volume_score = min(1.0, max(0.0, (vol_ratio or 0.0) / 1.5)) if vol_ratio is not None else 0.0
    # 24h turnover is liquidity context, not directional futures-flow evidence.
    if volume_24h <= 0:
        volume_score = 0.0

    rr_value = _num({"rr": rr}, "rr", 0) or 0
    atr_pct = _num(fifteen, "atr_pct")
    rr_quality = min(1.0, max(0.0, rr_value / 2.5))
    volatility_quality = (1.0 if atr_pct is not None and 0 < atr_pct <= 3.0
                          else 0.5 if atr_pct is not None and 3.0 < atr_pct <= 5.0
                          else 0.0)
    entry_risk = 0.7 * rr_quality + 0.3 * volatility_quality
    supertrend_score = _supertrend_alignment(four_h, fifteen, direction)

    return {
        "market_regime": regime_score,
        "htf_alignment": htf,
        "market_structure": structure_score,
        "momentum": momentum_score,
        "volume_futures": volume_score,
        "entry_risk": entry_risk,
        "supertrend_alignment": supertrend_score,
        "price_change_1h_pct": price_change_1h_pct,
        "structure_detail": structure_data,
        "regime_detail": regime,
    }


def apply_futures_evidence(evidence: Dict[str, float], side: str,
                           context: Optional[Dict] = None) -> Dict[str, float]:
    """Blend only actually supplied derivatives/order-book observations; missing values earn no credit."""
    result = dict(evidence)
    context = context or {}
    observations = []
    funding = _num(context, "funding_rate")
    oi_change = _num(context, "oi_change_pct")
    imbalance = _num(context, "book_imbalance_pct")
    price_change = _num(context, "price_change_1h_pct", _num(evidence, "price_change_1h_pct"))
    direction = str(side).upper()
    if direction not in ("LONG", "SHORT"):
        return result
    if funding is not None:
        # Funding is a crowding/carry clue, not a directional trigger.
        # Neutral funding is neutral evidence; only a meaningful tail changes the score.
        crowded = (direction == "LONG" and funding >= 0.0005) or (
            direction == "SHORT" and funding <= -0.0005
        )
        favorable = (direction == "LONG" and funding <= -0.0005) or (
            direction == "SHORT" and funding >= 0.0005
        )
        observations.append(0.25 if crowded else 0.65 if favorable else 0.50)
    if oi_change is not None and price_change is not None:
        # Price/OI matrix: rising OI confirms participation only when price moves
        # with the candidate. Falling OI is weaker evidence, not confirmation.
        rising_price = price_change > 0.05
        falling_price = price_change < -0.05
        rising_oi = oi_change > 0.05
        falling_oi = oi_change < -0.05
        if direction == "LONG":
            oi_score = (0.75 if rising_price and rising_oi else
                        0.25 if falling_price and rising_oi else
                        0.60 if rising_price and falling_oi else
                        0.40 if falling_price and falling_oi else 0.50)
        else:
            oi_score = (0.75 if falling_price and rising_oi else
                        0.25 if rising_price and rising_oi else
                        0.60 if falling_price and falling_oi else
                        0.40 if rising_price and falling_oi else 0.50)
        observations.append(oi_score)
    elif oi_change is not None:
        # OI by itself has no directional meaning.
        observations.append(0.50)
    if imbalance is not None:
        # Top-of-book depth is noisy. Ignore a +/-5% neutral band and cap its
        # influence so a thin snapshot cannot dominate the futures evidence.
        directional_imbalance = imbalance if direction == "LONG" else -imbalance
        if directional_imbalance >= 15.0:
            book_score = 0.75
        elif directional_imbalance >= 5.0:
            book_score = 0.60
        elif directional_imbalance > -5.0:
            book_score = 0.50
        elif directional_imbalance > -15.0:
            book_score = 0.40
        else:
            book_score = 0.25
        observations.append(book_score)
    cvd = context.get("cvd") if isinstance(context.get("cvd"), dict) else {}
    footprint_context = context.get("footprint") if isinstance(context.get("footprint"), dict) else {}
    style = str(context.get("style") or "day").lower()
    flow_window = {"scalp": "5m", "day": "15m", "swing": "1h", "hybrid": "15m"}.get(style, "15m")
    footprint = footprint_context.get(flow_window) if isinstance(footprint_context.get(flow_window), dict) else footprint_context
    flow_observations = []
    cvd_values = cvd.get("values_usdt") if isinstance(cvd.get("values_usdt"), dict) else {}
    cvd_value = _num(cvd_values, flow_window)
    cvd_fresh = not cvd.get("stale") and cvd.get("age_seconds") is not None and cvd.get("age_seconds") <= 30
    if cvd_value is not None and cvd_fresh:
        flow_observations.append(0.72 if ((direction == "LONG" and cvd_value > 0)
                                          or (direction == "SHORT" and cvd_value < 0))
                                 else 0.28 if cvd_value != 0 else 0.50)
    footprint_ready = (footprint.get("status") == "ready"
                       and footprint.get("age_seconds") is not None
                       and footprint.get("age_seconds") <= 30
                       and int(footprint.get("trade_count") or 0) >= 20)
    footprint_delta = _num(footprint, "delta_usdt")
    if footprint_ready and footprint_delta is not None:
        aligned = (direction == "LONG" and footprint_delta > 0) or (
            direction == "SHORT" and footprint_delta < 0)
        opposed = (direction == "LONG" and footprint_delta < 0) or (
            direction == "SHORT" and footprint_delta > 0)
        flow_score = 0.72 if aligned else 0.28 if opposed else 0.50
        if direction == "LONG" and footprint.get("stacked_buy_imbalance_levels", 0) >= 2:
            flow_score = min(0.82, flow_score + 0.06)
        elif direction == "SHORT" and footprint.get("stacked_sell_imbalance_levels", 0) >= 2:
            flow_score = min(0.82, flow_score + 0.06)
        if ((direction == "LONG" and footprint.get("delta_divergence") == "bearish")
                or (direction == "SHORT" and footprint.get("delta_divergence") == "bullish")):
            flow_score = min(flow_score, 0.25)
        flow_observations.append(flow_score)
    if flow_observations:
        observations.append(sum(flow_observations) / len(flow_observations))
    if observations:
        base_volume = _num(result, "volume_futures", 0.0)
        base_volume = min(1.0, max(0.0, base_volume if base_volume is not None else 0.0))
        result["volume_futures"] = 0.5 * base_volume + 0.5 * (sum(observations) / len(observations))
    return result




def reward_risk_at_price(side: str, entry: float, stop_loss: float, take_profit: float) -> float:
    """Recalculate TP1 reward/risk at the current mark reference, not the stale candle close."""
    try:
        entry, stop_loss, take_profit = float(entry), float(stop_loss), float(take_profit)
        risk = abs(entry-stop_loss)
        reward = (take_profit-entry) if str(side).upper() == "LONG" else (entry-take_profit)
        if risk <= 0 or reward <= 0:
            return 0.0
        return reward/risk
    except (TypeError, ValueError):
        return 0.0


def validate_mark_price(entry: float, mark_price: Optional[float], atr: float,
                        max_deviation_atr: float = 0.5) -> tuple[bool, str, Optional[float]]:
    """Reject stale entry plans when a genuine futures mark price is unavailable or too far away."""
    try:
        entry, atr = float(entry), float(atr)
        mark = float(mark_price)
        if not all(math.isfinite(x) and x > 0 for x in (entry, atr, mark)):
            return False, "MARK_PRICE_UNAVAILABLE", None
        deviation = abs(mark-entry)/atr
        if deviation > max_deviation_atr:
            return False, "MARK_PRICE_DEVIATION_TOO_LARGE", deviation
        return True, "MARK_PRICE_CONFIRMED", deviation
    except (TypeError, ValueError):
        return False, "MARK_PRICE_UNAVAILABLE", None


def finalize_v5(evidence: Dict[str, float], *, rr: float, spread_pct: Optional[float],
                data_valid: bool, candle_closed: bool, mark_price: Optional[float] = None,
                entry: Optional[float] = None, atr: Optional[float] = None,
                require_mark_price: bool = False):
    """Fail closed if spread is unavailable; never let score override execution-quality filters."""
    scored = score_candidate(evidence)
    if spread_pct is None:
        return scored, False, "SPREAD_UNAVAILABLE"
    if require_mark_price:
        valid_mark, mark_reason, _ = validate_mark_price(entry, mark_price, atr)
        if not valid_mark:
            return scored, False, mark_reason
    ok, reason = qualify_candidate(
        scored, rr=rr, data_valid=data_valid, candle_closed=candle_closed,
        spread_pct=spread_pct, min_score=75, min_rr=2.0, max_spread_pct=0.10,
    )
    return scored, ok, reason


def qualify_v5_signal(signal: Dict, derivatives: Optional[Dict] = None):
    """Shared final pipeline used by scanner and manual analysis; returns (copy, accepted, reason)."""
    result = dict(signal or {})
    derivatives = derivatives or {}
    raw_evidence = result.get("v5_evidence") or {}
    regime_detail = raw_evidence.get("regime_detail") or {}
    regime_name = str(regime_detail.get("regime") or "UNKNOWN").upper()
    try:
        quote_volume = float(result.get("volume_24h") or 0)
    except (TypeError, ValueError):
        quote_volume = 0.0
    if not math.isfinite(quote_volume) or quote_volume < config.MIN_VOLUME_USDT:
        return result, False, "INSUFFICIENT_24H_QUOTE_VOLUME"
    if regime_name == "UNKNOWN":
        return result, False, "REGIME_UNAVAILABLE"
    if regime_name == "HIGH_VOLATILITY":
        return result, False, "HIGH_VOLATILITY_REGIME"
    evidence = apply_futures_evidence(
        raw_evidence, result.get("side"),
        {
            "funding_rate": derivatives.get("funding_rate", result.get("funding_rate")),
            "oi_change_pct": derivatives.get("oi_change_pct", result.get("oi_change_1h_pct")),
            "price_change_1h_pct": raw_evidence.get("price_change_1h_pct"),
            "book_imbalance_pct": derivatives.get("book_imbalance_pct", result.get("orderbook_imbalance_pct")),
            "cvd": derivatives.get("cvd"),
            "footprint": derivatives.get("footprint"),
            "style": derivatives.get("style") or ("hybrid" if "hybrid" in (result.get("styles") or []) else result.get("trade_style") or result.get("style") or "day"),
        },
    )
    mark = derivatives.get("mark_price", result.get("mark_price"))
    actual_rr = reward_risk_at_price(
        result.get("side"), mark, result.get("stop_loss"), result.get("tp1")
    )
    final_args = {
        "rr": actual_rr, "spread_pct": derivatives.get("spread_pct", result.get("spread_pct")),
        "data_valid": bool(result.get("v5_data_valid") and result.get("v5_evidence")),
        "candle_closed": True, "mark_price": mark, "entry": result.get("entry"),
        "atr": result.get("atr"), "require_mark_price": True,
    }
    baseline_scored, baseline_accepted, baseline_reason = finalize_v5(raw_evidence, **final_args)
    scored, accepted, reason = finalize_v5(evidence, **final_args)
    result.update({
        "rr": round(actual_rr, 2), "mark_price": mark,
        "market_price": mark or result.get("market_price"),
        "score": scored["score"], "quality": scored["grade"],
        "v5_score_breakdown": scored["breakdown"], "v5_qualification": reason,
        "v5_structure": (result.get("v5_evidence") or {}).get("structure_detail"),
        "v5_flow_evidence": {"cvd": derivatives.get("cvd"), "footprint": derivatives.get("footprint")},
        "v5_shadow_comparison": {
            "baseline_score": baseline_scored.get("score"),
            "enhanced_score": scored.get("score"),
            "score_delta": int(scored.get("score", 0)) - int(baseline_scored.get("score", 0)),
            "baseline_accepted": bool(baseline_accepted),
            "enhanced_accepted": bool(accepted),
            "baseline_reason": baseline_reason,
            "enhanced_reason": reason,
        },
    })
    return result, accepted, reason


def apply_recent_market_context(signal, snapshot, age_seconds, max_age_seconds=60.0):
    """Fill missing V5 market fields from a recently refreshed market snapshot.

    Stale or incomplete snapshots are never used to qualify a signal.
    Returns the number of fields copied into ``signal``.
    """
    if not isinstance(signal, dict) or not isinstance(snapshot, dict):
        return 0
    try:
        age = float(age_seconds)
        max_age = float(max_age_seconds)
    except (TypeError, ValueError):
        return 0
    if age < 0 or age > max_age:
        return 0
    fields = {
        "spread_pct": "spread_pct",
        "mark_price": "mark_price",
        "funding_rate": "funding_rate",
        "oi_change_1h_pct": "oi_change_1h_pct",
        "orderbook_imbalance_pct": "book_imbalance_pct",
    }
    copied = 0
    for target, source in fields.items():
        if signal.get(target) is None and snapshot.get(source) is not None:
            signal[target] = snapshot[source]
            copied += 1
    return copied

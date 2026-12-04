"""Optional adaptive stop calculations for open positions.

All candidate stops are monotonic: they may tighten risk, never widen it.
This module is deliberately side-effect free; the caller verifies exchange updates.
"""
from __future__ import annotations


def adaptive_stop_candidate(*, side: str, entry: float, price: float,
                            current_stop: float | None, atr: float | None,
                            supertrend: float | None, supertrend_direction: int,
                            mode: str, atr_multiplier: float = 2.0,
                            activation_pct: float = 0.8) -> float | None:
    side = str(side or "").upper()
    mode = str(mode or "off").lower()
    if side not in ("LONG", "SHORT") or mode not in ("off", "atr", "supertrend", "combined"):
        return None
    entry, price = float(entry or 0), float(price or 0)
    if entry <= 0 or price <= 0:
        return None
    gain_pct = (price / entry - 1) * 100 if side == "LONG" else (entry / price - 1) * 100
    if gain_pct < max(0.0, float(activation_pct or 0)):
        return None
    candidates = []
    if mode in ("atr", "combined") and atr is not None and float(atr) > 0:
        distance = float(atr) * max(0.5, min(float(atr_multiplier or 2.0), 6.0))
        candidates.append(price - distance if side == "LONG" else price + distance)
    if mode in ("supertrend", "combined") and supertrend is not None:
        aligned = (side == "LONG" and int(supertrend_direction or 0) > 0) or (
            side == "SHORT" and int(supertrend_direction or 0) < 0)
        if aligned and float(supertrend) > 0:
            candidates.append(float(supertrend))
    if not candidates:
        return None
    # Keep the candidate on the protective side of market and only tighten.
    candidate = max(candidates) if side == "LONG" else min(candidates)
    if side == "LONG":
        candidate = min(candidate, price * 0.999)
        if current_stop and float(current_stop) > 0:
            candidate = max(candidate, float(current_stop))
        if candidate <= 0 or (current_stop and candidate <= float(current_stop) * 1.000001):
            return None
    else:
        candidate = max(candidate, price * 1.001)
        if current_stop and float(current_stop) > 0:
            candidate = min(candidate, float(current_stop))
        if candidate <= price or (current_stop and candidate >= float(current_stop) * 0.999999):
            return None
    return round(candidate, 10)

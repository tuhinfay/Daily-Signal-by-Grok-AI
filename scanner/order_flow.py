"""Fast public Binance Futures order-flow and funding context.

CVD is built from aggTrade WebSocket events (buyer-maker flag determines the
aggressor side). Windows are only exposed after their full lookback is covered;
after a restart longer windows warm up rather than showing partial values.
Funding data uses official Binance USD-M public endpoints and is cached.
"""
from __future__ import annotations

from collections import OrderedDict, deque
import threading
import time
import json
import concurrent.futures
from typing import Any, Callable

import httpx

_lock = threading.RLock()
_events: dict[str, deque] = {}
_cvd_current_candle_state: dict[str, dict[str, Any]] = {}
_market_volume_state: dict[str, dict[str, dict[str, float]]] = {}
_MARKET_VOLUME_WINDOWS = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000,
                          "4h": 14_400_000, "1d": 86_400_000}
_last_agg_id: dict[str, int] = {}
_coverage_start: dict[str, int] = {}
_funding_cache: dict[str, dict] = {}
_footprint_events: dict[str, deque] = {}
_footprint_step: dict[str, float] = {}
_footprint_coverage_start: dict[str, int] = {}
_footprint_dropped_before: dict[str, int] = {}
_FOOTPRINT_WINDOW_MS = 60 * 60 * 1000
_FOOTPRINT_MAX_EVENTS = 3000
_FOOTPRINT_MAX_LEVELS = 80
_funding_refresh_at: dict[str, float] = {}
_symbol_state_lru: OrderedDict[str, None] = OrderedDict()
_MAX_STATE_SYMBOLS = 80
_WINDOWS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000,
            "4h": 14_400_000, "24h": 86_400_000}
_FUNDING_TTL = 60.0
_MAX_SYMBOLS = 40
_RECONNECT_BASE_SECONDS = 3
_RECONNECT_MAX_SECONDS = 60


def _next_reconnect_delay(current: float) -> float:
    """Bound reconnect backoff so repeated outages do not hammer Binance."""
    return min(_RECONNECT_MAX_SECONDS, max(_RECONNECT_BASE_SECONDS, current * 2))
_funding_executor = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="funding-refresh")
_history_executor = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="cvd-history")
_cvd_seeded: set[str] = set()
_cvd_seed_attempt_at: dict[str, float] = {}
_cvd_seed_inflight: set[str] = set()
_funding_inflight: set[str] = set()


def _prune_symbol_state_locked() -> None:
    """Bound per-symbol CVD/funding state; callers must hold _lock."""
    while len(_symbol_state_lru) > _MAX_STATE_SYMBOLS:
        victim = next((key for key in _symbol_state_lru
                       if key not in _cvd_seed_inflight and key not in _funding_inflight), None)
        if victim is None:
            break
        _symbol_state_lru.pop(victim, None)
        _events.pop(victim, None)
        _cvd_current_candle_state.pop(victim, None)
        _market_volume_state.pop(victim, None)
        _footprint_events.pop(victim, None)
        _footprint_step.pop(victim, None)
        _footprint_coverage_start.pop(victim, None)
        _footprint_dropped_before.pop(victim, None)
        _last_agg_id.pop(victim, None)
        _coverage_start.pop(victim, None)
        _funding_cache.pop(victim, None)
        _funding_refresh_at.pop(victim, None)
        _cvd_seeded.discard(victim)
        _cvd_seed_attempt_at.pop(victim, None)


def _touch_symbol_state_locked(symbol: str) -> None:
    """Mark a symbol recently used and evict inactive state beyond the hard cap."""
    key = _clean(symbol)
    if not key:
        return
    _symbol_state_lru.pop(key, None)
    _symbol_state_lru[key] = None
    _prune_symbol_state_locked()


def _clean(symbol: str) -> str:
    return str(symbol or "").upper().replace("/", "").split(":")[0]


def _base_symbol(symbol: str) -> str:
    value = _clean(symbol)
    return value if value.endswith("USDT") else value + "USDT"


def _aggtrade_stream_url(symbols: list[str]) -> str:
    """Build the routed Binance USD-M market-stream URL."""
    streams = "/".join(f"{_clean(symbol).lower()}@aggTrade"
                       for symbol in symbols if _clean(symbol))
    return "wss://fstream.binance.com/market/stream?streams=" + streams


def _record_agg_trade(payload: dict) -> bool:
    """Record one Binance aggTrade event; + is taker-buy, - is taker-sell."""
    try:
        symbol = _clean(payload.get("s"))
        stamp = int(payload.get("T") or payload.get("E") or 0)
        trade_id = int(payload.get("a"))
        notional = float(payload.get("p")) * float(payload.get("q"))
        if not symbol or stamp <= 0 or notional <= 0:
            return False
        with _lock:
            _touch_symbol_state_locked(symbol)
            if trade_id <= _last_agg_id.get(symbol, -1):
                return False
            _last_agg_id[symbol] = trade_id
            # m=true means buyer was maker, therefore seller was aggressor.
            delta = -notional if bool(payload.get("m")) else notional
            minute_start = stamp - (stamp % 60_000)
            candle_state = _cvd_current_candle_state.get(symbol)
            if candle_state is None or int(candle_state.get("candle_start_ms", 0)) != minute_start:
                candle_state = {
                    "candle_start_ms": minute_start, "base_buy": 0.0, "base_sell": 0.0,
                    "anchor_ms": minute_start, "live_buy": 0.0, "live_sell": 0.0,
                    "baseline_initialized": False, "updated_at_ms": None,
                }
                _cvd_current_candle_state[symbol] = candle_state
            if stamp >= int(candle_state.get("anchor_ms", minute_start)):
                if delta > 0:
                    candle_state["live_buy"] += delta
                else:
                    candle_state["live_sell"] += -delta
            candle_state["updated_at_ms"] = stamp
            rows = _events.setdefault(symbol, deque())
            rows.append((stamp, delta))
            _coverage_start.setdefault(symbol, stamp)
            # Keep compact candle counters; do not retain every aggTrade for volume.
            volume_state = _market_volume_state.setdefault(symbol, {})
            buy_value = notional if delta > 0 else 0.0
            sell_value = notional if delta < 0 else 0.0
            for timeframe, duration in _MARKET_VOLUME_WINDOWS.items():
                candle_start = stamp - (stamp % duration)
                state = volume_state.get(timeframe)
                if state is None or int(state.get("candle_start_ms", 0)) != candle_start:
                    state = {
                        "candle_start_ms": candle_start, "base_buy": 0.0, "base_sell": 0.0,
                        "anchor_ms": candle_start, "live_buy": 0.0, "live_sell": 0.0,
                        "baseline_initialized": False, "updated_at_ms": stamp,
                    }
                    volume_state[timeframe] = state
                if stamp >= int(state.get("anchor_ms", candle_start)):
                    state["live_buy"] += buy_value
                    state["live_sell"] += sell_value
                state["updated_at_ms"] = stamp
            cutoff = stamp - _WINDOWS["24h"]
            while rows and rows[0][0] < cutoff:
                rows.popleft()
            # Bounded live footprint: aggregate taker buy/sell notional by
            # approximate 1bp price bands over the latest 15 minutes.
            price = float(payload.get("p"))
            step = _footprint_step.setdefault(symbol, max(price * 0.0001, 1e-12))
            bucket = int(round(price / step))
            footprint = _footprint_events.setdefault(symbol, deque())
            _footprint_coverage_start.setdefault(symbol, stamp)
            if len(footprint) >= _FOOTPRINT_MAX_EVENTS:
                dropped = footprint.popleft()
                _footprint_dropped_before[symbol] = max(_footprint_dropped_before.get(symbol, 0), dropped[0])
            footprint.append((stamp, bucket, price,
                              notional if delta > 0 else 0.0,
                              notional if delta < 0 else 0.0))
            footprint_cutoff = stamp - _FOOTPRINT_WINDOW_MS
            while footprint and footprint[0][0] < footprint_cutoff:
                expired = footprint.popleft()
                if _footprint_dropped_before.get(symbol, 0) <= expired[0]:
                    _footprint_dropped_before.pop(symbol, None)
                _footprint_coverage_start[symbol] = expired[0] + 1
            return True
    except (TypeError, ValueError, OverflowError):
        return False


def _merge_cvd_kline_history(symbol: str, klines: list, now_ms: int | None = None) -> int:
    """Seed historical delta from Binance 1m Futures klines without overwriting live ticks."""
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    rows = []
    first_open = None
    last_closed = None
    active_candle = None
    for candle in klines or []:
        try:
            open_ms, close_ms = int(candle[0]), int(candle[6])
            quote_volume = float(candle[7])
            taker_buy_quote = float(candle[10])
            if quote_volume < 0 or taker_buy_quote < 0:
                continue
            if close_ms >= now - 1000:
                if open_ms <= now <= close_ms:
                    active_candle = (open_ms, taker_buy_quote,
                                     max(0.0, quote_volume - taker_buy_quote))
                continue
            rows.append((close_ms, round(2.0 * taker_buy_quote - quote_volume, 8)))
            first_open = open_ms if first_open is None else min(first_open, open_ms)
            last_closed = close_ms if last_closed is None else max(last_closed, close_ms)
        except (TypeError, ValueError, IndexError, OverflowError):
            continue
    if not rows:
        return 0
    with _lock:
        _touch_symbol_state_locked(key)
        live = [row for row in _events.get(key, ()) if row[0] > (last_closed or 0)]
        merged = rows + live
        merged.sort(key=lambda row: row[0])
        cutoff = now - _WINDOWS["24h"]
        merged = [row for row in merged if row[0] >= cutoff]
        _events[key] = deque(merged)
        if active_candle:
            candle_start, base_buy, base_sell = active_candle
            live_after_anchor = [row for row in live if row[0] > now]
            _cvd_current_candle_state[key] = {
                "candle_start_ms": candle_start,
                "base_buy": max(0.0, float(base_buy)),
                "base_sell": max(0.0, float(base_sell)),
                "anchor_ms": now,
                "live_buy": sum(delta for stamp, delta in live_after_anchor if delta > 0),
                "live_sell": -sum(delta for stamp, delta in live_after_anchor if delta < 0),
                "baseline_initialized": True,
                "updated_at_ms": live_after_anchor[-1][0] if live_after_anchor else now,
            }
        prior_start = _coverage_start.get(key)
        _coverage_start[key] = min(first_open, prior_start) if prior_start else first_open
        _cvd_seeded.add(key)
    return len(rows)


def _seed_cvd_history(symbol: str, force: bool = False) -> None:
    key = _clean(symbol)
    with _lock:
        attempted = _cvd_seed_attempt_at.get(key, 0.0)
        if not force and (key in _cvd_seeded or time.monotonic() - attempted < 300.0):
            return
        _cvd_seed_attempt_at[key] = time.monotonic()
    try:
        with httpx.Client(timeout=8.0, headers={"User-Agent": "DailySignal/1.0"}) as client:
            response = client.get(
                "https://fapi.binance.com/fapi/v1/klines",
                params={"symbol": _base_symbol(key), "interval": "1m", "limit": 1440},
            )
            response.raise_for_status()
            count = _merge_cvd_kline_history(key, response.json())
        if count:
            print(f"[order-flow] seeded {count} one-minute CVD bars for {key}")
    except Exception as exc:
        print(f"[order-flow] CVD history warm-up failed for {key}: {str(exc)[:120]}")


def _run_cvd_seed(symbol: str, force: bool = False) -> None:
    key = _clean(symbol)
    try:
        _seed_cvd_history(key, force=force)
    finally:
        with _lock:
            _cvd_seed_inflight.discard(key)


def _queue_cvd_seed(symbol: str, force: bool = False) -> bool:
    """Queue one CVD warm-up; force refreshes history after a stream reconnect."""
    key = _clean(symbol)
    if not key:
        return False
    with _lock:
        attempted = _cvd_seed_attempt_at.get(key, 0.0)
        if (key in _cvd_seed_inflight
                or (not force and (key in _cvd_seeded
                    or (attempted > 0 and time.monotonic() - attempted < 300.0)))):
            return False
        _cvd_seed_inflight.add(key)
    try:
        _history_executor.submit(_run_cvd_seed, key, force)
        return True
    except Exception:
        with _lock:
            _cvd_seed_inflight.discard(key)
        raise


def seed_market_volume_baseline(symbol: str, pressure: dict, snapshot_ms: int | None = None) -> None:
    """Anchor live aggTrade volume counters to Binance's in-progress kline snapshot."""
    key = _clean(symbol)
    if not key:
        return
    observed = int(snapshot_ms or time.time() * 1000)
    rows = (pressure or {}).get("timeframes") or {}
    with _lock:
        _touch_symbol_state_locked(key)
        state_by_tf = _market_volume_state.setdefault(key, {})
        for timeframe, duration in _MARKET_VOLUME_WINDOWS.items():
            row = rows.get(timeframe) or {}
            candle_start = observed - (observed % duration)
            source_start = int(row.get("volume_timestamp") or 0)
            same_candle = source_start == candle_start
            state_by_tf[timeframe] = {
                "candle_start_ms": candle_start,
                "base_buy": max(0.0, float(row.get("buy_usdt") or 0.0)) if same_candle else 0.0,
                "base_sell": max(0.0, float(row.get("sell_usdt") or 0.0)) if same_candle else 0.0,
                "anchor_ms": observed,
                "live_buy": 0.0,
                "live_sell": 0.0,
                "baseline_initialized": True,
                "updated_at_ms": observed,
            }


def get_live_market_pressure(symbol: str, pressure: dict, now_ms: int | None = None) -> dict:
    """Overlay live aggTrade deltas on cached Binance kline volume without REST polling."""
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    result = dict(pressure or {})
    source_rows = (pressure or {}).get("timeframes") or {}
    output_rows = {}
    with _lock:
        _touch_symbol_state_locked(key)
        state_by_tf = _market_volume_state.setdefault(key, {})
        for timeframe, duration in _MARKET_VOLUME_WINDOWS.items():
            row = dict(source_rows.get(timeframe) or {})
            candle_start = now - (now % duration)
            state = state_by_tf.get(timeframe)
            if state is None or int(state.get("candle_start_ms", 0)) != candle_start:
                source_start = int(row.get("volume_timestamp") or 0)
                same_candle = source_start == candle_start
                state = {
                    "candle_start_ms": candle_start,
                    "base_buy": max(0.0, float(row.get("buy_usdt") or 0.0)) if same_candle else 0.0,
                    "base_sell": max(0.0, float(row.get("sell_usdt") or 0.0)) if same_candle else 0.0,
                    "anchor_ms": candle_start,
                    "live_buy": 0.0,
                    "live_sell": 0.0,
                    "baseline_initialized": True,
                    "updated_at_ms": None,
                }
                state_by_tf[timeframe] = state
            elif not state.get("baseline_initialized"):
                source_start = int(row.get("volume_timestamp") or 0)
                if source_start == candle_start:
                    state["base_buy"] = max(0.0, float(row.get("buy_usdt") or 0.0))
                    state["base_sell"] = max(0.0, float(row.get("sell_usdt") or 0.0))
                    state["anchor_ms"] = now
                    state["live_buy"] = 0.0
                    state["live_sell"] = 0.0
                state["baseline_initialized"] = True
            buy = max(0.0, float(state.get("base_buy") or 0.0) + float(state.get("live_buy") or 0.0))
            sell = max(0.0, float(state.get("base_sell") or 0.0) + float(state.get("live_sell") or 0.0))
            total = buy + sell
            row.update({
                "buy_usdt": round(buy, 2),
                "sell_usdt": round(sell, 2),
                "total_volume_usdt": round(total, 2),
                "buy_pct": round(buy / total * 100, 2) if total > 0 else None,
                "sell_pct": round(sell / total * 100, 2) if total > 0 else None,
                "volume_timestamp": candle_start,
                "volume_live_updated_at_ms": state.get("updated_at_ms"),
            })
            output_rows[timeframe] = row
    result["timeframes"] = output_rows
    result["volume_live_source"] = "binance_usdm_aggTrade"
    return result


def _cvd_snapshot(symbol: str, now_ms: int | None = None) -> dict:
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    with _lock:
        rows = list(_events.get(key, ()))
        coverage = _coverage_start.get(key)
        candle_state = dict(_cvd_current_candle_state.get(key) or {})
    values = {}
    for label, duration in _WINDOWS.items():
        if coverage is None or coverage > now - duration:
            values[label] = None
            continue
        cutoff = now - duration
        values[label] = round(sum(delta for stamp, delta in rows if stamp >= cutoff), 2)
    latest_event_ms = rows[-1][0] if rows else None
    age_seconds = max(0, int((now - latest_event_ms) / 1000)) if latest_event_ms else None

    # Candle CVD is the live taker delta inside the currently forming UTC 1m bar.
    # The current bar is intentionally not seeded from REST history, so this is
    # calculated only from live aggTrade events and naturally resets each minute.
    minute_start = now - (now % 60_000)
    if int(candle_state.get("candle_start_ms", 0)) == minute_start:
        candle_buy = float(candle_state.get("base_buy") or 0.0) + float(candle_state.get("live_buy") or 0.0)
        candle_sell = float(candle_state.get("base_sell") or 0.0) + float(candle_state.get("live_sell") or 0.0)
        candle_latest = candle_state.get("updated_at_ms")
        candle_baseline_ready = bool(candle_state.get("baseline_initialized") or (coverage is not None and coverage <= minute_start))
    else:
        minute_rows = [(stamp, delta) for stamp, delta in rows if minute_start <= stamp <= now]
        candle_buy = sum(delta for _, delta in minute_rows if delta > 0)
        candle_sell = -sum(delta for _, delta in minute_rows if delta < 0)
        candle_latest = minute_rows[-1][0] if minute_rows else None
        candle_baseline_ready = bool(coverage is not None and coverage <= minute_start)

    # Daily session follows the app's UTC daily candle boundary (00:00 UTC / 06:00 BDT).
    session_start = now - (now % 86_400_000)
    session_rows = [(stamp, delta) for stamp, delta in rows if session_start <= stamp < minute_start]
    session_delta = sum(delta for _, delta in session_rows) + candle_buy - candle_sell
    session_latest = candle_state.get("updated_at_ms") or (session_rows[-1][0] if session_rows else None)
    session_age = max(0, int((now - session_latest) / 1000)) if session_latest else None

    # Current UTC candle CVD for each supported timeframe. Closed 1m history
    # is combined with the currently forming 1m candle; live ticks from the
    # current minute are not double-counted from the event deque.
    candle_timeframes = {}
    candle_windows = {"1m": 60_000, "5m": 300_000, "15m": 900_000,
                      "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
    for label, duration in candle_windows.items():
        candle_start = now - (now % duration)
        if label == "1m":
            buy_total, sell_total = candle_buy, candle_sell
            latest = candle_latest
            ready = candle_baseline_ready
        else:
            closed_minute_rows = [(stamp, delta) for stamp, delta in rows
                                  if candle_start <= stamp < minute_start]
            buy_total = sum(delta for _, delta in closed_minute_rows if delta > 0)
            sell_total = -sum(delta for _, delta in closed_minute_rows if delta < 0)
            if int(candle_state.get("candle_start_ms", 0)) == minute_start:
                buy_total += float(candle_state.get("base_buy") or 0.0)
                buy_total += float(candle_state.get("live_buy") or 0.0)
                sell_total += float(candle_state.get("base_sell") or 0.0)
                sell_total += float(candle_state.get("live_sell") or 0.0)
                latest = candle_state.get("updated_at_ms")
                current_minute_ready = bool(candle_state.get("baseline_initialized"))
            else:
                current_minute_rows = [(stamp, delta) for stamp, delta in rows
                                       if minute_start <= stamp <= now]
                buy_total += sum(delta for _, delta in current_minute_rows if delta > 0)
                sell_total += -sum(delta for _, delta in current_minute_rows if delta < 0)
                latest = (current_minute_rows[-1][0] if current_minute_rows
                          else (closed_minute_rows[-1][0] if closed_minute_rows else None))
                current_minute_ready = True
            ready = bool(coverage is not None and coverage <= candle_start
                         and current_minute_ready)
        candle_timeframes[label] = {
            "delta_usdt": round(buy_total - sell_total, 2),
            "buy_usdt": round(buy_total, 2),
            "sell_usdt": round(sell_total, 2),
            "candle_start_ms": candle_start,
            "candle_close_ms": candle_start + duration,
            "updated_at_ms": latest,
            "age_seconds": max(0, int((now - latest) / 1000)) if latest else None,
            "is_live": True,
            "baseline_ready": ready,
            "source": "binance_usdm_aggTrade_plus_1m_kline_history",
        }

    return {
        "values_usdt": values,
        "candle_timeframes": candle_timeframes,
        "candle_1m": {
            "delta_usdt": round(candle_buy - candle_sell, 2),
            "buy_usdt": round(candle_buy, 2),
            "sell_usdt": round(candle_sell, 2),
            "candle_start_ms": minute_start,
            "candle_close_ms": minute_start + 60_000,
            "updated_at_ms": candle_latest,
            "age_seconds": max(0, int((now - candle_latest) / 1000)) if candle_latest else None,
            "is_live": True,
            "baseline_ready": candle_baseline_ready,
            "source": "binance_usdm_aggTrade_plus_open_1m_kline",
        },
        "session": {
            "delta_usdt": round(session_delta, 2),
            "start_ms": session_start,
            "updated_at_ms": session_latest,
            "age_seconds": session_age,
            "stale": session_age is None or session_age > 30,
            "source": "binance_usdm_aggTrade_plus_1m_history",
        },
        "coverage_since_ms": coverage,
        "updated_at_ms": latest_event_ms,
        "age_seconds": age_seconds,
        "stale": age_seconds is None or age_seconds > 30,
        "source": "binance_usdm_aggTrade",
        "complete_windows": [k for k, v in values.items() if v is not None],
    }


def _footprint_snapshot(symbol: str, window: str = "15m", now_ms: int | None = None) -> dict:
    """Summarize aggressor flow by approximate price band; absorption is only a proxy."""
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    window_ms = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000}.get(window, 900_000)
    candle_start = now - (now % window_ms)
    candle_close = candle_start + window_ms
    with _lock:
        rows = list(_footprint_events.get(key, ()))
        step = _footprint_step.get(key)
        coverage = _footprint_coverage_start.get(key)
        dropped_before = _footprint_dropped_before.get(key, 0)
    # Footprint is candle-aligned, not a rolling lookback: levels rebuild from
    # the start of the current 1m/5m/15m/1h candle and update as aggTrades arrive.
    cutoff = candle_start
    rows = [row for row in rows if candle_start <= row[0] < candle_close]
    if not rows or not step:
        return {"status": "warming_up", "window": window, "levels": [],
                "candle_start_ms": candle_start, "candle_close_ms": candle_close,
                "candle_live": True, "trade_count": len(rows),
                "updated_at_ms": rows[-1][0] if rows else None}
    levels = {}
    for stamp, bucket, price, buy, sell in rows:
        level = levels.setdefault(bucket, {"price_value": 0.0, "notional": 0.0,
                                           "buy_usdt": 0.0, "sell_usdt": 0.0, "trades": 0})
        total = buy + sell
        level["price_value"] += price * total
        level["notional"] += total
        level["buy_usdt"] += buy
        level["sell_usdt"] += sell
        level["trades"] += 1
    ordered = sorted(levels.items())
    ranked = sorted(ordered, key=lambda item: item[1]["notional"], reverse=True)
    total_volume = sum(row["notional"] for _, row in ordered)
    if total_volume <= 0:
        return {"status": "warming_up", "window": window, "levels": [],
                "candle_start_ms": candle_start, "candle_close_ms": candle_close,
                "candle_live": True, "trade_count": len(rows), "updated_at_ms": rows[-1][0]}
    poc_bucket = ranked[0][0]
    covered = levels[poc_bucket]["notional"]
    low_idx = high_idx = next(i for i, item in enumerate(ordered) if item[0] == poc_bucket)
    target = total_volume * 0.70
    while covered < target and (low_idx > 0 or high_idx < len(ordered) - 1):
        lower = ordered[low_idx - 1] if low_idx > 0 else None
        upper = ordered[high_idx + 1] if high_idx < len(ordered) - 1 else None
        if upper is None or (lower is not None and lower[1]["notional"] >= upper[1]["notional"]):
            low_idx -= 1
            covered += ordered[low_idx][1]["notional"]
        else:
            high_idx += 1
            covered += ordered[high_idx][1]["notional"]
    def level_price(bucket, row):
        return round(row["price_value"] / row["notional"], 8) if row["notional"] else round(bucket * step, 8)
    buy_total = sum(row["buy_usdt"] for row in levels.values())
    sell_total = sum(row["sell_usdt"] for row in levels.values())
    buy_bands, sell_bands = [], []
    for bucket, row in ordered:
        if row["buy_usdt"] >= max(1_000.0, row["sell_usdt"] * 3.0):
            buy_bands.append(bucket)
        if row["sell_usdt"] >= max(1_000.0, row["buy_usdt"] * 3.0):
            sell_bands.append(bucket)
    def max_stack(values):
        best = run = 0
        prev = None
        for value in values:
            run = run + 1 if prev is not None and value == prev + 1 else 1
            best = max(best, run)
            prev = value
        return best
    first_price, last_price = rows[0][2], rows[-1][2]
    price_change_pct = ((last_price / first_price) - 1.0) * 100 if first_price else 0.0
    delta = buy_total - sell_total
    total = buy_total + sell_total
    delta_share = delta / total if total else 0.0
    divergence = ("bearish" if price_change_pct >= 0.05 and delta_share <= -0.15
                  else "bullish" if price_change_pct <= -0.05 and delta_share >= 0.15 else None)
    absorption = total >= 10_000 and abs(delta_share) >= 0.25 and abs(price_change_pct) <= 0.05
    complete = coverage is not None and coverage <= cutoff and (not dropped_before or dropped_before <= cutoff)
    ready = len(rows) >= 20 and complete
    top_levels = []
    for bucket, row in ranked[:_FOOTPRINT_MAX_LEVELS]:
        top_levels.append({"price": level_price(bucket, row), "buy_usdt": round(row["buy_usdt"], 2),
            "sell_usdt": round(row["sell_usdt"], 2), "delta_usdt": round(row["buy_usdt"]-row["sell_usdt"], 2),
            "imbalance_ratio": round(max(row["buy_usdt"],row["sell_usdt"])/max(min(row["buy_usdt"],row["sell_usdt"]),1.0),2),
            "trades": row["trades"]})
    return {"status":"ready" if ready else "warming_up","window":window,"trade_count":len(rows),
        "candle_start_ms":candle_start,"candle_close_ms":candle_close,"candle_live":True,
        "buy_usdt":round(buy_total,2),"sell_usdt":round(sell_total,2),"delta_usdt":round(delta,2),
        "delta_share_pct":round(delta_share*100,2),"poc":level_price(poc_bucket,levels[poc_bucket]),
        "vah":level_price(ordered[high_idx][0],ordered[high_idx][1]),
        "val":level_price(ordered[low_idx][0],ordered[low_idx][1]),
        "value_area_coverage_pct":round(covered/total_volume*100,1),
        "stacked_buy_imbalance_levels":max_stack(buy_bands),"stacked_sell_imbalance_levels":max_stack(sell_bands),
        "delta_divergence":divergence,"absorption_candidate":bool(absorption),
        "price_change_pct":round(price_change_pct,4),"levels":top_levels,"updated_at_ms":rows[-1][0],
        "age_seconds":max(0,int((now-rows[-1][0])/1000)),"source":"binance_usdm_aggTrade_price_bands",
        "price_band_method":"approx_1bp_from_first_live_price","coverage_complete":bool(complete)}


def _sign(value: Any) -> str | None:
    try:
        number = float(value)
        return "+" if number > 0 else "-" if number < 0 else "0"
    except (TypeError, ValueError):
        return None


def _fetch_binance_funding(symbol: str, client: httpx.Client) -> dict:
    pair = _base_symbol(symbol)
    current_response = client.get(
        "https://fapi.binance.com/fapi/v1/premiumIndex", params={"symbol": pair}
    )
    current_response.raise_for_status()
    current = current_response.json()
    history_response = client.get(
        "https://fapi.binance.com/fapi/v1/fundingRate",
        params={"symbol": pair, "limit": 3},
    )
    history_response.raise_for_status()
    history = history_response.json()
    rate = float(current.get("lastFundingRate"))
    next_ms = int(current.get("nextFundingTime") or 0)
    previous = sorted(history or [], key=lambda row: int(row.get("fundingTime") or 0), reverse=True)[:3]
    return {
        "rate": rate,
        "sign": _sign(rate),
        "next_funding_time_ms": next_ms or None,
        "countdown_seconds": max(0, int((next_ms - int(time.time() * 1000)) / 1000)) if next_ms else None,
        "previous_signs": [_sign(row.get("fundingRate")) for row in previous],
        "previous_rates": [float(row.get("fundingRate")) for row in previous if row.get("fundingRate") is not None],
        "updated_at_ms": int(time.time() * 1000),
        "source": "binance_usdm",
    }


def _refresh_funding(symbol: str) -> None:
    key = _clean(symbol)
    try:
        with httpx.Client(timeout=5.0, headers={"User-Agent": "DailySignal/1.0"}) as client:
            value = _fetch_binance_funding(key, client)
        with _lock:
            _touch_symbol_state_locked(key)
            _funding_cache[key] = value
            _funding_refresh_at[key] = time.monotonic()
    except Exception as exc:
        with _lock:
            _funding_refresh_at[key] = time.monotonic()  # Back off on failed public API requests.
            previous = dict(_funding_cache.get(key) or {})
            if previous:
                previous["stale"] = True
                previous["error"] = str(exc)[:120]
                _funding_cache[key] = previous
    finally:
        with _lock:
            _funding_inflight.discard(key)


def _queue_funding_refresh(symbol: str) -> bool:
    """Queue at most one REST refresh per symbol, even while the worker is busy."""
    key = _clean(symbol)
    if not key:
        return False
    with _lock:
        if key in _funding_inflight:
            return False
        _funding_inflight.add(key)
    try:
        _funding_executor.submit(_refresh_funding, key)
        return True
    except Exception:
        with _lock:
            _funding_inflight.discard(key)
        raise


def get_order_flow_context(symbol: str) -> dict:
    """Return in-memory context only; never block a request on exchange REST."""
    key = _clean(symbol)
    with _lock:
        funding = dict(_funding_cache.get(key) or {})
    if funding.get("next_funding_time_ms"):
        funding["countdown_seconds"] = max(
            0, int((int(funding["next_funding_time_ms"]) - int(time.time() * 1000)) / 1000)
        )
    return {"funding": funding or None, "cvd": _cvd_snapshot(key), "footprint": {window: _footprint_snapshot(key, window) for window in ("1m", "5m", "15m", "1h")}}


def run_order_flow_loop(symbol_provider: Callable[[], list[str]],
                        running_provider: Callable[[], bool]) -> None:
    """Keep a bounded combined aggTrade stream for currently relevant symbols."""
    reconnect_delay = _RECONNECT_BASE_SECONDS
    recover_cvd_gap = False
    while running_provider():
        connection = None
        try:
            import websocket
            symbols = list(dict.fromkeys(_clean(x) for x in (symbol_provider() or []) if _clean(x)))[:_MAX_SYMBOLS]
            if not symbols:
                time.sleep(2)
                continue
            url = _aggtrade_stream_url(symbols)
            connection = websocket.create_connection(url, timeout=8, enable_multithread=True)
            connection.settimeout(1)
            last_message = time.monotonic()
            last_funding_refresh = 0.0
            print(f"[order-flow] Binance aggTrade connected for {len(symbols)} symbols")
            # Initial connections and symbol-set changes use normal warm-up.
            # Force a history refresh only after a real socket failure so rapid
            # symbol churn cannot trigger repeated 1,440-candle REST backfills.
            for symbol in symbols:
                _queue_cvd_seed(symbol, force=recover_cvd_gap)
            recover_cvd_gap = False
            while running_provider():
                current = list(dict.fromkeys(_clean(x) for x in (symbol_provider() or []) if _clean(x)))[:_MAX_SYMBOLS]
                if current != symbols:
                    break
                now = time.monotonic()
                if now - last_funding_refresh >= 15:
                    with _lock:
                        due = [s for s in symbols if now - _funding_refresh_at.get(s, 0.0) >= _FUNDING_TTL]
                    for symbol in due:
                        _queue_funding_refresh(symbol)
                    last_funding_refresh = now
                try:
                    raw = connection.recv()
                except websocket.WebSocketTimeoutException:
                    if time.monotonic() - last_message > 25:
                        raise RuntimeError("aggTrade stream idle for 25 seconds")
                    continue
                if not raw:
                    raise RuntimeError("aggTrade stream closed")
                last_message = time.monotonic()
                envelope = json.loads(raw)
                data = envelope.get("data", envelope) if isinstance(envelope, dict) else {}
                if isinstance(data, dict) and data.get("e") == "aggTrade":
                    if _record_agg_trade(data):
                        reconnect_delay = _RECONNECT_BASE_SECONDS
        except Exception as exc:
            if running_provider():
                recover_cvd_gap = True
                print(f"[order-flow] WebSocket reconnecting in {reconnect_delay}s; CVD remains unavailable/stale safely: {str(exc)[:160]}")
                time.sleep(reconnect_delay)
                reconnect_delay = _next_reconnect_delay(reconnect_delay)
        finally:
            try:
                if connection is not None:
                    connection.close()
            except Exception:
                pass

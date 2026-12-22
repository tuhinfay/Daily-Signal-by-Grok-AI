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
_last_agg_id: dict[str, int] = {}
_coverage_start: dict[str, int] = {}
_funding_cache: dict[str, dict] = {}
_footprint_events: dict[str, OrderedDict] = {}
_footprint_step: dict[str, float] = {}
_footprint_coverage_start: dict[str, int] = {}
_footprint_dropped_before: dict[str, int] = {}
_FOOTPRINT_WINDOW_MS = 60 * 60 * 1000
_FOOTPRINT_BUCKET_MS = 5_000
# Entries are 5-second x 1bp-price aggregates, not individual trades.
_FOOTPRINT_MAX_EVENTS = 8_000
_FOOTPRINT_MAX_LEVELS = 80
_funding_refresh_at: dict[str, float] = {}
_symbol_state_lru: OrderedDict[str, None] = OrderedDict()
_MAX_STATE_SYMBOLS = 80
_WINDOWS = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000,
            "4h": 14_400_000, "24h": 86_400_000}
_FUNDING_TTL = 60.0
_MAX_SYMBOLS = 40
_RECONNECT_BASE_SECONDS = 3
_RECONNECT_MAX_SECONDS = 60
_CVD_SEED_RETRY_SECONDS = 60
# aggTrade is event-driven; quiet symbols (especially TradFi outside session)
# can legitimately have no trade payload for minutes. Binance ping/pong keeps
# the socket alive, so do not reconnect after a short period without trades.
_STREAM_IDLE_TIMEOUT_SECONDS = 420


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
            rows = _events.setdefault(symbol, deque())
            rows.append((stamp, delta))
            _coverage_start.setdefault(symbol, stamp)
            cutoff = stamp - _WINDOWS["24h"]
            while rows and rows[0][0] < cutoff:
                rows.popleft()
            # Compact footprint into 5-second time buckets x approximate 1bp
            # price bands. This preserves 5m/15m/1h coverage for liquid symbols
            # without retaining thousands of individual aggTrade objects.
            price = float(payload.get("p"))
            step = _footprint_step.setdefault(symbol, max(price * 0.0001, 1e-12))
            price_bucket = int(round(price / step))
            time_bucket = stamp // _FOOTPRINT_BUCKET_MS
            footprint = _footprint_events.setdefault(symbol, OrderedDict())
            _footprint_coverage_start.setdefault(symbol, stamp)
            footprint_key = (time_bucket, price_bucket)
            buy_notional = notional if delta > 0 else 0.0
            sell_notional = notional if delta < 0 else 0.0
            aggregate = footprint.get(footprint_key)
            if aggregate is None:
                footprint[footprint_key] = [stamp, price * notional, notional,
                                            buy_notional, sell_notional, 1]
            else:
                aggregate[0] = stamp
                aggregate[1] += price * notional
                aggregate[2] += notional
                aggregate[3] += buy_notional
                aggregate[4] += sell_notional
                aggregate[5] += 1
                footprint.move_to_end(footprint_key)
            while len(footprint) > _FOOTPRINT_MAX_EVENTS:
                _, dropped = footprint.popitem(last=False)
                _footprint_dropped_before[symbol] = max(
                    _footprint_dropped_before.get(symbol, 0), dropped[0])
            footprint_cutoff = stamp - _FOOTPRINT_WINDOW_MS
            while footprint:
                oldest_key = next(iter(footprint))
                if footprint[oldest_key][0] >= footprint_cutoff:
                    break
                footprint.popitem(last=False)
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
    for candle in klines or []:
        try:
            open_ms, close_ms = int(candle[0]), int(candle[6])
            if close_ms >= now:
                continue
            quote_volume = float(candle[7])
            taker_buy_quote = float(candle[10])
            if quote_volume < 0 or taker_buy_quote < 0:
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
        existing = list(_events.get(key, ()))
        # Replace overlapping historical minute bars instead of summing them
        # again after a reconnect. Preserve older coverage and live ticks that
        # arrived after the latest closed candle while the REST request ran.
        preserved = [row for row in existing
                     if row[0] < first_open or row[0] > (last_closed or 0)]
        merged_by_stamp = {stamp: delta for stamp, delta in preserved}
        for stamp, delta in rows:
            merged_by_stamp[stamp] = delta
        cutoff = now - _WINDOWS["24h"]
        merged = [(stamp, delta) for stamp, delta in merged_by_stamp.items() if stamp >= cutoff]
        merged.sort(key=lambda row: row[0])
        _events[key] = deque(merged)
        prior_start = _coverage_start.get(key)
        _coverage_start[key] = min(first_open, prior_start) if prior_start else first_open
        _cvd_seeded.add(key)
    return len(rows)


def _seed_cvd_history(symbol: str, force: bool = False) -> None:
    key = _clean(symbol)
    with _lock:
        attempted = _cvd_seed_attempt_at.get(key, 0.0)
        if not force and (key in _cvd_seeded or time.monotonic() - attempted < _CVD_SEED_RETRY_SECONDS):
            return
        _cvd_seed_attempt_at[key] = time.monotonic()
    try:
        now_ms = int(time.time() * 1000)
        with _lock:
            existing = list(_events.get(key, ()))
            latest_event_ms = max((stamp for stamp, _ in existing), default=None)
        # Initial seed covers the rolling 24h window. After reconnect, only
        # fetch the gap plus a two-minute overlap; never redownload 1,440 bars
        # for every symbol on each socket interruption.
        start_ms = max(now_ms - _WINDOWS["24h"], latest_event_ms - 120_000) if force and latest_event_ms else now_ms - _WINDOWS["24h"]
        with httpx.Client(timeout=8.0, headers={"User-Agent": "DailySignal/1.0"}) as client:
            response = client.get(
                "https://fapi.binance.com/fapi/v1/klines",
                params={"symbol": _base_symbol(key), "interval": "1m",
                        "startTime": start_ms, "endTime": now_ms - 1, "limit": 1440},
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
                    or (attempted > 0 and time.monotonic() - attempted < _CVD_SEED_RETRY_SECONDS)))):
            return False
        _cvd_seed_inflight.add(key)
    try:
        _history_executor.submit(_run_cvd_seed, key, force)
        return True
    except Exception:
        with _lock:
            _cvd_seed_inflight.discard(key)
        raise


def _cvd_snapshot(symbol: str, now_ms: int | None = None) -> dict:
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    with _lock:
        rows = list(_events.get(key, ()))
        coverage = _coverage_start.get(key)
    values = {}
    for label, duration in _WINDOWS.items():
        if coverage is None or coverage > now - duration:
            values[label] = None
            continue
        cutoff = now - duration
        values[label] = round(sum(delta for stamp, delta in rows if stamp >= cutoff), 2)
    latest_event_ms = rows[-1][0] if rows else None
    age_seconds = max(0, int((now - latest_event_ms) / 1000)) if latest_event_ms else None
    return {
        "values_usdt": values,
        "coverage_since_ms": coverage,
        "updated_at_ms": latest_event_ms,
        "age_seconds": age_seconds,
        "stale": age_seconds is None or age_seconds > 30,
        "source": "binance_usdm_aggTrade",
        "complete_windows": [k for k, v in values.items() if v is not None],
    }


def get_cvd_snapshot(symbol: str) -> dict:
    """Return a fresh, lightweight CVD snapshot without recalculating footprint windows."""
    return _cvd_snapshot(_clean(symbol))


def _footprint_snapshot(symbol: str, window: str = "15m", now_ms: int | None = None) -> dict:
    """Summarize compact aggressor-flow buckets; absorption remains a proxy."""
    key = _clean(symbol)
    now = int(now_ms or time.time() * 1000)
    window_ms = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000}.get(window, 900_000)
    with _lock:
        items = list((_footprint_events.get(key) or {}).items())
        step = _footprint_step.get(key)
        coverage = _footprint_coverage_start.get(key)
        dropped_before = _footprint_dropped_before.get(key, 0)
    cutoff = now - window_ms
    rows = [(key_pair[1], row) for key_pair, row in items if row[0] >= cutoff]
    rows.sort(key=lambda item: item[1][0])
    trade_count = sum(int(row[5]) for _, row in rows)
    if not rows or not step:
        return {"status": "warming_up", "window": window, "levels": [],
                "trade_count": trade_count, "updated_at_ms": rows[-1][1][0] if rows else None}
    levels = {}
    for bucket, aggregate in rows:
        stamp, price_value, notional, buy, sell, trades = aggregate
        level = levels.setdefault(bucket, {"price_value": 0.0, "notional": 0.0,
                                           "buy_usdt": 0.0, "sell_usdt": 0.0, "trades": 0})
        level["price_value"] += price_value
        level["notional"] += notional
        level["buy_usdt"] += buy
        level["sell_usdt"] += sell
        level["trades"] += trades
    ordered = sorted(levels.items())
    ranked = sorted(ordered, key=lambda item: item[1]["notional"], reverse=True)
    total_volume = sum(row["notional"] for _, row in ordered)
    if total_volume <= 0:
        return {"status": "warming_up", "window": window, "levels": [],
                "trade_count": trade_count, "updated_at_ms": rows[-1][1][0]}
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
    first_aggregate, last_aggregate = rows[0][1], rows[-1][1]
    first_price = first_aggregate[1] / first_aggregate[2] if first_aggregate[2] else 0.0
    last_price = last_aggregate[1] / last_aggregate[2] if last_aggregate[2] else 0.0
    price_change_pct = ((last_price / first_price) - 1.0) * 100 if first_price else 0.0
    delta = buy_total - sell_total
    total = buy_total + sell_total
    delta_share = delta / total if total else 0.0
    divergence = ("bearish" if price_change_pct >= 0.05 and delta_share <= -0.15
                  else "bullish" if price_change_pct <= -0.05 and delta_share >= 0.15 else None)
    absorption = total >= 10_000 and abs(delta_share) >= 0.25 and abs(price_change_pct) <= 0.05
    complete = coverage is not None and coverage <= cutoff and (not dropped_before or dropped_before <= cutoff)
    ready = trade_count >= 20 and complete
    top_levels = []
    for bucket, row in ranked[:_FOOTPRINT_MAX_LEVELS]:
        top_levels.append({"price": level_price(bucket, row), "buy_usdt": round(row["buy_usdt"], 2),
            "sell_usdt": round(row["sell_usdt"], 2), "delta_usdt": round(row["buy_usdt"]-row["sell_usdt"], 2),
            "imbalance_ratio": round(max(row["buy_usdt"],row["sell_usdt"])/max(min(row["buy_usdt"],row["sell_usdt"]),1.0),2),
            "trades": row["trades"]})
    latest_ms = rows[-1][1][0]
    return {"status":"ready" if ready else "warming_up","window":window,"trade_count":trade_count,
        "buy_usdt":round(buy_total,2),"sell_usdt":round(sell_total,2),"delta_usdt":round(delta,2),
        "delta_share_pct":round(delta_share*100,2),"poc":level_price(poc_bucket,levels[poc_bucket]),
        "vah":level_price(ordered[high_idx][0],ordered[high_idx][1]),
        "val":level_price(ordered[low_idx][0],ordered[low_idx][1]),
        "value_area_coverage_pct":round(covered/total_volume*100,1),
        "stacked_buy_imbalance_levels":max_stack(buy_bands),"stacked_sell_imbalance_levels":max_stack(sell_bands),
        "delta_divergence":divergence,"absorption_candidate":bool(absorption),
        "price_change_pct":round(price_change_pct,4),"levels":top_levels,"updated_at_ms":latest_ms,
        "age_seconds":max(0,int((now-latest_ms)/1000)),"source":"binance_usdm_aggTrade_price_bands",
        "price_band_method":"5s_time_bucket_x_approx_1bp_price_band","coverage_complete":bool(complete)}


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
    return {"funding": funding or None, "cvd": _cvd_snapshot(key), "footprint": {window: _footprint_snapshot(key, window) for window in ("5m", "15m", "1h")}}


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
                    if time.monotonic() - last_message > _STREAM_IDLE_TIMEOUT_SECONDS:
                        raise RuntimeError(f"aggTrade stream idle for {_STREAM_IDLE_TIMEOUT_SECONDS} seconds")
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

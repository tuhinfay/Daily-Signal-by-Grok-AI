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
_funding_refresh_at: dict[str, float] = {}
_symbol_state_lru: OrderedDict[str, None] = OrderedDict()
_MAX_STATE_SYMBOLS = 80
_WINDOWS = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000,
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
            if close_ms >= now - 1000:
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
        live = [row for row in _events.get(key, ()) if row[0] > (last_closed or 0)]
        merged = rows + live
        merged.sort(key=lambda row: row[0])
        cutoff = now - _WINDOWS["24h"]
        merged = [row for row in merged if row[0] >= cutoff]
        _events[key] = deque(merged)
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
    return {"funding": funding or None, "cvd": _cvd_snapshot(key)}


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

"""US equity scanner using Alpaca's authenticated stock-data API.

Default feed is IEX (limited venue coverage on the free Basic plan). This is
read-only market data: it never submits or manages orders.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import os
from threading import Lock
from time import monotonic
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pandas as pd

from scanner.signal_engine import SignalEngine

ALPACA_DATA_URL = "https://data.alpaca.markets"
STOCK_UNIVERSE = (
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "AVGO",
    "BRK.B", "LLY", "JPM", "WMT", "V", "XOM", "MA", "ORCL", "COST",
    "NFLX", "AMD", "PLTR", "CRM", "BAC", "KO", "GE", "INTC", "QCOM",
    "UBER", "DIS", "C", "PFE",
)
CACHE_TTL_SECONDS = 180
_BATCH_SIZE = 5
_LOCK = Lock()
_CACHE: dict[tuple[int, str, str], tuple[float, dict[str, Any]]] = {}


class StockDataError(RuntimeError):
    """A safe, user-displayable stock data provider error."""


def provider_status() -> dict[str, Any]:
    configured = bool(os.getenv("ALPACA_API_KEY_ID") and os.getenv("ALPACA_API_SECRET_KEY"))
    feed = os.getenv("ALPACA_DATA_FEED", "iex").strip().lower() or "iex"
    if feed not in ("iex", "sip"):
        feed = "iex"
    return {
        "provider": "Alpaca",
        "configured": configured,
        "feed": feed,
        "available": configured,
        "universe": "Curated liquid US equities (NASDAQ/NYSE listings)",
        "note": (
            "IEX-only feed; not consolidated all-exchange volume. Basic-plan historical REST data "
            "may be delayed. SIP requires an eligible paid market-data subscription."
            if feed == "iex" else
            "SIP consolidated feed requested; the Alpaca account must have SIP entitlement."
        ),
    }


def _headers() -> dict[str, str]:
    key = os.getenv("ALPACA_API_KEY_ID", "").strip()
    secret = os.getenv("ALPACA_API_SECRET_KEY", "").strip()
    if not key or not secret:
        raise StockDataError(
            "US Stocks feed is not configured. Add ALPACA_API_KEY_ID and "
            "ALPACA_API_SECRET_KEY to the server environment."
        )
    return {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}


def _get_json(client: httpx.Client, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    try:
        response = client.get(f"{ALPACA_DATA_URL}{path}", params=params)
        if response.status_code in (401, 403):
            raise StockDataError("Alpaca rejected the API key or the selected market-data feed entitlement.")
        if response.status_code == 429:
            raise StockDataError("Alpaca rate limit reached. Wait before scanning again.")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise StockDataError("Unexpected response from Alpaca.")
        return payload
    except StockDataError:
        raise
    except httpx.HTTPError as exc:
        raise StockDataError(f"Alpaca market-data request failed ({type(exc).__name__}).") from exc


def _fetch_bars(client: httpx.Client, symbols: list[str], timeframe: str,
                start: datetime, end: datetime) -> dict[str, pd.DataFrame]:
    result: dict[str, pd.DataFrame] = {}
    feed = provider_status()["feed"]
    for offset in range(0, len(symbols), _BATCH_SIZE):
        batch = symbols[offset:offset + _BATCH_SIZE]
        payload = _get_json(client, "/v2/stocks/bars", {
            "symbols": ",".join(batch),
            "timeframe": timeframe,
            "start": start.isoformat().replace("+00:00", "Z"),
            "end": end.isoformat().replace("+00:00", "Z"),
            "limit": 10000,
            "adjustment": "split",
            "feed": feed,
            "sort": "asc",
        })
        bars = payload.get("bars") or {}
        for symbol in batch:
            rows = bars.get(symbol) or []
            if not rows:
                continue
            frame = pd.DataFrame(rows)
            required = {"t", "o", "h", "l", "c", "v"}
            if not required.issubset(frame.columns):
                continue
            frame = frame.rename(columns={"t": "timestamp", "o": "open", "h": "high",
                                          "l": "low", "c": "close", "v": "volume"})
            frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce")
            frame = frame.dropna(subset=["timestamp"]).set_index("timestamp")
            for column in ("open", "high", "low", "close", "volume"):
                frame[column] = pd.to_numeric(frame[column], errors="coerce")
            frame = frame[["open", "high", "low", "close", "volume"]].dropna()
            # Ignore the most recent bar because it may still be forming.
            if len(frame) > 1:
                frame = frame.iloc[:-1]
            result[symbol] = frame
    return result


def _to_four_hour(hourly: pd.DataFrame) -> pd.DataFrame:
    if hourly is None or hourly.empty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
    local = hourly.tz_convert(ZoneInfo("America/New_York"))
    grouped = local.resample("4h", origin="start_day", offset="9h30min",
                             label="left", closed="left").agg({
        "open": "first", "high": "max", "low": "min",
        "close": "last", "volume": "sum",
    }).dropna()
    now_local = datetime.now(ZoneInfo("America/New_York"))
    if len(grouped) and grouped.index[-1] + pd.Timedelta(hours=4) > pd.Timestamp(now_local):
        grouped = grouped.iloc[:-1]
    return grouped.tz_convert("UTC")


def _scan_uncached(limit: int, style: str) -> dict[str, Any]:
    headers = _headers()
    end = datetime.now(timezone.utc)
    # The 1h history supplies >200 completed 4h bars for the engine's EMA200 regime.
    ranges = {
        "1Day": end - timedelta(days=520),
        "1Hour": end - timedelta(days=230),
        "15Min": end - timedelta(days=22),
        "5Min": end - timedelta(days=12),
    }
    with httpx.Client(headers=headers, timeout=20.0) as client:
        # The list is intentionally curated for liquidity; no unsupported OTC symbols.
        daily = _fetch_bars(client, list(STOCK_UNIVERSE), "1Day", ranges["1Day"], end)
        hourly = _fetch_bars(client, list(STOCK_UNIVERSE), "1Hour", ranges["1Hour"], end)
        fifteen = _fetch_bars(client, list(STOCK_UNIVERSE), "15Min", ranges["15Min"], end)
        five = _fetch_bars(client, list(STOCK_UNIVERSE), "5Min", ranges["5Min"], end)

    ranked: list[tuple[str, float]] = []
    for symbol, frame in daily.items():
        if frame.empty or symbol not in hourly or symbol not in fifteen or symbol not in five:
            continue
        last = frame.iloc[-1]
        dollar_volume = float(last["close"]) * float(last["volume"])
        if dollar_volume > 0:
            ranked.append((symbol, dollar_volume))
    ranked.sort(key=lambda item: item[1], reverse=True)

    engine = SignalEngine()
    opportunities = []
    scanned = 0
    for symbol, dollar_volume in ranked[:limit]:
        four_hour = _to_four_hour(hourly[symbol])
        frames = {
            "1d": daily[symbol],
            "4h": four_hour,
            "1h": hourly[symbol],
            "15m": fifteen[symbol],
            "5m": five[symbol],
        }
        scanned += 1
        required = ("4h", "1h", "15m", "5m") if style == "scalp" else (
            ("1d", "4h", "1h") if style == "swing" else ("1d", "4h", "1h", "15m")
        )
        if any(len(frames[key]) < 50 for key in required):
            continue
        if style != "scalp" and len(frames["1d"]) < 205:
            continue
        if style == "scalp" and len(frames["4h"]) < 205:
            continue
        signal = engine.analyze_pair(symbol, frames, volume_24h=dollar_volume, style=style)
        if signal:
            opportunities.append({
                **signal,
                "market": "US_STOCKS",
                "provider": "Alpaca",
                "feed": provider_status()["feed"].upper(),
                "dollar_volume": round(dollar_volume, 2),
                "risk_note": "Research ranking only; not an execution recommendation.",
            })
    opportunities.sort(key=lambda row: (row.get("score", 0), row.get("rr", 0)), reverse=True)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "universe": "us_stocks",
        "style": style,
        "provider": "Alpaca",
        "feed": provider_status()["feed"].upper(),
        "scanned": scanned,
        "universe_size": len(STOCK_UNIVERSE),
        "opportunities": opportunities,
        "stale": False,
        "cached": False,
        "cache_ttl_seconds": CACHE_TTL_SECONDS,
        "data_note": provider_status()["note"] + " Scanner universe: curated liquid US equities; not every listed stock.",
    }


def scan_us_stocks(limit: int = 20, style: str = "day") -> dict[str, Any]:
    if not 1 <= int(limit) <= 30:
        raise ValueError("limit must be between 1 and 30")
    if style not in ("scalp", "day", "swing"):
        raise ValueError("style must be scalp, day, or swing")
    key = (int(limit), style, provider_status()["feed"])
    cached = _CACHE.get(key)
    now = monotonic()
    if cached and now - cached[0] <= CACHE_TTL_SECONDS:
        value = deepcopy(cached[1])
        value["cached"] = True
        return value
    with _LOCK:
        cached = _CACHE.get(key)
        if cached and monotonic() - cached[0] <= CACHE_TTL_SECONDS:
            value = deepcopy(cached[1])
            value["cached"] = True
            return value
        try:
            value = _scan_uncached(int(limit), style)
            _CACHE[key] = (monotonic(), deepcopy(value))
            return value
        except Exception as exc:
            cached = _CACHE.get(key)
            if cached and monotonic() - cached[0] <= 900:
                value = deepcopy(cached[1])
                value["cached"] = True
                value["stale"] = True
                value["warning"] = f"Live stock refresh failed; showing last successful scan ({type(exc).__name__})."
                return value
            raise

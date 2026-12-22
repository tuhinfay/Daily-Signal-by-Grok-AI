"""Isolated Binance Spot market scanner. It never calls USD-M Futures endpoints."""
from __future__ import annotations

import time
from typing import Any

import ccxt
import pandas as pd

import config
from .signal_engine import SignalEngine

_LEVERAGED_BASE_TOKENS = ("UP", "DOWN", "BULL", "BEAR", "2L", "2S", "3L", "3S")
_STABLE_OR_FIAT_BASES = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "USDE", "BUSD", "USTC", "USDD", "EUR", "GBP"}
_TIMEFRAMES = ("5m", "15m", "1h", "4h", "1d")


def _spot_symbol(market: dict) -> str | None:
    if not isinstance(market, dict):
        return None
    base = str(market.get("base") or "").upper()
    quote = str(market.get("quote") or "").upper()
    if (not base or base in _STABLE_OR_FIAT_BASES or quote != "USDT"
            or market.get("spot") is not True or market.get("active") is False
            or any(base.endswith(x) for x in _LEVERAGED_BASE_TOKENS)):
        return None
    return f"{base}USDT"


def scan_spot_signals(limit: int = 12, min_volume: float | None = None) -> dict[str, Any]:
    """Scan liquid active Spot USDT pairs using the shared technical engine (BUY only)."""
    client = ccxt.binance({
        "enableRateLimit": True,
        "timeout": 10000,
        "options": {"defaultType": "spot"},
    })
    scanned = 0
    errors = []
    signals = []
    try:
        markets = client.load_markets()
        eligible = {_spot_symbol(market): market for market in markets.values()}
        eligible.pop(None, None)
        tickers = client.fetch_tickers()
        threshold = float(config.MIN_VOLUME_USDT if min_volume is None else min_volume)
        ranked = []
        for symbol, market in eligible.items():
            ticker = tickers.get(market.get("symbol")) or tickers.get(symbol) or {}
            quote_volume = ticker.get("quoteVolume")
            if quote_volume is None:
                quote_volume = (ticker.get("info") or {}).get("quoteVolume")
            try:
                volume = float(quote_volume or 0)
                price = float(ticker.get("last") or 0)
            except (TypeError, ValueError, OverflowError):
                continue
            if volume >= threshold and price > 0:
                ranked.append((symbol, volume, price, market.get("symbol")))
        ranked.sort(key=lambda row: row[1], reverse=True)

        engine = SignalEngine()
        for symbol, volume, price, ccxt_symbol in ranked[:max(1, min(int(limit), 26))]:
            data = {}
            for timeframe in _TIMEFRAMES:
                try:
                    rows = client.fetch_ohlcv(
                        ccxt_symbol, timeframe=timeframe,
                        limit=int(config.CANDLE_LIMIT.get(timeframe, 120)),
                    ) or []
                    if len(rows) >= 52:
                        frame = pd.DataFrame(
                            rows, columns=["timestamp", "open", "high", "low", "close", "volume"]
                        )
                        frame["timestamp"] = pd.to_datetime(frame["timestamp"], unit="ms")
                        frame = frame.set_index("timestamp")
                        for column in ("open", "high", "low", "close", "volume"):
                            frame[column] = pd.to_numeric(frame[column], errors="coerce")
                        data[timeframe] = frame.dropna()
                except Exception as exc:
                    errors.append(f"{symbol} {timeframe}: {str(exc)[:100]}")
            scanned += 1
            if len(data) < 4:
                continue
            for style in ("scalp", "day", "swing"):
                try:
                    result = engine.analyze_pair(symbol, data, volume_24h=volume, style=style)
                except Exception as exc:
                    errors.append(f"{symbol} {style}: {str(exc)[:100]}")
                    continue
                if not result or str(result.get("side") or "").upper() != "LONG":
                    continue
                result.update({
                    "market_type": "SPOT",
                    "market_label": "SPOT",
                    "display_side": "BUY",
                    "market_price": price,
                    "volume_24h": volume,
                    "styles": [style],
                    "market_structure": {},
                    "order_flow": None,
                })
                signals.append(result)
        signals.sort(key=lambda row: (int(row.get("score") or 0), float(row.get("volume_24h") or 0)), reverse=True)
        return {
            "market_type": "SPOT",
            "signals": signals,
            "scanned_count": scanned,
            "universe_size": len(ranked),
            "updated_at": time.time(),
            "error": None if signals else ("; ".join(errors[:2]) if errors else None),
            "errors": errors[:10],
        }
    finally:
        try:
            client.close()
        except Exception:
            pass
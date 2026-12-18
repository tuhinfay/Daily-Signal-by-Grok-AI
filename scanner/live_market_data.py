"""Normalized per-exchange live ticker access with WebSocket-first / REST fallback.

The manager owns long-lived CCXT Pro clients per exchange. If a venue has no
working WebSocket adapter, a public REST ticker is returned with its source and
timestamp so callers can distinguish live stream data from fallback snapshots.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Dict

from scanner.market_data_adapters import (
    create_public_market_data_client,
    create_websocket_market_data_client,
)


def _clean_symbol(value: str) -> str:
    return str(value or "").upper().replace("/", "").replace(":USDT", "")


def _resolve_market(client: Any, requested_symbol: str) -> str:
    markets = client.load_markets() or {}
    wanted = _clean_symbol(requested_symbol)
    direct = markets.get(requested_symbol)
    if direct and direct.get("active") is not False:
        return str(direct.get("symbol") or requested_symbol)
    for market in markets.values():
        if market.get("active") is False:
            continue
        base = str(market.get("base") or "").upper()
        quote = str(market.get("quote") or "").upper()
        settle = str(market.get("settle") or quote).upper()
        if _clean_symbol(base + quote) == wanted and quote in ("USDT", "USDC") and settle in ("USDT", "USDC"):
            return str(market.get("symbol") or "")
    raise RuntimeError(f"MARKET_NOT_FOUND:{requested_symbol}")


def _normalize_ticker(exchange_id: str, symbol: str, ticker: dict, source: str) -> dict:
    ticker = ticker or {}
    info = ticker.get("info") or {}
    last = ticker.get("last") or ticker.get("close") or ticker.get("mark") or info.get("markPrice")
    timestamp = ticker.get("timestamp")
    now_ms = int(time.time() * 1000)
    try:
        last_value = float(last) if last is not None else None
    except (TypeError, ValueError):
        last_value = None
    try:
        stamp = int(timestamp) if timestamp is not None else now_ms
    except (TypeError, ValueError):
        stamp = now_ms
    return {
        "exchange": exchange_id,
        "symbol": symbol,
        "last": last_value,
        "bid": ticker.get("bid"),
        "ask": ticker.get("ask"),
        "timestamp": stamp,
        "received_at": now_ms,
        "age_ms": max(0, now_ms - stamp),
        "source": source,
        "status": "ok" if last_value is not None and last_value > 0 else "unavailable",
    }


class LiveMarketDataManager:
    def __init__(self):
        self._websocket_clients: Dict[str, Any] = {}
        self._client_lock = asyncio.Lock()
        # Avoid hammering unsupported or disconnected streams on every poll.
        self._ws_failures: Dict[str, int] = {}
        self._ws_retry_after: Dict[str, float] = {}
        self._ws_last_error: Dict[str, str] = {}

    async def _websocket_client(self, exchange_id: str):
        async with self._client_lock:
            client = self._websocket_clients.get(exchange_id)
            if client is None:
                client = create_websocket_market_data_client(exchange_id)
                self._websocket_clients[exchange_id] = client
            return client

    async def watch_ticker(self, exchange_id: str, symbol: str) -> dict:
        """Wait for one ticker update from a persistent venue WebSocket client."""
        client = await self._websocket_client(exchange_id)
        market_symbol = await asyncio.to_thread(_resolve_market, client, symbol)
        watcher = getattr(client, "watch_ticker", None)
        if not callable(watcher):
            raise RuntimeError("WEBSOCKET_TICKER_UNSUPPORTED")
        ticker = await watcher(market_symbol)
        result = _normalize_ticker(exchange_id, market_symbol, ticker, "websocket")
        if result["status"] != "ok":
            raise RuntimeError("WEBSOCKET_TICKER_HAS_NO_VALID_LAST_PRICE")
        return result

    async def fetch_ticker_fallback(self, exchange_id: str, symbol: str) -> dict:
        """Fetch a public REST ticker when the stream is unavailable or stale."""
        client = await asyncio.to_thread(create_public_market_data_client, exchange_id)
        try:
            market_symbol = await asyncio.to_thread(_resolve_market, client, symbol)
            ticker = await asyncio.to_thread(client.fetch_ticker, market_symbol)
            result = _normalize_ticker(exchange_id, market_symbol, ticker, "rest_fallback")
            if result["status"] != "ok":
                raise RuntimeError("REST_TICKER_HAS_NO_VALID_LAST_PRICE")
            return result
        finally:
            close = getattr(client, "close", None)
            if callable(close):
                await asyncio.to_thread(close)

    async def get_ticker(self, exchange_id: str, symbol: str, max_age_ms: int = 5000) -> dict:
        """Prefer a fresh WebSocket tick; fall back to a public REST snapshot."""
        key = f"{str(exchange_id).lower()}:{_clean_symbol(symbol)}"
        websocket_error = None
        now = time.monotonic()
        retry_after = self._ws_retry_after.get(key, 0.0)
        delay = 0.0
        if now < retry_after:
            websocket_error = self._ws_last_error.get(key) or "WEBSOCKET_BACKOFF"
        else:
            try:
                result = await self.watch_ticker(exchange_id, symbol)
                if result["age_ms"] <= max(0, int(max_age_ms)):
                    self._ws_failures.pop(key, None)
                    self._ws_retry_after.pop(key, None)
                    self._ws_last_error.pop(key, None)
                    return result
                websocket_error = "WEBSOCKET_TICKER_STALE"
            except Exception as exc:
                websocket_error = str(exc)[:180]
            failures = min(8, self._ws_failures.get(key, 0) + 1)
            self._ws_failures[key] = failures
            delay = min(60.0, 2.0 ** failures)
            self._ws_retry_after[key] = now + delay
            self._ws_last_error[key] = websocket_error
        try:
            result = await self.fetch_ticker_fallback(exchange_id, symbol)
            result["websocket_error"] = websocket_error
            result["websocket_retry_in_seconds"] = round(max(0.0, (retry_after if now < retry_after else now + delay) - now), 1)
            return result
        except Exception as exc:
            return {
                "exchange": exchange_id, "symbol": symbol, "status": "unavailable",
                "source": "none", "last": None, "websocket_error": websocket_error,
                "rest_error": str(exc)[:180], "received_at": int(time.time() * 1000),
            }

    async def close(self):
        """Close all persistent WebSocket clients during application shutdown."""
        async with self._client_lock:
            clients = list(self._websocket_clients.values())
            self._websocket_clients.clear()
        for client in clients:
            close = getattr(client, "close", None)
            if callable(close):
                result = close()
                if asyncio.iscoroutine(result):
                    await result


live_market_data = LiveMarketDataManager()

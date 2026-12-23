"""Official public liquidation streams from Binance, Bybit and Gate.io.

Exchange-reported events are sampled by each venue (not complete liquidation
ledgers), retained in memory for at most 24 hours, and need no API credentials.
"""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict

import httpx
import websocket

_lock = threading.Lock()
_orders: Dict[str, Dict[str, Any]] = {}
_bybit_orders: Dict[str, Dict[str, Any]] = {}
_gate_orders: Dict[str, Dict[str, Any]] = {}
_gate_contract_multipliers: Dict[str, float] = {}
_MAX_EVENTS_PER_FEED = 12000
_PRUNE_INTERVAL_SECONDS = 30.0
_last_prune_at: Dict[int, float] = {}
_started_at = None
_bybit_started_at = None
_gate_started_at = None
_connected = False
_bybit_connected = False
_gate_connected = False
_thread_started = False
_bybit_thread_started = False
_gate_thread_started = False


def _on_open(_ws):
    global _connected, _started_at
    with _lock:
        _connected = True
        if _started_at is None:
            _started_at = datetime.now(timezone.utc).isoformat()


def _on_close(_ws, _status, _message):
    global _connected
    with _lock:
        _connected = False


def _on_error(_ws, error):
    print(f"[liquidation-feed:binance] websocket error: {error}")


def _prune_orders(target: Dict[str, Dict[str, Any]]) -> None:
    """Retain at most 24h of events and a hard per-venue memory ceiling."""
    now = time.monotonic()
    target_id = id(target)
    # Enforce the hard cap on every call, but scan timestamps at most every 30s per feed.
    while len(target) > _MAX_EVENTS_PER_FEED:
        target.pop(next(iter(target)), None)
    if now - _last_prune_at.get(target_id, 0.0) < _PRUNE_INTERVAL_SECONDS:
        return
    cutoff = int(time.time() * 1000) - 86_400_000
    for old_key, old_row in list(target.items()):
        if int(old_row.get("timestamp_ms") or 0) < cutoff:
            target.pop(old_key, None)
    while len(target) > _MAX_EVENTS_PER_FEED:
        target.pop(next(iter(target)), None)
    _last_prune_at[target_id] = now


def _on_message(_ws, message):
    try:
        payload = json.loads(message)
        event = payload.get("o") or {}
        symbol = str(event.get("s") or "").upper()
        side = str(event.get("S") or "").upper()
        order_id = str(event.get("i") or "")
        event_ms = int(event.get("T") or payload.get("E") or 0)
        price = float(event.get("ap") or event.get("p") or 0)
        executed_qty = float(event.get("z") or event.get("q") or 0)
        if not symbol or side not in ("BUY", "SELL") or not order_id or event_ms <= 0 or price <= 0 or executed_qty <= 0:
            return
        row = {
            "exchange": "Binance",
            "symbol": symbol,
            "liquidated_side": "LONG" if side == "SELL" else "SHORT",
            "timestamp_ms": event_ms,
            "notional_usdt": price * executed_qty,
        }
        key = symbol + ":" + order_id
        with _lock:
            old = _orders.get(key)
            if old is None or row["notional_usdt"] > old["notional_usdt"]:
                _orders[key] = row
            _prune_orders(_orders)
    except Exception as exc:
        print(f"[liquidation-feed:binance] message parse failed: {exc}")


def _record_bybit_event(event: Dict[str, Any], envelope_ts: int | None = None) -> None:
    symbol = str(event.get("s") or "").upper()
    side = str(event.get("S") or "").lower()
    event_ms = int(event.get("T") or envelope_ts or 0)
    price = float(event.get("p") or 0)
    quantity = float(event.get("v") or 0)
    if not symbol.endswith("USDT") or side not in ("buy", "sell") or event_ms <= 0 or price <= 0 or quantity <= 0:
        return
    row = {
        "exchange": "Bybit",
        "symbol": symbol,
        "liquidated_side": "LONG" if side == "buy" else "SHORT",
        "timestamp_ms": event_ms,
        "notional_usdt": price * quantity,
    }
    # Bybit sends snapshots without a unique order ID. Use the event tuple to
    # avoid counting retransmitted copies of the same update twice.
    key = f"{symbol}:{event_ms}:{side}:{price}:{quantity}"
    with _lock:
        _bybit_orders[key] = row
        _prune_orders(_bybit_orders)


def _refresh_gate_contract_multipliers() -> None:
    """Load official Gate USDT contract multipliers for quote-notional conversion."""
    try:
        with httpx.Client(timeout=6.0, headers={"User-Agent": "DailySignal/1.0"}) as client:
            response = client.get("https://api.gateio.ws/api/v4/futures/usdt/contracts")
            response.raise_for_status()
            rows = response.json() or []
        multipliers = {}
        for row in rows:
            contract = str(row.get("name") or "").upper()
            try:
                multiplier = abs(float(row.get("quanto_multiplier") or 0))
            except (TypeError, ValueError):
                multiplier = 0
            if contract and multiplier > 0:
                multipliers[contract] = multiplier
        with _lock:
            _gate_contract_multipliers.clear()
            _gate_contract_multipliers.update(multipliers)
        print(f"[liquidation-feed:gate] loaded {len(multipliers)} USDT contract multipliers")
    except Exception as exc:
        print(f"[liquidation-feed:gate] contract multiplier discovery failed: {exc}")


def _record_gate_event(event: Dict[str, Any], envelope_ts: int | None = None) -> None:
    contract = str(event.get("contract") or "").upper()
    if not contract.endswith("_USDT"):
        return
    try:
        size, price = float(event.get("size") or 0), float(event.get("price") or 0)
        event_ms = int(event.get("time_ms") or event.get("time") or envelope_ts or 0)
    except (TypeError, ValueError):
        return
    if not size or price <= 0 or event_ms <= 0:
        return
    with _lock:
        multiplier = _gate_contract_multipliers.get(contract)
    if multiplier is None or multiplier <= 0:
        return
    row = {
        "exchange": "Gate.io", "symbol": contract.replace("_", ""),
        "liquidated_side": "SHORT" if size > 0 else "LONG",
        "timestamp_ms": event_ms,
        "notional_usdt": price * abs(size) * multiplier,
    }
    key = f"{contract}:{event_ms}:{size}:{price}"
    with _lock:
        _gate_orders[key] = row
        _prune_orders(_gate_orders)


def _gate_on_message(_ws, message):
    try:
        payload = json.loads(message)
        if payload.get("channel") != "futures.public_liquidates" or payload.get("event") != "update":
            return
        envelope_ts = int(payload.get("time_ms") or 0)
        for event in payload.get("result") or []:
            if isinstance(event, dict):
                _record_gate_event(event, envelope_ts)
    except Exception as exc:
        print(f"[liquidation-feed:gate] message parse failed: {exc}")


def _gate_application_ping(ws):
    while getattr(ws, "keep_running", False):
        try:
            ws.send(json.dumps({"time": int(time.time()), "channel": "futures.ping"}))
        except Exception:
            return
        time.sleep(10)


def _gate_on_open(ws):
    global _gate_connected, _gate_started_at
    with _lock:
        _gate_connected = True
        if _gate_started_at is None:
            _gate_started_at = datetime.now(timezone.utc).isoformat()
    ws.send(json.dumps({
        "time": int(time.time()), "channel": "futures.public_liquidates",
        "event": "subscribe", "payload": ["!all"],
    }))
    threading.Thread(target=_gate_application_ping, args=(ws,), daemon=True,
                     name="gate-liquidation-ping").start()
    threading.Thread(target=_refresh_gate_contract_multipliers, daemon=True,
                     name="gate-contract-multipliers").start()


def _gate_on_close(_ws, _status, _message):
    global _gate_connected
    with _lock:
        _gate_connected = False


def _gate_on_error(_ws, error):
    print(f"[liquidation-feed:gate] websocket error: {error}")


def _bybit_on_message(_ws, message):
    try:
        payload = json.loads(message)
        envelope_ts = int(payload.get("ts") or 0)
        for event in payload.get("data") or []:
            if isinstance(event, dict):
                _record_bybit_event(event, envelope_ts)
    except Exception as exc:
        print(f"[liquidation-feed:bybit] message parse failed: {exc}")


def _bybit_symbols() -> list[str]:
    # Subscribe to the 100 most liquid USDT linear perpetuals. Bybit requires
    # one allLiquidation topic per symbol, unlike Binance's all-market stream.
    try:
        with httpx.Client(timeout=5.0, headers={"User-Agent": "DailySignal/1.0"}) as client:
            response = client.get("https://api.bybit.com/v5/market/tickers", params={"category": "linear"})
            response.raise_for_status()
            payload = response.json()
        if int(payload.get("retCode", -1)) != 0:
            raise RuntimeError("Bybit ticker API returned non-zero retCode")
        rows = (payload.get("result") or {}).get("list") or []
        rows = [row for row in rows if str(row.get("symbol") or "").endswith("USDT")]
        rows.sort(key=lambda row: float(row.get("turnover24h") or 0), reverse=True)
        symbols = [str(row["symbol"]) for row in rows[:100] if row.get("symbol")]
        if symbols:
            return symbols
    except Exception as exc:
        print(f"[liquidation-feed:bybit] ticker discovery failed; using fallback symbols: {exc}")
    return ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT", "ADAUSDT", "LINKUSDT", "AVAXUSDT", "LTCUSDT"]


def _bybit_on_open(ws):
    global _bybit_connected, _bybit_started_at
    with _lock:
        _bybit_connected = True
        if _bybit_started_at is None:
            _bybit_started_at = datetime.now(timezone.utc).isoformat()
    symbols = _bybit_symbols()
    topics = [f"allLiquidation.{symbol}" for symbol in symbols]
    for start in range(0, len(topics), 50):
        ws.send(json.dumps({"op": "subscribe", "args": topics[start:start + 50]}))
    print(f"[liquidation-feed:bybit] subscribed to {len(topics)} linear USDT symbols")


def _bybit_on_close(_ws, _status, _message):
    global _bybit_connected
    with _lock:
        _bybit_connected = False


def _bybit_on_error(_ws, error):
    print(f"[liquidation-feed:bybit] websocket error: {error}")


def start_liquidation_feed():
    global _thread_started, _bybit_thread_started, _gate_thread_started
    with _lock:
        if not _thread_started:
            _thread_started = True
            start_binance = True
        else:
            start_binance = False
        if not _bybit_thread_started:
            _bybit_thread_started = True
            start_bybit = True
        else:
            start_bybit = False
        if not _gate_thread_started:
            _gate_thread_started = True
            start_gate = True
        else:
            start_gate = False

    if start_binance:
        def run_binance():
            while True:
                try:
                    ws = websocket.WebSocketApp(
                        "wss://fstream.binance.com/market/ws/!forceOrder@arr",
                        on_open=_on_open,
                        on_message=_on_message,
                        on_error=_on_error,
                        on_close=_on_close,
                    )
                    ws.run_forever(ping_interval=120, ping_timeout=20)
                except Exception as exc:
                    print(f"[liquidation-feed:binance] reconnecting after error: {exc}")
                with _lock:
                    global _connected
                    _connected = False
                time.sleep(5)
        threading.Thread(target=run_binance, name="binance-liquidation-feed", daemon=True).start()

    if start_bybit:
        def run_bybit():
            while True:
                try:
                    ws = websocket.WebSocketApp(
                        "wss://stream.bybit.com/v5/public/linear",
                        on_open=_bybit_on_open,
                        on_message=_bybit_on_message,
                        on_error=_bybit_on_error,
                        on_close=_bybit_on_close,
                    )
                    ws.run_forever(ping_interval=20, ping_timeout=10)
                except Exception as exc:
                    print(f"[liquidation-feed:bybit] reconnecting after error: {exc}")
                with _lock:
                    global _bybit_connected
                    _bybit_connected = False
                time.sleep(5)
        threading.Thread(target=run_bybit, name="bybit-liquidation-feed", daemon=True).start()

    if start_gate:
        def run_gate():
            while True:
                try:
                    ws = websocket.WebSocketApp(
                        "wss://fx-ws.gateio.ws/v4/ws/usdt",
                        on_open=_gate_on_open,
                        on_message=_gate_on_message,
                        on_error=_gate_on_error,
                        on_close=_gate_on_close,
                    )
                    ws.run_forever(ping_interval=20, ping_timeout=10)
                except Exception as exc:
                    print(f"[liquidation-feed:gate] reconnecting after error: {exc}")
                with _lock:
                    global _gate_connected
                    _gate_connected = False
                time.sleep(5)
        threading.Thread(target=run_gate, name="gate-liquidation-feed", daemon=True).start()


def get_liquidation_summary(symbol: str) -> Dict[str, Any]:
    clean = str(symbol or "").upper().replace("/", "").split(":")[0]
    now_ms = int(time.time() * 1000)
    windows = {"1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}
    with _lock:
        binance_rows = [dict(row) for row in _orders.values() if row["symbol"] == clean]
        bybit_rows = [dict(row) for row in _bybit_orders.values() if row["symbol"] == clean]
        gate_rows = [dict(row) for row in _gate_orders.values() if row["symbol"] == clean]
        started = _started_at
        bybit_started = _bybit_started_at
        gate_started = _gate_started_at
        binance_connected = _connected
        bybit_connected = _bybit_connected
        gate_connected = _gate_connected

    all_rows = binance_rows + bybit_rows + gate_rows
    result = {}
    for label, duration in windows.items():
        selected = [row for row in all_rows if now_ms - duration <= row["timestamp_ms"] <= now_ms]
        long_usdt = sum(row["notional_usdt"] for row in selected if row["liquidated_side"] == "LONG")
        short_usdt = sum(row["notional_usdt"] for row in selected if row["liquidated_side"] == "SHORT")
        by_exchange = {}
        for exchange in ("Binance", "Bybit", "Gate.io"):
            exchange_rows = [row for row in selected if row["exchange"] == exchange]
            by_exchange[exchange.lower()] = {
                "long_usdt": round(sum(row["notional_usdt"] for row in exchange_rows if row["liquidated_side"] == "LONG"), 2),
                "short_usdt": round(sum(row["notional_usdt"] for row in exchange_rows if row["liquidated_side"] == "SHORT"), 2),
                "orders": len(exchange_rows),
            }
        result[label] = {
            "long_usdt": round(long_usdt, 2),
            "short_usdt": round(short_usdt, 2),
            "total_usdt": round(long_usdt + short_usdt, 2),
            "orders": len(selected),
            "by_exchange": by_exchange,
        }

    active_sources = []
    if binance_connected or started:
        active_sources.append("Binance WS")
    if bybit_connected or bybit_started:
        active_sources.append("Bybit WS")
    if gate_connected or gate_started:
        active_sources.append("Gate.io WS")
    return {
        "timeframes": result,
        "source": " + ".join(active_sources) if active_sources else "Binance + Bybit public WebSocket",
        "sources": {
            "binance": {"connected": binance_connected, "collected_since": started, "events_24h": len(binance_rows)},
            "bybit": {"connected": bybit_connected, "collected_since": bybit_started, "events_24h": len(bybit_rows)},
            "gate": {"connected": gate_connected, "collected_since": gate_started, "events_24h": len(gate_rows)},
        },
        "connected": binance_connected or bybit_connected or gate_connected,
        "collected_since": started or bybit_started or gate_started,
        "historical": False,
    }

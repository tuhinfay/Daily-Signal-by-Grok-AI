"""Isolated Spot paper-account and guarded Spot exchange helpers.

This module deliberately has no dependency on the Futures trade/account state.
"""
from __future__ import annotations

import math
import os
from typing import Any


def normalize_spot_symbol(raw: str) -> str:
    value = str(raw or "").upper().replace("/", "").replace(":USDT", "").replace("-", "")
    if not value.endswith("USDT") or len(value) <= 4:
        raise ValueError("Only USDT-quoted Spot pairs are supported")
    base = value[:-4]
    if base in {"USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDE"}:
        raise ValueError("Stablecoin-to-stablecoin Spot pairs are not supported")
    return base + "/USDT"


def validate_levels(entry: float, stop_loss: float, tp1: float, tp2: float | None = None) -> None:
    values = [entry, stop_loss, tp1] + ([tp2] if tp2 is not None else [])
    if any(not math.isfinite(float(v)) or float(v) <= 0 for v in values):
        raise ValueError("Entry, Stop Loss and Take Profit prices must be positive numbers")
    if not stop_loss < entry < tp1:
        raise ValueError("Spot BUY requires Stop Loss < Entry < TP1")
    if tp2 is not None and tp2 <= tp1:
        raise ValueError("TP2 must be higher than TP1")


def create_paper_position(book: dict, *, symbol: str, entry: float, stop_loss: float,
                          tp1: float, tp2: float | None = None, notional: float = 50.0,
                          order_type: str = "MARKET", limit_price: float | None = None,
                          fee_rate: float = 0.001, trade_id: str) -> dict:
    symbol = normalize_spot_symbol(symbol)
    entry = float(entry); stop_loss = float(stop_loss); tp1 = float(tp1)
    tp2 = float(tp2) if tp2 is not None else None
    validate_levels(entry, stop_loss, tp1, tp2)
    notional = float(notional)
    if not math.isfinite(notional) or notional <= 0:
        raise ValueError("Position value must be greater than zero")
    order_type = str(order_type or "MARKET").upper()
    if order_type not in ("MARKET", "LIMIT"):
        raise ValueError("Spot order type must be MARKET or LIMIT")
    fill_price = entry if order_type == "MARKET" else float(limit_price or entry)
    if fill_price <= 0:
        raise ValueError("Limit price must be positive")
    qty = notional / fill_price
    entry_fee = notional * fee_rate
    required = notional + entry_fee
    if required > float(book.get("cash_usdt") or 0):
        raise ValueError("Insufficient Spot paper USDT balance")
    pending = order_type == "LIMIT"
    position = {
        "id": trade_id, "market_type": "SPOT", "symbol": symbol.replace("/", ""),
        "side": "LONG", "display_side": "BUY", "status": "PENDING" if pending else "OPEN",
        "order_type": order_type, "entry": fill_price, "average_entry": fill_price,
        "qty": qty, "remaining_qty": qty, "initial_qty": qty,
        "notional": notional, "position_value": notional, "entry_fee": entry_fee, "entry_fee_remaining": entry_fee,
        "trading_fees_usdt": entry_fee, "pnl_source": "spot_paper_net_fees", "closed_qty": 0.0, "exit_value": 0.0,
        "stop_loss": stop_loss, "initial_stop_loss": stop_loss, "tp1": tp1, "tp2": tp2,
        "tp1_filled": False, "tp2_filled": False, "current_price": fill_price if not pending else None,
        "unrealized_pnl": 0.0, "realized_pnl": 0.0, "pnl_pct": 0.0,
        "created_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        "fee_rate": fee_rate, "paper": True,
    }
    if not pending:
        book["cash_usdt"] = round(float(book["cash_usdt"]) - required, 8)
    book.setdefault("positions", []).append(position)
    return position


def mark_paper_positions(book: dict, prices: dict[str, float], fee_rate: float = 0.001) -> list[dict]:
    """Apply price updates; if SL and TP occur in one sample, resolve SL first."""
    events = []
    for pos in book.get("positions", []):
        if pos.get("status") not in ("OPEN", "PENDING"):
            continue
        price = float(prices.get(str(pos.get("symbol") or ""), 0) or 0)
        if price <= 0:
            continue
        if pos["status"] == "PENDING":
            if price > float(pos["entry"]):
                continue
            qty = float(pos["notional"]) / price
            notional = qty * price
            fee = notional * fee_rate
            if notional + fee > float(book.get("cash_usdt") or 0):
                pos["status"] = "REJECTED"; pos["close_reason"] = "Insufficient balance at limit fill"
                events.append({"id": pos["id"], "event": "REJECTED"}); continue
            book["cash_usdt"] = round(float(book["cash_usdt"]) - notional - fee, 8)
            pos.update({"status": "OPEN", "entry": price, "average_entry": price,
                        "qty": qty, "remaining_qty": qty, "initial_qty": qty,
                        "entry_fee": fee, "entry_fee_remaining": fee, "trading_fees_usdt": fee,
                        "current_price": price, "filled_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()})
            events.append({"id": pos["id"], "event": "FILLED"})
            continue
        pos["current_price"] = price
        qty = float(pos.get("remaining_qty") or 0)
        entry = float(pos.get("average_entry") or pos.get("entry") or price)
        pos["unrealized_pnl"] = round((price - entry) * qty - float(pos.get("entry_fee_remaining") or 0), 8)
        pos["position_value"] = round(price * qty, 8)
        pos["pnl_pct"] = round(float(pos["unrealized_pnl"]) / max(float(pos.get("notional") or 1),1e-12) * 100, 4)
        sl = float(pos.get("stop_loss") or 0); tp1 = float(pos.get("tp1") or 0); tp2 = float(pos.get("tp2") or 0)
        # Conservative OHLC-agnostic resolution: never award a TP when SL is also crossed.
        if sl and price <= sl:
            _close_spot_qty(book, pos, qty, price, fee_rate, "SL")
            events.append({"id": pos["id"], "event": "CLOSED_SL"}); continue
        if tp2 and price >= tp2 and pos.get("tp1_filled"):
            _close_spot_qty(book, pos, qty, tp2, fee_rate, "TP2")
            events.append({"id": pos["id"], "event": "CLOSED_TP2"}); continue
        if tp1 and price >= tp1 and not pos.get("tp1_filled"):
            close_qty = qty if not tp2 else qty * 0.4
            _close_spot_qty(book, pos, close_qty, tp1, fee_rate, "TP1", final=not tp2)
            pos["tp1_filled"] = True
            if tp2 and pos.get("status") == "OPEN":
                pos["stop_loss"] = max(sl, entry * (1 + 0.001))
                pos["unrealized_pnl"] = round((price-entry)*float(pos.get("remaining_qty") or 0)-float(pos.get("entry_fee_remaining") or 0),8)
                pos["pnl_pct"] = round(float(pos["unrealized_pnl"])/max(float(pos.get("notional") or 1),1e-12)*100,4)
                pos["position_value"] = round(price*float(pos.get("remaining_qty") or 0),8)
                events.append({"id": pos["id"], "event": "TP1_PARTIAL"})
            else:
                events.append({"id": pos["id"], "event": "CLOSED_TP1"})
    book["equity_usdt"] = round(float(book.get("cash_usdt") or 0) + sum(
        float(p.get("remaining_qty") or 0) * float(p.get("current_price") or p.get("entry") or 0)
        for p in book.get("positions", []) if p.get("status") == "OPEN"), 8)
    return events


def close_paper_position(book: dict, trade_id: str, price: float, fee_rate: float = 0.001) -> dict:
    for pos in book.get("positions", []):
        if str(pos.get("id")) != str(trade_id):
            continue
        if pos.get("status") == "PENDING":
            pos.update({"status":"CANCELED","close_reason":"Canceled before fill"})
            return pos
        if pos.get("status") != "OPEN":
            raise ValueError("Spot position is not open")
        qty=float(pos.get("remaining_qty") or 0)
        if qty<=0: raise ValueError("Spot position has no remaining quantity")
        _close_spot_qty(book,pos,qty,float(price),fee_rate,"MANUAL",final=True)
        book["equity_usdt"]=round(float(book.get("cash_usdt") or 0)+sum(float(p.get("remaining_qty") or 0)*float(p.get("current_price") or p.get("entry") or 0) for p in book.get("positions",[]) if p.get("status")=="OPEN"),8)
        return pos
    raise ValueError("Spot trade not found")


def _close_spot_qty(book: dict, pos: dict, qty: float, price: float, fee_rate: float,
                    reason: str, final: bool = False) -> None:
    remaining = max(0.0, float(pos.get("remaining_qty") or 0) - qty)
    proceeds = qty * price
    fee = proceeds * fee_rate
    realized = (price - float(pos.get("average_entry") or pos.get("entry") or price)) * qty - fee
    fee_remaining = float(pos.get("entry_fee_remaining") or 0)
    entry_fee_share = fee_remaining * (qty / max(float(pos.get("remaining_qty") or qty), 1e-12))
    realized -= entry_fee_share
    pos["entry_fee_remaining"] = max(0.0, fee_remaining - entry_fee_share)
    book["realized_pnl_usdt"] = round(float(book.get("realized_pnl_usdt") or 0) + realized, 8)
    pos["trading_fees_usdt"] = round(float(pos.get("trading_fees_usdt") or 0) + fee, 8)
    pos["closed_qty"] = round(float(pos.get("closed_qty") or 0) + qty, 12)
    pos["exit_value"] = round(float(pos.get("exit_value") or 0) + proceeds, 8)
    pos["average_close_price"] = round(float(pos["exit_value"]) / max(float(pos["closed_qty"]),1e-12), 12)
    pos["close_price"] = pos["average_close_price"]
    pos["cash_exit_fee_total"] = round(float(pos.get("cash_exit_fee_total") or 0) + fee, 8)
    book["cash_usdt"] = round(float(book.get("cash_usdt") or 0) + proceeds - fee, 8)
    pos["realized_pnl"] = round(float(pos.get("realized_pnl") or 0) + realized, 8)
    pos["remaining_qty"] = remaining
    pos["last_exit_price"] = price
    pos["last_exit_reason"] = reason
    if final or remaining <= 1e-12:
        pos.update({"status": "CLOSED", "hit": reason, "close_reason": reason,
                    "closed_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
                    "unrealized_pnl": 0.0, "pnl_pct": round(float(pos.get("realized_pnl") or 0) / max(float(pos.get("notional") or 1), 1e-12) * 100, 4)})


def create_spot_exchange(exchange_id: str, mode: str = "live"):
    """Create a dedicated Spot CCXT client; Futures clients are never reused."""
    exchange_id = str(exchange_id or "").lower()
    mode = str(mode or "live").lower()
    if exchange_id not in ("binance", "bybit") or mode not in ("demo", "live"):
        raise ValueError("Only Binance/Bybit Spot demo or live are supported")
    from scanner.exchange_manager import _credentials
    credentials = _credentials(exchange_id, mode)
    if not credentials.get("apiKey") or not credentials.get("secret"):
        raise RuntimeError("SPOT_API_NOT_CONFIGURED")
    import ccxt
    cls = getattr(ccxt, exchange_id)
    config = {**credentials, "enableRateLimit": True, "timeout": 12000,
              "options": {"defaultType": "spot", "adjustForTimeDifference": True}}
    client = cls(config)
    if mode == "demo":
        if exchange_id == "binance":
            client.set_sandbox_mode(True)
        else:
            enable_demo = getattr(client, "enable_demo_trading", None)
            if not callable(enable_demo):
                raise RuntimeError("CCXT_UPDATE_REQUIRED_FOR_BYBIT_DEMO_SPOT")
            enable_demo(True)
    return client


def execute_spot_live_entry(exchange_id: str, mode: str, symbol: str, notional: float,
                            stop_loss: float, take_profit: float, client_factory=None) -> dict:
    """Fail-closed Spot entry. Requires exchange-reported native SL and TP support.

    No entry is sent unless both protective capabilities are advertised by CCXT.
    This prevents creating an unprotected live Spot holding.
    """
    client = (client_factory or create_spot_exchange)(exchange_id, mode)
    try:
        markets = client.load_markets()
        market_symbol = normalize_spot_symbol(symbol)
        market = client.market(market_symbol)
        if not market or market.get("spot") is not True or market.get("active") is False:
            raise RuntimeError("SPOT_MARKET_UNAVAILABLE")
        feature = getattr(client, "feature_value", None)
        sl_ok = bool(callable(feature) and feature(market_symbol, "createOrder", "stopLoss"))
        tp_ok = bool(callable(feature) and feature(market_symbol, "createOrder", "takeProfit"))
        if not (sl_ok and tp_ok):
            raise RuntimeError("SPOT_NATIVE_SL_TP_NOT_CONFIRMED; live entry blocked before order submission")
        ticker = client.fetch_ticker(market_symbol)
        price = float(ticker.get("last") or 0)
        if price <= 0:
            raise RuntimeError("SPOT_REFERENCE_PRICE_UNAVAILABLE")
        validate_levels(price, float(stop_loss), float(take_profit))
        if not math.isfinite(float(notional)) or float(notional) <= 0:
            raise RuntimeError("SPOT_NOTIONAL_MUST_BE_POSITIVE")
        amount = float(client.amount_to_precision(market_symbol, float(notional) / price))
        if amount <= 0 or amount * price < float((market.get("limits") or {}).get("cost", {}).get("min") or 0):
            raise RuntimeError("SPOT_ORDER_BELOW_EXCHANGE_MINIMUM")
        params = {"stopLoss": {"triggerPrice": client.price_to_precision(market_symbol, stop_loss)},
                  "takeProfit": {"triggerPrice": client.price_to_precision(market_symbol, take_profit)}}
        order = client.create_order(market_symbol, "market", "buy", amount, None, params)
        if not order or not order.get("id"):
            raise RuntimeError("SPOT_ENTRY_ORDER_NOT_CONFIRMED")
        return {"ok": True, "exchange": exchange_id, "mode": mode, "symbol": market_symbol,
                "order_id": str(order["id"]), "status": order.get("status") or "submitted",
                "amount": amount, "average": order.get("average"),
                "protection": "exchange_response_confirmed"}
    finally:
        try:
            client.close()
        except Exception:
            pass

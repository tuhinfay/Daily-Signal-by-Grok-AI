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
        "order_type": order_type, "entry": fill_price, "original_entry": fill_price, "average_entry": fill_price,
        "qty": qty, "remaining_qty": qty, "initial_qty": qty,
        "notional": notional, "original_notional": notional, "position_value": notional, "entry_fee": entry_fee, "entry_fee_remaining": entry_fee,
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
    """Fail closed until exchange-native protection and lifecycle reconciliation ship.

    The UI/API also reject order submission. This second guard ensures internal callers
    cannot bypass the same safety lock while Spot live-order tracking is incomplete.
    """
    raise RuntimeError(
        "SPOT_EXECUTION_LOCKED: native Spot TP/SL placement, fill reconciliation, "
        "OCO cancellation and emergency-close handling are not yet verified"
    )


def add_paper_dca(book: dict, trade_id: str, price: float, notional: float, fee_rate: float=0.001, reason: str="MANUAL") -> dict:
    price=float(price); notional=float(notional)
    if not math.isfinite(price) or price<=0 or not math.isfinite(notional) or notional<=0: raise ValueError("DCA price and Position Value must be greater than zero")
    pos=next((x for x in book.get("positions",[]) if str(x.get("id"))==str(trade_id)),None)
    if not pos or pos.get("status")!="OPEN" or pos.get("market_type")!="SPOT": raise ValueError("Open Spot position not found")
    if pos.get("tp1_filled"): raise ValueError("Spot DCA is disabled after TP1 has filled")
    if price<=float(pos.get("stop_loss") or 0) or price>=float(pos.get("tp1") or float("inf")):
        raise ValueError("Spot DCA price must remain between the active Stop Loss and TP1")
    fee=notional*fee_rate; required=notional+fee
    if required>float(book.get("cash_usdt") or 0): raise ValueError("Insufficient Spot paper USDT balance for DCA")
    old_qty=float(pos.get("remaining_qty") or 0); old_entry=float(pos.get("average_entry") or pos.get("entry") or price)
    qty=notional/price; new_qty=old_qty+qty; old_notional=float(pos.get("notional") or old_qty*old_entry)
    old_fee=float(pos.get("entry_fee_remaining") or 0)
    pos["average_entry"]=round((old_entry*old_qty+price*qty)/new_qty,12); pos["entry"]=pos["average_entry"]
    pos["qty"]=round(float(pos.get("qty") or old_qty)+qty,12); pos["remaining_qty"]=round(new_qty,12)
    pos["initial_qty"]=round(float(pos.get("initial_qty") or old_qty)+qty,12); pos["notional"]=round(old_notional+notional,8)
    pos["position_value"]=round(new_qty*price,8); pos["entry_fee"]=round(float(pos.get("entry_fee") or 0)+fee,8)
    pos["entry_fee_remaining"]=round(old_fee+fee,8); pos["trading_fees_usdt"]=round(float(pos.get("trading_fees_usdt") or 0)+fee,8)
    pos["dca_count"]=int(pos.get("dca_count") or 0)+1; pos["previous_dca_fill"]=price
    pos["dca_last_filled_at"]=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()
    pos.setdefault("dca_history",[]).append({"index":pos["dca_count"],"price":price,"notional":notional,"qty":qty,"fee":fee,"reason":reason,"filled_at":pos["dca_last_filled_at"]})
    pos["current_price"]=price; pos["unrealized_pnl"]=round((price-pos["average_entry"])*new_qty-float(pos["entry_fee_remaining"]),8)
    pos["pnl_pct"]=round(pos["unrealized_pnl"]/max(pos["notional"],1e-12)*100,4)
    book["cash_usdt"]=round(float(book.get("cash_usdt") or 0)-required,8); book["equity_usdt"]=round(float(book["cash_usdt"])+new_qty*price,8)
    return pos


def spot_dca_trigger_plan(position: dict, mark: float, cfg: dict, candles_1h=None, candles_4h=None) -> dict:
    mark=float(mark or 0)
    if mark<=0: return {"wait":True,"reason":"Spot mark price unavailable"}
    adds=int(position.get("dca_count") or 0); maximum=max(1,min(int(cfg.get("dca_max_orders") or 100),100))
    if adds>=maximum or position.get("dca_pending"): return {"wait":True,"reason":"DCA limit reached or pending"}
    cooldown=max(0,min(int(cfg.get("dca_cooldown_seconds") or 300),86400)); last=position.get("dca_last_filled_at")
    if last:
        try:
            from datetime import datetime,timezone
            elapsed=(datetime.now(timezone.utc)-datetime.fromisoformat(str(last).replace("Z","+00:00"))).total_seconds()
            if elapsed<cooldown: return {"wait":True,"reason":f"DCA cooldown ({int(cooldown-elapsed)}s)"}
        except Exception: pass
    gap=max(.1,min(float(cfg.get("dca_gap_pct") or 1.5),20))/100
    ref=str(cfg.get("dca_reference_mode") or "original").lower()
    anchor=float(position.get("previous_dca_fill") or position.get("average_entry") or position.get("entry") or mark) if ref=="previous" else float(position.get("original_entry") or position.get("entry") or mark)
    if mark>anchor*(1-gap): return {"wait":True,"reason":"Adverse price gap not reached"}
    if str(cfg.get("dca_mode") or "hybrid").lower() in ("hybrid","smart"):
        def zone(rows):
            if not rows or len(rows)<8:return None
            lows=[float(x[3]) for x in rows[-25:] if len(x)>4 and float(x[3])>0]
            return min(lows) if lows else None
        def atr_pct(rows):
            if not rows or len(rows)<3:return 0.0
            ranges=[]
            for i in range(max(1,len(rows)-15),len(rows)):
                high=float(rows[i][2]); low=float(rows[i][3]); prev=float(rows[i-1][4])
                ranges.append(max(high-low,abs(high-prev),abs(low-prev)))
            return (sum(ranges)/len(ranges)/mark) if ranges and mark>0 else 0.0
        z1=zone(candles_1h);z4=zone(candles_4h)
        if z1 and z4:
            tolerance=max(.0025,min(max(atr_pct(candles_1h),atr_pct(candles_4h))*max(.5,min(float(cfg.get("dca_atr_multiplier") or 1),3)),.05))
            if not (mark<=z1*(1+tolerance) and mark<=z4*(1+tolerance)):
                return {"wait":True,"reason":"Waiting for 1H + 4H support-zone retest","zone_1h":z1,"zone_4h":z4}
            confirmations=sum(1 for rows in (candles_1h,candles_4h) if rows and len(rows)>=2 and float(rows[-2][4])>float(rows[-2][1]))
            required=max(1,min(int(cfg.get("dca_confirmation_score") or 2),2))
            if confirmations<required:
                return {"wait":True,"reason":f"Smart DCA confirmation {confirmations}/{required}","zone_1h":z1,"zone_4h":z4}
            return {"triggered":True,"reason":"Hybrid Smart DCA · 1H/4H support + confirmation","zone_1h":z1,"zone_4h":z4,"confirmation_score":confirmations,"step":adds+1}
        if not bool(cfg.get("dca_fixed_fallback",True)):
            return {"wait":True,"reason":"1H/4H Smart DCA candles unavailable"}
        return {"triggered":True,"reason":"Smart DCA fixed-gap fallback","zone_1h":z1,"zone_4h":z4,"step":adds+1}
    return {"triggered":True,"reason":"Traditional percentage-gap DCA","step":adds+1}

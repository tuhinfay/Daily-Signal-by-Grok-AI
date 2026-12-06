#!/usr/bin/env python3
"""Daily Signal by Tuhinfay — auto-scan, SQLite, live trades"""

from fastapi import FastAPI, Query, BackgroundTasks, Request
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional, Dict, Any, List
from datetime import datetime, timezone
from pydantic import BaseModel, Field
import uvicorn, os, json, traceback, uuid, threading, time as time_mod, secrets

from scanner.binance_client import BinanceClient
from scanner.liquidation_feed import start_liquidation_feed, get_liquidation_summary
from scanner.multi_exchange_data import get_multi_exchange_context
from scanner.signal_engine import SignalEngine
from scanner.v5_analysis import qualify_v5_signal
from scanner.risk_sizing import calculate_position_size
from scanner.forward_validation import evaluate_forward_trades
from scanner.indicators import add_indicators, get_latest, get_prev
from scanner.trade_management import adaptive_stop_candidate
from scanner.movers_analysis import analyze_daily_history, select_mover_batch
from scanner import db
from scanner import exchange_manager
from scanner import execution_manager
exchange_manager.load_local_env()  # Load local credentials before APP_USERNAME / APP_PASSWORD are read.
import config

app = FastAPI(title="Daily Signal by Tuhinfay", version="4.0.0")

@app.get('/share_assets/{filename}')
async def share_asset(filename: str):
    if filename not in {'binance_template.webp', 'bybit_template.webp'}:
        return JSONResponse({'error': 'Not found'}, status_code=404)
    path = os.path.join(os.path.dirname(__file__), 'share_assets', filename)
    if not os.path.isfile(path):
        return JSONResponse({'error': 'Not found'}, status_code=404)
    return FileResponse(path, media_type='image/webp', headers={'Cache-Control': 'public, max-age=86400'})

# Conservative price-move buffer for a post-TP1 stop; actual costs vary by venue and account tier.
TP1_PROFIT_LOCK_BUFFER_PCT = 0.25
TP1_CLOSE_PCT = 40.0
TP2_REMAINING_CLOSE_PCT = 50.0  # 50% of the remaining 60% = 30% of the original position.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# Backend-only password authentication with an HttpOnly session cookie.
# Override APP_PASSWORD / APP_USERNAME in the hosting environment.
import hmac, hashlib
_APP_PASSWORD = os.environ.get("APP_PASSWORD", "4980")
_APP_USERNAME = os.environ.get("APP_USERNAME", "admin")
_SESSION_COOKIE = "daily_signal_session"
_SESSION_TTL = 12 * 60 * 60

LOGIN_PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Daily Signal · Login</title><style>\n*{box-sizing:border-box}body{margin:0;min-height:100vh;display:grid;place-items:center;background:#060a12;color:#eef3ff;font:15px system-ui,sans-serif}.panel{width:min(360px,calc(100% - 40px));padding:28px;border:1px solid #25334a;border-radius:16px;background:#0c1322;box-shadow:0 18px 60px #0008}h1{font-size:21px;margin:0 0 8px}p{color:#93a4bf;margin:0 0 22px}.field{width:100%;padding:13px;margin:7px 0 14px;border:1px solid #34435d;border-radius:9px;background:#060a12;color:#fff;font-size:16px}.btn{width:100%;padding:13px;border:0;border-radius:9px;background:#0891b2;color:white;font-weight:800;font-size:15px}.err{color:#fb7185;min-height:20px;margin-top:12px}\n</style></head><body><form class="panel" id="login"><h1>Daily Signal</h1><p>Sign in to open your trading dashboard</p><label>Username<input class="field" name="username" value="admin" autocomplete="username" required></label><label>Password<input class="field" name="password" type="password" autocomplete="current-password" autofocus required></label><button class="btn" id="submit">Login</button><div class="err" id="error"></div></form><script>\ndocument.getElementById('login').addEventListener('submit',async e=>{e.preventDefault();const b=document.getElementById('submit'),err=document.getElementById('error');b.disabled=true;b.textContent='Checking…';err.textContent='';try{const f=new FormData(e.target),r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:f.get('username'),password:f.get('password')})});const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Login failed');window.location.replace('/');}catch(x){err.textContent=x.message||'Could not sign in';b.disabled=false;b.textContent='Login';}});\n</script></body></html>"""

def _make_session_token():
    expires = str(int(time_mod.time()) + _SESSION_TTL)
    sig = hmac.new(_APP_PASSWORD.encode(), expires.encode(), hashlib.sha256).hexdigest()
    return expires + "." + sig

def _valid_session(token):
    try:
        expires, supplied = token.split(".", 1)
        if int(expires) < int(time_mod.time()) or int(expires) > int(time_mod.time()) + _SESSION_TTL + 60:
            return False
        expected = hmac.new(_APP_PASSWORD.encode(), expires.encode(), hashlib.sha256).hexdigest()
        return secrets.compare_digest(supplied, expected)
    except Exception:
        return False

@app.middleware("http")
async def require_dashboard_password(request, call_next):
    if request.method == "OPTIONS" or request.url.path in ("/api/login", "/health"):
        return await call_next(request)
    if _valid_session(request.cookies.get(_SESSION_COOKIE, "")):
        return await call_next(request)
    from fastapi.responses import HTMLResponse, JSONResponse
    if request.url.path == "/":
        return HTMLResponse(LOGIN_PAGE, headers={"Cache-Control":"no-store"})
    return JSONResponse({"ok":False,"error":"Session expired. Please log in again."}, status_code=401)

@app.post("/api/login")
async def dashboard_login(request: Request, body: Dict[str, Any]):
    username = str(body.get("username") or "")
    password = str(body.get("password") or "")
    if not (secrets.compare_digest(username, _APP_USERNAME) and secrets.compare_digest(password, _APP_PASSWORD)):
        return JSONResponse({"ok":False,"error":"Incorrect username or password"}, status_code=401)
    response = JSONResponse({"ok":True})
    # Secure cookies on HTTPS deployments, including reverse proxies.
    secure_cookie = request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").split(",")[0].strip() == "https"
    response.set_cookie(_SESSION_COOKIE, _make_session_token(), max_age=_SESSION_TTL,
        httponly=True, secure=secure_cookie, samesite="lax", path="/")
    return response


def _get_exchange_ui_state():
    try:
        state = json.loads(db.get_meta("exchange_ui_state", "{}") or "{}")
    except Exception:
        state = {}
    mode = str(state.get("mode") or "demo").lower()
    if mode not in ("demo", "live"):
        mode = "demo"
    enabled = state.get("enabled") if isinstance(state.get("enabled"), dict) else {}
    clean = {"mode": mode, "enabled": {key: bool(enabled.get(key, False)) for key in exchange_manager.EXCHANGES}}
    # One-time migration: remove retired venues and force every exchange OFF
    # after this release. Future manual UI changes are preserved normally.
    try:
        if db.get_meta("exchange_defaults_migrated_v2", "0") != "1":
            clean["mode"] = "demo"
            clean["enabled"] = {key: False for key in exchange_manager.EXCHANGES}
            _save_exchange_ui_state(clean)
            db.set_meta("exchange_defaults_migrated_v2", "1")
    except Exception as exc:
        print(f"[exchange-config] defaults migration deferred: {exc}")
    return clean


def _save_exchange_ui_state(state):
    db.set_meta("exchange_ui_state", json.dumps(state, separators=(",", ":")))


def _enabled_exchange_state():
    state = _get_exchange_ui_state()
    enabled = [key for key, value in state["enabled"].items() if value]
    return state, enabled


def _symbol_block_key(symbol):
    raw = str(symbol or "").upper().replace("/", "").replace(":USDT", "").replace("-", "").replace("_", "")
    return raw[:-4] if raw.endswith("USDT") else raw


def _agreement_symbol_blocks():
    try:
        value = json.loads(db.get_meta("exchange_agreement_symbol_blocks", "{}") or "{}")
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _is_agreement_required(row):
    message = str((row or {}).get("reason") or "")
    lowered = message.lower()
    return any(code in lowered for code in ("110123", "110125", "110126")) or (
        ("agreement" in lowered or "trading terms" in lowered or "required agreement" in lowered)
        and ("agree" in lowered or "sign" in lowered or "terms" in lowered)
    )


def _execute_exchange_entry(trade, notional=None, price=None):
    """Execute only symbols not previously blocked by a venue agreement requirement."""
    state, enabled = _enabled_exchange_state()
    if not enabled:
        return None
    target_notional = float(notional if notional is not None else trade.get("notional") or 0)
    reference_price = float(price if price is not None else trade.get("entry") or 0)
    if target_notional <= 0 or reference_price <= 0:
        return {"ok": False, "error": "Invalid position value or entry price"}
    symbol_key = _symbol_block_key(trade.get("symbol"))
    blocks = _agreement_symbol_blocks()
    eligible, skipped = [], {}
    for exchange_id in enabled:
        venue_blocks = blocks.get(exchange_id) if isinstance(blocks.get(exchange_id), dict) else {}
        if symbol_key and symbol_key in venue_blocks:
            skipped[exchange_id] = {
                "exchange": exchange_id, "status": "SYMBOL_BLOCKED", "order_id": None,
                "symbol": trade.get("symbol"), "reason": venue_blocks[symbol_key].get("reason") or
                "Bybit Trading Terms agreement required; accept the contract terms in the exchange app/site",
                "blocked_by_agreement": True,
            }
        else:
            eligible.append(exchange_id)
    results = dict(skipped)
    if eligible:
        result = execution_manager.execute_entry(
            exchange_ids=eligible, mode=state["mode"], symbol=trade["symbol"],
            side=trade["side"], order_type=trade.get("order_type") or "MARKET",
            price=reference_price, notional_usd=target_notional,
            requested_leverage=int(trade.get("leverage") or 1),
            use_max_leverage=bool(trade.get("use_max_leverage")),
            margin_mode=trade.get("margin_mode") or "CROSS",
            stop_loss=float(trade.get("stop_loss") or 0),
            take_profit=None,  # TP2 is app-managed partial close; do not attach a full-position venue TP.
        )
        results.update(result["results"])
        newly_blocked = False
        for exchange_id, row in result["results"].items():
            if _is_agreement_required(row):
                blocks.setdefault(exchange_id, {})[symbol_key] = {
                    "symbol": str(trade.get("symbol") or ""), "reason": str(row.get("reason") or "")[:240],
                    "blocked_at": datetime.now(timezone.utc).isoformat(),
                }
                newly_blocked = True
        if newly_blocked:
            db.set_meta("exchange_agreement_symbol_blocks", json.dumps(blocks, separators=(",", ":")))
    trade["exchange_mode"] = state["mode"]
    trade["exchange_executions"] = results
    trade["exchange_max_leverage"] = {key: row.get("max_leverage") for key, row in results.items()}
    trade["leverage_verified_by_exchange"] = {key: False for key in results}
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    successful = [x for x in results.values() if x.get("status") in ("OPEN", "PENDING")]
    if not successful:
        details = "; ".join(
            f"{exchange_id.upper()}: {row.get('reason') or row.get('status') or 'REJECTED'}"
            for exchange_id, row in results.items()
        )
        error = "No eligible exchange accepted this symbol"
        if details:
            error += " — " + details
        return {"ok": False, "error": error, "exchange_results": results}
    trade["status"] = "OPEN" if any(x.get("status") == "OPEN" for x in successful) else "PENDING"
    trade["exchange_execution_summary"] = {
        "success": len(successful), "rejected": len(results) - len(successful),
        "mode": state["mode"], "target_notional_usd": round(target_notional, 2),
    }
    return {"ok": True, "exchange_results": results}

def _execute_exchange_entry_background(trade, notional, price):
    """Submit an already-persisted manual trade after the API response has returned."""
    try:
        if trade.get("status") != "PENDING" or not trade.get("exchange_placing"):
            return
        result = _execute_exchange_entry(trade, notional=notional, price=price)
        trade["exchange_placing"] = False
        if not result or not result.get("ok"):
            trade["status"] = "REJECTED"
            trade["exchange_execution_error"] = (result or {}).get("error") or "Exchange rejected the entry"
            trade["rejected_at"] = datetime.now(timezone.utc).isoformat()
        else:
            trade.pop("exchange_execution_error", None)
            _update_trade_liquidation_fields(trade)
        trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
        _calc_equity()
        db.save_trades_and_account([trade], _account)
    except Exception as exc:
        trade["exchange_placing"] = False
        trade["status"] = "REJECTED"
        trade["exchange_execution_error"] = str(exc)[:240]
        trade["rejected_at"] = datetime.now(timezone.utc).isoformat()
        db.save_trades_and_account([trade], _account)
        print(f"[exchange-entry-background] {trade.get('symbol')} failed: {exc}")


def _execute_exchange_add(trade, notional, price):
    state = {"mode": trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]}
    executions = trade.get("exchange_executions") or {}
    enabled = [key for key, row in executions.items() if row.get("status") == "OPEN"]
    if not enabled:
        return {"ok": False, "error": "No exchange position is currently open for DCA"}
    result = execution_manager.execute_entry(
        exchange_ids=enabled, mode=state["mode"], symbol=trade["symbol"],
        side=trade["side"], order_type="MARKET", price=float(price),
        notional_usd=float(notional), requested_leverage=int(trade.get("leverage") or 1),
        use_max_leverage=bool(trade.get("use_max_leverage")),
        margin_mode=trade.get("margin_mode") or "CROSS",
        stop_loss=float(trade.get("stop_loss") or 0),
        take_profit=None,  # DCA must not recreate a full-position TP2 order.
    )
    successes = []
    for exchange_id, row in result["results"].items():
        parent = executions[exchange_id]
        parent.setdefault("add_orders", []).append(row)
        if row.get("status") in ("OPEN", "PENDING"):
            successes.append(exchange_id)
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    return {"ok": bool(successes), "results": result["results"], "error": None if successes else "DCA rejected by all active exchanges"}


def _cancel_exchange_pending(trade):
    executions = trade.get("exchange_executions") or {}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    failures = {}
    for exchange_id, row in executions.items():
        order_rows = list(row.get("entry_orders") or [row]) if isinstance(row.get("entry_orders"), list) else [row]
        order_rows.extend(row.get("add_orders") or [])
        for order_row in order_rows:
            if order_row.get("status") != "PENDING":
                continue
            try:
                order_row.update(execution_manager.cancel_entry_order(
                    exchange_id=exchange_id, mode=mode, symbol=trade["symbol"], order_id=order_row["order_id"]))
            except Exception as exc:
                order_row["cancel_error"] = str(exc)[:240]
                failures[exchange_id] = order_row["cancel_error"]
        states = [x.get("status") for x in order_rows]
        if row.get("entry_orders") is not None:
            row["status"] = "OPEN" if "OPEN" in states else ("PENDING" if "PENDING" in states else "CANCELED")
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    pending_left = any(
        child.get("status") == "PENDING"
        for row in executions.values()
        for child in ((list(row.get("entry_orders") or [row]) if isinstance(row.get("entry_orders"), list) else [row]) + list(row.get("add_orders") or []))
    )
    return {"ok": not failures and not pending_left, "failures": failures}


def _execute_exchange_reduce(trade, fraction=1.0):
    executions = trade.get("exchange_executions") or {}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    cancel_result = _cancel_exchange_pending(trade)
    if not cancel_result.get("ok"):
        return {"ok": False, "failures": cancel_result.get("failures"), "error": "Pending entry orders could not all be canceled"}
    active = [key for key, row in executions.items() if row.get("status") == "OPEN"]
    if not active:
        return {"ok": False, "error": "No active exchange orders or positions"}
    failures = {}
    for exchange_id in active:
        row = executions[exchange_id]
        try:
            if row.get("status") == "PENDING":
                result = execution_manager.cancel_entry_order(
                    exchange_id=exchange_id, mode=mode, symbol=trade["symbol"], order_id=row["order_id"])
                row.update(result)
            else:
                result = execution_manager.execute_reduce(
                    execution=row, exchange_id=exchange_id, mode=mode,
                    side=trade["side"], fraction=fraction)
                previous_estimate = float(row.get("estimated_realized_pnl") or 0)
                row.update(result)
                if "stale_protection_orders" in result:
                    row["stale_protection_order_ids"] = list(result.get("stale_protection_orders") or [])
                if result.get("estimated_realized_pnl") is not None:
                    row["estimated_realized_pnl"] = round(previous_estimate + float(result["estimated_realized_pnl"]), 8)
                if result.get("status") == "CLOSED":
                    row["status"] = "CLOSED"
                else:
                    row["status"] = "OPEN"
                    row["amount"] = result.get("remaining_amount")
        except Exception as exc:
            row["close_error"] = str(exc)[:240]
            failures[exchange_id] = row["close_error"]
    trade["estimated_exchange_realized_pnl"] = round(sum(float(x.get("estimated_realized_pnl") or 0) for x in executions.values()), 8)
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    remaining = [x for x in executions.values() if x.get("status") in ("OPEN", "PENDING")]
    # A partial reduction is successful while the remaining position stays OPEN.
    reductions_confirmed = all(float(executions[key].get("closed_amount") or 0) > 0 and executions[key].get("status") in ("OPEN", "CLOSED") for key in active)
    full_exit = float(fraction) >= 0.999999
    return {"ok": not failures and reductions_confirmed and (not full_exit or not remaining), "failures": failures, "remaining": len(remaining), "partial": not full_exit and reductions_confirmed}


def _tp1_profit_lock_price(entry, side, buffer_pct=TP1_PROFIT_LOCK_BUFFER_PCT, market_price=None):
    """Return a fee-buffered stop, kept safely beyond the current mark trigger side."""
    entry = float(entry or 0)
    market = float(market_price or 0)
    buffer = max(0.0, float(buffer_pct or 0)) / 100.0
    if entry <= 0:
        raise ValueError("INVALID_ENTRY_FOR_PROFIT_LOCK")
    safe = entry * (1 + buffer if str(side).upper() == "LONG" else 1 - buffer)
    if market > 0:
        # A stop must remain on the protective side of the current mark; if TP1
        # was too close to entry, use the closest valid stop and flag the fee gap.
        safe = min(safe, market * 0.999) if str(side).upper() == "LONG" else max(safe, market * 1.001)
    return round(safe, 8)


def _apply_tp1_exchange_profit_lock(trade):
    """Install the fee-buffered native SL on every still-open exchange position."""
    executions = trade.get("exchange_executions") or {}
    if not executions:
        return {"ok": True, "paper": True}
    failures = {}
    stop_price = float(trade.get("tp1_profit_lock_price") or _tp1_profit_lock_price(trade.get("entry"), trade.get("side"), market_price=trade.get("current_price")))
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    for exchange_id, execution in executions.items():
        if execution.get("status") != "OPEN":
            continue
        try:
            execution.update(execution_manager.update_position_stop(
                execution=execution, exchange_id=exchange_id, mode=mode,
                side=trade["side"], stop_loss=stop_price))
            execution.pop("profit_lock_error", None)
            execution["profit_lock_stop_verified"] = True
        except Exception as exc:
            execution["profit_lock_stop_verified"] = False
            execution["profit_lock_error"] = str(exc)[:220]
            failures[exchange_id] = execution["profit_lock_error"]
    trade["tp1_profit_lock_price"] = stop_price
    trade["tp1_exchange_stop_verified"] = not failures and all(
        row.get("status") != "OPEN" or row.get("profit_lock_stop_verified")
        for row in executions.values()
    )
    trade["tp1_profit_lock_errors"] = failures
    return {"ok": not failures, "stop_loss": stop_price, "failures": failures}


def _sync_exchange_execution_state():
    """Reconcile pending orders and open positions from each selected venue."""
    changed = 0
    for trade in list(_trades.values()):
        executions = trade.get("exchange_executions") or {}
        if not executions or trade.get("status") not in ("OPEN", "PENDING"):
            continue
        mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
        trade_changed = False
        for exchange_id, row in executions.items():
            try:
                order_rows = list(row.get("entry_orders") or [row]) if isinstance(row.get("entry_orders"), list) else [row]
                order_rows.extend(row.get("add_orders") or [])
                for order_row in order_rows:
                    if order_row.get("status") == "PENDING":
                        order_row.update(execution_manager.fetch_entry_status(
                            execution=order_row, exchange_id=exchange_id, mode=mode))
                        trade_changed = True
                if row.get("entry_orders") is not None:
                    row["filled_notional"] = round(sum(float(x.get("filled_notional") or 0) for x in order_rows), 8)
                    child_states = [x.get("status") for x in order_rows]
                    row["status"] = "OPEN" if "OPEN" in child_states else (
                        "PENDING" if "PENDING" in child_states else (
                            "REJECTED" if child_states and all(x == "REJECTED" for x in child_states) else "CANCELED"))
                else:
                    row["filled_notional"] = round(sum(float(x.get("filled_notional") or 0) for x in order_rows), 8)
                if row.get("status") == "OPEN":
                    pos = execution_manager.fetch_position_state(
                        execution=row, exchange_id=exchange_id, mode=mode, side=trade["side"])
                    row["position_checked_at"] = datetime.now(timezone.utc).isoformat()
                    if pos.get("found"):
                        row["missing_position_checks"] = 0
                        row["actual_position_amount"] = pos.get("contracts")
                        row["actual_entry_price"] = pos.get("entry_price")
                        row["actual_mark_price"] = pos.get("mark_price")
                        row["actual_leverage"] = pos.get("leverage")
                        row["actual_liquidation_price"] = pos.get("liquidation_price")
                        row["actual_unrealized_pnl"] = pos.get("unrealized_pnl")
                        row["actual_stop_loss"] = pos.get("stop_loss")
                        row["actual_take_profit"] = pos.get("take_profit")
                        configured_trailing = float(trade.get("callback_rate") or trade.get("trailing_pct") or 0)
                        if configured_trailing >= 0.1 and not row.get("native_trailing") and not row.get("native_trailing_error"):
                            try:
                                row.update(execution_manager.update_position_trailing(
                                    execution=row, exchange_id=exchange_id, mode=mode,
                                    side=trade["side"], callback_rate=min(configured_trailing, 5.0),
                                    activation_price=trade.get("trailing_activation_price") or trade.get("entry")))
                                row["native_trailing_error"] = None
                            except Exception as trailing_exc:
                                row["native_trailing"] = False
                                row["native_trailing_error"] = str(trailing_exc)[:200]
                            trade_changed = True
                        row["leverage_verified"] = bool(pos.get("leverage") is not None and int(float(pos.get("leverage"))) == int(row.get("leverage") or 0))
                        expected_sl = float(row.get("stop_loss") or 0)
                        expected_tp = float(row.get("take_profit") or 0)
                        actual_sl = float(pos.get("stop_loss") or 0)
                        actual_tp = float(pos.get("take_profit") or 0)
                        row["protection_verified"] = bool(actual_sl > 0 and abs(actual_sl - expected_sl) / expected_sl < 0.002 if expected_sl > 0 else False) and (expected_tp <= 0 or (actual_tp > 0 and abs(actual_tp - expected_tp) / expected_tp < 0.002))
                        trade.setdefault("leverage_verified_by_exchange", {})[exchange_id] = row["leverage_verified"]
                        trade.setdefault("protection_verified_by_exchange", {})[exchange_id] = row["protection_verified"]
                    else:
                        row["missing_position_checks"] = int(row.get("missing_position_checks") or 0) + 1
                        if row["missing_position_checks"] >= 2:
                            row["status"] = "CLOSED"
                            row["close_reason"] = "POSITION_NO_LONGER_PRESENT_ON_EXCHANGE"
                            row["closed_at"] = datetime.now(timezone.utc).isoformat()
                    trade_changed = True
            except Exception as exc:
                row["last_sync_error"] = str(exc)[:200]
                trade_changed = True
        states = [x.get("status") for x in executions.values()]
        if "OPEN" in states:
            trade["status"] = "OPEN"
        elif "PENDING" in states:
            trade["status"] = "PENDING"
        elif states and all(x in ("CLOSED", "CANCELED", "REJECTED") for x in states):
            was_filled = any(
                child.get("filled_amount")
                for row in executions.values()
                for child in (row.get("entry_orders") if isinstance(row.get("entry_orders"), list) else [row])
            )
            trade["status"] = "CLOSED" if was_filled else "CANCELED"
            if trade["status"] == "CLOSED" and not trade.get("closed_at"):
                _freeze_trade_market_context(trade)
                trade["closed_at"] = datetime.now(timezone.utc).isoformat()
                trade["close_price"] = float(trade.get("current_price") or trade.get("entry") or 0)
                trade["hit"] = trade.get("hit") or "EXCHANGE_POSITION_CLOSED"
                trade["unrealized_pnl"] = 0.0
        if trade_changed:
            changed += 1
            trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
            db.save_trade(trade)
    return changed


def exchange_order_sync_loop():
    while _monitor_running:
        try:
            _sync_exchange_execution_state()
        except Exception as exc:
            print(f"[exchange-sync] reconciliation error: {exc}")
        time_mod.sleep(20)


@app.get("/api/exchanges")
async def api_exchanges(refresh: bool = False):
    state = _get_exchange_ui_state()
    items = {}
    state_changed = False
    exchange_config = exchange_manager.public_exchange_config()
    # Independent venues are checked concurrently to avoid serial API wait time.
    import asyncio
    async def _load_status(exchange_id: str, enabled: bool):
        return exchange_id, await asyncio.to_thread(
            exchange_manager.check_connection, exchange_id, state["mode"],
            force=refresh, include_account_data=enabled
        )
    statuses = await asyncio.gather(*[
        _load_status(exchange_id, bool(state["enabled"].get(exchange_id, False)))
        for exchange_id in exchange_config
    ])
    for exchange_id, status in statuses:
        meta = exchange_config[exchange_id]
        is_enabled = bool(state["enabled"].get(exchange_id, False))
        if is_enabled and status.get("status") != "CONNECTED":
            state["enabled"][exchange_id] = False
            is_enabled = False
            state_changed = True
        venue_blocks = _agreement_symbol_blocks().get(exchange_id, {})
        blocked_symbols = [
            {"key": key, "symbol": value.get("symbol") or key, "reason": value.get("reason") or ""}
            for key, value in venue_blocks.items() if isinstance(value, dict)
        ] if isinstance(venue_blocks, dict) else []
        items[exchange_id] = {
            **meta,
            **status,
            "enabled": is_enabled,
            "agreement_blocked_symbols": blocked_symbols,
        }
    if state_changed:
        _save_exchange_ui_state(state)
    return {"ok": True, "mode": state["mode"], "exchanges": items,
            "note": "Enabled exchanges receive orders independently. Each order is preflighted against that exchange's balance, market limits, leverage tiers and native stop protection."}


@app.post("/api/exchanges/settings")
def update_exchange_settings(body: Dict[str, Any]):
    state = _get_exchange_ui_state()
    requested_mode = str(body.get("mode") or state["mode"]).lower()
    if requested_mode not in ("demo", "live"):
        return JSONResponse({"ok": False, "error": "Mode must be demo or live"}, status_code=400)
    if requested_mode != state["mode"]:
        state = {"mode": requested_mode, "enabled": {key: False for key in exchange_manager.EXCHANGES}}
        exchange_manager.invalidate_status()
    enabled_changes = body.get("enabled") if isinstance(body.get("enabled"), dict) else {}
    failures = {}
    for exchange_id, enabled in enabled_changes.items():
        if exchange_id not in exchange_manager.EXCHANGES:
            continue
        if bool(enabled):
            check = exchange_manager.check_connection(exchange_id, state["mode"], force=True, include_account_data=True)
            if check.get("status") != "CONNECTED":
                state["enabled"][exchange_id] = False
                failures[exchange_id] = {"status": check.get("status"), "message": check.get("message")}
            else:
                state["enabled"][exchange_id] = True
        else:
            state["enabled"][exchange_id] = False
    _save_exchange_ui_state(state)
    if failures:
        return JSONResponse({"ok": False, "mode": state["mode"], "enabled": state["enabled"],
                             "failures": failures, "error": "One or more exchanges could not be enabled. Check API status."}, status_code=409)
    return {"ok": True, "mode": state["mode"], "enabled": state["enabled"]}


def _social_publishing_defaults():
    return {"platforms": {name: {"enabled": False, "signals_enabled": False, "results_enabled": False,
        "result_filter": "all", "min_profit_usdt": 0.0, "max_loss_usdt": 0.0,
        "running_enabled": False, "running_filter": "all", "running_min_profit_usdt": 0.0,
        "running_max_loss_usdt": 0.0, "running_post_mode": "once",
        "daily_limit": 20, "min_gap_minutes": 5}
        for name in ("telegram", "facebook", "binance_square")},
        "referral_code": "", "result_delay_minutes": 2, "manual_approval": True}


def _get_social_publishing_settings():
    defaults = _social_publishing_defaults()
    try:
        saved = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
        if not isinstance(saved, dict): return defaults
        raw = saved.get("platforms") if isinstance(saved.get("platforms"), dict) else {}
        for name, base in defaults["platforms"].items():
            item = raw.get(name) if isinstance(raw.get(name), dict) else {}
            merged = {**base, **item}
            if merged.get("result_filter") not in ("all", "profit", "loss"): merged["result_filter"] = "all"
            if merged.get("running_filter") not in ("all", "profit", "loss"): merged["running_filter"] = "all"
            if merged.get("running_post_mode") not in ("once", "update"): merged["running_post_mode"] = "once"
            for key, low, high in (("daily_limit", 1, 500), ("min_gap_minutes", 0, 1440)):
                try: merged[key] = max(low, min(high, int(merged.get(key, base[key]))))
                except (ValueError, TypeError): merged[key] = base[key]
            for key in ("min_profit_usdt", "max_loss_usdt", "running_min_profit_usdt", "running_max_loss_usdt"):
                try: merged[key] = max(0.0, min(1e12, float(merged.get(key, 0) or 0)))
                except (ValueError, TypeError): merged[key] = 0.0
            for key in ("enabled", "signals_enabled", "results_enabled", "running_enabled"): merged[key] = bool(merged.get(key))
            defaults["platforms"][name] = merged
        defaults["referral_code"] = str(saved.get("referral_code") or "")[:80]
        defaults["result_delay_minutes"] = max(0, min(60, int(saved.get("result_delay_minutes", 2))))
        defaults["manual_approval"] = bool(saved.get("manual_approval", True))
    except Exception: pass
    return defaults


@app.get("/api/social-publishing/settings")
def get_social_publishing_settings():
    return {"ok": True, "settings": _get_social_publishing_settings(),
            "publishing_ready": {"telegram": False, "facebook": False, "binance_square": False}}


@app.post("/api/social-publishing/settings")
def save_social_publishing_settings(body: Dict[str, Any]):
    clean = _social_publishing_defaults()
    incoming = body.get("platforms") if isinstance(body.get("platforms"), dict) else {}
    for name, base in clean["platforms"].items():
        item = incoming.get(name) if isinstance(incoming.get(name), dict) else {}
        merged = {**base, **item}
        if merged.get("result_filter") not in ("all", "profit", "loss"):
            return JSONResponse({"ok": False, "error": "Invalid closed-trade filter: " + name}, status_code=400)
        if merged.get("running_filter") not in ("all", "profit", "loss") or merged.get("running_post_mode") not in ("once", "update"):
            return JSONResponse({"ok": False, "error": "Invalid running-trade publishing option: " + name}, status_code=400)
        try:
            merged["daily_limit"] = max(1, min(500, int(merged.get("daily_limit", 20))))
            merged["min_gap_minutes"] = max(0, min(1440, int(merged.get("min_gap_minutes", 5))))
            merged["min_profit_usdt"] = max(0.0, min(1e12, float(merged.get("min_profit_usdt", 0) or 0)))
            merged["max_loss_usdt"] = max(0.0, min(1e12, float(merged.get("max_loss_usdt", 0) or 0)))
            merged["running_min_profit_usdt"] = max(0.0, min(1e12, float(merged.get("running_min_profit_usdt", 0) or 0)))
            merged["running_max_loss_usdt"] = max(0.0, min(1e12, float(merged.get("running_max_loss_usdt", 0) or 0)))
        except (ValueError, TypeError):
            return JSONResponse({"ok": False, "error": "Invalid publishing limits: " + name}, status_code=400)
        clean["platforms"][name] = {key: merged[key] for key in ("enabled", "signals_enabled", "results_enabled",
            "result_filter", "min_profit_usdt", "max_loss_usdt", "running_enabled", "running_filter",
            "running_min_profit_usdt", "running_max_loss_usdt", "running_post_mode", "daily_limit", "min_gap_minutes")}
        for key in ("enabled", "signals_enabled", "results_enabled", "running_enabled"): clean["platforms"][name][key] = bool(clean["platforms"][name][key])
    clean["referral_code"] = str(body.get("referral_code") or "")[:80]
    try: clean["result_delay_minutes"] = max(0, min(60, int(body.get("result_delay_minutes", 2))))
    except (ValueError, TypeError): clean["result_delay_minutes"] = 2
    clean["manual_approval"] = bool(body.get("manual_approval", True))
    db.set_meta("social_publishing_settings", json.dumps(clean, separators=(",", ":")))
    return {"ok": True, "settings": clean, "publishing_ready": {"telegram": False, "facebook": False, "binance_square": False},
            "note": "Preferences saved. Publishing adapters are not active yet."}


@app.post("/api/exchanges/{exchange_id}/agreement-blocks/clear")
def clear_exchange_agreement_block(exchange_id: str, body: Dict[str, Any]):
    if exchange_id not in exchange_manager.EXCHANGES:
        return JSONResponse({"ok": False, "error": "Unsupported exchange"}, status_code=404)
    symbol = str(body.get("symbol") or "").strip()
    symbol_key = _symbol_block_key(symbol)
    if not symbol_key:
        return JSONResponse({"ok": False, "error": "A valid symbol is required"}, status_code=400)
    blocks = _agreement_symbol_blocks()
    venue_blocks = blocks.get(exchange_id) if isinstance(blocks.get(exchange_id), dict) else {}
    existed = venue_blocks.pop(symbol_key, None) is not None
    if venue_blocks:
        blocks[exchange_id] = venue_blocks
    else:
        blocks.pop(exchange_id, None)
    db.set_meta("exchange_agreement_symbol_blocks", json.dumps(blocks, separators=(",", ":")))
    return {"ok": True, "cleared": existed, "symbol": symbol}


@app.post("/api/exchanges/{exchange_id}/test")
def test_exchange_connection(exchange_id: str):
    if exchange_id not in exchange_manager.EXCHANGES:
        return JSONResponse({"ok": False, "error": "Unsupported exchange"}, status_code=404)
    state = _get_exchange_ui_state()
    result = exchange_manager.check_connection(exchange_id, state["mode"], force=True)
    return {"ok": result.get("status") == "CONNECTED", "mode": state["mode"], **result}


@app.post("/api/exchanges/preflight")
def api_exchange_preflight(body: Dict[str, Any]):
    state, enabled = _enabled_exchange_state()
    if not enabled:
        return JSONResponse({"ok": False, "error": "No exchanges are enabled"}, status_code=409)
    try:
        symbol = _market_symbol_key(body.get("symbol") or "")
        result = execution_manager.preflight_entry(
            exchange_ids=enabled, mode=state["mode"], symbol=symbol,
            side=str(body.get("side") or "LONG").upper(),
            price=float(body.get("price") or body.get("entry") or 0),
            notional_usd=float(body.get("position_value_usd") or body.get("amount_usd") or 0),
            requested_leverage=int(body.get("leverage") or 1),
            use_max_leverage=bool(body.get("use_max_leverage")),
            margin_mode=str(body.get("margin_mode") or "CROSS").upper(),
            stop_loss=float(body.get("stop_loss") or 0),
            take_profit=None,  # TP2 is app-managed partial execution.
        )
        return {"ok": result["ready_count"] > 0, **result}
    except (TypeError, ValueError) as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@app.middleware("http")
async def order_request_timing(request, call_next):
    started = time_mod.perf_counter()
    response = await call_next(request)
    if request.method == "POST" and request.url.path == "/api/trades":
        elapsed_ms = (time_mod.perf_counter() - started) * 1000
        print(f"[order-timing] POST /api/trades status={response.status_code} elapsed_ms={elapsed_ms:.1f}")
    return response

_cache: Dict[str, Any] = {
    "signals": [], "last_updated": None, "scanning": False,
    "error": None, "scanned_count": 0,
    "gainers": [], "losers": [], "prices": {},
    "auto_scan": True,
}
_trades: Dict[str, Dict] = {}
_account: Dict[str, float] = {}
_monitor_running = False
_modal_price_cache: Dict[str, Dict[str, Any]] = {}
_price_monitor_status: Dict[str, Any] = {
    "state": "starting", "connected": False, "symbols": [],
    "last_ws_update": None, "last_rest_update": None, "last_error": None,
}
_scan_lock = threading.Lock()
_scan_retry_after = 0.0
_scan_max_leverage: Dict[str, Optional[int]] = {}
_daily_open_cache: Dict[str, Dict[str, float]] = {}
_symbol_price_precision: Dict[str, int] = {}
_market_structure_cache: Dict[str, Dict[str, Any]] = {}
_market_structure_refresh_at: Dict[str, float] = {}
_market_structure_rotation = 0
_daily_market_context_cache: Dict[str, Dict[str, Any]] = {}
_trade_indicator_refresh_at: Dict[str, float] = {}
_open_trade_rotation = 0
_movers_advanced_cache: Dict[str, Any] = {"data": {}, "updated_at": 0.0, "updated_by_symbol": {}, "symbols": 0, "errors": 0, "retry_after": 0.0}
_movers_advanced_lock = threading.Lock()


def _freeze_trade_market_context(trade: Dict[str, Any]) -> None:
    """Freeze indicator and market context snapshots at the exact local close event."""
    snapshot_at = datetime.now(timezone.utc).isoformat()
    trade["closed_indicator_snapshot"] = {
        "signal_adx": trade.get("signal_adx"),
        "signal_rsi": trade.get("signal_rsi"),
        "signal_adx_direction": trade.get("signal_adx_direction", "FLAT"),
        "signal_rsi_direction": trade.get("signal_rsi_direction", "FLAT"),
        "timeframe_trends": {tf: (trade.get("timeframe_trends") or {}).get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")},
        "bias_1d": trade.get("bias_1d") or "N/A",
        "bias_4h": trade.get("bias_4h") or "N/A",
        "indicator_updated_at": trade.get("indicator_updated_at"),
    }
    trade["closed_indicator_snapshot_at"] = snapshot_at
    trade["indicator_frozen"] = True
    symbol = _market_symbol_key(str(trade.get("symbol") or ""))
    snapshot = dict(_market_structure_cache.get(symbol) or trade.get("market_structure") or {})
    snapshot.update(_daily_market_context_cache.get(symbol) or {})
    close_client = None
    daily_fields = ("daily_open", "daily_high", "daily_low", "change_7d_pct", "change_30d_pct", "change_1y_pct")
    if any(snapshot.get(key) is None for key in daily_fields):
        try:
            close_client = BinanceClient(futures=True)
            daily_fallback = close_client.get_daily_market_context(
                symbol, trade.get("close_price") or trade.get("current_price") or trade.get("entry")
            )
            snapshot.update({key: value for key, value in daily_fallback.items() if value is not None})
        except Exception as exc:
            print(f"[trade-close-snapshot] daily context {symbol}: {exc}")
    if snapshot:
        trade["market_structure"] = snapshot
        for key in daily_fields:
            if snapshot.get(key) is not None:
                trade[key] = snapshot[key]
    cached = _daily_open_cache.get(symbol) or {}
    change = cached.get("change")
    if change is None:
        try:
            close_client = close_client or BinanceClient(futures=True)
            change = close_client.get_24h_change_pct(symbol)
        except Exception as exc:
            print(f"[trade-close-snapshot] 24h ticker {symbol}: {exc}")
    if change is not None:
        trade["daily_change_pct"] = round(float(change), 2)
    trade["closed_market_snapshot_at"] = datetime.now(timezone.utc).isoformat()
    trade["closed_indicator_snapshot"] = {
        "signal_adx": trade.get("signal_adx"),
        "signal_rsi": trade.get("signal_rsi"),
        "signal_adx_direction": trade.get("signal_adx_direction", "FLAT"),
        "signal_rsi_direction": trade.get("signal_rsi_direction", "FLAT"),
        "timeframe_trends": dict(trade.get("timeframe_trends") or {}),
        "bias_1d": trade.get("bias_1d") or "N/A",
        "bias_4h": trade.get("bias_4h") or "N/A",
        "indicator_updated_at": trade.get("indicator_updated_at"),
    }
    trade["closed_indicator_snapshot_at"] = trade["closed_market_snapshot_at"]


def _nearest_support_resistance(df, price):
    """Nearest confirmed local pivot support/resistance from the strategy timeframe."""
    result = {"support": None, "resistance": None}
    try:
        if df is None or len(df) < 8 or float(price or 0) <= 0:
            return result
        lows, highs = [], []
        start = max(2, len(df) - 100)
        for i in range(start, len(df) - 2):
            low, high = float(df["low"].iloc[i]), float(df["high"].iloc[i])
            if low <= float(df["low"].iloc[i-1]) and low <= float(df["low"].iloc[i-2]) and low < float(df["low"].iloc[i+1]) and low < float(df["low"].iloc[i+2]):
                if low < float(price):
                    lows.append(low)
            if high >= float(df["high"].iloc[i-1]) and high >= float(df["high"].iloc[i-2]) and high > float(df["high"].iloc[i+1]) and high > float(df["high"].iloc[i+2]):
                if high > float(price):
                    highs.append(high)
        result["support"] = max(lows) if lows else None
        result["resistance"] = min(highs) if highs else None
    except (TypeError, ValueError, KeyError, IndexError, OverflowError):
        pass
    return result


def _timeframe_trend_map(data: Dict[str, Any]) -> Dict[str, str]:
    """EMA9/EMA21 trend labels; unavailable frames are explicit, never blank."""
    trends = {tf: "N/A" for tf in ("5m", "15m", "1h", "4h", "1d")}
    for tf in ("5m", "15m", "1h", "4h", "1d"):
        try:
            frame = data.get(tf)
            if frame is None or len(frame) < 25:
                continue
            latest = get_latest(add_indicators(frame))
            close, fast, slow = (float(latest.get(k) or 0) for k in ("close", "ema9", "ema21"))
            if close > 0 and fast > 0 and slow > 0:
                trends[tf] = "UP" if close > fast > slow else "DOWN" if close < fast < slow else "SIDE"
        except (TypeError, ValueError, KeyError, IndexError):
            continue
    return trends


def _market_symbol_key(symbol: Any) -> str:
    """Canonical key shared by scanner cache and trade API (e.g. BTC/USDT:USDT -> BTCUSDT)."""
    return str(symbol or "").upper().replace("/", "").split(":")[0]


def _refresh_open_trade_indicators(client, symbol: str, positions: List[Dict[str, Any]]) -> None:
    """Refresh technical context for open trades even when no new signal exists."""
    key = _market_symbol_key(symbol)
    now = time_mod.monotonic()
    if now - _trade_indicator_refresh_at.get(key, 0.0) < 30:
        return
    _trade_indicator_refresh_at[key] = now
    frames = {}
    for tf in ("5m", "15m", "1h", "4h", "1d"):
        if client.rate_limited:
            break
        try:
            frame = client.fetch_ohlcv(symbol, timeframe=tf, limit=config.CANDLE_LIMIT.get(tf, 120))
            if frame is not None and len(frame) >= 25:
                frames[tf] = frame
        except Exception as exc:
            print(f"[trade-indicators] {key} {tf}: {exc}")
    if not frames:
        return
    trends = _timeframe_trend_map(frames)
    def _indicator_value(frame, column):
        try:
            if frame is None or len(frame) < 52:
                return None
            completed = add_indicators(frame.iloc[:-1].copy())
            value = float(get_latest(completed).get(column))
            return round(value, 1) if value == value and abs(value) != float("inf") else None
        except (TypeError, ValueError, KeyError, OverflowError):
            return None
    def _direction(frame, column):
        try:
            if frame is None or len(frame) < 52:
                return "FLAT"
            completed = add_indicators(frame.iloc[:-1].copy())
            current = float(get_latest(completed).get(column))
            previous = float(get_prev(completed, 1).get(column))
            if not all(value == value and abs(value) != float("inf") for value in (current, previous)):
                return "FLAT"
            delta = current - previous
            threshold = 0.05 if column == "rsi" else 0.10
            return "UP" if delta > threshold else "DOWN" if delta < -threshold else "FLAT"
        except (TypeError, ValueError, KeyError, OverflowError):
            return "FLAT"
    stamp = datetime.now(timezone.utc).isoformat()
    for position in positions:
        style = str(position.get("trade_style") or "day").lower()
        adx_frame = frames.get("1h" if style == "scalp" else "4h")
        rsi_frame = frames.get("15m" if style == "scalp" else "4h" if style == "swing" else "1h")
        adx_value = _indicator_value(adx_frame, "adx")
        rsi_value = _indicator_value(rsi_frame, "rsi")
        adx_direction = _direction(adx_frame, "adx")
        rsi_direction = _direction(rsi_frame, "rsi")
        previous = dict(position.get("timeframe_trends") or {})
        previous.update({tf: trend for tf, trend in trends.items() if trend != "N/A"})
        position["timeframe_trends"] = {tf: previous.get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")}
        if adx_value is not None:
            position["signal_adx"] = adx_value
        if rsi_value is not None:
            position["signal_rsi"] = rsi_value
        position["signal_adx_direction"] = adx_direction
        position["signal_rsi_direction"] = rsi_direction
        management_tf = str(position.get("smart_trailing_timeframe") or "15m").lower()
        management_frame = frames.get(management_tf)
        if management_frame is not None and len(management_frame) >= 50:
            try:
                # Only the last completed candle is allowed to move a protective stop.
                completed = add_indicators(management_frame.iloc[:-1].copy())
                row = get_latest(completed)
                position.update({
                    "management_atr": float(row.get("atr") or 0),
                    "management_supertrend": float(row.get("supertrend") or 0),
                    "management_supertrend_direction": int(row.get("supertrend_direction") or 0),
                    "management_indicator_timeframe": management_tf,
                })
            except (TypeError, ValueError, KeyError, OverflowError):
                pass
        position["bias_1d"] = position["timeframe_trends"].get("1d") or position.get("bias_1d") or "N/A"
        position["bias_4h"] = position["timeframe_trends"].get("4h") or position.get("bias_4h") or "N/A"
        position["indicator_updated_at"] = stamp
        db.save_trade(position)


def trade_indicator_loop():
    """Refresh all open-position indicators independently of scanner signal rotation."""
    client = None
    cursor = 0
    while _monitor_running:
        try:
            grouped = {}
            for position in list(_trades.values()):
                if position.get("status") == "OPEN" and position.get("symbol"):
                    key = _market_symbol_key(position["symbol"])
                    grouped.setdefault(key, []).append(position)
            symbols = sorted(grouped)
            if symbols:
                if client is None:
                    client = BinanceClient(futures=True)
                symbol = symbols[cursor % len(symbols)]
                cursor += 1
                _refresh_open_trade_indicators(client, symbol, grouped[symbol])
            time_mod.sleep(6)
        except Exception as exc:
            print(f"[trade-indicators] background refresh failed: {exc}")
            time_mod.sleep(12)


_bot_config = {"enabled": False, "symbols": "", "min_score": 75, "min_quality": "A", "amount_usd": 50.0, "max_open": 2, "trailing_pct": 0.8, "exit_on_opposite": True, "hedge_opposite_enabled": False, "trade_style": "day", "cooldown_minutes": 30, "max_symbol_trades_day": 3, "max_daily_loss_pct": 2.0, "min_rr": 1.5, "direction": "both", "advanced_enabled": False, "advanced_sl_pct": 0.0, "advanced_tp1_pct": 0.0, "advanced_tp2_pct": 0.0, "advanced_limit_offset_pct": 0.0, "advanced_profit_lock": False, "advanced_profit_activation_pct": 0.8, "advanced_profit_callback_pct": 0.3, "dca_range_min_pct": 0.0, "dca_range_max_pct": 0.0, "dca_enabled": False, "dca_gap_pct": 1.5, "dca_max_orders": 2, "dca_multiplier": 1.5, "dca_reference_mode": "original", "dca_smart_catchup": True, "scalp_full_exit": False, "scalp_tp_pct": 0.5, "scalp_sl_pct": 1.0, "smart_trailing_mode": "off", "smart_trailing_activation_pct": 0.8, "smart_trailing_atr_multiplier": 2.0, "smart_trailing_timeframe": "15m"}
_auto_trade_runtime = {}
_auto_trade_runtime_lock = threading.RLock()

def _utc_daily_change_pct(df, current_price=None):
    """Calculate change from Binance Futures' active UTC 1d candle open (BD 06:00)."""
    if df is None or len(df) == 0:
        return None
    try:
        daily_open = float(df["open"].iloc[-1])
        daily_price = float(current_price or df["close"].iloc[-1])
        if daily_open <= 0 or daily_price <= 0:
            return None
        return round((daily_price / daily_open - 1.0) * 100.0, 2)
    except (KeyError, TypeError, ValueError, IndexError, OverflowError):
        return None


def _daily_change_from_open(daily_open, current_price):
    try:
        daily_open = float(daily_open or 0)
        current_price = float(current_price or 0)
        if daily_open <= 0 or current_price <= 0:
            return None
        return round((current_price / daily_open - 1.0) * 100.0, 2)
    except (TypeError, ValueError, OverflowError):
        return None


def _symbol_leverage_cap(symbol: str) -> int:
    """Use a verified symbol tier; keep a conservative 20x cap when unknown."""
    value = _scan_max_leverage.get(str(symbol).upper().replace("/", "").split(":")[0])
    try:
        return max(1, int(value)) if value is not None else 20
    except (TypeError, ValueError):
        return 20



def _classify_btc_regime(df):
    """Classify broad BTC 4h conditions from completed candles only."""
    if df is None or len(df) < 55:
        return "UNKNOWN"
    try:
        enriched = add_indicators(df.iloc[:-1].copy())
        row = get_latest(enriched)
        close = float(row.get("close") or 0)
        ema50 = float(row.get("ema50") or 0)
        ema200 = float(row.get("ema200") or 0)
        adx = float(row.get("adx") or 0)
        if not all(map(lambda x: x == x and abs(x) != float("inf"), (close, ema50, ema200, adx))):
            return "UNKNOWN"
        if close > ema50 and ema50 > ema200 and adx >= 18:
            return "BULL"
        if close < ema50 and ema50 < ema200 and adx >= 18:
            return "BEAR"
        return "RANGE"
    except (TypeError, ValueError, KeyError):
        return "UNKNOWN"


def _pause_scans_for_rate_limit(client):
    global _scan_retry_after
    until = float(getattr(client, "rate_limit_until", 0.0) or 0.0)
    remaining = max(300.0, until - time_mod.time())
    _scan_retry_after = max(_scan_retry_after, time_mod.monotonic() + remaining)
    try:
        if until > 0:
            db.set_meta("binance_ban_until", str(max(until, time_mod.time() + remaining)))
    except Exception as e:
        print(f"[binance] cooldown persistence failed: {e}")


class TradeCreate(BaseModel):
    symbol: str
    side: str
    entry: float
    stop_loss: float
    tp1: float
    tp2: Optional[float] = None
    order_type: str = "MARKET"
    limit_price: Optional[float] = None
    leverage: int = Field(default=20, ge=1)
    use_max_leverage: bool = False
    risk_pct: Optional[float] = None
    margin_usd: Optional[float] = None
    amount_usd: Optional[float] = None  # total notional
    quantity: Optional[float] = None
    margin_mode: str = "CROSS"  # CROSS | ISOLATED
    trade_style: Optional[str] = None
    note: Optional[str] = ""
    scale_mode: Optional[str] = None  # flat | ascending
    scale_orders: Optional[int] = None
    scale_lower_price: Optional[float] = None
    scale_upper_price: Optional[float] = None
    advanced_enabled: bool = False
    dca_enabled: bool = False
    dca_gap_pct: Optional[float] = None
    dca_max_orders: Optional[int] = None
    dca_multiplier: Optional[float] = None
    dca_reference_mode: Optional[str] = "original"
    dca_smart_catchup: bool = True
    scalp_full_exit: bool = False
    scalp_tp_pct: Optional[float] = None
    scalp_sl_pct: Optional[float] = None
    dca_lower_price: Optional[float] = None
    dca_upper_price: Optional[float] = None
    sl_pct: Optional[float] = None
    tp1_pct: Optional[float] = None
    tp2_pct: Optional[float] = None
    limit_offset_pct: Optional[float] = None
    profit_lock_enabled: bool = False
    profit_activation_pct: Optional[float] = None
    profit_callback_pct: Optional[float] = None
    smart_trailing_mode: Optional[str] = "off"
    smart_trailing_activation_pct: Optional[float] = 0.8
    smart_trailing_atr_multiplier: Optional[float] = 2.0
    smart_trailing_timeframe: Optional[str] = "15m"
    signal_adx: Optional[float] = None
    signal_rsi: Optional[float] = None
    signal_adx_direction: Optional[str] = None
    signal_rsi_direction: Optional[str] = None
    timeframe_trends: Optional[Dict[str, str]] = None
    entry_timeframe: Optional[str] = None
    bias_1d: Optional[str] = None
    bias_4h: Optional[str] = None


class TradeUpdate(BaseModel):
    stop_loss: Optional[float] = None
    tp1: Optional[float] = None
    tp2: Optional[float] = None
    trailing_pct: Optional[float] = None  # legacy callback rate %
    trailing_activation_price: Optional[float] = None
    callback_rate: Optional[float] = None
    profit_lock_enabled: Optional[bool] = None
    profit_activation_pct: Optional[float] = None
    profit_callback_pct: Optional[float] = None
    smart_trailing_mode: Optional[str] = None
    smart_trailing_activation_pct: Optional[float] = None
    smart_trailing_atr_multiplier: Optional[float] = None
    smart_trailing_timeframe: Optional[str] = None


class DcaBody(BaseModel):
    amount_usd: Optional[float] = None
    margin_usd: Optional[float] = None
    quantity: Optional[float] = None
    price: Optional[float] = None


class FundsAdjustment(BaseModel):
    action: str
    amount: float


class ResetDataBody(BaseModel):
    password: str


def _persist():
    db.save_account(_account)
    db.save_all_trades(_trades)


def _calc_equity():
    u = sum((t.get("unrealized_pnl") or 0) for t in _trades.values() if t.get("status") == "OPEN")
    _account["equity"] = round(_account["balance"] + u, 2)


def _closed_trade_pnl(trade: Dict[str, Any]) -> float:
    """Recorded realized PnL, with price-based fallback for legacy closed trades."""
    recorded = trade.get("realized_pnl")
    if recorded is not None:
        return float(recorded or 0)
    exchange_recorded = trade.get("estimated_exchange_realized_pnl")
    if exchange_recorded is not None:
        return float(exchange_recorded or 0)
    entry = float(trade.get("entry") or 0)
    exit_price = float(trade.get("close_price") or trade.get("current_price") or 0)
    qty = float(trade.get("qty") or trade.get("quantity") or 0)
    if entry <= 0 or exit_price <= 0 or qty <= 0:
        return 0.0
    gross = (exit_price - entry) * qty
    return gross if str(trade.get("side") or "").upper() == "LONG" else -gross


def _stats() -> Dict[str, Any]:
    closed = [t for t in _trades.values() if t.get("status") == "CLOSED" and t.get("hit") != "RESET"]
    pnl_values = [_closed_trade_pnl(t) for t in closed]
    wins = sum(1 for pnl in pnl_values if pnl > 0)
    losses = sum(1 for pnl in pnl_values if pnl < 0)
    breakeven = len(closed) - wins - losses
    total_pnl = sum(pnl_values)
    open_trades = [t for t in _trades.values() if t.get("status") == "OPEN"]
    unrealized_pnl = sum(float(t.get("unrealized_pnl") or 0) for t in open_trades)
    decisive = wins + losses
    wr = (wins / decisive * 100) if decisive else 0
    return {
        "total_trades": len(closed),
        "wins": wins,
        "losses": losses,
        "breakeven": breakeven,
        "win_rate": round(wr, 1),
        "total_pnl": round(total_pnl, 2),
        "open": len(open_trades),
        "unrealized_pnl": round(unrealized_pnl, 2),
    }




def _trade_opened_at(trade: Dict[str, Any]) -> Optional[str]:
    """Resolve the actual open/fill timestamp, with legacy DCA fallbacks."""
    value = trade.get("filled_at") or trade.get("created_at")
    if not value:
        history = trade.get("dca_history") or []
        stamps = [x.get("created_at") for x in history if isinstance(x, dict) and x.get("created_at")]
        value = min(stamps) if stamps else None
    return str(value) if value else None


def _trade_duration_seconds(trade: Dict[str, Any]) -> Optional[int]:
    """Return elapsed whole seconds between fill/open and close timestamps."""
    opened = _trade_opened_at(trade)
    closed = trade.get("closed_at")
    if not opened or not closed:
        return None
    try:
        start = datetime.fromisoformat(str(opened).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(closed).replace("Z", "+00:00"))
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        return max(0, int((end - start).total_seconds()))
    except (TypeError, ValueError, OverflowError):
        return None


def _estimate_liquidation_price(trade: Dict[str, Any]) -> Optional[float]:
    """Portfolio-aware paper estimate; exchange tiers and fees are approximated."""
    try:
        side = str(trade.get("side", "")).upper()
        qty = float(trade.get("qty") or trade.get("quantity") or 0)
        entry = float(trade.get("entry") or 0)
        mmr = float(trade.get("maintenance_margin_rate") or 0.005)
        maintenance_amount = float(trade.get("maintenance_amount") or 0)
        if side not in ("LONG", "SHORT") or qty <= 0 or entry <= 0 or not (0 <= mmr < 1):
            return None
        if str(trade.get("margin_mode", "CROSS")).upper() == "ISOLATED":
            wallet_equity = float(trade.get("margin") or 0)
            other_maintenance = 0.0
        else:
            isolated_locked = sum(float(x.get("margin") or 0) for x in _trades.values() if x.get("status") == "OPEN" and str(x.get("margin_mode", "CROSS")).upper() == "ISOLATED")
            wallet_equity = float(_account.get("balance", 0) or 0) - isolated_locked
            other_maintenance = 0.0
            for other in _trades.values():
                if other is trade or other.get("status") != "OPEN" or str(other.get("margin_mode", "CROSS")).upper() != "CROSS":
                    continue
                oq=float(other.get("qty") or 0); oe=float(other.get("entry") or 0); op=float(other.get("current_price") or oe)
                if oq <= 0 or oe <= 0: continue
                oside=str(other.get("side", "")).upper()
                wallet_equity += ((op-oe)*oq) if oside == "LONG" else ((oe-op)*oq)
                other_maintenance += max(0.0, op*oq*float(other.get("maintenance_margin_rate") or 0.005)-float(other.get("maintenance_amount") or 0))
        if side == "LONG":
            denominator=qty*(1-mmr)
            price=(entry*qty+other_maintenance-maintenance_amount-wallet_equity)/denominator
        else:
            denominator=qty*(1+mmr)
            price=(entry*qty+wallet_equity-other_maintenance+maintenance_amount)/denominator
        return float(price) if denominator > 0 and price > 0 else None
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _update_trade_liquidation_fields(trade: Dict[str, Any]) -> None:
    """Attach an explicitly estimated price and a distance-based risk warning."""
    price = _estimate_liquidation_price(trade)
    trade["liquidation_price"] = round(price, 8) if price is not None else None
    trade["liquidation_price_type"] = ("PORTFOLIO_ESTIMATE" if str(trade.get("margin_mode", "CROSS")).upper() == "CROSS" else "ISOLATED_ESTIMATE") if price is not None else None
    if str(trade.get("margin_mode", "CROSS")).upper() == "CROSS":
        trade["cross_wallet_equity_est"] = round(float(_account.get("balance", 0) or 0) + sum(float(x.get("unrealized_pnl") or 0) for x in _trades.values() if x.get("status") == "OPEN" and str(x.get("margin_mode", "CROSS")).upper() == "CROSS"), 2)
        trade["cross_maintenance_est"] = round(sum(max(0.0, float(x.get("current_price") or x.get("entry") or 0)*float(x.get("qty") or 0)*float(x.get("maintenance_margin_rate") or 0.005)-float(x.get("maintenance_amount") or 0)) for x in _trades.values() if x.get("status") == "OPEN" and str(x.get("margin_mode", "CROSS")).upper() == "CROSS"), 2)
    else:
        trade["cross_wallet_equity_est"] = None
        trade["cross_maintenance_est"] = None
    if price is None:
        trade["liquidation_distance_pct"] = None
        return
    try:
        current = float(trade.get("current_price") or trade.get("entry") or 0)
        if current <= 0:
            raise ValueError("missing current price")
        distance = abs(current - price) / current * 100
        trade["liquidation_distance_pct"] = round(distance, 2)
        trade["liquidation_risk"] = "HIGH" if distance <= 5 else "MEDIUM" if distance <= 10 else "LOW"
    except (TypeError, ValueError):
        trade["liquidation_distance_pct"] = None
        trade["liquidation_risk"] = "UNKNOWN"
 

def _auto_trade_engine_info():
    state, enabled = _enabled_exchange_state()
    engine = f"MULTI_EXCHANGE_{state['mode'].upper()}" if enabled else "SIMULATED_PAPER_ONLY"
    return {
        "engine": engine,
        "execution_mode": "EXCHANGE" if enabled else "PAPER",
        "mode": state["mode"],
        "enabled_exchanges": enabled,
    }


def _auto_trade_result_payload(result):
    """Normalize direct route results, including FastAPI JSONResponse rejections."""
    if isinstance(result, dict):
        return result, None
    status_code = getattr(result, "status_code", None)
    body = getattr(result, "body", None)
    if body:
        try:
            payload = json.loads(body.decode("utf-8") if isinstance(body, bytes) else str(body))
            if isinstance(payload, dict):
                return payload, status_code
        except (UnicodeDecodeError, TypeError, ValueError):
            pass
    return {"ok": False, "error": f"Trade creation returned an unreadable response ({status_code or type(result).__name__})"}, status_code


def _store_auto_trade_runtime(runtime):
    global _auto_trade_runtime
    payload = dict(runtime)
    payload["updated_at"] = datetime.now(timezone.utc).isoformat()
    with _auto_trade_runtime_lock:
        _auto_trade_runtime = payload
    try:
        db.set_meta("auto_trade_runtime", json.dumps(payload, separators=(",", ":"), default=str))
    except Exception as exc:
        print(f"[auto-bot] could not persist runtime status: {exc}")


def _run_paper_auto_bot(signals):
    cfg = _bot_config
    if not cfg.get("enabled"): return
    engine_info = _auto_trade_engine_info()
    runtime = {
        **engine_info,
        "status": "SCANNING",
        "signal_count": len(signals or []),
        "qualified_candidates": 0,
        "attempted": 0,
        "opened": 0,
        "rejections": [],
        "market_skips": [],
        "last_candidate": None,
        "last_error": None,
    }
    quality = {"B": 1, "A": 2, "A+": 3}
    min_quality = quality.get(str(cfg.get("min_quality", "A")).upper(), 2)
    symbols = {x.strip().upper().replace("/", "") for x in str(cfg.get("symbols") or "").split(",") if x.strip()}
    strategy = str(cfg.get("trade_style") or "day").lower()
    if strategy not in ("scalp", "day", "swing"): strategy = "day"
    now = datetime.now(timezone.utc)
    today = now.date()
    cooldown = max(0, min(int(cfg.get("cooldown_minutes") or 0), 1440))
    max_symbol_day = max(1, min(int(cfg.get("max_symbol_trades_day") or 3), 30))
    max_daily_loss = max(0.0, float(_account.get("start_balance") or _account.get("balance") or 0) * max(0.0, min(float(cfg.get("max_daily_loss_pct") or 0), 20.0)) / 100.0)
    try:
        # Manual positions must not consume the Auto Trade bot's own max-open quota.
        opened = [t for t in _trades.values() if t.get("auto_trade") and t.get("status") in ("OPEN", "PENDING")]
        market_universe = {}
        if engine_info.get("execution_mode") == "EXCHANGE":
            market_universe = execution_manager.get_market_universe(
                list(engine_info.get("enabled_exchanges") or []), str(engine_info.get("mode") or "demo")
            )
            if not market_universe or all(venue.get("error") and not (venue.get("markets") or {}) for venue in market_universe.values()):
                errors = "; ".join(f"{key.upper()}: {value.get('error') or 'market list unavailable'}" for key, value in market_universe.items())
                runtime.update({"status": "MARKET_CHECK_FAILED", "last_error": errors or "Could not load enabled exchange markets"})
                _store_auto_trade_runtime(runtime)
                return
        if cfg.get("advanced_enabled") and cfg.get("dca_enabled") and strategy != "hybrid":
            gap = max(0.1, min(float(cfg.get("dca_gap_pct") or 1.5), 20.0)) / 100.0
            max_adds = max(1, min(int(cfg.get("dca_max_orders") or 2), 10))
            multiplier = max(1.0, min(float(cfg.get("dca_multiplier") or 1.5), 5.0))
            for position in list(opened):
                if not position.get("auto_trade") or position.get("status") != "OPEN" or position.get("tp1_filled"): continue
                adds = int(position.get("dca_count") or 0)
                if adds >= max_adds: continue
                mark = float(_cache.get("prices", {}).get(position.get("symbol")) or position.get("current_price") or 0)
                entry0 = float(position.get("entry") or 0)
                if mark <= 0 or entry0 <= 0: continue
                history = position.get("dca_history") or []
                side0 = str(position.get("side") or "").upper()
                ref_mode = str(cfg.get("dca_reference_mode") or "original").lower()
                original = float(position.get("original_entry") or (history[0].get("price") if history else entry0) or entry0)
                if ref_mode == "original":
                    step = max(1, int(position.get("dca_next_step") or (adds + 1)))
                    anchor = original
                    threshold = gap * step
                elif ref_mode == "average":
                    anchor = entry0
                    threshold = gap
                else:
                    anchor = float(history[-1].get("price") or entry0) if history else entry0
                    threshold = gap
                triggered = mark <= anchor * (1-threshold) if side0 == "LONG" else mark >= anchor * (1+threshold)
                if bool(cfg.get("dca_smart_catchup", True)) and ref_mode != "original" and position.get("dca_wait_rearm"):
                    recovered = mark >= anchor * (1-threshold) if side0 == "LONG" else mark <= anchor * (1+threshold)
                    if recovered:
                        position["dca_wait_rearm"] = False
                    triggered = False
                dca_reference = original
                adverse_pct = ((dca_reference-mark)/dca_reference*100.0) if side0 == "LONG" and dca_reference > 0 else ((mark-dca_reference)/dca_reference*100.0) if dca_reference > 0 else 0.0
                range_min = max(0.0, float(cfg.get("dca_range_min_pct") or 0)); range_max = max(0.0, float(cfg.get("dca_range_max_pct") or 0))
                if not triggered or adverse_pct < range_min or (range_max and adverse_pct > range_max): continue
                base_notional = float(position.get("auto_dca_base_usd") or cfg.get("amount_usd") or 50)
                add_notional = base_notional * (multiplier ** adds)
                lev0 = max(1, int(position.get("leverage") or 1))
                add_margin = add_notional / lev0
                if not position.get("exchange_executions") and add_margin > max(0.0, float(_account.get("balance") or 0)): continue
                if position.get("exchange_executions"):
                    execution_result = _execute_exchange_add(position, add_notional, mark)
                    if not execution_result.get("ok"):
                        position["last_dca_rejection"] = execution_result.get("error")
                        position["last_dca_rejection_at"] = now.isoformat()
                        db.save_trade(position)
                        continue
                old_qty = float(position.get("qty") or 0)
                add_qty = add_notional / mark
                new_qty = old_qty + add_qty
                if new_qty <= 0: continue
                position["entry"] = round((entry0 * old_qty + mark * add_qty) / new_qty, 8)
                position["qty"] = round(new_qty, 8)
                avg_entry = float(position["entry"])
                if float(position.get("sl_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["sl_pct_setting"]) / 100.0
                    position["stop_loss"] = avg_entry * (1-p if position.get("side") == "LONG" else 1+p)
                if float(position.get("tp1_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["tp1_pct_setting"]) / 100.0
                    position["tp1"] = avg_entry * (1+p if position.get("side") == "LONG" else 1-p)
                if float(position.get("tp2_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["tp2_pct_setting"]) / 100.0
                    position["tp2"] = avg_entry * (1+p if position.get("side") == "LONG" else 1-p)
                position["notional"] = round(float(position.get("notional") or 0) + add_notional, 2)
                position["margin"] = round(float(position.get("margin") or 0) + add_margin, 2)
                position["dca_count"] = adds + 1
                if bool(cfg.get("dca_smart_catchup", True)) and ref_mode == "original" and gap > 0 and original > 0:
                    skipped_steps = int(max(0.0, adverse_pct) / (gap * 100.0))
                    position["dca_next_step"] = max(step + 1, skipped_steps + 1)
                else:
                    position["dca_next_step"] = max(1, step + 1) if ref_mode == "original" else 1
                if bool(cfg.get("dca_smart_catchup", True)) and ref_mode != "original":
                    position["dca_wait_rearm"] = True
                position["auto_dca_base_usd"] = base_notional
                position.setdefault("dca_history", []).append({"price": mark, "qty": round(add_qty, 8), "notional": round(add_notional, 2), "margin": round(add_margin, 2), "created_at": now.isoformat(), "auto": True})
                position["current_price"] = mark
                if position.get("scalp_full_exit"):
                    tp_pct = float(position.get("scalp_tp_pct") or cfg.get("scalp_tp_pct") or 0.5) / 100.0
                    sl_pct = float(position.get("scalp_sl_pct") or cfg.get("scalp_sl_pct") or 1.0) / 100.0
                    avg = float(position.get("entry") or entry0)
                    position["tp1"] = round(avg * (1 + tp_pct if side0 == "LONG" else 1 - tp_pct), 8)
                    position["stop_loss"] = round(avg * (1 - sl_pct if side0 == "LONG" else 1 + sl_pct), 8)
                    position["tp2"] = None
                if position.get("exchange_executions") and float(position.get("stop_loss") or 0) > 0:
                    for exchange_id, execution in (position.get("exchange_executions") or {}).items():
                        if execution.get("status") != "OPEN": continue
                        try:
                            execution.update(execution_manager.update_position_stop(
                                execution=execution, exchange_id=exchange_id,
                                mode=position.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                                side=side0, stop_loss=float(position["stop_loss"])))
                        except Exception as exc:
                            position["dca_protection_error"] = str(exc)[:220]
                _update_trade_liquidation_fields(position)
                db.save_trade(position)
        bot_closed_today = [t for t in _trades.values() if t.get("auto_trade") and t.get("status") == "CLOSED" and str(t.get("closed_at") or "").startswith(today.isoformat())]
        daily_bot_pnl = sum(float(t.get("realized_pnl") or 0) for t in bot_closed_today)
        if max_daily_loss and daily_bot_pnl <= -max_daily_loss:
            runtime.update({"status": "PAUSED_DAILY_LOSS", "last_error": f"Daily loss guard active: {daily_bot_pnl:.2f} USDT"})
            _store_auto_trade_runtime(runtime)
            print(f"[auto-bot] daily loss guard active: {daily_bot_pnl:.2f} USDT")
            return
        max_open = max(1, min(int(cfg.get("max_open") or 2), 100))
        for sig in sorted(signals or [], key=lambda x: int(x.get("score") or 0), reverse=True):
            if len(opened) >= max_open: break
            sym, side = str(sig.get("symbol") or "").upper(), str(sig.get("side") or "").upper()
            if not sym or (symbols and sym not in symbols): continue
            direction = str(cfg.get("direction") or "both").lower()
            if direction == "long" and side != "LONG": continue
            if direction == "short" and side != "SHORT": continue
            if strategy not in (sig.get("styles") or []): continue
            if int(sig.get("score") or 0) < int(cfg.get("min_score") or 75): continue
            if float(sig.get("rr") or 0) < float(cfg.get("min_rr") or 1.5): continue
            symbol_history = [t for t in _trades.values() if t.get("auto_trade") and t.get("symbol") == sym]
            symbol_today = [t for t in symbol_history if str(t.get("created_at") or "").startswith(today.isoformat())]
            if len(symbol_today) >= max_symbol_day: continue
            recent_close = max((str(t.get("closed_at") or "") for t in symbol_history if t.get("closed_at")), default="")
            if cooldown and recent_close:
                try:
                    if (now - datetime.fromisoformat(recent_close.replace("Z", "+00:00"))).total_seconds() < cooldown * 60: continue
                except ValueError: pass
            if quality.get(str(sig.get("quality") or "B").upper(), 0) < min_quality: continue
            same_symbol_open = [t for t in _trades.values() if t.get("status") in ("OPEN", "PENDING") and t.get("symbol") == sym]
            if cfg.get("hedge_opposite_enabled"):
                if any(str(t.get("side") or "").upper() == side for t in same_symbol_open): continue
            elif same_symbol_open:
                continue
            entry = float((sig.get("mark_price") if strategy == "hybrid" else None) or sig.get("market_price") or sig.get("entry") or 0); sl = float(sig.get("stop_loss") or 0); tp = float(sig.get("tp1") or 0)
            if entry <= 0 or sl <= 0 or tp <= 0: continue
            if (side == "LONG" and not sl < entry < tp) or (side == "SHORT" and not tp < entry < sl): continue
            runtime["qualified_candidates"] += 1
            runtime["last_candidate"] = {"symbol": sym, "side": side, "score": int(sig.get("score") or 0), "quality": sig.get("quality"), "rr": sig.get("rr")}
            before = set(_trades)
            quantity = None
            if strategy == "hybrid":
                if not sig.get("qty_step") or sig.get("min_qty") is None or sig.get("min_notional") is None:
                    continue
                sizing = calculate_position_size(
                    balance=float(_account.get("balance") or 0),
                    risk_pct=config.V5_RISK_PER_TRADE_PCT, entry=entry, stop_loss=sl,
                    qty_step=float(sig["qty_step"]), min_qty=float(sig["min_qty"]),
                    min_notional=float(sig["min_notional"]),
                    max_qty=float(sig["max_qty"]) if sig.get("max_qty") is not None else None,
                )
                if not sizing.get("ok"):
                    continue
                quantity = sizing["quantity"]
            if engine_info.get("execution_mode") == "EXCHANGE":
                requested_value = float(quantity) * entry if quantity is not None else float(cfg.get("amount_usd") or 50)
                eligible_venues = []
                venue_reasons = []
                for exchange_id in engine_info.get("enabled_exchanges") or []:
                    venue = market_universe.get(exchange_id) or {}
                    market = (venue.get("markets") or {}).get(sym)
                    if not market:
                        venue_reasons.append(f"{exchange_id.upper()}: no active USDT perpetual market")
                        continue
                    minimum_value = max(
                        float(market.get("min_cost") or 0),
                        float(market.get("min_amount") or 0) * float(market.get("contract_size") or 1) * entry,
                    )
                    # Leave a small buffer for amount-step rounding so an exact
                    # minimum does not become a sub-minimum order after precision.
                    if requested_value + 1e-9 < minimum_value * 1.01:
                        venue_reasons.append(f"{exchange_id.upper()}: minimum order value about {minimum_value:.4f} USDT")
                    else:
                        eligible_venues.append(exchange_id)
                if not eligible_venues:
                    reason = "; ".join(venue_reasons) or "No enabled exchange supports this contract"
                    runtime["market_skips"] = (runtime["market_skips"] + [{"symbol": sym, "side": side, "reason": reason}])[-10:]
                    runtime["last_error"] = f"Skipped {sym}: {reason}"
                    continue
            advanced = bool(cfg.get("advanced_enabled")) and strategy != "hybrid"
            sl_pct = float(cfg.get("advanced_sl_pct") or 0) if advanced else 0
            tp1_pct = float(cfg.get("advanced_tp1_pct") or 0) if advanced else 0
            tp2_pct = float(cfg.get("advanced_tp2_pct") or 0) if advanced else 0
            offset_pct = float(cfg.get("advanced_limit_offset_pct") or 0) if advanced else 0
            if sl_pct > 0: sl = entry * (1 - sl_pct/100 if side == "LONG" else 1 + sl_pct/100)
            if tp1_pct > 0: tp = entry * (1 + tp1_pct/100 if side == "LONG" else 1 - tp1_pct/100)
            tp2 = sig.get("tp2")
            if tp2_pct > 0: tp2 = entry * (1 + tp2_pct/100 if side == "LONG" else 1 - tp2_pct/100)
            limit_px = entry * (1 - offset_pct/100 if side == "LONG" else 1 + offset_pct/100) if offset_pct > 0 else None
            req = TradeCreate(
                symbol=sym, side=side, entry=limit_px or entry, stop_loss=sl, tp1=tp, tp2=tp2,
                order_type="LIMIT" if limit_px else "MARKET", limit_price=limit_px,
                leverage=min(_symbol_leverage_cap(sym), int(sig.get("max_leverage") or 20)),
                use_max_leverage=True,
                quantity=quantity,
                amount_usd=None if strategy == "hybrid" else float(cfg.get("amount_usd") or 50),
                risk_pct=None, advanced_enabled=advanced,
                dca_enabled=bool(cfg.get("dca_enabled")) if advanced else False,
                dca_gap_pct=cfg.get("dca_gap_pct"), dca_max_orders=cfg.get("dca_max_orders"), dca_multiplier=cfg.get("dca_multiplier"),
                dca_reference_mode=cfg.get("dca_reference_mode"), dca_smart_catchup=bool(cfg.get("dca_smart_catchup", True)),
                scalp_full_exit=bool(cfg.get("scalp_full_exit", False)), scalp_tp_pct=cfg.get("scalp_tp_pct"), scalp_sl_pct=cfg.get("scalp_sl_pct"),
                dca_lower_price=None, dca_upper_price=None,
                sl_pct=sl_pct, tp1_pct=tp1_pct, tp2_pct=tp2_pct,
                profit_lock_enabled=bool(cfg.get("advanced_profit_lock")) if advanced else False,
                profit_activation_pct=cfg.get("advanced_profit_activation_pct"), profit_callback_pct=cfg.get("advanced_profit_callback_pct"),
                smart_trailing_mode=cfg.get("smart_trailing_mode", "off"), smart_trailing_activation_pct=cfg.get("smart_trailing_activation_pct", 0.8), smart_trailing_atr_multiplier=cfg.get("smart_trailing_atr_multiplier", 2.0), smart_trailing_timeframe=cfg.get("smart_trailing_timeframe", "15m"),
                note=f"Auto Bot · {engine_info['execution_mode'].lower()} execution",
            )
            result = create_trade(req)
            payload, response_status = _auto_trade_result_payload(result)
            runtime["attempted"] += 1
            if not payload.get("ok"):
                rejection = {
                    "symbol": sym, "side": side, "http_status": response_status,
                    "reason": str(payload.get("error") or "Trade was rejected")[:240],
                    "exchange_results": payload.get("exchange_results") or {},
                }
                runtime["rejections"] = (runtime["rejections"] + [rejection])[-10:]
                runtime["last_error"] = rejection["reason"]
                print(f"[auto-bot] exchange entry rejected {sym} {side}: {rejection['reason']} · {rejection['exchange_results']}")
                continue
            created_trade = False
            for tid in set(_trades) - before:
                trade = _trades.get(tid)
                if trade:
                    trade["auto_trade"] = True
                    trade["trade_style"] = strategy
                    trade["entry_source"] = "BOT"
                    trade["auto_dca_base_usd"] = float(cfg.get("amount_usd") or 50)
                    rate = float(cfg.get("trailing_pct") or 0)
                    if rate >= 0.1:
                        trade["callback_rate"] = min(rate, 5.0)
                        trade["trailing_pct"] = min(rate, 5.0)
                        if trade.get("exchange_executions"):
                            for exchange_id, execution in (trade.get("exchange_executions") or {}).items():
                                if execution.get("status") != "OPEN":
                                    continue
                                try:
                                    execution.update(execution_manager.update_position_trailing(
                                        execution=execution, exchange_id=exchange_id,
                                        mode=trade.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                                        side=trade["side"], callback_rate=min(rate, 5.0),
                                        activation_price=trade.get("entry")))
                                    execution["native_trailing_error"] = None
                                except Exception as trail_exc:
                                    execution["native_trailing"] = False
                                    execution["native_trailing_error"] = str(trail_exc)[:200]
                        db.save_trade(trade)
                    if advanced and cfg.get("advanced_profit_lock") and not trade.get("exchange_executions"):
                        trade["callback_rate"] = float(cfg.get("advanced_profit_callback_pct") or 0.5)
                        trade["profit_lock_enabled"] = True
                        trade["profit_activation_pct"] = float(cfg.get("advanced_profit_activation_pct") or 0.8)
                    db.save_trade(trade)
                    opened.append(trade)
                    runtime["opened"] += 1
                    runtime["last_success"] = {
                        "symbol": sym, "side": side, "trade_id": tid,
                        "exchange_executions": trade.get("exchange_executions") or {},
                    }
                    created_trade = True
                    break
            if not created_trade:
                runtime["last_error"] = "Trade API returned success but no new trade record was created"
                runtime["rejections"] = (runtime["rejections"] + [{
                    "symbol": sym, "side": side, "reason": runtime["last_error"],
                    "exchange_results": payload.get("exchange_results") or {},
                }])[-10:]
        if cfg.get("exit_on_opposite") and not cfg.get("hedge_opposite_enabled"):
            latest = {str(x.get("symbol")): x for x in signals or []}
            for trade in list(_trades.values()):
                sig = latest.get(str(trade.get("symbol")))
                if trade.get("status") != "OPEN" or not trade.get("auto_trade") or not sig or sig.get("side") == trade.get("side") or int(sig.get("score") or 0) < int(cfg.get("min_score") or 75): continue
                price = float(_cache.get("prices", {}).get(trade.get("symbol")) or trade.get("current_price") or trade.get("entry") or 0); qty = float(trade.get("qty") or 0); entry = float(trade.get("entry") or 0)
                pnl = (price-entry)*qty if trade.get("side") == "LONG" else (entry-price)*qty
                if trade.get("exchange_executions"):
                    exchange_close = _execute_exchange_reduce(trade, fraction=1.0)
                    db.save_trade(trade)
                    if not exchange_close.get("ok"):
                        trade["last_exit_error"] = exchange_close.get("failures") or "Exchange close not confirmed"
                        continue
                else:
                    _account["balance"] = round(float(_account.get("balance") or 0)+pnl, 2); _account["realized_pnl"] = round(float(_account.get("realized_pnl") or 0)+pnl, 2)
                _freeze_trade_market_context(trade)
                trade.update({"status":"CLOSED", "hit":"AUTO_SIGNAL_EXIT", "close_price":price, "realized_pnl":round(float(trade.get("estimated_exchange_realized_pnl") or 0) if trade.get("exchange_executions") else float(trade.get("realized_pnl") or 0)+pnl,4), "pnl_source":"exchange_price_estimate_excludes_fees_and_funding" if trade.get("exchange_executions") else "paper_simulation", "unrealized_pnl":0.0, "closed_at":datetime.now(timezone.utc).isoformat(), "needs_alert":True}); db.save_trade(trade)
        _calc_equity(); db.save_account(_account)
        if runtime["opened"]:
            runtime["status"] = "EXECUTED"
        elif runtime["attempted"]:
            runtime["status"] = "REJECTED"
            if runtime["rejections"]:
                runtime["last_error"] = runtime["rejections"][-1].get("reason")
        elif len(opened) >= max_open:
            runtime["status"] = "MAX_OPEN_REACHED"
            runtime["last_error"] = f"Auto Trade already has {len(opened)} open positions (limit {max_open})"
        elif runtime["qualified_candidates"] == 0:
            runtime["status"] = "NO_QUALIFIED_SIGNAL"
            runtime["last_error"] = "No candidate was eligible after signal filters, cooldown, symbol-conflict and position-limit checks"
        elif runtime["market_skips"] and not runtime["attempted"]:
            runtime["status"] = "NO_COMPATIBLE_MARKET"
            runtime["last_error"] = runtime["market_skips"][-1].get("reason") or "No enabled exchange supports the qualified symbols at the configured order value"
        else:
            runtime["status"] = "NO_ACTION"
        runtime["last_rejections"] = runtime["rejections"][-5:]
        _store_auto_trade_runtime(runtime)
    except Exception as exc:
        runtime["status"] = "ERROR"
        runtime["last_error"] = str(exc)[:240]
        _store_auto_trade_runtime(runtime)
        print("[auto-bot] safe cycle error:", exc)

def run_scan(top_n: int = 12):
    global _scan_retry_after, _market_structure_rotation, _open_trade_rotation
    top_n = max(5, min(int(top_n or 26), 26))
    cooldown_remaining = int(_scan_retry_after - time_mod.monotonic())
    if cooldown_remaining > 0:
        minutes, seconds = divmod(cooldown_remaining, 60)
        _cache["error"] = f"Binance Futures IP cooldown active. Scan will retry in {minutes}m {seconds}s."
        _cache["scanning"] = False
        return
    if not _scan_lock.acquire(blocking=False):
        return
    _cache["scanning"] = True
    _cache["error"] = None
    try:
        client = BinanceClient(futures=True)
        engine = SignalEngine()
        pairs = client.get_top_usdt_pairs(top_n=top_n, min_volume=config.MIN_VOLUME_USDT)
        for pair_symbol, _ in pairs:
            precision = client.get_price_precision(pair_symbol)
            if precision is not None:
                _symbol_price_precision[pair_symbol] = precision
        for existing_trade in _trades.values():
            trade_symbol = str(existing_trade.get("symbol") or "")
            if existing_trade.get("status") in ("OPEN", "CLOSED") and trade_symbol and trade_symbol not in _symbol_price_precision:
                precision = client.get_price_precision(trade_symbol)
                if precision is not None:
                    _symbol_price_precision[trade_symbol] = precision
        try:
            mv = client.get_movers(top_n=1000, min_volume=0)
            _cache["gainers"] = mv.get("gainers", [])
            _cache["losers"] = mv.get("losers", [])
        except Exception as e:
            print("movers", e)

        if client.rate_limited:
            _cache["error"] = "Binance Futures rate limit active; scans will retry automatically after a cooldown."
            _pause_scans_for_rate_limit(client)
            return

        signals, prices = [], {}
        # BTC 24h relative-strength baseline is fetched once per scan.
        btc_df = client.fetch_ohlcv("BTCUSDT", timeframe="1h", limit=25)
        btc_regime_df = client.fetch_ohlcv("BTCUSDT", timeframe="4h", limit=220)
        btc_regime = _classify_btc_regime(btc_regime_df)
        btc_return = None
        if btc_df is not None and len(btc_df) >= 25 and float(btc_df["close"].iloc[-25]) > 0:
            btc_return = (float(btc_df["close"].iloc[-1]) / float(btc_df["close"].iloc[-25]) - 1.0) * 100.0
        for symbol, vol in pairs:
            data = {}
            scan_timeframes = ("5m", "15m", "1h", "4h", "1d")
            for tf in scan_timeframes:
                if client.rate_limited:
                    break
                df = client.fetch_ohlcv(symbol, timeframe=tf, limit=config.CANDLE_LIMIT.get(tf, 100))
                if df is not None and len(df) > 30:
                    data[tf] = df
            if client.rate_limited:
                _cache["error"] = "Binance Futures rate limit active; remaining pairs paused and will retry after cooldown."
                _pause_scans_for_rate_limit(client)
                break
            if len(data) < 4:
                continue
            try:
                px = client.get_current_price(symbol)
                max_leverage = client.get_max_leverage(symbol)
                _scan_max_leverage[symbol] = max_leverage
                if px:
                    prices[symbol] = px
                for style_name in (("hybrid",) if getattr(config, "V5_ENABLED", False) else ("scalp", "day", "swing")):
                    r = engine.analyze_pair(symbol, data, volume_24h=vol, style=style_name)
                    if not r: continue
                    r["timeframe_trends"] = _timeframe_trend_map(data)
                    r["entry_timeframe"] = {"scalp": "5m", "day": "15m", "swing": "1h", "hybrid": "15m"}.get(style_name, "15m")
                    r["market_price"] = px or r["entry"]
                    daily_change_pct = client.get_24h_change_pct(symbol)
                    if daily_change_pct is not None:
                        r["daily_change_pct"] = daily_change_pct
                    r["max_leverage"] = max_leverage
                    # Compare the coin's 24h return with BTC to avoid buying relative laggards.
                    coin_df = data.get("1h")
                    relative_strength = None
                    if btc_return is not None and coin_df is not None and len(coin_df) >= 25:
                        base_close = float(coin_df["close"].iloc[-25])
                        if base_close > 0:
                            coin_return = (float(coin_df["close"].iloc[-1]) / base_close - 1.0) * 100.0
                            relative_strength = coin_return - btc_return
                            r["coin_return_24h_pct"] = round(coin_return, 2)
                            r["btc_relative_strength_pct"] = round(relative_strength, 2)
                            if r["side"] == "LONG" and relative_strength < -1.5:
                                r["score"] = max(0, int(r["score"]) - 5)
                                r["reasons"].append("BTC relative lag")
                            elif r["side"] == "SHORT" and relative_strength > 1.5:
                                r["score"] = max(0, int(r["score"]) - 5)
                                r["reasons"].append("BTC relative strength")
                            elif (r["side"] == "LONG" and relative_strength > 1.5) or (r["side"] == "SHORT" and relative_strength < -1.5):
                                r["score"] = min(100, int(r["score"]) + 3)
                                r["reasons"].append("BTC relative strength aligned")
                    r["styles"] = [style_name]
                    r["summary"] = f"{r.get('setup','')} · {style_name.upper()} · RR TP1 1:{r['rr']} / TP2 1:{r.get('rr_tp2', 0)} · SL {r['risk_pct']}% · TP1 {r['tp1_pct']}%"
                    signals.append(r)
            except Exception as e:
                print(f"scan {symbol}: {e}")
                continue

        # Query derivatives context only for the highest-ranked unique symbols to
        # keep public API request weight bounded; funding is a mild crowding filter.
        for item in signals:
            item["market_regime"] = btc_regime
            if (btc_regime == "BULL" and item["side"] == "SHORT") or (btc_regime == "BEAR" and item["side"] == "LONG"):
                item["score"] = max(0, int(item["score"]) - 7)
                item["reasons"].append(f"Against BTC {btc_regime} regime")
            elif (btc_regime == "BULL" and item["side"] == "LONG") or (btc_regime == "BEAR" and item["side"] == "SHORT"):
                item["score"] = min(100, int(item["score"]) + 2)
                item["reasons"].append(f"Aligned BTC {btc_regime} regime")

        checked_derivatives = set()
        priority_symbols = list(dict.fromkeys(
            _market_symbol_key(t.get("symbol")) for t in _trades.values()
            if t.get("status") == "OPEN" and _market_symbol_key(t.get("symbol"))
        ))
        # Rotate open positions so a large portfolio does not starve positions
        # after the first ten; each scan refreshes a different batch.
        if priority_symbols:
            position_start = _open_trade_rotation % len(priority_symbols)
            priority_symbols = priority_symbols[position_start:] + priority_symbols[:position_start]
            _open_trade_rotation = (position_start + 10) % len(priority_symbols)
        # Rotate the signal universe so lower-ranked coins also receive market-data refreshes.
        signal_symbols = list(dict.fromkeys(_market_symbol_key(x.get("symbol")) for x in sorted(signals, key=lambda x: x["score"], reverse=True)))
        if signal_symbols:
            start_at = _market_structure_rotation % len(signal_symbols)
            signal_symbols = signal_symbols[start_at:] + signal_symbols[:start_at]
            _market_structure_rotation = (start_at + 10) % len(signal_symbols)
        priority_symbols += signal_symbols
        for sym in dict.fromkeys(priority_symbols):
            if not sym or len(checked_derivatives) >= 10 or client.rate_limited:
                continue
            checked_derivatives.add(sym)
            context = client.get_global_derivatives_context(sym)
            book = client.get_order_book_context(sym) if not client.rate_limited else {}
            structure = client.get_market_structure_context(sym) if not client.rate_limited else {}
            market_pressure = client.get_market_pressure_context(sym) if not client.rate_limited else {"timeframes": {}}
            multi_exchange = get_multi_exchange_context(sym)
            market_pressure["multi_exchange"] = multi_exchange
            mark_price = (context.get("mark_price") or client.get_mark_price(sym)) if getattr(config, "V5_ENABLED", False) and not client.rate_limited else None
            constraints = client.get_order_constraints(sym) if getattr(config, "V5_ENABLED", False) and not client.rate_limited else {}
            funding = context.get("funding_rate")
            oi_change = context.get("oi_change_pct")
            # Cache for My Trades independently of whether this symbol produced a signal.
            daily_context = client.get_daily_market_context(sym, prices.get(sym))
            _daily_market_context_cache[_market_symbol_key(sym)] = daily_context
            first_signal = next((x for x in signals if x["symbol"] == sym), {})
            sr_context = {}
            sr_df = None
            if first_signal and not client.rate_limited:
                strategy_tf = {"scalp": "15m", "day": "1h", "swing": "4h", "hybrid": "1h"}.get((first_signal.get("styles") or ["day"])[0], "1h")
                sr_df = client.fetch_ohlcv(sym, timeframe=strategy_tf, limit=120)
                sr_context = _nearest_support_resistance(sr_df, prices.get(sym) or first_signal.get("market_price") or first_signal.get("entry"))
            structure_snapshot = {
                **book, **structure, **daily_context, **sr_context,
                "market_pressure": market_pressure,
                "liquidations": get_liquidation_summary(sym),
                "funding_rate": funding,
                "oi_change_1h_pct": round(oi_change, 2) if oi_change is not None else None,
                "open_interest": context.get("open_interest"),
                "open_interest_usd": context.get("open_interest_usd"),
                "oi_change_24h_pct": context.get("oi_change_24h_pct"),
                "oi_change_4h_pct": context.get("oi_change_4h_pct"),
                "oi_sources": context.get("oi_sources") or ["Binance"],
                "oi_coverage": context.get("oi_coverage", 1),
                "oi_updated_at": context.get("oi_updated_at"),
                "mark_price": mark_price,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            _market_structure_cache[_market_symbol_key(sym)] = structure_snapshot
            _market_structure_refresh_at[_market_symbol_key(sym)] = time_mod.monotonic()
            # Keep running-trade context live; closed trades are immutable.
            open_symbol_positions = [
                position for position in _trades.values()
                if position.get("status") == "OPEN"
                and _market_symbol_key(position.get("symbol")) == _market_symbol_key(sym)
            ]
            for position in open_symbol_positions:
                position["market_structure"] = dict(structure_snapshot)
                for field in ("daily_open", "daily_high", "daily_low", "change_7d_pct", "change_30d_pct", "change_1y_pct"):
                    if structure_snapshot.get(field) is not None:
                        position[field] = structure_snapshot[field]
                cached_24h = _daily_open_cache.get(_market_symbol_key(sym)) or {}
                if cached_24h.get("change") is not None:
                    position["daily_change_pct"] = cached_24h["change"]
                db.save_trade(position)
            if open_symbol_positions and not client.rate_limited:
                _refresh_open_trade_indicators(client, sym, open_symbol_positions)
            imbalance = book.get("book_imbalance_pct")
            spread = book.get("spread_pct")
            for item in signals:
                if item["symbol"] != sym:
                    continue
                item.update(daily_context)
                strategy_tf = {"scalp": "15m", "day": "1h", "swing": "4h", "hybrid": "1h"}.get((item.get("styles") or ["day"])[0], "1h")
                item.update(sr_context if sr_context else _nearest_support_resistance(sr_df, prices.get(sym) or item.get("market_price") or item.get("entry")))
                item["funding_rate"] = funding
                item["oi_sources"] = context.get("oi_sources") or ["Binance"]
                item["oi_coverage"] = context.get("oi_coverage", 1)
                item["open_interest"] = context.get("open_interest")
                item["oi_change_1h_pct"] = round(oi_change, 2) if oi_change is not None else None
                item["oi_change_4h_pct"] = context.get("oi_change_4h_pct")
                item["oi_change_24h_pct"] = context.get("oi_change_24h_pct")
                item["orderbook_imbalance_pct"] = round(imbalance, 2) if imbalance is not None else None
                item["spread_pct"] = round(spread, 4) if spread is not None else None
                item["market_structure"] = structure_snapshot
                item["price_precision"] = _symbol_price_precision.get(sym)
                item["mark_price"] = mark_price
                item["qty_step"] = constraints.get("qty_step")
                item["min_qty"] = constraints.get("min_qty")
                item["max_qty"] = constraints.get("max_qty")
                item["min_notional"] = constraints.get("min_notional")
                item["market_regime"] = btc_regime
                momentum = float(item.get("coin_return_24h_pct") or 0)
                if funding is not None and funding >= 0.0005 and item["side"] == "LONG":
                    item["score"] = max(0, int(item["score"]) - 4)
                    item["reasons"].append("Crowded long funding")
                elif funding is not None and funding <= -0.0005 and item["side"] == "SHORT":
                    item["score"] = max(0, int(item["score"]) - 4)
                    item["reasons"].append("Crowded short funding")
                if oi_change is not None and oi_change >= 3:
                    if (item["side"] == "LONG" and momentum > 0) or (item["side"] == "SHORT" and momentum < 0):
                        item["score"] = min(100, int(item["score"]) + 2)
                        item["reasons"].append("OI rising with price momentum")
                    elif (item["side"] == "LONG" and momentum < 0) or (item["side"] == "SHORT" and momentum > 0):
                        item["score"] = max(0, int(item["score"]) - 2)
                        item["reasons"].append("OI/price divergence")
                if imbalance is not None:
                    if (item["side"] == "LONG" and imbalance <= -25) or (item["side"] == "SHORT" and imbalance >= 25):
                        item["score"] = max(0, int(item["score"]) - 4)
                        item["reasons"].append("Order-book pressure against signal")
                if spread is not None and spread >= 0.10:
                    item["score"] = max(0, int(item["score"]) - 4)
                    item["reasons"].append("Wide order-book spread")

        if client.rate_limited:
            _cache["error"] = "Binance Futures rate limit active during derivatives checks; remaining checks paused."
            _pause_scans_for_rate_limit(client)
        # V5 uses its independent 100-point evidence model and hard execution filters.
        filtered = []
        for item in signals:
            if "hybrid" in (item.get("styles") or []):
                item, qualified, reason = qualify_v5_signal(item)
                if not qualified:
                    continue
            else:
                if int(item.get("score", 0)) < config.MIN_SCORE:
                    continue
                aligned = ((item.get("side") == "LONG" and item.get("bias_1d") == "bull" and item.get("bias_4h") == "bull") or
                           (item.get("side") == "SHORT" and item.get("bias_1d") == "bear" and item.get("bias_4h") == "bear"))
                item["quality"] = "A+" if item["score"] >= 72 and aligned else ("A" if item["score"] >= 62 or aligned else "B")
            filtered.append(item)
        signals = filtered
        signals.sort(key=lambda x: x["score"], reverse=True)
        # Advisory-only position review from the latest completed signal analysis.
        latest_by_symbol = {str(x.get("symbol")): x for x in signals}
        for position in list(_trades.values()):
            if position.get("status") != "OPEN":
                continue
            candidate = latest_by_symbol.get(str(position.get("symbol")))
            if not candidate:
                continue
            mark = float(prices.get(position.get("symbol")) or position.get("current_price") or 0)
            entry = float(position.get("entry") or 0)
            pnl = float(position.get("unrealized_pnl") or 0)
            opposite = str(candidate.get("side") or "").upper() != str(position.get("side") or "").upper()
            score = int(candidate.get("score") or 0)
            advice = None
            if opposite and score >= 75:
                advice = "OPPOSITE SIGNAL · Review closing or reducing this position"
                side_now = str(position.get("side") or "").upper()
                profitable_side = mark > entry if side_now == "LONG" else (mark < entry if side_now == "SHORT" else False)
                if pnl > 0 and profitable_side and entry > 0:
                    old_sl = float(position.get("stop_loss") or 0)
                    improves = old_sl < entry if side_now == "LONG" else (old_sl > entry if side_now == "SHORT" else False)
                    if improves:
                        position["stop_loss"] = entry
                        position["auto_sl_protected"] = True
                        advice = "PROFIT PROTECTED · SL moved to breakeven after opposite signal"
                        db.save_trade(position)
            elif not opposite and score >= 75 and pnl < 0:
                advice = "DCA WATCH · Directional analysis still agrees; review risk before adding"
            elif pnl > 0 and entry > 0 and mark > 0:
                side_now = str(position.get("side") or "").upper()
                favorable = mark > entry if side_now == "LONG" else mark < entry
                profit_pct = abs(mark-entry)/entry*100 if favorable else 0
                if favorable and profit_pct >= 0.5:
                    callback_pct = max(0.2, min(1.5, profit_pct * 0.25))
                    activation_pct = max(0.5, min(profit_pct * 0.5, profit_pct))
                    position["trailing_recommendation"] = {"activation_profit_pct": round(activation_pct,2), "callback_pct": round(callback_pct,2), "based_on_profit_pct": round(profit_pct,2), "mark_price": mark}
                    advice = f"PROFIT TRAIL SUGGESTION · Activate +{activation_pct:.2f}% · Callback {callback_pct:.2f}% (review before applying)"
            if advice:
                position["analysis_alert"] = advice
                position["analysis_alert_at"] = datetime.now(timezone.utc).isoformat()
                db.save_trade(position)
            elif position.get("analysis_alert") or position.get("trailing_recommendation"):
                position["analysis_alert"] = None
                position["trailing_recommendation"] = None
                position["analysis_alert_at"] = datetime.now(timezone.utc).isoformat()
                db.save_trade(position)
        _cache["signals"] = signals
        _cache["prices"] = prices
        _run_paper_auto_bot(signals)
        _cache["last_updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        _cache["scanned_count"] = len(pairs)
    except Exception as e:
        _cache["error"] = str(e)
        traceback.print_exc()
    finally:
        _cache["scanning"] = False
        _scan_lock.release()


def auto_scan_loop():
    while _monitor_running:
        if _cache.get("auto_scan"):
            try:
                run_scan(26)
            except Exception as e:
                print("auto scan", e)
            # Wait 90 seconds after each completed scan; the scan lock prevents overlap.
            for _ in range(9):
                if not _monitor_running or not _cache.get("auto_scan"):
                    break
                time_mod.sleep(10)
        else:
            time_mod.sleep(3)


def _open_trade_symbols():
    return sorted({
        str(t.get("symbol", "")).upper().replace("/", "").split(":")[0]
        for t in _trades.values()
        if t.get("status") in ("OPEN", "PENDING") and t.get("symbol")
    })


def _apply_trade_price(symbol: str, price: float) -> bool:
    changed = False
    symbol = str(symbol).upper().replace("/", "").split(":")[0]
    try:
        price = float(price)
    except Exception:
        return False
    if price <= 0:
        return False

    for t in list(_trades.values()):
        trade_symbol = str(t.get("symbol", "")).upper().replace("/", "").split(":")[0]
        if trade_symbol != symbol:
            continue
        if t.get("status") == "PENDING":
            # Exchange-backed pending orders are promoted only by exchange-order reconciliation.
            if t.get("exchange_executions"):
                continue
            limit_px=float(t.get("limit_price") or t.get("entry") or 0)
            pending_side=str(t.get("side", "")).upper()
            crossed=(price <= limit_px) if pending_side == "LONG" else (price >= limit_px)
            if not crossed: continue
            matching = next((x for x in _trades.values() if x is not t and x.get("status") == "OPEN" and x.get("symbol") == symbol and x.get("side") == pending_side), None)
            if matching:
                old_qty = float(matching.get("qty") or 0)
                add_qty = float(t.get("qty") or 0)
                total_qty = old_qty + add_qty
                old_entry = float(matching.get("entry") or limit_px)
                matching["entry"] = round((old_entry * old_qty + limit_px * add_qty) / total_qty, 8)
                matching["qty"] = round(total_qty, 8)
                matching["notional"] = round(matching["entry"] * total_qty, 2)
                matching["margin"] = round(float(matching.get("margin") or 0) + float(t.get("margin") or 0), 2)
                matching["dca_count"] = int(matching.get("dca_count") or 0) + 1
                matching.setdefault("dca_history", []).append({"price": limit_px, "qty": add_qty, "notional": round(limit_px * add_qty, 2), "margin": t.get("margin", 0), "created_at": datetime.now(timezone.utc).isoformat()})
                if t.get("advanced_enabled"):
                    for key in ("advanced_enabled","advanced_dca_enabled","dca_gap_pct","dca_max_orders","dca_multiplier","dca_lower_price","dca_upper_price","auto_dca_base_usd","dca_reference_entry","sl_pct_setting","tp1_pct_setting","tp2_pct_setting","profit_lock_enabled","profit_activation_pct","profit_callback_pct","callback_rate","trailing_pct"):
                        if key in t: matching[key] = t[key]
                    avg = float(matching.get("entry") or 0); s0 = str(matching.get("side") or "").upper()
                    if float(matching.get("sl_pct_setting") or 0)>0:
                        p=float(matching["sl_pct_setting"])/100; matching["stop_loss"]=avg*(1-p if s0=="LONG" else 1+p)
                    if float(matching.get("tp1_pct_setting") or 0)>0:
                        p=float(matching["tp1_pct_setting"])/100; matching["tp1"]=avg*(1+p if s0=="LONG" else 1-p)
                    if float(matching.get("tp2_pct_setting") or 0)>0:
                        p=float(matching["tp2_pct_setting"])/100; matching["tp2"]=avg*(1+p if s0=="LONG" else 1-p)
                matching["current_price"] = price
                if pending_side == "LONG":
                    matching["unrealized_pnl"] = round((price - matching["entry"]) * total_qty, 4)
                else:
                    matching["unrealized_pnl"] = round((matching["entry"] - price) * total_qty, 4)
                matching["position_mode"] = "HEDGE"
                _update_trade_liquidation_fields(matching)
                t.update({"status": "MERGED", "hit": "MERGED", "merged_into": matching.get("id"), "merged_at": datetime.now(timezone.utc).isoformat()})
                db.save_trade(t)
                db.save_trade(matching)
                print(f"[orders] limit filled and auto-merged {t.get('id')} into {matching.get('id')}")
                changed = True
                continue
            t["status"]="OPEN"; t["entry"]=limit_px; t["current_price"]=None
            t["filled_at"]=datetime.now(timezone.utc).isoformat(); t["unrealized_pnl"]=0.0
            t["position_mode"] = "HEDGE"
            print(f"[orders] limit filled {t.get('id')} {symbol} @ {limit_px}")
        if t.get("status") != "OPEN": continue
        if t.get("current_price") == price: continue
        t["current_price"] = price
        side = t["side"].upper()
        entry = float(t.get("entry") or 0)
        qty = float(t.get("qty") or 0)
        lev = float(t.get("leverage") or 1)
        if entry <= 0 or qty <= 0:
            continue

        # Optional per-position DCA: adverse move from latest fill, bounded by count and optional range.
        if t.get("advanced_dca_enabled") and not t.get("tp1_filled") and not t.get("auto_trade") and int(t.get("dca_count") or 0) < int(t.get("dca_max_orders") or 3):
            adds = int(t.get("dca_count") or 0); hist = t.get("dca_history") or []
            gap = max(0.001, min(float(t.get("dca_gap_pct") or 1.5), 20.0)) / 100.0
            ref_mode = str(t.get("dca_reference_mode") or "original").lower()
            original = float(t.get("original_entry") or (hist[0].get("price") if hist else entry) or entry)
            if ref_mode == "original":
                step = max(1, int(t.get("dca_next_step") or (adds + 1)))
                anchor = original
                threshold = gap * step
            elif ref_mode == "average":
                anchor = entry
                threshold = gap
            else:
                anchor = float(hist[-1].get("price") or entry) if hist else entry
                threshold = gap
            adverse = price <= anchor * (1-threshold) if side == "LONG" else price >= anchor * (1+threshold)
            if t.get("dca_smart_catchup") and ref_mode != "original" and t.get("dca_wait_rearm"):
                recovered = price >= anchor * (1-threshold) if side == "LONG" else price <= anchor * (1+threshold)
                if recovered:
                    t["dca_wait_rearm"] = False
                adverse = False
            adverse_from_original = ((original-price)/original*100.0) if side == "LONG" and original > 0 else ((price-original)/original*100.0) if original > 0 else 0.0
            lower, upper = float(t.get("dca_lower_price") or 0), float(t.get("dca_upper_price") or 0)
            in_range = (not lower or price >= lower) and (not upper or price <= upper)
            base = float(t.get("auto_dca_base_usd") or t.get("notional") or 0)
            add_notional = base * (max(1.0, min(float(t.get("dca_multiplier") or 1.5), 5.0)) ** adds)
            add_margin = add_notional / max(1, int(t.get("leverage") or 1))
            if adverse and in_range and add_notional > 0 and (
                _execute_exchange_add(t, add_notional, price).get("ok")
                if t.get("exchange_executions") else add_margin <= max(0.0, float(_account.get("balance") or 0))
            ):
                add_qty = add_notional / price; old_qty = float(t.get("qty") or 0); new_qty = old_qty + add_qty
                old_entry = float(t.get("entry") or entry)
                if new_qty > 0:
                    t["entry"] = round((old_entry*old_qty + price*add_qty)/new_qty, 8); t["qty"] = round(new_qty, 8)
                    t["notional"] = round(float(t.get("notional") or 0)+add_notional, 2); t["margin"] = round(float(t.get("margin") or 0)+add_margin, 2)
                    t["dca_count"] = adds+1; t.setdefault("dca_history", []).append({"price":price,"qty":round(add_qty,8),"notional":round(add_notional,2),"margin":round(add_margin,2),"created_at":datetime.now(timezone.utc).isoformat(),"auto":True})
                    entry = float(t["entry"]); qty = float(t["qty"])
                    if t.get("dca_smart_catchup") and ref_mode == "original" and gap > 0 and original > 0:
                        skipped_steps = int(max(0.0, adverse_from_original) / (gap * 100.0))
                        t["dca_next_step"] = max(step + 1, skipped_steps + 1)
                    else:
                        t["dca_next_step"] = max(1, step + 1) if ref_mode == "original" else 1
                    if t.get("dca_smart_catchup") and ref_mode != "original":
                        t["dca_wait_rearm"] = True
                    if t.get("scalp_full_exit"):
                        tp_pct = float(t.get("scalp_tp_pct") or 0.5) / 100.0
                        sl_pct = float(t.get("scalp_sl_pct") or 1.0) / 100.0
                        t["tp1"] = round(entry * (1 + tp_pct if side == "LONG" else 1 - tp_pct), 8)
                        t["stop_loss"] = round(entry * (1 - sl_pct if side == "LONG" else 1 + sl_pct), 8)
                        t["tp2"] = None
                    if float(t.get("sl_pct_setting") or 0)>0 and not t.get("exchange_executions") and not t.get("scalp_full_exit"):
                        p=float(t["sl_pct_setting"])/100; t["stop_loss"]=entry*(1-p if side=="LONG" else 1+p)
                    if float(t.get("tp1_pct_setting") or 0)>0 and not t.get("exchange_executions") and not t.get("scalp_full_exit"):
                        p=float(t["tp1_pct_setting"])/100; t["tp1"]=entry*(1+p if side=="LONG" else 1-p)
                    if float(t.get("tp2_pct_setting") or 0)>0 and not t.get("exchange_executions") and not t.get("scalp_full_exit"):
                        p=float(t["tp2_pct_setting"])/100; t["tp2"]=entry*(1+p if side=="LONG" else 1-p)
                    if t.get("exchange_executions") and float(t.get("stop_loss") or 0) > 0:
                        for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                            if execution.get("status") != "OPEN": continue
                            try:
                                execution.update(execution_manager.update_position_stop(
                                    execution=execution, exchange_id=exchange_id,
                                    mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                                    side=side, stop_loss=float(t["stop_loss"])))
                            except Exception as exc:
                                t["dca_protection_error"] = str(exc)[:220]
                    print(f"[trade-dca] {t.get('symbol')} add {adds+1} @ {price}")
        if t.get("tp1_filled") and t.get("exchange_executions") and not t.get("tp1_exchange_stop_verified"):
            last_lock_attempt = t.get("tp1_profit_lock_last_attempt")
            retry_lock = True
            if last_lock_attempt:
                try: retry_lock = (datetime.now(timezone.utc) - datetime.fromisoformat(last_lock_attempt)).total_seconds() >= 30
                except Exception: retry_lock = True
            if retry_lock:
                t["tp1_profit_lock_last_attempt"] = datetime.now(timezone.utc).isoformat()
                _apply_tp1_exchange_profit_lock(t)
        smart_mode = str(t.get("smart_trailing_mode") or "off").lower()
        if smart_mode in ("atr", "supertrend", "combined"):
            adaptive_stop = adaptive_stop_candidate(
                side=side, entry=entry, price=price, current_stop=float(t.get("stop_loss") or 0),
                atr=t.get("management_atr"), supertrend=t.get("management_supertrend"),
                supertrend_direction=int(t.get("management_supertrend_direction") or 0),
                mode=smart_mode, atr_multiplier=float(t.get("smart_trailing_atr_multiplier") or 2.0),
                activation_pct=float(t.get("smart_trailing_activation_pct") or 0.8))
            if adaptive_stop is not None:
                failures = {}
                for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                    if execution.get("status") != "OPEN":
                        continue
                    last_try = execution.get("smart_stop_last_attempt")
                    retry_ok = True
                    if last_try:
                        try: retry_ok = (datetime.now(timezone.utc) - datetime.fromisoformat(last_try)).total_seconds() >= 30
                        except Exception: retry_ok = True
                    if not retry_ok:
                        failures[exchange_id] = "UPDATE_COOLDOWN"
                        continue
                    execution["smart_stop_last_attempt"] = datetime.now(timezone.utc).isoformat()
                    try:
                        execution.update(execution_manager.update_position_stop(
                            execution=execution, exchange_id=exchange_id,
                            mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                            side=side, stop_loss=adaptive_stop))
                        execution.pop("smart_stop_error", None)
                    except Exception as exc:
                        execution["smart_stop_error"] = str(exc)[:200]
                        failures[exchange_id] = execution["smart_stop_error"]
                if not failures:
                    t["stop_loss"] = adaptive_stop
                    t["smart_trailing_last_stop"] = adaptive_stop
                    t["smart_trailing_updated_at"] = datetime.now(timezone.utc).isoformat()
                    t.pop("smart_trailing_error", None)
                elif t.get("exchange_executions"):
                    t["smart_trailing_error"] = failures
        callback = 0.0 if smart_mode in ("atr", "supertrend", "combined") else float(t.get("callback_rate") or t.get("trailing_pct") or 0)
        activation = float(t.get("trailing_activation_price") or 0)
        if t.get("tp1_filled"):
            activation = float(t.get("trailing_activation_price") or price)
        elif t.get("profit_lock_enabled") and float(t.get("profit_activation_pct") or 0)>0:
            ap=float(t.get("profit_activation_pct") or 0.8)/100
            activation=entry*(1+ap if side=="LONG" else 1-ap)
        active = bool(t.get("trailing_active"))
        if callback > 0:
            if not active:
                active = (price >= activation if side == "LONG" else price <= activation) if activation > 0 else (price >= entry if side == "LONG" else price <= entry)
                if active:
                    t["trailing_active"] = True
                    t["peak_price"] = price
                    t["trough_price"] = price
            if active:
                if side == "LONG":
                    peak = max(float(t.get("peak_price") or price), price)
                    t["peak_price"] = peak
                    trail_sl = peak * (1 - callback / 100)
                    if trail_sl > float(t.get("stop_loss") or 0): t["stop_loss"] = round(trail_sl, 8)
                else:
                    trough = min(float(t.get("trough_price") or price), price)
                    t["trough_price"] = trough
                    trail_sl = trough * (1 + callback / 100)
                    if trail_sl < float(t.get("stop_loss") or float("inf")): t["stop_loss"] = round(trail_sl, 8)
                if t.get("exchange_executions"):
                    for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                        if execution.get("status") != "OPEN":
                            continue
                        already_set = (execution.get("native_trailing")
                                       and abs(float(execution.get("native_trailing_callback_rate") or 0) - callback) < 1e-9)
                        last_attempt = execution.get("native_trailing_last_attempt")
                        retry_ready = True
                        if last_attempt:
                            try:
                                retry_ready = (datetime.now(timezone.utc) - datetime.fromisoformat(last_attempt)).total_seconds() >= 30
                            except Exception:
                                retry_ready = True
                        if already_set or not retry_ready:
                            continue
                        execution["native_trailing_last_attempt"] = datetime.now(timezone.utc).isoformat()
                        try:
                            execution.update(execution_manager.update_position_trailing(
                                execution=execution, exchange_id=exchange_id,
                                mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                                side=side, callback_rate=callback, activation_price=activation or entry))
                            execution.pop("native_trailing_error", None)
                        except Exception as exc:
                            execution["native_trailing_error"] = str(exc)[:220]

        previous_hit = t.get("hit")
        if side == "LONG":
            pnl = (price - entry) * qty
            t["pnl_pct"] = round(((price - entry) / entry) * 100 * lev, 3)
            trigger = "SL" if price <= float(t.get("stop_loss") or 0) else (
                "TP1" if t.get("tp1") and price >= float(t["tp1"]) and not t.get("tp1_filled") else (
                    "TP2" if t.get("tp2") and price >= float(t["tp2"]) and not t.get("tp2_filled") else None
                )
            )
        else:
            pnl = (entry - price) * qty
            t["pnl_pct"] = round(((entry - price) / entry) * 100 * lev, 3)
            trigger = "SL" if price >= float(t.get("stop_loss") or float("inf")) else (
                "TP1" if t.get("tp1") and price <= float(t["tp1"]) and not t.get("tp1_filled") else (
                    "TP2" if t.get("tp2") and price <= float(t["tp2"]) and not t.get("tp2_filled") else None
                )
            )

        if trigger == "TP1":
            close_pct = 100.0 if t.get("scalp_full_exit") else max(1.0, min(float(t.get("tp1_close_pct") or TP1_CLOSE_PCT), 99.0))
            if t.get("exchange_executions"):
                exchange_close = _execute_exchange_reduce(t, fraction=close_pct / 100.0)
                if not exchange_close.get("ok"):
                    t["exchange_exit_error"] = exchange_close.get("failures") or "TP1 reduction not confirmed"
                    t["unrealized_pnl"] = round(pnl, 4)
                    db.save_trade(t)
                    continue
            close_qty = qty * close_pct / 100.0
            realized_partial = (price - entry) * close_qty if side == "LONG" else (entry - price) * close_qty
            remaining_qty = max(0.0, qty - close_qty)
            if t.get("exchange_executions"):
                t["estimated_exchange_partial_pnl"] = round(float(t.get("estimated_exchange_realized_pnl") or 0), 4)
            else:
                _account["balance"] = round(float(_account.get("balance", 0)) + realized_partial, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + realized_partial, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + realized_partial, 4)
            t["qty"] = round(remaining_qty, 8)
            t["margin"] = round(float(t.get("margin") or 0) * (remaining_qty / qty), 2)
            t["notional"] = round(entry * remaining_qty, 2)
            t["tp1_filled"] = True
            if t.get("scalp_full_exit"):
                if t.get("exchange_executions"):
                    t["estimated_exchange_exit_pnl"] = round(float(t.get("estimated_exchange_realized_pnl") or 0), 4)
                    t["realized_pnl"] = t["estimated_exchange_exit_pnl"]
                    t["pnl_source"] = "exchange_price_estimate_excludes_fees_and_funding"
                _freeze_trade_market_context(t)
                t.update({"status":"CLOSED","hit":"SCALP_TP","unrealized_pnl":0.0,"close_price":price,"needs_alert":True,"closed_at":datetime.now(timezone.utc).isoformat()})
                t["updated_at"] = datetime.now(timezone.utc).isoformat()
                _update_trade_liquidation_fields(t)
                changed = True
                continue
            t["hit"] = "TP1"
            t["tp1_profit_lock_price"] = _tp1_profit_lock_price(entry, side, market_price=price)
            fee_safe_target = _tp1_profit_lock_price(entry, side)
            t["tp1_fee_buffer_met"] = (t["tp1_profit_lock_price"] >= fee_safe_target if side == "LONG" else t["tp1_profit_lock_price"] <= fee_safe_target)
            t["stop_loss"] = t["tp1_profit_lock_price"]
            t["tp1_profit_lock_last_attempt"] = datetime.now(timezone.utc).isoformat()
            if t.get("exchange_executions"):
                lock_result = _apply_tp1_exchange_profit_lock(t)
                if not lock_result.get("ok"):
                    t["exchange_exit_error"] = "TP1 filled, but exchange profit-lock stop needs verification: " + str(lock_result.get("failures") or {})
            t["callback_rate"] = max(0.1, min(float(t.get("callback_rate") or t.get("trailing_pct") or 0.3), 5.0))
            t["trailing_pct"] = t["callback_rate"]
            t["profit_lock_enabled"] = True
            t["trailing_activation_price"] = price
            t["trailing_active"] = True
            t["peak_price"] = price
            t["trough_price"] = price
            pnl = (price - entry) * remaining_qty if side == "LONG" else (entry - price) * remaining_qty
            t["unrealized_pnl"] = round(pnl, 4)
        elif trigger == "TP2":
            close_pct = max(1.0, min(float(t.get("tp2_remaining_close_pct") or TP2_REMAINING_CLOSE_PCT), 99.0))
            if t.get("exchange_executions"):
                exchange_close = _execute_exchange_reduce(t, fraction=close_pct / 100.0)
                if not exchange_close.get("ok"):
                    t["exchange_exit_error"] = exchange_close.get("failures") or "TP2 partial reduction not confirmed"
                    t["unrealized_pnl"] = round(pnl, 4)
                    db.save_trade(t)
                    continue
                t["estimated_exchange_partial_pnl"] = round(float(t.get("estimated_exchange_realized_pnl") or 0), 4)
            else:
                partial_pnl = pnl * close_pct / 100.0
                _account["balance"] = round(float(_account.get("balance", 0)) + partial_pnl, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + partial_pnl, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + partial_pnl, 4)
            closed_qty = qty * close_pct / 100.0
            remaining_qty = max(0.0, qty - closed_qty)
            t["qty"] = round(remaining_qty, 8)
            t["margin"] = round(float(t.get("margin") or 0) * (remaining_qty / qty), 2)
            t["notional"] = round(entry * remaining_qty, 2)
            t["tp2_filled"] = True
            t["hit"] = "TP2"
            if t.get("exchange_executions"):
                _apply_tp1_exchange_profit_lock(t)  # resize the protective stop to the remaining runner
            if t.get("exchange_executions") and t.get("trailing_active"):
                for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                    if execution.get("status") != "OPEN": continue
                    try:
                        execution.update(execution_manager.update_position_trailing(
                            execution=execution, exchange_id=exchange_id,
                            mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                            side=side, callback_rate=float(t.get("callback_rate") or 0.3),
                            activation_price=float(t.get("trailing_activation_price") or price)))
                    except Exception as exc:
                        execution["native_trailing_error"] = str(exc)[:220]
            remaining_pnl = (price - entry) * remaining_qty if side == "LONG" else (entry - price) * remaining_qty
            t["unrealized_pnl"] = round(remaining_pnl, 4)
        elif trigger == "SL":
            if t.get("exchange_executions"):
                exchange_close = _execute_exchange_reduce(t, fraction=1.0)
                if not exchange_close.get("ok"):
                    t["exchange_exit_error"] = exchange_close.get("failures") or "Exchange exit not confirmed"
                    t["unrealized_pnl"] = round(pnl, 4)
                    db.save_trade(t)
                    continue
                t["estimated_exchange_exit_pnl"] = round(float(t.get("estimated_exchange_realized_pnl") or 0), 4)
                t["realized_pnl"] = t["estimated_exchange_exit_pnl"]
                t["pnl_source"] = "exchange_price_estimate_excludes_fees_and_funding"
            else:
                _account["balance"] = round(float(_account.get("balance", 0)) + pnl, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + pnl, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + pnl, 4)
            _freeze_trade_market_context(t)
            t.update({
                "status": "CLOSED", "hit": trigger, "unrealized_pnl": 0.0,
                "close_price": float(t.get("current_price") or t.get("entry") or 0),
                "needs_alert": True, "closed_at": datetime.now(timezone.utc).isoformat(),
            })
        else:
            t["unrealized_pnl"] = round(pnl, 4)

        _update_trade_liquidation_fields(t)
        t["updated_at"] = datetime.now(timezone.utc).isoformat()
        if t.get("hit") and t.get("hit") != previous_hit:
            t["needs_alert"] = True
            t["alert_text"] = f"{t['symbol']} {t['hit']} hit. PnL {t['pnl_pct']}%"
        _cache["prices"][symbol] = price
        changed = True

    if changed:
        _calc_equity()
        for position in _trades.values():
            if position.get("status") == "OPEN": _update_trade_liquidation_fields(position)
    return changed


def _persist_live_prices(symbols):
    for t in list(_trades.values()):
        trade_symbol = str(t.get("symbol", "")).upper().replace("/", "").split(":")[0]
        if t.get("status") in ("OPEN", "CLOSED") and trade_symbol in symbols:
            db.save_trade(t)
    _calc_equity()
    db.save_account(_account)


def price_monitor_loop():
    """Track open trades from Binance mark-price streams, with a quiet-stream REST watchdog."""
    try:
        import websocket
    except Exception as e:
        websocket = None
        print(f"[price-ws] websocket-client unavailable; REST fallback only: {e}")

    client = BinanceClient(futures=True)
    last_rest_poll = 0.0
    while _monitor_running:
        symbols = _open_trade_symbols()
        _price_monitor_status["symbols"] = symbols
        if not symbols:
            _price_monitor_status.update({"state": "idle", "connected": False})
            time_mod.sleep(1)
            continue

        dirty = set()
        ws = None
        ws_last_message = time_mod.monotonic()
        last_persist = time_mod.monotonic()
        try:
            if websocket is None:
                raise RuntimeError("websocket-client unavailable")
            streams = "/".join(f"{symbol.lower()}@markPrice@1s" for symbol in symbols)
            url = f"wss://fstream.binance.com/market/stream?streams={streams}"
            ws = websocket.create_connection(url, timeout=2)
            _price_monitor_status.update({
                "state": "connected", "connected": True, "last_error": None,
                "symbols": symbols,
            })
            print(f"[price-ws] connected for {len(symbols)} open symbols")
            while _monitor_running and symbols == _open_trade_symbols():
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    raw = None

                if raw:
                    try:
                        message = json.loads(raw)
                        event = message.get("data", message)
                        if isinstance(event, str):
                            event = json.loads(event)
                        if isinstance(event, dict) and event.get("e") == "markPriceUpdate":
                            symbol = event.get("s")
                            price = event.get("p")
                            if symbol and price:
                                ws_last_message = time_mod.monotonic()
                                _price_monitor_status["last_ws_update"] = datetime.now(timezone.utc).isoformat()
                                if _apply_trade_price(symbol, price):
                                    dirty.add(str(symbol).upper())
                    except (ValueError, TypeError, AttributeError) as parse_error:
                        print(f"[price-ws] ignored malformed message: {parse_error}")

                now = time_mod.monotonic()
                # A connected socket can go quiet without disconnecting. Do not let
                # that suppress all price updates: use a conservative REST fallback.
                if now - ws_last_message >= 8 and now - last_rest_poll >= 10:
                    for symbol in symbols:
                        price = client.get_mark_price(symbol)
                        if price is not None and _apply_trade_price(symbol, price):
                            dirty.add(symbol)
                    last_rest_poll = now
                    _price_monitor_status["last_rest_update"] = datetime.now(timezone.utc).isoformat()
                    _price_monitor_status["state"] = "connected-rest-watchdog"
                if dirty and now - last_persist >= 3:
                    _persist_live_prices(dirty)
                    dirty.clear()
                    last_persist = now

        except Exception as e:
            _price_monitor_status.update({
                "state": "reconnecting", "connected": False, "last_error": str(e)[:240],
            })
            print(f"[price-ws] connection/reconnect: {e}")
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass
            if dirty:
                try:
                    _persist_live_prices(dirty)
                except Exception as persist_error:
                    print(f"[price-ws] persistence failed: {persist_error}")

        # If the socket cannot connect, continue a low-frequency REST fallback.
        if _monitor_running and time_mod.monotonic() - last_rest_poll >= 10:
            current_symbols = _open_trade_symbols()
            rest_dirty = set()
            for symbol in current_symbols:
                price = client.get_mark_price(symbol)
                if price is not None and _apply_trade_price(symbol, price):
                    rest_dirty.add(symbol)
            if rest_dirty:
                try:
                    _persist_live_prices(rest_dirty)
                except Exception as persist_error:
                    print(f"[price-ws] REST persistence failed: {persist_error}")
            if current_symbols:
                last_rest_poll = time_mod.monotonic()
                _price_monitor_status["last_rest_update"] = datetime.now(timezone.utc).isoformat()
        time_mod.sleep(2)


def daily_open_cache_loop():
    """Refresh rolling 24h ticker change off-request so My Trades stays responsive."""
    client = None
    while _monitor_running:
        try:
            symbols = sorted({
                str(t.get("symbol") or "").upper().replace("/", "").replace(":USDT", "")
                for t in _trades.values()
                if t.get("status") == "OPEN" and t.get("symbol")
            })
            now = time_mod.time()
            for symbol in symbols:
                cached = _daily_open_cache.get(symbol)
                if cached and now - float(cached.get("ts", 0)) < 60:
                    continue
                try:
                    client = client or BinanceClient(futures=True)
                    daily_change = client.get_24h_change_pct(symbol)
                    if daily_change is not None:
                        _daily_open_cache[symbol] = {"change": daily_change, "ts": now}
                except Exception as exc:
                    print(f"[trade-daily-change] {symbol}: {exc}")
        except Exception as exc:
            print(f"[trade-daily-cache] cycle failed: {exc}")
        time_mod.sleep(15)


@app.on_event("startup")
def startup():
    global _monitor_running, _account, _trades
    db.init_db(getattr(config, "DEMO_BALANCE", 10000))
    _account = db.load_account()
    _trades = db.load_trades()
    # Restore the user's saved preference; auto-scan state must not be reset on deploy.
    try:
        _cache["auto_scan"] = db.get_meta("auto_scan", "1") == "1"
        try:
            _bot_config.update(json.loads(db.get_meta("auto_trade_config", "{}") or "{}"))
        except Exception: pass
        try:
            saved_runtime = json.loads(db.get_meta("auto_trade_runtime", "{}") or "{}")
            if isinstance(saved_runtime, dict):
                _auto_trade_runtime.update(saved_runtime)
        except Exception:
            pass
        saved_ban_until = float(db.get_meta("binance_ban_until", "0") or 0)
        if saved_ban_until > time_mod.time():
            global _scan_retry_after
            _scan_retry_after = time_mod.monotonic() + (saved_ban_until - time_mod.time())
            print(f"[binance] persisted cooldown active for {int(saved_ban_until - time_mod.time())}s")
    except Exception as e:
        print(f"[startup] preference/cooldown restore failed: {e}")
        _cache["auto_scan"] = True
    _monitor_running = True
    start_liquidation_feed()
    threading.Thread(target=auto_scan_loop, daemon=True).start()
    threading.Thread(target=price_monitor_loop, daemon=True).start()
    threading.Thread(target=daily_open_cache_loop, daemon=True).start()
    threading.Thread(target=trade_indicator_loop, daemon=True).start()
    threading.Thread(target=exchange_order_sync_loop, daemon=True).start()


@app.on_event("shutdown")
def shutdown():
    global _monitor_running
    _monitor_running = False
    _persist()


@app.get("/api/market-structure/{symbol}")
def api_market_structure(symbol: str):
    """Refresh per-symbol market context at a bounded cadence for the live Signals view."""
    clean = _market_symbol_key(symbol)
    now = time_mod.monotonic()
    cached = _market_structure_cache.get(clean) or {}
    if cached and now - _market_structure_refresh_at.get(clean, 0.0) < 30.0:
        return {"ok": True, "market_structure": cached, "cached": True}
    client = BinanceClient(futures=True)
    if client.rate_limited:
        return {"ok": bool(cached), "market_structure": cached, "cached": True,
                "warning": "Binance rate limit active; showing last available snapshot"}
    derivatives = client.get_global_derivatives_context(clean)
    book = client.get_order_book_context(clean)
    crowd = client.get_market_structure_context(clean)
    pressure = client.get_market_pressure_context(clean)
    pressure["multi_exchange"] = get_multi_exchange_context(clean)
    daily_context = client.get_daily_market_context(clean, client.get_current_price(clean))
    snapshot = {
        **book, **crowd, **daily_context,
        "market_pressure": pressure,
        "liquidations": get_liquidation_summary(clean),
        "funding_rate": derivatives.get("funding_rate"),
        "oi_change_1h_pct": derivatives.get("oi_change_pct"),
        "oi_change_4h_pct": derivatives.get("oi_change_4h_pct"),
        "open_interest": derivatives.get("open_interest"),
        "open_interest_usd": derivatives.get("open_interest_usd"),
        "oi_change_24h_pct": derivatives.get("oi_change_24h_pct"),
        "oi_sources": derivatives.get("oi_sources") or ["Binance"],
        "oi_coverage": derivatives.get("oi_coverage", 1),
        "oi_updated_at": derivatives.get("oi_updated_at"),
        "mark_price": derivatives.get("mark_price"),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    _market_structure_cache[clean] = snapshot
    _market_structure_refresh_at[clean] = now
    return {"ok": True, "market_structure": snapshot, "cached": False}


@app.get("/api/signals")
async def api_signals(style: str = Query("all")):
    open_keys = {(t["symbol"], t["side"]) for t in _trades.values() if t.get("status") == "OPEN"}
    out = []
    for s in _cache["signals"]:
        s2 = dict(s)
        s2["already_added"] = (s["symbol"], s["side"]) in open_keys
        s2["market_structure"] = dict(_market_structure_cache.get(_market_symbol_key(s2.get("symbol"))) or s2.get("market_structure") or {})
        s2["market_structure"]["liquidations"] = get_liquidation_summary(s2.get("symbol"))
        pressure = s2["market_structure"].setdefault("market_pressure", {})
        pressure["multi_exchange"] = get_multi_exchange_context(s2.get("symbol"))
        s2["price_precision"] = _symbol_price_precision.get(str(s2.get("symbol") or ""))
        if s2["symbol"] in _cache.get("prices", {}):
            s2["market_price"] = _cache["prices"][s2["symbol"]]
        if style != "all" and style not in (s2.get("styles") or []):
            continue
        out.append(s2)
    _calc_equity()
    return {
        "last_updated": _cache["last_updated"], "scanning": _cache["scanning"],
        "auto_scan": _cache["auto_scan"], "error": _cache["error"],
        "scanned_count": _cache["scanned_count"], "count": len(out),
        "signals": out, "gainers": _cache.get("gainers", []), "losers": _cache.get("losers", []),
        "account": _account, "stats": _stats(),
    }


def _movers_advanced_worker(symbols):
    """Refresh a small historical-data batch in the background; never block a page request."""
    result = dict(_movers_advanced_cache.get("data") or {})
    updated_by_symbol = dict(_movers_advanced_cache.get("updated_by_symbol") or {})
    errors = 0
    rate_limited = False
    try:
        client = BinanceClient(futures=True)
        rows = list(_cache.get("gainers") or []) + list(_cache.get("losers") or [])
        for symbol in symbols:
            if client.rate_limited:
                rate_limited = True
                break
            try:
                raw = client.exchange.fetch_ohlcv(client._ccxt_symbol(symbol), timeframe="1d", limit=22) or []
                completed = raw[:-1] if len(raw) > 1 else []
                current = next((float(row.get("price") or 0) for row in rows if row.get("symbol") == symbol), 0)
                if current <= 0 and completed:
                    current = float(completed[-1][4])
                result[symbol] = analyze_daily_history(completed, current)
                updated_by_symbol[symbol] = time_mod.time()
            except Exception as exc:
                errors += 1
                client._mark_rate_limit(exc)
                if client.rate_limited:
                    rate_limited = True
                    break
                result[symbol] = {"available": False, "reason": "Historical data unavailable"}
                updated_by_symbol[symbol] = time_mod.time()
        _movers_advanced_cache.update({
            "data": result, "updated_by_symbol": updated_by_symbol,
            "updated_at": time_mod.time(), "symbols": len(symbols), "errors": errors,
            "retry_after": time_mod.time() + 60 if rate_limited else 0.0,
        })
    except Exception as exc:
        print(f"[movers-advanced] background batch failed: {exc}")
        _movers_advanced_cache["errors"] = int(_movers_advanced_cache.get("errors") or 0) + 1
        _movers_advanced_cache["retry_after"] = time_mod.time() + 30
    finally:
        _movers_advanced_lock.release()


@app.get("/api/movers/advanced")
def api_movers_advanced(
    force: bool = Query(False),
    limit: int = Query(20, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=1000),
):
    """Return cached data immediately and refresh requested Movers in small batches."""
    now = time_mod.time()
    cached = _movers_advanced_cache
    gainers = list(_cache.get("gainers") or [])
    losers = list(_cache.get("losers") or [])
    symbols = select_mover_batch(gainers, losers, offset=offset, limit=limit)
    data = cached.get("data") or {}
    updated_by_symbol = cached.get("updated_by_symbol") or {}
    stale = [
        symbol for symbol in symbols
        if force or symbol not in data or
        now - float(updated_by_symbol.get(symbol) or 0) >= 900
    ]
    ready = sum(1 for symbol in symbols if symbol in data and symbol not in stale)
    response_data = {symbol: data[symbol] for symbol in symbols if symbol in data}
    total = max(len(gainers), len(losers))
    if not symbols:
        return {"ok": bool(data), "loading": False, "error": "Movers data is not ready yet",
                "data": {}, "coverage": len(data), "requested": 0, "ready": 0,
                "total": total, "offset": offset, "limit": limit}
    if not stale:
        return {"ok": True, "loading": False, "cached": True,
                "coverage": len(data), "requested": len(symbols), "ready": ready,
                "total": total, "offset": offset, "limit": limit, "data": response_data}
    retry_after = float(cached.get("retry_after") or 0)
    if not force and now < retry_after:
        return {"ok": bool(response_data), "loading": False, "rate_limited": True,
                "retry_after_seconds": max(1, int(retry_after - now)),
                "coverage": len(data), "requested": len(symbols), "ready": ready,
                "total": total, "offset": offset, "limit": limit, "data": response_data}
    if not _movers_advanced_lock.acquire(blocking=False):
        return {"ok": bool(response_data), "loading": True, "cached": True,
                "coverage": len(data), "requested": len(symbols), "ready": ready,
                "total": total, "offset": offset, "limit": limit, "data": response_data}
    try:
        worker_symbols = stale[:5]
        worker = threading.Thread(target=_movers_advanced_worker, args=(worker_symbols,),
                                  name="movers-advanced-refresh", daemon=True)
        worker.start()
    except Exception:
        _movers_advanced_lock.release()
        raise
    return {"ok": True, "loading": True, "cached": bool(response_data),
            "coverage": len(data), "requested": len(symbols), "ready": ready,
            "total": total, "offset": offset, "limit": limit, "data": response_data}





@app.get("/api/auto-trade")
async def get_auto_trade():
    return {"config": _bot_config, **_auto_trade_engine_info(), "runtime": _auto_trade_runtime}

@app.post("/api/auto-trade")
async def set_auto_trade(body: Dict[str, Any]):
    try:
        _bot_config.update({"advanced_enabled": bool(body.get("advanced_enabled", False)), "advanced_sl_pct": max(0.0,min(float(body.get("advanced_sl_pct",0)),50.0)), "advanced_tp1_pct": max(0.0,min(float(body.get("advanced_tp1_pct",0)),100.0)), "advanced_tp2_pct": max(0.0,min(float(body.get("advanced_tp2_pct",0)),200.0)), "advanced_limit_offset_pct": max(0.0,min(float(body.get("advanced_limit_offset_pct",0)),20.0)), "advanced_profit_lock": bool(body.get("advanced_profit_lock",False)), "advanced_profit_activation_pct": max(0.1,min(float(body.get("advanced_profit_activation_pct",0.8)),50.0)), "advanced_profit_callback_pct": max(0.1,min(float(body.get("advanced_profit_callback_pct",0.5)),5.0)), "dca_range_min_pct": max(0.0,min(float(body.get("dca_range_min_pct",0)),50.0)), "dca_range_max_pct": max(0.0,min(float(body.get("dca_range_max_pct",0)),100.0)), "enabled": bool(body.get("enabled", False)), "symbols": str(body.get("symbols") or "").upper().replace(" ", "")[:500], "min_score": max(60,min(int(body.get("min_score",75)),100)), "min_quality": str(body.get("min_quality") or "A").upper(), "amount_usd": max(5.0,min(float(body.get("amount_usd",50)),1000000.0)), "max_open": max(1,min(int(body.get("max_open",2)),100)), "trailing_pct": max(0.0,min(float(body.get("trailing_pct",0.8)),5.0)), "exit_on_opposite": bool(body.get("exit_on_opposite",True)), "hedge_opposite_enabled": bool(body.get("hedge_opposite_enabled",False)), "trade_style": str(body.get("trade_style") or "day").lower(), "cooldown_minutes": max(0,min(int(body.get("cooldown_minutes",30)),1440)), "max_symbol_trades_day": max(1,min(int(body.get("max_symbol_trades_day",3)),30)), "max_daily_loss_pct": max(0.0,min(float(body.get("max_daily_loss_pct",2.0)),20.0)), "min_rr": max(1.0,min(float(body.get("min_rr",1.5)),10.0)), "direction": str(body.get("direction") or "both").lower(), "dca_enabled": bool(body.get("dca_enabled", False)), "dca_gap_pct": max(0.1,min(float(body.get("dca_gap_pct",1.5)),20.0)), "dca_max_orders": max(1,min(int(body.get("dca_max_orders",2)),10)), "dca_multiplier": max(1.0,min(float(body.get("dca_multiplier",1.5)),5.0)), "dca_reference_mode": (str(body.get("dca_reference_mode") or "original").lower() if str(body.get("dca_reference_mode") or "original").lower() in ("original","average","last") else "original"), "dca_smart_catchup": bool(body.get("dca_smart_catchup",True)), "scalp_full_exit": bool(body.get("scalp_full_exit",False)), "scalp_tp_pct": max(0.05,min(float(body.get("scalp_tp_pct",0.5)),20.0)), "scalp_sl_pct": max(0.05,min(float(body.get("scalp_sl_pct",1.0)),20.0)), "smart_trailing_mode": (str(body.get("smart_trailing_mode") or "off").lower() if str(body.get("smart_trailing_mode") or "off").lower() in ("off","atr","supertrend","combined") else "off"), "smart_trailing_activation_pct": max(0.1,min(float(body.get("smart_trailing_activation_pct",0.8)),20.0)), "smart_trailing_atr_multiplier": max(0.5,min(float(body.get("smart_trailing_atr_multiplier",2.0)),6.0)), "smart_trailing_timeframe": (str(body.get("smart_trailing_timeframe") or "15m").lower() if str(body.get("smart_trailing_timeframe") or "15m").lower() in ("5m","15m","1h","4h") else "15m")})
        if _bot_config["dca_range_max_pct"] and _bot_config["dca_range_max_pct"] < _bot_config["dca_range_min_pct"]:
            return JSONResponse({"ok":False,"error":"DCA range maximum must be greater than minimum"},status_code=400)
        if _bot_config["trade_style"] not in ("scalp","day","swing"): _bot_config["trade_style"] = "day"
        if _bot_config["min_quality"] not in ("B","A","A+"): _bot_config["min_quality"] = "A"
        if _bot_config["direction"] not in ("both","long","short"): _bot_config["direction"] = "both"
    except (TypeError,ValueError): return JSONResponse({"ok":False,"error":"Invalid Auto Trade settings"},status_code=400)
    db.set_meta("auto_trade_config", json.dumps(_bot_config))
    return {"ok":True,"config":_bot_config, **_auto_trade_engine_info(), "runtime": _auto_trade_runtime}

@app.post("/api/auto-scan")
async def set_auto_scan(enabled: bool = Query(True)):
    _cache["auto_scan"] = bool(enabled)
    db.set_meta("auto_scan", "1" if enabled else "0")
    if enabled and not _cache["scanning"]:
        threading.Thread(target=lambda: run_scan(26), daemon=True).start()
    return {"ok": True, "auto_scan": _cache["auto_scan"]}


@app.get("/api/analyze/{symbol}")
def analyze_one(symbol: str, style: str = Query("day")):
    if time_mod.monotonic() < _scan_retry_after:
        retry_after = max(1, int(_scan_retry_after - time_mod.monotonic()))
        return JSONResponse({"ok": False, "error": "Binance Futures IP cooldown active; manual analysis is paused."}, status_code=429, headers={"Retry-After": str(retry_after)})
    sym = symbol.upper().replace("/", "").replace("-", "")
    if not sym.endswith("USDT"):
        sym += "USDT"
    selected_style = style if style in ("scalp", "day", "swing", "hybrid") else "day"
    client = BinanceClient(futures=True)
    engine = SignalEngine()
    # Fetch only the timeframes required by the selected strategy. This keeps
    # manual analysis independent of Auto Scan and reduces Binance request weight.
    required_tfs = {
        "scalp": ("5m", "15m", "1h", "4h", "1d"),
        "day": ("15m", "1h", "4h", "1d"),
        "swing": ("1h", "4h", "1d"),
        "hybrid": ("15m", "1h", "4h", "1d"),
    }[selected_style]
    data = {}
    for tf in required_tfs:
        df = client.fetch_ohlcv(sym, timeframe=tf, limit=config.CANDLE_LIMIT.get(tf, 100))
        if client.rate_limited:
            _pause_scans_for_rate_limit(client)
            retry_after = max(300, int(float(getattr(client, "rate_limit_until", 0.0) or 0.0) - time_mod.time()))
            return JSONResponse(
                {"ok": False, "error": "Binance Futures has rate-limited this Render IP. Manual analysis will work again after the ban expires; please retry later."},
                status_code=429,
                headers={"Retry-After": str(retry_after)},
            )
        if df is not None and len(df) > 30:
            data[tf] = df
    if len(data) != len(required_tfs):
        missing = [tf for tf in required_tfs if tf not in data]
        return JSONResponse(
            {"ok": False, "error": f"Insufficient Binance Futures candles for {sym}; missing: {', '.join(missing)}. Auto Scan does not control manual analysis."},
            status_code=503,
        )
    volume_24h = client.get_quote_volume_24h(sym) or 0
    r = engine.analyze_pair(sym, data, volume_24h=volume_24h, style=selected_style)
    if r and selected_style == "hybrid":
        derivatives = client.get_derivatives_context(sym)
        book = client.get_order_book_context(sym) if not client.rate_limited else {}
        r["funding_rate"] = derivatives.get("funding_rate")
        r["open_interest"] = derivatives.get("open_interest")
        r["oi_change_1h_pct"] = derivatives.get("oi_change_pct")
        r["orderbook_imbalance_pct"] = book.get("book_imbalance_pct")
        r["spread_pct"] = book.get("spread_pct")
        mark_price = derivatives.get("mark_price") or client.get_mark_price(sym)
        r, qualified, reason = qualify_v5_signal(r, {
            "funding_rate": r.get("funding_rate"),
            "oi_change_pct": r.get("oi_change_1h_pct"),
            "book_imbalance_pct": r.get("orderbook_imbalance_pct"),
            "spread_pct": r.get("spread_pct"),
            "mark_price": mark_price,
        })
        if not qualified:
            r = None
    px = client.get_current_price(sym)
    lev = client.get_max_leverage(sym)
    _scan_max_leverage[sym] = lev
    liq = ("VERY HIGH" if volume_24h >= 1e8 else "HIGH" if volume_24h >= 4e7 else "MED" if volume_24h >= 1.2e7 else "LOW" if volume_24h > 0 else "UNKNOWN")
    if not r:
        entry_tf = {"scalp": "5m", "day": "15m", "swing": "1h", "hybrid": "15m"}[selected_style]
        latest = get_latest(add_indicators(data[entry_tf]))
        indicators = {"adx": round(float(latest.get("adx") or 0), 1), "rsi": round(float(latest.get("rsi") or 0), 1)}
        trends = _timeframe_trend_map(data)
        return {"ok": True, "signal": None, "symbol": sym, "market_price": px,
                "max_leverage": lev, "liquidity": liq, "indicators": indicators,
                "timeframe_trends": trends, "bias_1d": trends.get("1d", "SIDE"),
                "bias_4h": trends.get("4h", "SIDE"),
                "message": f"NO TRADE — no {selected_style} confluence now"}
    r["market_price"] = (r.get("mark_price") if selected_style == "hybrid" else None) or px or r["entry"]
    r["timeframe_trends"] = _timeframe_trend_map(data)
    r["price_precision"] = client.get_price_precision(sym)
    if r["price_precision"] is not None:
        _symbol_price_precision[sym] = r["price_precision"]
    daily_context = client.get_daily_market_context(sym, px)
    _daily_market_context_cache[_market_symbol_key(sym)] = daily_context
    strategy_tf = {"scalp": "15m", "day": "1h", "swing": "4h", "hybrid": "1h"}[selected_style]
    r.update(daily_context)
    r.update(_nearest_support_resistance(data.get(strategy_tf), px or r.get("entry")))
    r["market_structure"] = {**daily_context, **client.get_order_book_context(sym), **client.get_market_structure_context(sym), **client.get_global_derivatives_context(sym)}
    r["market_structure"].update({k: r.get(k) for k in ("support", "resistance")})
    r["market_structure"]["market_pressure"] = client.get_market_pressure_context(sym)
    multi_exchange = get_multi_exchange_context(sym)
    r["market_structure"]["market_pressure"]["multi_exchange"] = multi_exchange
    r["market_structure"]["liquidations"] = get_liquidation_summary(sym)
    _market_structure_cache[_market_symbol_key(sym)] = r["market_structure"]
    # Match Binance USDⓈ-M rolling 24h ticker percentage, not the UTC 1d candle open.
    change_24h_pct = client.get_24h_change_pct(sym)
    if change_24h_pct is not None:
        r["daily_change_pct"] = change_24h_pct
    r["max_leverage"] = lev
    r["liquidity"] = liq
    r["styles"] = [selected_style]
    r["summary"] = f"{r.get('setup','')} · {selected_style.upper()} · RR TP1 1:{r['rr']} / TP2 1:{r.get('rr_tp2', 0)} · SL {r['risk_pct']}% · TP1 {r['tp1_pct']}%"
    return {"ok": True, "signal": r}


@app.get("/api/v5/forward-validation")
def api_v5_forward_validation(start: Optional[str] = None):
    """Report elapsed V5 paper-forward evidence; never labels an immature sample as validated."""
    end = datetime.now(timezone.utc)
    if start:
        try:
            start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
            if start_dt.tzinfo is None:
                start_dt = start_dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return JSONResponse({"ok": False, "error": "start must be an ISO-8601 datetime"}, status_code=400)
    else:
        from datetime import timedelta
        start_dt = end - timedelta(days=30)
    result = evaluate_forward_trades(_trades.values(), start=start_dt, end=end, minimum_days=30)
    return {"ok": True, "validation": result}


@app.get("/api/account")
async def api_account():
    _calc_equity()
    return {**_account, "open_trades": sum(1 for t in _trades.values() if t["status"] == "OPEN"), "stats": _stats()}


@app.post("/api/account/funds")
async def adjust_account_funds(body: FundsAdjustment):
    action = str(body.action or "").strip().lower()
    amount = float(body.amount or 0)
    if action not in ("add", "remove"):
        return JSONResponse({"ok": False, "error": "Choose Add or Remove funds"}, status_code=400)
    if not (amount > 0 and amount < float("inf")):
        return JSONResponse({"ok": False, "error": "Enter a valid amount greater than zero"}, status_code=400)
    delta = amount if action == "add" else -amount
    if _account["balance"] + delta < 0:
        return JSONResponse({"ok": False, "error": "Insufficient account balance to remove that amount"}, status_code=400)
    _account["balance"] = round(float(_account["balance"]) + delta, 2)
    _account["start_balance"] = round(float(_account.get("start_balance") or 0) + delta, 2)
    _calc_equity()
    for position in _trades.values():
        if position.get("status") == "OPEN":
            _update_trade_liquidation_fields(position)
            db.save_trade(position)
    db.save_account(_account)
    return {"ok": True, "action": action, "amount": amount, "account": _account}


@app.get("/api/position-mode")
async def api_position_mode():
    state, enabled = _enabled_exchange_state()
    return {"mode": "HEDGE", "engine": "MULTI_EXCHANGE" if enabled else "SIMULATED",
            "exchange_mode": state["mode"], "enabled_exchanges": enabled,
            "allows_opposite_positions": True}


@app.delete("/api/trades/history")
async def clear_trade_history():
    removed = []
    for tid, trade in list(_trades.items()):
        if trade.get("status") not in ("OPEN", "PENDING"):
            removed.append(tid)
            _trades.pop(tid, None)
            db.delete_trade(tid)
    _calc_equity()
    db.save_account(_account)
    return {"ok": True, "deleted": len(removed), "account": _account}


@app.delete("/api/account/data")
async def clear_all_account_data(body: ResetDataBody):
    if not secrets.compare_digest(str(body.password or ""), _APP_PASSWORD):
        return JSONResponse({"ok": False, "error": "Incorrect password"}, status_code=403)
    _trades.clear()
    db.save_all_trades({})
    start = float(getattr(config, "DEMO_BALANCE", 10000.0))
    _account.update({"balance": start, "equity": start, "realized_pnl": 0.0, "start_balance": start})
    db.save_account(_account)
    return {"ok": True, "deleted": True, "account": _account}


@app.get("/api/trades")
async def api_trades():
    # This endpoint must remain local/fast: never make Binance network calls while
    # rendering the trade list. Daily-open context is best-effort from background
    # cache only; live mark prices are maintained by price_monitor_loop().
    _calc_equity()
    trades = [dict(trade) for trade in _trades.values()]
    for trade in trades:
        symbol = _market_symbol_key(trade.get("symbol"))
        trade["price_precision"] = _symbol_price_precision.get(symbol)
        if trade.get("status") == "OPEN":
            # Only open trades get live market updates. Closed trade snapshots stay frozen.
            trade["market_structure"] = dict(_market_structure_cache.get(symbol) or trade.get("market_structure") or {})
            trade.update(_daily_market_context_cache.get(symbol) or {})
            trade["market_structure"].update(_daily_market_context_cache.get(symbol) or {})
            trade["market_structure"]["liquidations"] = get_liquidation_summary(symbol)
            pressure = trade["market_structure"].setdefault("market_pressure", {})
            pressure["multi_exchange"] = get_multi_exchange_context(symbol)
            cached = _daily_open_cache.get(symbol)
            if cached and cached.get("change") is not None:
                trade["daily_change_pct"] = cached["change"]
        trade["opened_at"] = _trade_opened_at(trade)
        trade["duration_seconds"] = _trade_duration_seconds(trade)
    return JSONResponse(
        {"trades": trades, "account": _account, "stats": _stats()},
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.get("/api/market-price/{symbol}")
def api_market_price(symbol: str):
    sym = symbol.upper().replace("/", "").replace(":USDT", "")
    now = time_mod.time()
    cached = _modal_price_cache.get(sym)
    if cached and now - cached.get("ts", 0) < 8:
        return {"symbol": sym, "price": cached.get("price")}
    price = _cache.get("prices", {}).get(sym)
    try:
        client = BinanceClient(futures=True)
        fresh = client.get_current_price(sym)
        if fresh:
            price = fresh
            _cache.setdefault("prices", {})[sym] = fresh
    except Exception as e:
        print(f"[market-price] {sym}: {e}")
    if not price:
        price = next((t.get("current_price") for t in _trades.values() if t.get("symbol") == sym and t.get("current_price")), None)
    _modal_price_cache[sym] = {"price": price, "ts": now}
    return {"symbol": sym, "price": price}


@app.post("/api/trade-preview")
async def api_trade_preview(body: TradeCreate):
    sym = body.symbol.upper().replace("/", "").split(":")[0].replace(":USDT", "")
    side = body.side.upper()
    if side not in ("LONG", "SHORT"):
        return JSONResponse({"ok": False, "error": "Choose LONG or SHORT"}, status_code=400)
    cached = _modal_price_cache.get(sym) or {}
    market = cached.get("price") or _cache.get("prices", {}).get(sym)
    entry = float((body.limit_price or body.entry) if body.order_type == "LIMIT" else (market or body.entry or 0))
    if body.advanced_enabled and body.order_type == "LIMIT" and body.limit_offset_pct and market:
        offset = min(float(body.limit_offset_pct), 20.0) / 100.0
        entry = float(market) * (1-offset if side == "LONG" else 1+offset)
    if body.advanced_enabled and body.sl_pct and body.sl_pct > 0:
        p = min(float(body.sl_pct), 50.0) / 100.0
        body.stop_loss = entry * (1-p if side == "LONG" else 1+p)
    if entry <= 0:
        return {"ok": False, "error": "Live price unavailable"}
    # Preview must be local and fast; verified leverage metadata is optional here.
    leverage_cap = _symbol_leverage_cap(sym)
    requested_leverage = int(body.leverage or 20)
    if requested_leverage > leverage_cap:
        return {"ok": False, "error": f"{sym} leverage is capped at {leverage_cap}x by available Binance tier data."}
    lev = max(1, min(requested_leverage, leverage_cap, 150))
    sl_dist = abs(entry - float(body.stop_loss or 0))
    if body.quantity and body.quantity > 0:
        qty = float(body.quantity)
    elif body.amount_usd and body.amount_usd > 0:
        qty = float(body.amount_usd) / entry
    elif body.margin_usd and body.margin_usd > 0:
        qty = float(body.margin_usd) * lev / entry
    elif body.risk_pct and sl_dist > 0:
        qty = (_account["balance"] * max(0.25, min(float(body.risk_pct), 100.0)) / 100.0) / sl_dist
    else:
        return {"ok": False, "error": "Enter an amount to calculate liquidation"}
    existing = next((t for t in _trades.values() if t.get("status") == "OPEN" and t.get("symbol") == sym and t.get("side") == side), None)
    if existing and body.order_type != "LIMIT":
        old_qty = float(existing.get("qty") or 0)
        total_qty = old_qty + qty
        entry = ((float(existing.get("entry") or entry) * old_qty) + entry * qty) / total_qty
        qty = total_qty
    candidate = {
        "symbol": sym, "side": side, "entry": entry, "qty": qty,
        "margin": qty * entry / lev, "leverage": lev,
        "margin_mode": (body.margin_mode or "CROSS").upper(),
        "current_price": float(market or entry), "maintenance_margin_rate": 0.005,
        "maintenance_amount": 0, "status": "OPEN",
    }
    liq = _estimate_liquidation_price(candidate)
    current = float(market or entry)
    distance = abs(current-liq)/current*100 if liq and current > 0 else None
    risk = ("HIGH" if distance <= 5 else "MEDIUM" if distance <= 10 else "LOW") if distance is not None else "UNKNOWN"
    no_liquidation_price = liq is None and str(body.margin_mode or "CROSS").upper() == "CROSS"
    if no_liquidation_price:
        risk = "SAFE"
    return {"ok": True, "entry": round(entry, 8), "market_price": market,
            "quantity": round(qty, 8), "notional": round(qty*entry, 2),
            "margin": round(qty*entry/lev, 2), "leverage": lev,
            "liquidation_price": round(liq, 8) if liq else None,
            "liquidation_distance_pct": round(distance, 2) if distance is not None else None,
            "liquidation_risk": risk, "no_liquidation_price": no_liquidation_price, "estimate": True}


@app.get("/api/alerts")
async def api_alerts():
    alerts = [t for t in _trades.values() if t.get("needs_alert") and t.get("hit")]
    for trade in alerts:
        trade["needs_alert"] = False
        db.save_trade(trade)
    return {"alerts": alerts, "count": len(alerts)}


@app.post("/api/trades")
def create_trade(body: TradeCreate, background_tasks: BackgroundTasks = None):
    # Canonicalize symbols exactly like scanner/cache keys (e.g. BTC/USDT:USDT -> BTCUSDT).
    sym = _market_symbol_key(body.symbol)
    if not sym:
        return JSONResponse({"ok": False, "error": "Invalid trade symbol"}, status_code=400)
    side = body.side.upper()
    order_type = (body.order_type or "MARKET").upper()
    if side not in ("LONG", "SHORT"): return JSONResponse({"ok": False, "error": "side must be LONG or SHORT"}, status_code=400)
    if order_type not in ("MARKET", "LIMIT"): return JSONResponse({"ok": False, "error": "order_type must be MARKET or LIMIT"}, status_code=400)
    scale_low = float(body.scale_lower_price or 0)
    scale_high = float(body.scale_upper_price or 0)
    has_scale_range = bool(scale_low or scale_high)
    if has_scale_range:
        if not (scale_low > 0 and scale_high > scale_low):
            return JSONResponse({"ok": False, "error": "Set a valid Lower Range and Upper Range"}, status_code=400)
        entry_price = (scale_low + scale_high) / 2
    else:
        entry_price = float((body.limit_price or body.entry) if order_type == "LIMIT" else body.entry)
    modal_market = _modal_price_cache.get(sym) or {}
    market_reference = float(modal_market.get("price") or _cache.get("prices", {}).get(sym) or body.entry or 0)
    if body.advanced_enabled and order_type == "LIMIT" and body.limit_offset_pct and body.limit_offset_pct > 0 and market_reference > 0:
        offset = min(float(body.limit_offset_pct), 20.0) / 100.0
        entry_price = market_reference * (1 - offset if side == "LONG" else 1 + offset)
    if body.advanced_enabled:
        if body.sl_pct and body.sl_pct > 0:
            p = min(float(body.sl_pct), 50.0) / 100.0
            body.stop_loss = entry_price * (1 - p if side == "LONG" else 1 + p)
        if body.tp1_pct and body.tp1_pct > 0:
            p = min(float(body.tp1_pct), 99.0 if side == "SHORT" else 100.0) / 100.0
            body.tp1 = entry_price * (1 + p if side == "LONG" else 1 - p)
        if body.tp2_pct and body.tp2_pct > 0:
            p = min(float(body.tp2_pct), 99.0 if side == "SHORT" else 200.0) / 100.0
            body.tp2 = entry_price * (1 + p if side == "LONG" else 1 - p)
    if body.advanced_enabled and body.dca_enabled:
        lower, upper = float(body.dca_lower_price or 0), float(body.dca_upper_price or 0)
        if lower and upper and upper <= lower:
            return JSONResponse({"ok": False, "error": "DCA upper price must be greater than lower price"}, status_code=400)
    if entry_price <= 0: return JSONResponse({"ok": False, "error": "invalid entry price"}, status_code=400)
    # No Binance client/network I/O in the order-submit path.
    # The modal/scanner refreshes market prices in the background.
    _, active_exchanges = _enabled_exchange_state()
    max_lev = _scan_max_leverage.get(sym)
    requested_leverage = int(body.leverage or 20)
    if active_exchanges:
        # Each venue independently verifies its own notional-specific contract tier.
        leverage_cap = None
        lev = max(1, requested_leverage)
    else:
        leverage_cap = max(1, min(int(max_lev), 150)) if max_lev is not None else 20
        if requested_leverage > leverage_cap:
            return JSONResponse({"ok": False, "error": f"{sym} leverage is capped at {leverage_cap}x by available scanner metadata."}, status_code=400)
        lev = max(1, min(requested_leverage, leverage_cap, 150))
    margin_mode = (body.margin_mode or "CROSS").upper()
    if margin_mode not in ("CROSS", "ISOLATED"):
        margin_mode = "CROSS"

    # Exchange-backed positions are kept as distinct logical records; never merge
    # an exchange order into a paper or another exchange's local position.
    stale_protection_trade = next((t for t in _trades.values()
        if t.get("symbol") == sym and t.get("side") == side
        and any(row.get("stale_protection_order_ids") for row in (t.get("exchange_executions") or {}).values())), None) if active_exchanges else None
    if stale_protection_trade:
        return JSONResponse({"ok": False, "error": "A previous exchange position has unconfirmed stale protection orders. Cancel/reconcile those venue orders before opening a new position on this symbol and side."}, status_code=409)
    existing_exchange_trade = next((t for t in _trades.values()
        if t.get("status") in ("OPEN", "PENDING") and t.get("symbol") == sym
        and t.get("side") == side and t.get("exchange_executions")), None) if active_exchanges else None
    if existing_exchange_trade:
        return JSONResponse({"ok": False, "error": "An exchange-backed position already exists for this symbol and side. Use Add Trade / DCA on that position so exchange quantity and close actions stay synchronized."}, status_code=409)
    existing_trade = None if active_exchanges else next((t for t in _trades.values() if t.get("status") == "OPEN" and t["symbol"] == sym and t["side"] == side), None)

    sl_dist = abs(entry_price - body.stop_loss)
    if sl_dist <= 0:
        return JSONResponse({"ok": False, "error": "invalid SL"}, status_code=400)
    check_low = scale_low if has_scale_range else entry_price
    check_high = scale_high if has_scale_range else entry_price
    if (side == "LONG" and body.stop_loss >= check_low) or (side == "SHORT" and body.stop_loss <= check_high):
        return JSONResponse({"ok": False, "error": "Stop Loss is on the wrong side of the entry range"}, status_code=400)
    if body.tp1 and ((side == "LONG" and body.tp1 <= check_high) or (side == "SHORT" and body.tp1 >= check_low)):
        return JSONResponse({"ok": False, "error": "Take Profit is on the wrong side of the entry range"}, status_code=400)

    # Priority: quantity > amount_usd (notional) > margin_usd > risk_pct
    if body.quantity and body.quantity > 0:
        qty = float(body.quantity)
        notional = qty * entry_price
        margin = notional / lev
        risk_usd = qty * sl_dist
    elif body.amount_usd and body.amount_usd > 0:
        notional = float(body.amount_usd)
        qty = notional / entry_price
        margin = notional / lev
        risk_usd = qty * sl_dist
    elif body.margin_usd and body.margin_usd > 0:
        margin = float(body.margin_usd) if active_exchanges else min(float(body.margin_usd), _account["balance"] * 0.99)
        notional = margin * lev
        qty = notional / entry_price
        risk_usd = qty * sl_dist
    else:
        risk_pct = max(0.25, min(float(body.risk_pct or 1.0), 100.0))
        risk_usd = _account["balance"] * (risk_pct / 100.0)
        qty = risk_usd / sl_dist
        notional = qty * entry_price
        margin = notional / lev

    if not active_exchanges and margin > _account["balance"] * 0.99:
        return JSONResponse({"ok": False, "error": "insufficient paper-account balance"}, status_code=400)

    # optional scale metadata
    scale_mode = body.scale_mode if body.scale_mode in ("flat", "ascending") else None
    scale_orders = int(body.scale_orders or 0) if scale_mode else 0
    if scale_mode and not 2 <= scale_orders <= 100:
        return JSONResponse({"ok": False, "error": "Scaled entry orders must be between 2 and 100"}, status_code=400)

    # Liquidity is not used by order execution or the trade card; avoid a
    # blocking Binance ticker request during order placement.
    liq = None

    tid = str(uuid.uuid4())[:8]
    trade = {
        "id": tid, "symbol": sym, "side": side, "position_mode": "HEDGE", "order_type": order_type, "order_price": entry_price if order_type == "LIMIT" else None, "limit_price": entry_price if order_type == "LIMIT" else None,
        "entry": entry_price, "stop_loss": body.stop_loss, "tp1": body.tp1, "tp2": body.tp2,
        "tp1_close_pct": TP1_CLOSE_PCT, "tp2_remaining_close_pct": TP2_REMAINING_CLOSE_PCT,
        "tp1_filled": False, "tp2_filled": False,
        "leverage": lev, "use_max_leverage": bool(body.use_max_leverage), "max_leverage": (None if active_exchanges else max_lev), "leverage_verified": (False if active_exchanges else max_lev is not None), "margin_mode": margin_mode,
        "trade_style": (str(body.trade_style).lower() if str(body.trade_style or "").lower() in ("scalp", "day", "swing") else "day"),
        "entry_timeframe": (body.entry_timeframe if body.entry_timeframe in ("5m", "15m", "1h", "4h", "1d") else {"scalp":"5m","day":"15m","swing":"1h"}.get(str(body.trade_style or "day").lower(),"15m")),
        "signal_adx": body.signal_adx, "signal_rsi": body.signal_rsi,
        "signal_adx_direction": body.signal_adx_direction if body.signal_adx_direction in ("UP", "DOWN", "FLAT") else "FLAT",
        "signal_rsi_direction": body.signal_rsi_direction if body.signal_rsi_direction in ("UP", "DOWN", "FLAT") else "FLAT",
        "timeframe_trends": {tf: (body.timeframe_trends or {}).get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")}, "bias_1d": body.bias_1d or "N/A", "bias_4h": body.bias_4h or "N/A",
        "qty": round(qty, 6), "margin": round(margin, 2), "notional": round(notional, 2),
        "risk_usd": round(risk_usd, 2), "liquidity": liq,
        "trailing_pct": (max(0.1, min(float(body.profit_callback_pct or 0.5), 5.0)) if body.advanced_enabled and body.profit_lock_enabled else None), "callback_rate": (max(0.1, min(float(body.profit_callback_pct or 0.5), 5.0)) if body.advanced_enabled and body.profit_lock_enabled else None), "trailing_activation_price": None,
        "trailing_active": False, "peak_price": entry_price, "trough_price": entry_price,
        "advanced_enabled": bool(body.advanced_enabled),
        "dca_reference_entry": entry_price,
        "advanced_dca_enabled": bool(body.advanced_enabled and body.dca_enabled),
        "dca_gap_pct": max(0.1, min(float(body.dca_gap_pct or 1.5), 20.0)),
        "dca_max_orders": max(1, min(int(body.dca_max_orders or 2), 10)),
        "dca_multiplier": max(1.0, min(float(body.dca_multiplier or 1.5), 5.0)),
        "dca_reference_mode": (str(body.dca_reference_mode or "original").lower() if str(body.dca_reference_mode or "original").lower() in ("original","average","last") else "original"),
        "dca_smart_catchup": bool(body.dca_smart_catchup),
        "dca_next_step": 1,
        "original_entry": entry_price,
        "scalp_full_exit": bool(body.advanced_enabled and body.scalp_full_exit),
        "scalp_tp_pct": max(0.05,min(float(body.scalp_tp_pct or 0.5),20.0)),
        "scalp_sl_pct": max(0.05,min(float(body.scalp_sl_pct or 1.0),20.0)),
        "dca_lower_price": float(body.dca_lower_price or 0) or None,
        "dca_upper_price": float(body.dca_upper_price or 0) or None,
        "auto_dca_base_usd": round(notional, 2),
        "sl_pct_setting": min(50.0, float(body.sl_pct or 0)) if body.advanced_enabled else 0,
        "tp1_pct_setting": min(99.0 if side == "SHORT" else 100.0, float(body.tp1_pct or 0)) if body.advanced_enabled else 0,
        "tp2_pct_setting": min(99.0 if side == "SHORT" else 200.0, float(body.tp2_pct or 0)) if body.advanced_enabled else 0,
        "profit_lock_enabled": bool(body.advanced_enabled and body.profit_lock_enabled),
        "profit_activation_pct": max(0.1, min(float(body.profit_activation_pct or 0.8), 50.0)),
        "profit_callback_pct": max(0.1, min(float(body.profit_callback_pct or 0.5), 5.0)),
        "smart_trailing_mode": (str(body.smart_trailing_mode or "off").lower() if str(body.smart_trailing_mode or "off").lower() in ("off","atr","supertrend","combined") else "off"),
        "smart_trailing_activation_pct": max(0.1, min(float(body.smart_trailing_activation_pct or 0.8), 20.0)),
        "smart_trailing_atr_multiplier": max(0.5, min(float(body.smart_trailing_atr_multiplier or 2.0), 6.0)),
        "scale_mode": scale_mode, "scale_orders": scale_orders,
        "dca_history": [{"price": entry_price, "qty": round(qty, 8), "notional": round(notional, 2), "margin": round(margin, 2), "created_at": datetime.now(timezone.utc).isoformat()}],
        "note": body.note or "", "status": "OPEN", "hit": None, "needs_alert": False,
        "current_price": entry_price if order_type == "MARKET" else None, "pnl_pct": 0.0, "unrealized_pnl": 0.0,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "dca_count": 0,
    }
    if trade.get("scalp_full_exit"):
        tp_pct = trade["scalp_tp_pct"] / 100.0
        sl_pct = trade["scalp_sl_pct"] / 100.0
        trade["tp1"] = round(entry_price * (1 + tp_pct if side == "LONG" else 1 - tp_pct), 8)
        trade["stop_loss"] = round(entry_price * (1 - sl_pct if side == "LONG" else 1 + sl_pct), 8)
        trade["tp2"] = None
        trade["tp1_close_pct"] = 100.0
        trade["tp2_remaining_close_pct"] = 0.0
    if order_type == "LIMIT" and scale_mode and scale_orders >= 2:
        cached = _modal_price_cache.get(sym) or {}
        market_price = float(cached.get("price") or _cache.get("prices", {}).get(sym) or 0)
        if market_price <= 0:
            return JSONResponse({"ok": False, "error": "Live market price unavailable; wait for the market price to load and retry"}, status_code=503)
        if has_scale_range:
            if (side == "LONG" and scale_high >= market_price) or (side == "SHORT" and scale_low <= market_price):
                return JSONResponse({"ok": False, "error": "LONG range must be below market; SHORT range must be above market"}, status_code=400)
            child_prices = [
                (scale_high - (scale_high - scale_low) * i / (scale_orders - 1))
                if side == "LONG" else
                (scale_low + (scale_high - scale_low) * i / (scale_orders - 1))
                for i in range(scale_orders)
            ]
        else:
            if (side == "LONG" and entry_price >= market_price) or (side == "SHORT" and entry_price <= market_price):
                return JSONResponse({"ok": False, "error": "Scaled LONG limit must be below market; SHORT limit must be above market"}, status_code=400)
            child_prices = [market_price + (entry_price - market_price) * (i + 1) / scale_orders for i in range(scale_orders)]
        weights = [1.0 / scale_orders] * scale_orders
        if scale_mode == "ascending":
            total_weight = scale_orders * (scale_orders + 1) / 2
            weights = [(i + 1) / total_weight for i in range(scale_orders)]
        if any((side == "LONG" and body.stop_loss >= p) or (side == "SHORT" and body.stop_loss <= p) for p in child_prices):
            return JSONResponse({"ok": False, "error": "Stop Loss conflicts with a scaled entry price"}, status_code=400)
        if active_exchanges:
            grouped = {}
            child_summaries = []
            total_qty = 0.0
            weighted_value = 0.0
            total_margin = 0.0
            for i, weight in enumerate(weights):
                child_price = child_prices[i]
                child_notional = notional * weight
                child_qty = round(child_notional / child_price, 6)
                if child_qty <= 0:
                    continue
                child = dict(trade)
                child.update({
                    "id": str(uuid.uuid4())[:8], "entry": round(child_price, 8),
                    "order_price": round(child_price, 8), "limit_price": round(child_price, 8),
                    "qty": child_qty, "margin": round(child_notional / lev, 2),
                    "notional": round(child_notional, 2),
                    "risk_usd": round(child_qty * abs(child_price - body.stop_loss), 2),
                    "current_price": None, "status": "PENDING",
                    "scale_order_index": i + 1, "scale_orders": scale_orders,
                    "dca_history": [], "pending_created_at": datetime.now(timezone.utc).isoformat(),
                })
                execution = _execute_exchange_entry(child, notional=child_notional, price=child_price)
                child_summaries.append({"index": i + 1, "price": child_price, "notional": child_notional,
                                        "exchange_results": child.get("exchange_executions") or {}})
                total_qty += child_qty
                weighted_value += child_qty * child_price
                total_margin += child_notional / lev
                for exchange_id, order_row in (child.get("exchange_executions") or {}).items():
                    group = grouped.setdefault(exchange_id, {
                        "exchange": exchange_id, "mode": _get_exchange_ui_state()["mode"],
                        "symbol": order_row.get("symbol"), "status": "REJECTED",
                        "entry_orders": [], "order_id": None, "leverage": order_row.get("leverage"),
                        "max_leverage": order_row.get("max_leverage"), "stop_loss": order_row.get("stop_loss"),
                        "take_profit": order_row.get("take_profit"), "requested_notional": 0.0,
                        "actual_notional": 0.0, "filled_notional": 0.0, "amount": 0.0, "margin_required": 0.0,
                    })
                    group["entry_orders"].append(order_row)
                    group["requested_notional"] += float(order_row.get("requested_notional") or 0)
                    if order_row.get("status") in ("OPEN", "PENDING"):
                        group["actual_notional"] += float(order_row.get("actual_notional") or 0)
                        group["filled_notional"] += float(order_row.get("filled_notional") or 0)
                        group["amount"] += float(order_row.get("amount") or 0)
                        group["margin_required"] += float(order_row.get("margin_required") or 0)
                        if not group.get("order_id"):
                            group["order_id"] = order_row.get("order_id")
            successful_exchange_rows = 0
            for exchange_id, group in grouped.items():
                child_rows = group["entry_orders"]
                statuses = [x.get("status") for x in child_rows]
                group["status"] = "OPEN" if "OPEN" in statuses else ("PENDING" if "PENDING" in statuses else "REJECTED")
                group["rejected_orders"] = sum(1 for x in child_rows if x.get("status") == "REJECTED")
                group["requested_notional"] = round(group["requested_notional"], 8)
                group["actual_notional"] = round(group["actual_notional"], 8)
                group["filled_notional"] = round(group["filled_notional"], 8)
                group["amount"] = round(group["amount"], 12)
                group["margin_required"] = round(group["margin_required"], 8)
                if group["status"] in ("OPEN", "PENDING"):
                    successful_exchange_rows += 1
            if not successful_exchange_rows:
                return JSONResponse({"ok": False, "error": "All scaled child orders were rejected by enabled exchanges",
                                     "exchange_results": grouped, "children": child_summaries}, status_code=409)
            trade["entry"] = round(weighted_value / total_qty, 8) if total_qty > 0 else entry_price
            trade["qty"] = round(total_qty, 8)
            trade["notional"] = round(notional, 2)
            trade["margin"] = round(total_margin, 2)
            trade["exchange_mode"] = _get_exchange_ui_state()["mode"]
            trade["exchange_executions"] = grouped
            trade["exchange_max_leverage"] = {key: row.get("max_leverage") for key, row in grouped.items()}
            trade["leverage_verified_by_exchange"] = {key: False for key in grouped}
            trade["scale_child_orders"] = child_summaries
            trade["status"] = "OPEN" if any(x.get("status") == "OPEN" for x in grouped.values()) else "PENDING"
            trade["exchange_execution_summary"] = {
                "success": successful_exchange_rows, "rejected": len(grouped) - successful_exchange_rows,
                "mode": trade["exchange_mode"], "target_notional_usd": round(notional, 2),
            }
            _trades[tid] = trade
            _calc_equity()
            db.save_trades_and_account([trade], _account)
            return {"ok": True, "trade": trade, "pending": trade["status"] == "PENDING",
                    "scaled": True, "account": _account}

        created = []
        for i, weight in enumerate(weights):
            child_price = child_prices[i]
            child_notional = notional * weight
            child_qty = round(child_notional / child_price, 6)
            if child_qty <= 0:
                continue
            child = dict(trade)
            child_id = str(uuid.uuid4())[:8]
            child_margin = round(child_notional / lev, 2)
            child.update({
                "id": child_id, "entry": round(child_price, 8),
                "order_price": round(child_price, 8), "limit_price": round(child_price, 8),
                "qty": child_qty, "margin": child_margin,
                "notional": round(child_notional, 2),
                "risk_usd": round(child_qty * abs(child_price - body.stop_loss), 2),
                "current_price": None, "status": "PENDING",
                "scale_order_index": i + 1, "scale_orders": scale_orders,
                "dca_history": [], "pending_created_at": datetime.now(timezone.utc).isoformat(),
            })
            if active_exchanges:
                execution = _execute_exchange_entry(child, notional=child_notional, price=child_price)
                if not execution or not execution.get("ok"):
                    child["status"] = "REJECTED"
                    child["exchange_execution_error"] = (execution or {}).get("error", "No exchange execution result")
                    child["exchange_executions"] = (execution or {}).get("exchange_results", {})
                    child["rejected_at"] = datetime.now(timezone.utc).isoformat()
                    db.save_trade(child)
                    continue
            _trades[child_id] = child
            created.append(child)
        if not created:
            return JSONResponse({"ok": False, "error": "All scaled entry orders were rejected by enabled exchanges"}, status_code=409)
        _calc_equity()
        db.save_trades_and_account(created, _account)
        return {"ok": True, "trades": created, "pending": True, "scaled": True, "account": _account}
    if active_exchanges:
        if background_tasks is not None:
            trade["status"] = "PENDING"
            trade["exchange_placing"] = True
            trade["exchange_mode"] = _get_exchange_ui_state()["mode"]
            trade["exchange_executions"] = {}
            _trades[tid] = trade
            _calc_equity()
            db.save_trades_and_account([trade], _account)
            background_tasks.add_task(_execute_exchange_entry_background, trade, notional, entry_price)
            return {"ok": True, "trade": trade, "pending": True, "exchange_placing": True,
                    "account": _account, "message": "Exchange entry queued for background submission"}

        execution = _execute_exchange_entry(trade, notional=notional, price=entry_price)
        if not execution or not execution.get("ok"):
            return JSONResponse({"ok": False, "error": (execution or {}).get("error", "Exchange execution failed"),
                                 "exchange_results": (execution or {}).get("exchange_results", {})}, status_code=409)

    if order_type == "LIMIT":
        trade["status"] = "PENDING" if not active_exchanges else trade.get("status", "PENDING")
        trade["pending_created_at"] = datetime.now(timezone.utc).isoformat()
        trade["dca_history"] = []
        _trades[tid] = trade
        _calc_equity()
        db.save_trades_and_account([trade], _account)
        return {"ok": True, "trade": trade, "pending": True, "duplicate": False, "account": _account}
    if existing_trade:
        # Same-side entries merge into one hedge-side position and retain its leverage.
        lev = int(existing_trade.get("leverage") or lev)
        margin = notional / lev
        old_qty = float(existing_trade.get("qty") or 0)
        combined_qty = old_qty + qty
        old_entry = float(existing_trade.get("entry") or entry_price)
        existing_trade["entry"] = round((old_entry * old_qty + entry_price * qty) / combined_qty, 8)
        existing_trade["qty"] = round(combined_qty, 8)
        existing_trade["notional"] = round(existing_trade["entry"] * combined_qty, 2)
        existing_trade["margin"] = round(float(existing_trade.get("margin") or 0) + margin, 2)
        existing_trade["dca_count"] = int(existing_trade.get("dca_count") or 0) + 1
        existing_trade.setdefault("dca_history", []).append({"price": body.entry, "qty": round(qty, 8), "notional": round(notional, 2), "margin": round(margin, 2), "created_at": datetime.now(timezone.utc).isoformat()})
        if body.advanced_enabled:
            existing_trade.update({"advanced_enabled": True, "advanced_dca_enabled": bool(body.dca_enabled), "dca_gap_pct": max(0.1,min(float(body.dca_gap_pct or 1.5),20.0)), "dca_max_orders": max(1,min(int(body.dca_max_orders or 2),10)), "dca_multiplier": max(1.0,min(float(body.dca_multiplier or 1.5),5.0)), "dca_reference_mode": (str(body.dca_reference_mode or "original").lower() if str(body.dca_reference_mode or "original").lower() in ("original","average","last") else "original"), "dca_smart_catchup": bool(body.dca_smart_catchup), "scalp_full_exit": bool(body.scalp_full_exit), "scalp_tp_pct": max(0.05,min(float(body.scalp_tp_pct or 0.5),20.0)), "scalp_sl_pct": max(0.05,min(float(body.scalp_sl_pct or 1.0),20.0)), "dca_lower_price": float(body.dca_lower_price or 0) or None, "dca_upper_price": float(body.dca_upper_price or 0) or None, "auto_dca_base_usd": round(notional,2), "sl_pct_setting": min(50.0,float(body.sl_pct or 0)), "tp1_pct_setting": min(99.0 if side == "SHORT" else 100.0,float(body.tp1_pct or 0)), "tp2_pct_setting": min(99.0 if side == "SHORT" else 200.0,float(body.tp2_pct or 0)), "profit_lock_enabled": bool(body.profit_lock_enabled), "profit_activation_pct": float(body.profit_activation_pct or 0.8), "profit_callback_pct": float(body.profit_callback_pct or 0.5), "smart_trailing_mode": (str(body.smart_trailing_mode or "off").lower() if str(body.smart_trailing_mode or "off").lower() in ("off","atr","supertrend","combined") else "off"), "smart_trailing_activation_pct": max(0.1,min(float(body.smart_trailing_activation_pct or 0.8),20.0)), "smart_trailing_atr_multiplier": max(0.5,min(float(body.smart_trailing_atr_multiplier or 2.0),6.0))})
            if existing_trade["profit_lock_enabled"]:
                existing_trade["callback_rate"] = existing_trade["profit_callback_pct"]
                existing_trade["trailing_pct"] = existing_trade["profit_callback_pct"]
                existing_trade["trailing_active"] = False
                existing_trade["peak_price"] = float(existing_trade.get("current_price") or existing_trade.get("entry") or 0)
                existing_trade["trough_price"] = existing_trade["peak_price"]
            avg = float(existing_trade["entry"]); side_avg = str(existing_trade.get("side") or side).upper()
            if existing_trade.get("scalp_full_exit"):
                tp_p = float(existing_trade.get("scalp_tp_pct") or 0.5) / 100.0
                sl_p = float(existing_trade.get("scalp_sl_pct") or 1.0) / 100.0
                existing_trade["tp1"] = round(avg * (1 + tp_p if side_avg == "LONG" else 1 - tp_p), 8)
                existing_trade["stop_loss"] = round(avg * (1 - sl_p if side_avg == "LONG" else 1 + sl_p), 8)
                existing_trade["tp2"] = None
                existing_trade["tp1_close_pct"] = 100.0
            elif existing_trade["sl_pct_setting"] > 0:
                p = existing_trade["sl_pct_setting"]/100; existing_trade["stop_loss"] = avg*(1-p if side_avg=="LONG" else 1+p)
            if existing_trade["tp1_pct_setting"] > 0 and not existing_trade.get("scalp_full_exit"):
                p = existing_trade["tp1_pct_setting"]/100; existing_trade["tp1"] = avg*(1+p if side_avg=="LONG" else 1-p)
            if existing_trade["tp2_pct_setting"] > 0 and not existing_trade.get("scalp_full_exit"):
                p = existing_trade["tp2_pct_setting"]/100; existing_trade["tp2"] = avg*(1+p if side_avg=="LONG" else 1-p)
        current_mark = float(_cache.get("prices", {}).get(sym) or existing_trade.get("current_price") or entry_price)
        existing_trade["current_price"] = current_mark
        if side == "LONG":
            existing_trade["unrealized_pnl"] = round((current_mark - existing_trade["entry"]) * combined_qty, 4)
            existing_trade["pnl_pct"] = round(((current_mark - existing_trade["entry"]) / existing_trade["entry"]) * 100 * lev, 3)
        else:
            existing_trade["unrealized_pnl"] = round((existing_trade["entry"] - current_mark) * combined_qty, 4)
            existing_trade["pnl_pct"] = round(((existing_trade["entry"] - current_mark) / existing_trade["entry"]) * 100 * lev, 3)
        existing_trade["position_mode"] = "HEDGE"
        _update_trade_liquidation_fields(existing_trade)
        _calc_equity()
        db.save_trades_and_account([existing_trade], _account)
        return {"ok": True, "trade": existing_trade, "duplicate": True, "auto_dca": True, "account": _account}
    _update_trade_liquidation_fields(trade)
    _trades[tid] = trade
    print(f"[trades] opened {tid} {sym} {side} entry={entry_price} qty={trade['qty']}")
    _calc_equity()
    db.save_trades_and_account([trade], _account)
    return {"ok": True, "trade": trade, "duplicate": False, "account": _account}


@app.delete("/api/trades/pending")
async def cancel_all_pending_trades():
    canceled_at = datetime.now(timezone.utc).isoformat()
    canceled = []
    for trade in list(_trades.values()):
        has_pending_exchange = any(
            child.get("status") == "PENDING"
            for row in (trade.get("exchange_executions") or {}).values()
            for child in ((list(row.get("entry_orders") or [row]) if isinstance(row.get("entry_orders"), list) else [row]) + list(row.get("add_orders") or []))
        )
        if trade.get("status") == "PENDING" or has_pending_exchange:
            if trade.get("exchange_placing"):
                continue
            if trade.get("exchange_executions"):
                result = _cancel_exchange_pending(trade)
                if not result.get("ok"):
                    db.save_trade(trade)
                    continue
                if any(x.get("status") == "OPEN" for x in (trade.get("exchange_executions") or {}).values()):
                    trade["status"] = "OPEN"
                    db.save_trade(trade)
                    canceled.append(trade["id"])
                    continue
            trade.update({"status": "CANCELED", "canceled_at": canceled_at})
            db.save_trade(trade)
            canceled.append(trade["id"])
    return {"ok": True, "canceled": len(canceled), "ids": canceled}


@app.delete("/api/trades/{tid}")
async def cancel_pending_trade(tid: str):
    if tid not in _trades:
        return JSONResponse({"ok": False, "error": "pending order not found"}, status_code=404)
    t = _trades[tid]
    has_pending_exchange = any(
        child.get("status") == "PENDING"
        for row in (t.get("exchange_executions") or {}).values()
        for child in ((list(row.get("entry_orders") or [row]) if isinstance(row.get("entry_orders"), list) else [row]) + list(row.get("add_orders") or []))
    )
    if t.get("exchange_placing"):
        return JSONResponse({"ok": False, "error": "Exchange order submission is still in progress; wait for its confirmation."}, status_code=409)
    if t.get("status") != "PENDING" and not has_pending_exchange:
        return JSONResponse({"ok": False, "error": "pending order not found"}, status_code=404)
    if t.get("exchange_executions"):
        result = _cancel_exchange_pending(t)
        db.save_trade(t)
        if not result.get("ok"):
            return JSONResponse({"ok": False, "error": "One or more exchange pending orders could not be canceled",
                                 "exchange_failures": result.get("failures"), "trade": t}, status_code=409)
    if any(x.get("status") == "OPEN" for x in (t.get("exchange_executions") or {}).values()):
        t["status"] = "OPEN"
    else:
        t.update({"status": "CANCELED", "canceled_at": datetime.now(timezone.utc).isoformat()})
    db.save_trade(t)
    return {"ok": True, "trade": t}


@app.post("/api/trades/{tid}/dca")
async def dca_trade(tid: str, body: DcaBody):
    if tid not in _trades or _trades[tid].get("status") != "OPEN":
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    t = _trades[tid]
    price = body.price or t.get("current_price") or t["entry"]
    lev = t.get("leverage") or 1
    if body.quantity and body.quantity > 0:
        add_qty = float(body.quantity)
    elif body.amount_usd and body.amount_usd > 0:
        add_qty = float(body.amount_usd) / price
    elif body.margin_usd and body.margin_usd > 0:
        add_qty = (float(body.margin_usd) * lev) / price
    else:
        return JSONResponse({"ok": False, "error": "need amount/margin/qty"}, status_code=400)

    if t.get("exchange_executions"):
        add_notional = add_qty * float(price)
        execution_result = _execute_exchange_add(t, add_notional, price)
        db.save_trade(t)
        if not execution_result.get("ok"):
            return JSONResponse({"ok": False, "error": execution_result.get("error"),
                                 "exchange_results": execution_result.get("results", {})}, status_code=409)

    old_qty = t["qty"]
    new_qty = old_qty + add_qty
    # weighted avg entry
    t["entry"] = round(((t["entry"] * old_qty) + (price * add_qty)) / new_qty, 6)
    t["qty"] = round(new_qty, 6)
    t["notional"] = round(new_qty * t["entry"], 2)
    t["margin"] = round(t["notional"] / lev, 2)
    t["dca_count"] = (t.get("dca_count") or 0) + 1
    t.setdefault("dca_history", []).append({"price": price, "qty": round(add_qty, 8), "notional": round(price * add_qty, 2), "margin": round(price * add_qty / lev, 2), "created_at": datetime.now(timezone.utc).isoformat()})
    t["current_price"] = price
    _update_trade_liquidation_fields(t)
    for position in _trades.values():
        if position.get("status") == "OPEN": _update_trade_liquidation_fields(position)
    db.save_trade(t)
    _calc_equity()
    return {"ok": True, "trade": t, "account": _account}


@app.patch("/api/trades/{tid}")
async def update_trade(tid: str, body: TradeUpdate):
    if tid not in _trades or _trades[tid].get("status") != "OPEN":
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    t = _trades[tid]
    entry = float(t.get("entry") or 0)
    mark = float(t.get("current_price") or entry)
    side = str(t.get("side", "")).upper()
    # Validate only fields the user actually changed. A trailing stop may
    # legitimately sit beyond breakeven while remaining on the safe side of mark.
    if body.stop_loss is not None and mark > 0 and ((side == "LONG" and float(body.stop_loss) >= mark) or (side == "SHORT" and float(body.stop_loss) <= mark)):
        return JSONResponse({"ok": False, "error": "Stop Loss must remain below LONG / above SHORT mark price"}, status_code=400)
    if body.tp1 is not None and entry > 0 and ((side == "LONG" and float(body.tp1) <= entry) or (side == "SHORT" and float(body.tp1) >= entry)):
        return JSONResponse({"ok": False, "error": "Take Profit 1 must be above LONG / below SHORT average entry"}, status_code=400)
    if "tp2" in body.model_fields_set and body.tp2 is not None and entry > 0 and ((side == "LONG" and float(body.tp2) <= entry) or (side == "SHORT" and float(body.tp2) >= entry)):
        return JSONResponse({"ok": False, "error": "Take Profit 2 must be above LONG / below SHORT average entry"}, status_code=400)
    if t.get("exchange_executions"):
        old_sl = float(t.get("stop_loss") or 0)
        new_sl = float(body.stop_loss) if body.stop_loss is not None else old_sl
        change_sl = body.stop_loss is not None and abs(new_sl - old_sl) > 1e-12
        if change_sl:
            tighter = new_sl > old_sl if side == "LONG" else (old_sl == 0 or new_sl < old_sl)
            if not tighter:
                return JSONResponse({"ok": False, "error": "Exchange-backed Stop Loss can only be tightened; loosening is blocked while the old native trigger remains active."}, status_code=409)
        # TP2 is app-managed partial profit-taking, not a full-position native venue TP.
        # It is safe to edit/remove locally; the VPS must be online to execute the partial close.
        failures = {}
        for exchange_id, execution in (t.get("exchange_executions") or {}).items():
            if execution.get("status") != "OPEN":
                continue
            try:
                if change_sl:
                    execution.update(execution_manager.update_position_stop(
                        execution=execution, exchange_id=exchange_id,
                        mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                        side=side, stop_loss=new_sl))
            except Exception as exc:
                failures[exchange_id] = str(exc)[:200]
                execution["protection_update_error"] = failures[exchange_id]
        trailing_rate = body.callback_rate if body.callback_rate is not None else body.trailing_pct
        if trailing_rate is not None:
            trailing_rate = max(0.0, min(float(trailing_rate), 5.0))
            if 0 < trailing_rate < 0.1:
                return JSONResponse({"ok": False, "error": "Callback rate must be 0 or between 0.1% and 5%"}, status_code=400)
            if trailing_rate == 0 and any(row.get("native_trailing") for row in (t.get("exchange_executions") or {}).values()):
                return JSONResponse({"ok": False, "error": "Native trailing protection is active. Disable it directly in the exchange app, then reconcile before changing this setting."}, status_code=409)
            if trailing_rate > 0:
                for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                    if execution.get("status") != "OPEN":
                        continue
                    try:
                        execution.update(execution_manager.update_position_trailing(
                            execution=execution, exchange_id=exchange_id,
                            mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                            side=side, callback_rate=trailing_rate,
                            activation_price=body.trailing_activation_price))
                        execution["native_trailing_error"] = None
                    except Exception as exc:
                        execution["native_trailing"] = False
                        execution["native_trailing_error"] = str(exc)[:200]
                        failures[exchange_id] = execution["native_trailing_error"]
        t["exchange_protection_update_failures"] = failures
        t["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
        if failures:
            db.save_trade(t)
            return JSONResponse({"ok": False, "error": "Protection update did not succeed on every active exchange",
                                 "exchange_failures": failures, "trade": t}, status_code=409)
    if body.stop_loss is not None:
        t["stop_loss"] = body.stop_loss
    if body.tp1 is not None:
        t["tp1"] = body.tp1
        t["tp1_filled"] = False
    if "tp2" in body.model_fields_set:
        t["tp2"] = body.tp2
    if body.trailing_pct is not None or body.callback_rate is not None:
        rate = body.callback_rate if body.callback_rate is not None else body.trailing_pct
        rate = max(0.0, min(float(rate), 5.0))
        if 0 < rate < 0.1:
            return JSONResponse({"ok": False, "error": "Callback rate must be 0 or between 0.1% and 5%"}, status_code=400)
        t["callback_rate"] = rate or None
        t["trailing_pct"] = rate or None
        t["trailing_active"] = False
        t["peak_price"] = float(t.get("current_price") or t.get("entry") or 0)
        t["trough_price"] = float(t.get("current_price") or t.get("entry") or 0)
    if body.trailing_activation_price is not None:
        t["trailing_activation_price"] = max(0.0, float(body.trailing_activation_price)) or None
    if body.profit_lock_enabled is not None:
        t["profit_lock_enabled"] = bool(body.profit_lock_enabled)
    if body.profit_activation_pct is not None:
        t["profit_activation_pct"] = max(0.1, min(float(body.profit_activation_pct), 50.0))
    if body.profit_callback_pct is not None:
        t["profit_callback_pct"] = max(0.1, min(float(body.profit_callback_pct), 5.0))
        t["callback_rate"] = t["profit_callback_pct"]
        t["trailing_pct"] = t["profit_callback_pct"]
        t["trailing_active"] = False
    if body.smart_trailing_mode is not None:
        mode = str(body.smart_trailing_mode).lower()
        if mode not in ("off", "atr", "supertrend", "combined"):
            return JSONResponse({"ok": False, "error": "Invalid smart trailing mode"}, status_code=400)
        t["smart_trailing_mode"] = mode
    if body.smart_trailing_activation_pct is not None:
        t["smart_trailing_activation_pct"] = max(0.1, min(float(body.smart_trailing_activation_pct), 20.0))
    if body.smart_trailing_atr_multiplier is not None:
        t["smart_trailing_atr_multiplier"] = max(0.5, min(float(body.smart_trailing_atr_multiplier), 6.0))
    _update_trade_liquidation_fields(t)
    db.save_trade(t)
    return {"ok": True, "trade": t}


@app.post("/api/trades/{tid}/close")
async def close_trade(tid: str):
    if tid not in _trades:
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    t = _trades[tid]
    if t.get("status") != "OPEN":
        return {"ok": True, "trade": t}
    if t.get("exchange_executions"):
        execution_result = _execute_exchange_reduce(t, fraction=1.0)
        db.save_trade(t)
        if not execution_result.get("ok"):
            return JSONResponse({"ok": False, "error": "One or more exchange positions could not be closed; trade remains partially open",
                                 "exchange_failures": execution_result.get("failures"), "trade": t}, status_code=409)
        _freeze_trade_market_context(t)
        t.update({"status": "CLOSED", "needs_alert": False,
                  "closed_at": datetime.now(timezone.utc).isoformat(),
                  "close_price": float(t.get("current_price") or t.get("entry") or 0),
                  "hit": t.get("hit") or "MANUAL",
                  "realized_pnl": round(float(t.get("estimated_exchange_realized_pnl") or 0), 4),
                  "pnl_source": "exchange_price_estimate_excludes_fees_and_funding",
                  "unrealized_pnl": 0.0, "exchange_close_confirmed": True})
        db.save_trade(t)
        _calc_equity()
        return {"ok": True, "trade": t, "account": _account, "stats": _stats()}
    symbol_key = str(t.get("symbol") or "").upper().replace("/", "").replace(":USDT", "")
    daily_snapshot = _daily_open_cache.get(symbol_key) or {}
    if daily_snapshot.get("change") is not None:
        t["daily_change_pct"] = daily_snapshot["change"]
    pnl = t.get("unrealized_pnl") or 0.0
    _account["balance"] = round(_account["balance"] + pnl, 2)
    _account["realized_pnl"] = round(_account["realized_pnl"] + pnl, 2)
    total_realized = round(float(t.get("realized_pnl") or 0) + pnl, 2)
    _freeze_trade_market_context(t)
    t.update({"status": "CLOSED", "needs_alert": False,
              "closed_at": datetime.now(timezone.utc).isoformat(),
              "close_price": float(t.get("current_price") or t.get("entry") or 0),
              "hit": t.get("hit") or "MANUAL", "realized_pnl": total_realized, "unrealized_pnl": 0.0})
    for position in _trades.values():
        if position.get("status") == "OPEN": _update_trade_liquidation_fields(position)
    db.save_trade(t)
    _calc_equity()
    db.save_account(_account)
    return {"ok": True, "trade": t, "account": _account, "stats": _stats()}


@app.post("/api/trades/{tid}/reconcile-protection")
def reconcile_closed_trade_protection(tid: str):
    trade = _trades.get(tid)
    if not trade or trade.get("status") != "CLOSED" or not trade.get("exchange_executions"):
        return JSONResponse({"ok": False, "error": "Closed exchange trade not found"}, status_code=404)
    failures = {}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    for exchange_id, row in (trade.get("exchange_executions") or {}).items():
        if not row.get("stop_order_id") and not row.get("take_profit_order_id") and not row.get("stale_protection_order_ids"):
            continue
        try:
            row.update(execution_manager.cancel_protection_orders(
                execution=row, exchange_id=exchange_id, mode=mode))
        except Exception as exc:
            failures[exchange_id] = str(exc)[:200]
    trade["protection_reconciled_at"] = datetime.now(timezone.utc).isoformat()
    db.save_trade(trade)
    stale = {key: row.get("stale_protection_order_ids") for key, row in (trade.get("exchange_executions") or {}).items()
             if row.get("stale_protection_order_ids")}
    if failures or stale:
        return JSONResponse({"ok": False, "error": "Some conditional protection orders remain; check the listed exchanges",
                             "failures": failures, "stale": stale, "trade": trade}, status_code=409)
    return {"ok": True, "trade": trade, "message": "Tracked protection orders reconciled"}


@app.get("/scan")
async def trigger_scan(background_tasks: BackgroundTasks, top: int = Query(28, ge=10, le=40)):
    if not _cache["scanning"]:
        background_tasks.add_task(run_scan, top_n=min(top, 26))
    return RedirectResponse(url="/", status_code=303)


@app.get("/health")
async def health():
    return {"status": "ok", "scanning": _cache["scanning"], "auto_scan": _cache["auto_scan"], "database": db.backend_name()}

@app.get("/api/price-monitor")
async def api_price_monitor():
    return dict(_price_monitor_status)


@app.get("/", response_class=HTMLResponse)
async def home():
    # Dashboard JavaScript is inline; prevent browsers/proxies serving stale UI.
    return HTMLResponse(
        PAGE,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )


PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<meta name="theme-color" content="#060a12">
<title>Daily Signal by Tuhinfay</title>
<style>
:root{--bg:#060a12;--card:#0c1322;--line:#1a2336;--text:#eef3ff;--mut:#7f8eaa;--cyan:#22d3ee;--blue:#3b82f6;--gn:#10b981;--rd:#f43f5e;--gd:#fbbf24}
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:Inter,system-ui,sans-serif;background:var(--bg);color:var(--text);font-size:13px}
.top{position:sticky;top:0;z-index:40;background:#060a12f2;backdrop-filter:blur(12px);border-bottom:1px solid var(--line);padding:12px}
.top h1{font-size:16px;font-weight:800;background:linear-gradient(90deg,var(--cyan),var(--blue));-webkit-background-clip:text;-webkit-text-fill-color:transparent}
.metrics{display:grid;grid-template-columns:repeat(4,1fr);gap:6px;margin-top:10px}
.metric{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:8px}
.metric label{display:block;font-size:9px;color:var(--mut);text-transform:uppercase;font-weight:600}
.metric b{font-size:12px;font-weight:700}
.metric b.up{color:var(--gn)}.metric b.dn{color:var(--rd)}
.tabs{display:flex;gap:6px;padding:8px 12px;position:sticky;top:96px;z-index:30;background:var(--bg)}
.tabs button{flex:1;border:1px solid var(--line);background:var(--card);color:var(--mut);border-radius:9px;padding:9px 4px;font-size:11px;font-weight:700}
.tabs button.on{color:#fff;border:0;background:linear-gradient(135deg,#1d4ed8,#0891b2)}
.bar{display:flex;flex-wrap:wrap;gap:6px;padding:0 12px 8px}
.bar input{flex:1;min-width:100px;background:var(--card);border:1px solid var(--line);color:var(--text);border-radius:9px;padding:9px 10px}
.btn{border:0;border-radius:9px;padding:9px 12px;font-size:11px;font-weight:700;color:#fff;background:linear-gradient(135deg,#2563eb,#0891b2);cursor:pointer}
.btn.dim{background:var(--card);border:1px solid var(--line);color:var(--mut)}
.btn.good{background:linear-gradient(135deg,#059669,#10b981)}
.btn.bad{background:linear-gradient(135deg,#e11d48,#f43f5e)}
.btn:disabled{opacity:.45}
.filters{display:flex;gap:6px;padding:0 12px 8px;flex-wrap:wrap}
.filters button{border:1px solid var(--line);background:var(--card);color:var(--mut);border-radius:999px;padding:5px 11px;font-size:11px;font-weight:600}
.filters button.on{color:var(--cyan);border-color:#164e63;background:#0b1c2e}
.note{margin:0 12px 8px;padding:8px 10px;background:var(--card);border:1px solid var(--line);border-radius:9px;color:var(--mut);font-size:11px}
.card{margin:0 10px 8px;background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px;border-left:3px solid var(--line)}
.trade-section{display:block;width:100%;margin:0 0 10px;padding:0;background:transparent;border:0;border-radius:0;box-sizing:border-box}
.trade-section>summary{display:block;width:100%;box-sizing:border-box;cursor:pointer;list-style:none;margin:0 0 8px;padding:11px 12px;background:var(--card);border:1px solid var(--line);border-radius:10px;font-weight:800}
.trade-section>summary::-webkit-details-marker{display:none}
.trade-section>.card{display:block;width:100%;box-sizing:border-box;margin:0 0 8px}
.trade-section>.history-trade{width:100%;box-sizing:border-box;margin:0;padding:12px 10px;border-bottom:1px solid var(--line)}
.trade-section>.history-trade:last-child{border-bottom:0}
.card.L{border-left-color:var(--gn)}.card.S{border-left-color:var(--rd)}.card.hit{border-left-color:var(--gd)}
.head{display:flex;justify-content:space-between;align-items:center;gap:8px}
.side{font-size:11px;font-weight:800}.side.L{color:var(--gn)}.side.S{color:var(--rd)}
.sym{font-size:14px;font-weight:800;margin-left:4px}
.score{font-size:16px;font-weight:900;color:var(--cyan)}
.tag{display:inline-block;font-size:9px;font-weight:700;padding:2px 6px;border-radius:5px;margin-left:4px;background:#152033;color:var(--mut)}
.tag.q{background:#0b3b2e;color:#6ee7b7}
.tag.up{background:#064e3b;color:#6ee7b7}.tag.dn{background:#881337;color:#fecdd3}
.sub{margin-top:5px;color:var(--mut);font-size:11px;line-height:1.4}
.tf-strip{display:flex;flex-wrap:wrap;align-items:center;gap:5px;margin-top:7px}
.tf-chip{display:inline-flex;align-items:center;gap:4px;padding:4px 7px;border:1px solid var(--line);border-radius:6px;background:#101a2b;font-size:10px;font-weight:800;white-space:nowrap}
.tf-chip.up{color:var(--gn);border-color:#14543f;background:#09251e}.tf-chip.dn{color:var(--rd);border-color:#64263a;background:#2b101b}.tf-chip.side{color:var(--gd);border-color:#66501d;background:#251e0d}
.market-summary{display:flex;flex-wrap:wrap;align-items:center;gap:5px 9px;margin-top:7px;padding:7px 8px;border:1px solid var(--line);border-radius:8px;background:#080f1c;font-size:10px;line-height:1.5}
.market-summary .ms-label{color:var(--mut);font-weight:800}.market-summary .open{color:var(--cyan);font-weight:800}.market-summary .high,.market-summary .support{color:var(--gn);font-weight:800}.market-summary .low,.market-summary .resistance{color:var(--rd);font-weight:800}.market-summary .up{color:var(--gn);font-weight:800}.market-summary .dn{color:var(--rd);font-weight:800}
@media(max-width:360px){.market-summary{gap:4px 7px}}
.vals{display:flex;flex-wrap:wrap;gap:12px 16px;margin-top:10px}
.vals div em{display:block;font-style:normal;font-size:9px;color:var(--mut);text-transform:uppercase}
.vals div strong{font-size:12px;font-weight:700}
.actions{display:flex;gap:6px;margin-top:10px;flex-wrap:wrap}
.actions .btn{flex:1;min-width:80px}
.chartbox{display:none;margin-top:8px;border-radius:10px;overflow:hidden;border:1px solid var(--line)}
.chartbox iframe{width:100%;height:340px;border:0;display:block}.chart-loading,.chart-fallback{padding:8px 10px;color:var(--mut);font-size:11px}.chart-fallback a{color:var(--cyan)}
.empty{text-align:center;padding:30px 12px;color:var(--mut)}
.list-row{display:flex;justify-content:space-between;align-items:center;padding:10px 0;border-bottom:1px solid var(--line)}
.list-row:last-child{border-bottom:0}
#toast{position:fixed;bottom:16px;left:12px;right:12px;z-index:90;display:none;padding:12px;border-radius:12px;background:linear-gradient(135deg,#1d4ed8,#0891b2);color:#fff;font-weight:700;text-align:center}
#alertBar{position:fixed;top:0;left:0;right:0;z-index:100;display:none;padding:11px;background:linear-gradient(90deg,#be123c,#f43f5e);color:#fff;font-weight:800;text-align:center;font-size:12px}
.modal-bg{position:fixed;inset:0;background:#000c;z-index:80;display:none;align-items:flex-end;justify-content:center}
.modal{width:100%;max-width:430px;background:var(--card);border:1px solid var(--line);border-radius:16px 16px 0 0;padding:14px 14px 20px;max-height:92vh;overflow:auto}
.modal h3{font-size:14px;margin-bottom:6px}
.side-picker{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:5px}
.side-picker .side-btn{padding:13px 8px;border:2px solid #334155;border-radius:10px;background:#101827;color:#94a3b8;font-weight:900;font-size:13px;cursor:pointer;opacity:.72}
.side-picker .side-btn.long.selected{background:#064e3b;border-color:#10b981;color:#d1fae5;opacity:1;box-shadow:0 0 0 2px #10b98133}
.side-picker .side-btn.short.selected{background:#881337;border-color:#f43f5e;color:#ffe4e6;opacity:1;box-shadow:0 0 0 2px #f43f5e33}
.trade-details{margin-top:8px;border-top:1px solid var(--line);padding-top:7px}
.trade-details summary{cursor:pointer;color:var(--cyan);font-size:11px;font-weight:800;padding:5px 0;list-style:none}
.trade-details summary::-webkit-details-marker{display:none}
.trade-details summary:before{content:'＋ ';font-weight:900}
.trade-details[open] summary:before{content:'− '}
.position-main{display:grid;grid-template-columns:repeat(4,1fr);gap:6px;margin-top:8px}
.position-main>div{background:#080e1a;border:1px solid var(--line);border-radius:8px;padding:7px}
.position-main em{display:block;font-size:9px;color:var(--mut);font-style:normal}
.position-main strong{display:block;font-size:11px;margin-top:3px;overflow-wrap:anywhere}
.manage-modal{width:100%;max-width:430px;background:var(--card);border:1px solid var(--line);border-radius:16px 16px 0 0;padding:14px;max-height:85vh;overflow:auto}
.manage-modal label{display:block;margin:9px 0 3px;font-size:10px;color:var(--mut);text-transform:uppercase}
.manage-modal input{width:100%;background:#080e1a;border:1px solid var(--line);color:var(--text);border-radius:9px;padding:11px;font-size:13px}
@media(max-width:420px){.position-main{grid-template-columns:repeat(2,1fr)}}
.modal label{display:block;margin:8px 0 3px;font-size:10px;color:var(--mut);text-transform:uppercase}
.modal input,.modal select{width:100%;background:#080e1a;border:1px solid var(--line);color:var(--text);border-radius:9px;padding:10px;font-size:13px}
.modal input[type=range]{padding:0;height:28px}
.modal .row2{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.modal .btns{display:flex;gap:8px;margin-top:12px}
.modal .btns .btn{flex:1;padding:12px}
 .hint{font-size:11px;color:var(--mut);margin-top:4px}.fund-tools{margin-top:14px;padding-top:12px;border-top:1px solid var(--line)}.fund-tools label{display:block;color:var(--mut);font-size:11px;margin-bottom:6px}.fund-tools input{width:100%;padding:11px;border-radius:9px;background:#080e1a;border:1px solid var(--line);color:var(--text);font-size:14px}.fund-tools .actions{margin-top:8px}.share-bg{display:none;position:fixed;inset:0;background:#000b;z-index:120;align-items:center;justify-content:center;padding:14px}.share-modal{width:min(100%,480px);max-height:94vh;overflow:auto;background:var(--card);border:1px solid var(--line);border-radius:16px;padding:14px}.share-modal h3{font-size:15px;margin-bottom:10px}.share-preview{background:#070b14;border-radius:12px;padding:8px;text-align:center}.share-preview canvas{display:block;width:100%;height:auto;border-radius:8px}.share-modal .actions{display:flex;gap:7px;margin-top:10px}.share-modal .btn{flex:1}.history-trade{padding:12px 0;border-bottom:1px solid var(--line)}.history-trade:last-child{border-bottom:0}.history-trade .vals{margin-top:8px;column-gap:10px;row-gap:8px}.history-trade .vals .trade-time{min-width:0}.history-trade .vals .trade-time strong{font-size:12px;letter-spacing:0}.history-trade .vals>div:last-child{min-width:0;padding:0;border:0;border-radius:0;background:transparent}.history-trade .vals>div:last-child strong{color:var(--text)}.order-preview{margin-top:10px;padding:13px 14px;background:linear-gradient(135deg,#101d31,#0b1424 70%);border:1px solid #263b58;border-radius:11px;color:#eaf2ff;font-size:11px;font-weight:800;line-height:1.65;letter-spacing:.025em;overflow-wrap:anywhere;box-shadow:inset 0 1px rgba(255,255,255,.035)}.liq-preview{margin-top:7px;padding:10px 12px;border:1px solid rgba(34,211,238,.18);border-radius:10px;background:linear-gradient(135deg,rgba(10,30,46,.85),rgba(8,14,26,.95));font-size:10px;line-height:1.5;color:#9db7cb}.scale-preview{margin-top:8px;border:1px solid var(--line);border-radius:9px;overflow:hidden}.scale-row{display:grid;grid-template-columns:30px repeat(4,minmax(0,1fr));gap:4px;padding:8px 6px;border-bottom:1px solid var(--line);font-size:9px;overflow-wrap:anywhere}.scale-row:last-child{border:0}.scale-head{color:var(--cyan);font-weight:800;background:#101827}
.sec{padding:10px 12px 4px;font-size:10px;color:var(--mut);text-transform:uppercase;letter-spacing:.05em;font-weight:700}
.mv-head{display:flex;align-items:center;justify-content:flex-end;gap:8px;width:100%;box-sizing:border-box;margin:0 0 8px}.mv-controls{display:flex;align-items:center;gap:6px;margin-left:auto;flex:0 0 auto}.mv-advanced-all{height:34px;padding:0 10px;border:1px solid var(--line);border-radius:9px;background:var(--card);color:var(--muted);font-size:12px;font-weight:700;cursor:pointer}.mv-advanced-all[aria-pressed="true"]{color:var(--cyan);border-color:var(--cyan);background:rgba(34,211,238,.08)}.mv-advanced-all[aria-pressed="true"]{color:var(--cyan);border-color:var(--cyan);background:rgba(34,211,238,.08)}.mv-advanced-toggle{width:34px;height:34px;display:inline-flex;align-items:center;justify-content:center;border:1px solid var(--line);border-radius:9px;background:var(--card);color:var(--muted);cursor:pointer;flex:0 0 auto}.mv-advanced-toggle[aria-pressed="true"]{color:var(--cyan);border-color:var(--cyan);background:rgba(34,211,238,.08)}
.mv{display:flex;gap:8px;overflow-x:auto;padding:0 12px 10px}
.mv .i{min-width:calc((100vw - 48px)/3);width:calc((100vw - 48px)/3);max-width:220px;background:var(--card);border:1px solid var(--line);border-radius:10px;padding:7px;box-sizing:border-box;flex:0 0 calc((100vw - 48px)/3)}
.mv:has(.mv-advanced) .i{min-width:calc((100vw - 44px)/2);width:calc((100vw - 44px)/2);max-width:280px;flex-basis:calc((100vw - 44px)/2)}
@media(min-width:700px){.mv .i{min-width:180px;width:180px;flex-basis:180px}.mv:has(.mv-advanced) .i{min-width:260px;width:260px;flex-basis:260px}}.mv-advanced{padding-top:7px;margin-top:6px;border-top:1px solid var(--line);font-size:10px;color:var(--mut);display:flex;flex-direction:column;gap:6px;min-width:0}.mv-advanced b{color:var(--text);font-weight:650;overflow-wrap:anywhere}.mv-cell{display:block;min-width:0;line-height:1.25}.mv-cell small{display:block;color:var(--mut);font-size:9px;margin-bottom:2px}.mv-cell b{display:block;white-space:normal;overflow-wrap:anywhere;font-size:11px}.mv-horizons{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px}.mv-horizons .mv-cell{background:rgba(120,140,170,.08);border-radius:5px;padding:5px 4px;text-align:center}.mv-plan{display:grid;gap:4px;padding:7px;border:1px solid var(--line);border-radius:7px;background:rgba(120,140,170,.06);min-width:0}.mv-plan>b{font-size:10px;color:var(--cyan)}.mv-plan>strong{font-size:12px}.mv-plan>small{font-size:9px;line-height:1.3;color:var(--mut);overflow-wrap:anywhere}
.mv .i b{display:block;font-size:12px}.mv .up{color:var(--gn)}.mv .dn{color:var(--rd)}.mv-advanced{padding-top:7px;margin-top:6px;border-top:1px solid var(--line);font-size:10px;color:var(--mut);display:flex;flex-direction:column;gap:4px}.mv-advanced b{color:var(--text);font-weight:600}.mv-horizons{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:4px}.mv-horizons span{background:rgba(120,140,170,.08);border-radius:5px;padding:4px 2px;text-align:center}.mv-horizons b{display:block}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin:0 10px 8px}
.stats .metric{text-align:center}

.bot-panel{margin:14px 0;border:1px solid #29364a;border-radius:18px;overflow:hidden;background:linear-gradient(145deg,rgba(24,37,57,.98),rgba(12,20,34,.98));box-shadow:0 12px 32px rgba(0,0,0,.18)}
.bot-summary{list-style:none;display:flex;align-items:center;gap:12px;padding:16px;cursor:pointer}.bot-summary::-webkit-details-marker{display:none}.bot-mark{width:40px;height:40px;border-radius:13px;display:grid;place-items:center;background:linear-gradient(135deg,#173d4b,#1d2b52);color:#63d8cf;font-size:22px}.bot-summary-copy{display:grid;gap:3px;flex:1}.bot-summary-copy b{font-size:16px}.bot-summary-copy small,.bot-enable-row small,.bot-style small,.bot-help{display:block;color:var(--muted,#8995a8);font-size:11px;font-weight:400}.bot-status{font-size:11px;font-weight:800;letter-spacing:.08em;padding:6px 10px;border-radius:20px;background:#303b4d;color:#aab5c6}.bot-chevron{color:#98a7ba;font-size:20px}.bot-panel[open] .bot-chevron{transform:rotate(180deg)}.bot-content{padding:0 16px 16px;border-top:1px solid #29364a}.bot-enable-row{display:flex;justify-content:space-between;align-items:center;padding:14px 0;border-bottom:1px solid #29364a}.bot-enable-row small{margin-top:4px}.bot-section{padding:15px 0;border-bottom:1px solid #29364a}.bot-section-title{font-size:13px;font-weight:750;margin-bottom:12px}.bot-section-title span{color:#59cfc2;margin-right:8px;font-size:11px}.bot-style-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-bottom:14px}.bot-style{display:flex;align-items:flex-start;gap:6px;padding:10px 8px;border:1px solid #35445a;border-radius:12px;background:#111d2d;min-width:0}.bot-style:has(input:checked){border-color:#45bfb4;background:rgba(31,112,108,.2);box-shadow:inset 0 0 0 1px rgba(69,191,180,.2)}.bot-style input{margin:2px 0 0;accent-color:#4bd0c2}.bot-style b{font-size:11px;display:block}.bot-style small{font-size:9px;line-height:1.35;margin-top:4px}.bot-content .row2{gap:10px;margin:10px 0}.bot-content label{font-size:12px;color:#c2ccda}.bot-content input:not([type=checkbox]):not([type=radio]),.bot-content select{margin-top:6px;border:1px solid #34445a;border-radius:10px;background:#0d1828;color:#eef4ff;padding:11px 12px;min-height:42px;width:100%;box-sizing:border-box}.bot-content> .bot-section>label{display:block;margin-top:12px}.bot-help{display:inline;font-size:10px;margin-left:4px}.bot-safety{padding:14px 0}.bot-safety label{display:flex;gap:9px;align-items:center;font-size:12px}.bot-safety input{accent-color:#4bd0c2}.bot-safety small{display:block;color:#8995a8;font-size:10px;line-height:1.5;margin:8px 0 0 24px}.bot-footer{display:flex;align-items:center;justify-content:space-between;gap:10px}.bot-paper-note{font-size:9px;color:#55c8b4;letter-spacing:.07em;font-weight:800}.bot-footer .btn{border-radius:11px;padding:11px 16px}.bot-panel[open] .bot-status{background:rgba(32,180,132,.16);color:#53d5aa}
.social-publishing-panel{margin-top:18px;border:1px solid var(--line);border-radius:13px;background:var(--panel);overflow:hidden}.social-publishing-panel>summary{cursor:pointer;list-style:none;display:flex;flex-wrap:wrap;gap:12px;padding:15px;font-size:14px}.social-publishing-panel>summary::-webkit-details-marker{display:none}.social-publishing-panel>summary:after{content:'⌄';margin-left:auto}.social-publishing-body{padding:0 14px 16px;display:grid;gap:12px}.social-platform{border:1px solid var(--line);border-radius:10px;padding:12px;display:grid;gap:9px}.social-platform-head{display:flex;justify-content:space-between;align-items:center}.social-platform .row2{margin:0}.social-publishing-body input[type=checkbox]{width:auto}.social-publishing-body .actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.exchange-wrap{padding:16px 0 30px}.exchange-head{display:flex;align-items:flex-end;justify-content:space-between;gap:14px;margin-bottom:14px}.exchange-head h2{font-size:18px;margin:0 0 5px}.exchange-head p{font-size:12px;color:var(--muted);margin:0}.exchange-mode{display:grid;gap:5px;min-width:120px}.exchange-mode label{font-size:11px;color:var(--muted)}.exchange-mode select{background:var(--panel);color:var(--text);border:1px solid var(--line);border-radius:9px;padding:9px}.exchange-warning{font-size:11px;color:var(--muted);padding:11px 13px;border:1px solid var(--line);border-radius:10px;margin:10px 0 14px;line-height:1.5}.exchange-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px}.exchange-card{background:var(--card);border:1px solid var(--line);border-radius:13px;padding:14px;min-width:0}.exchange-card-head{display:flex;justify-content:space-between;align-items:center;gap:8px}.exchange-card h3{font-size:15px;margin:0}.exchange-status{font-size:10px;font-weight:800;border-radius:20px;padding:5px 8px;background:rgba(148,163,184,.12);color:var(--muted)}.exchange-status.ok{background:rgba(34,197,94,.12);color:#4ade80}.exchange-status.bad{background:rgba(239,68,68,.12);color:#fb7185}.exchange-status.warn{background:rgba(245,158,11,.12);color:#fbbf24}.exchange-message{font-size:11px;color:var(--muted);min-height:32px;margin:10px 0;overflow-wrap:anywhere}.exchange-balance{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin:10px 0}.exchange-balance div{background:rgba(148,163,184,.07);border-radius:8px;padding:8px}.exchange-balance em{display:block;font-style:normal;font-size:9px;color:var(--muted)}.exchange-balance b{font-size:12px}.exchange-data{margin:11px 0 0;font-size:11px}.exchange-data>b{display:block;margin-bottom:5px;color:var(--text)}.exchange-blocked-panel{margin:10px 0;padding:9px;border:1px solid rgba(245,158,11,.3);border-radius:9px;background:rgba(245,158,11,.05)}.exchange-blocked-panel> b{font-size:10px;color:#fbbf24}.exchange-blocked-row{display:flex;align-items:center;justify-content:space-between;gap:8px;padding-top:8px;margin-top:7px;border-top:1px solid var(--line)}.exchange-blocked-row span{display:flex;flex-direction:column;gap:3px;min-width:0}.exchange-blocked-row span b{font-size:11px}.exchange-blocked-row small{font-size:9px;color:var(--muted)}.exchange-blocked-row .btn{font-size:9px;padding:6px 7px;white-space:nowrap}.exchange-position{padding:12px 13px;margin:8px 0;border:1px solid rgba(119,143,177,.2);border-radius:12px;background:linear-gradient(145deg,rgba(27,42,64,.52),rgba(10,18,31,.72));box-shadow:inset 0 1px 0 rgba(255,255,255,.025)}.exchange-position-top{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px}.exchange-position-identity{display:flex;align-items:center;gap:8px;min-width:0}.exchange-position-identity>b{font-size:13px;letter-spacing:.01em;overflow-wrap:anywhere}.exchange-position-identity small{font-size:9px;color:var(--muted);border-left:1px solid var(--line);padding-left:8px}.exchange-side-pill{font-size:10px;font-weight:900;letter-spacing:.07em;padding:4px 9px;border:1px solid transparent;border-radius:7px}.exchange-side-pill.long{color:#16c784;border-color:rgba(22,199,132,.35);background:rgba(22,199,132,.1)}.exchange-side-pill.short{color:#f6465d;border-color:rgba(246,70,93,.35);background:rgba(246,70,93,.1)}.exchange-position-value{display:flex;align-items:baseline;justify-content:space-between;gap:8px;padding:9px 10px;margin-bottom:9px;border-radius:8px;background:rgba(0,0,0,.16)}.exchange-position-value em,.exchange-position-metrics em,.exchange-position-pnl em{font-style:normal;color:var(--muted);font-size:9px;text-transform:uppercase;letter-spacing:.055em}.exchange-position-value b{font-size:15px;font-weight:850;font-variant-numeric:tabular-nums}.exchange-position-metrics{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}.exchange-position-metrics>span{display:flex;flex-direction:column;gap:3px;min-width:0}.exchange-position-metrics b{font-size:11px;font-weight:750;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.exchange-position-pnl{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-top:10px;padding-top:9px;border-top:1px solid rgba(119,143,177,.15)}.exchange-position-pnl>span{display:flex;flex-direction:column;gap:3px}.exchange-position-pnl b{font-size:12px;font-weight:850;font-variant-numeric:tabular-nums}.exchange-position-pnl small{font-size:9px;font-weight:850;letter-spacing:.08em}@media(max-width:520px){.exchange-position{padding:10px}.exchange-position-metrics{grid-template-columns:repeat(3,minmax(0,1fr));gap:5px}.exchange-position-metrics b{font-size:10px}.exchange-position-value b{font-size:13px}}.exchange-data-row{display:flex;justify-content:space-between;gap:8px;padding:5px 0;border-top:1px solid var(--line);font-size:10px}.exchange-data-row span{color:var(--muted);text-align:right}.exchange-actions{display:flex;gap:7px;flex-wrap:wrap;margin-top:10px}.exchange-actions .btn{font-size:11px;padding:8px 10px}.exchange-foot{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-top:12px}.exchange-toggle{display:flex;align-items:center;gap:7px;font-size:11px;color:var(--muted)}.exchange-toggle input{accent-color:#22c55e}@media(max-width:560px){.exchange-head{align-items:stretch;flex-direction:column}.exchange-mode{max-width:180px}}

/* Exchange account panels and linked trade details */
.exchange-fold{border:1px solid var(--line);border-radius:10px;background:rgba(148,163,184,.035);overflow:hidden;margin-top:8px}.exchange-fold>summary{display:flex;align-items:center;gap:7px;list-style:none;cursor:pointer;padding:10px 11px;font-size:11px;font-weight:750;color:var(--text)}.exchange-fold>summary::-webkit-details-marker{display:none}.exchange-fold>summary b{margin-left:auto;color:var(--muted);font-variant-numeric:tabular-nums}.exchange-fold>summary i{font-style:normal;color:var(--muted);transition:transform .18s}.exchange-fold[open]>summary i{transform:rotate(180deg)}.exchange-fold[open]>summary{border-bottom:1px solid var(--line);background:rgba(148,163,184,.045)}.exchange-fold-body{padding:3px 10px 8px}.exchange-fold-body .hint{padding:7px 0}.exchange-card{background:linear-gradient(155deg,rgba(21,34,55,.96),rgba(10,17,30,.98));border-color:#263852;box-shadow:0 12px 28px rgba(0,0,0,.16)}.exchange-card-head h3{font-size:16px;letter-spacing:.01em}.exchange-balance div{border:1px solid rgba(148,163,184,.09);background:rgba(4,10,20,.32)}.exchange-data-row{padding:8px 2px}.exchange-execution-card{margin:9px 0 12px;padding:12px 13px;border:1px solid rgba(59,130,246,.26);border-radius:12px;background:linear-gradient(125deg,rgba(15,35,61,.72),rgba(10,18,32,.86));box-shadow:inset 0 1px rgba(255,255,255,.025)}.exchange-execution-head{display:flex;align-items:center;gap:9px}.exchange-execution-mark{display:grid;place-items:center;width:30px;height:30px;border-radius:9px;background:rgba(59,130,246,.14);color:#7db5ff;font-size:17px}.exchange-execution-head>div{display:grid;gap:2px;min-width:0}.exchange-execution-head b{font-size:11px;letter-spacing:.02em}.exchange-execution-head small{font-size:9px;color:var(--muted)}.exchange-execution-live{margin-left:auto;padding:4px 7px;border-radius:20px;background:rgba(34,197,94,.1);color:#4ade80;font-size:8px;font-weight:850;letter-spacing:.08em}.exchange-execution-lines{margin-top:10px;font-size:10px;line-height:1.65;color:var(--text);overflow-wrap:anywhere}.exchange-execution-note{margin-top:8px;padding-top:8px;border-top:1px solid rgba(148,163,184,.12);font-size:9px;line-height:1.55;color:var(--muted)}.exchange-protection-venue{margin-top:9px;padding:9px;border:1px solid rgba(148,163,184,.13);border-radius:9px;background:rgba(0,0,0,.12)}.exchange-protection-venue>b{font-size:10px}.exchange-protection-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:7px;margin-top:8px}.exchange-protection-grid span{display:flex;flex-direction:column;gap:2px;min-width:0}.exchange-protection-grid small{font-size:8px;color:var(--mut);text-transform:uppercase}.exchange-protection-grid strong{font-size:10px;overflow-wrap:anywhere}.exchange-protection-grid .ok{color:var(--gn)}.exchange-protection-grid .warn{color:var(--gd)}
</style>
</head>
<body>
<div id="alertBar" onclick="showTab('trades')"></div>
<header class="top">
  <h1>Daily Signal by Tuhinfay</h1>
  <div class="metrics">
    <div class="metric"><label>Balance</label><b id="sBal">—</b></div>
    <div class="metric"><label>Equity</label><b id="sEq">—</b></div>
    <div class="metric"><label>PnL</label><b id="sReal">—</b></div>
    <div class="metric"><label>Open</label><b id="sOpen">0</b></div>
  </div>
</header>
<nav class="tabs">
  <button class="on" data-t="signals" onclick="showTab('signals')">Signals</button>
  <button data-t="trades" onclick="showTab('trades')">My Trades</button>
  <button data-t="movers" onclick="showTab('movers')">Movers</button>
  <button data-t="account" onclick="showTab('account')">Account</button>
  <button data-t="exchanges" onclick="showTab('exchanges')">Exchanges</button>
</nav>

<section id="tab-signals">
  <div class="bar">
    <input id="symIn" placeholder="BTC / ETHUSDT" />
    <button class="btn" onclick="analyzeManual()">Analyze</button>
    <button class="btn dim" onclick="runScan()">Scan</button>
    <button class="btn dim" id="autoBtn" onclick="toggleAuto()">Auto ON</button>
    <button class="btn dim" id="soundBtn" onclick="toggleSound()">Voice ON</button>
  </div>
  <div class="filters">
    <button class="on" data-s="all" onclick="setStyle('all')">All</button>
    <button data-s="scalp" onclick="setStyle('scalp')">Scalp</button>
    <button data-s="day" onclick="setStyle('day')">Day</button>
    <button data-s="swing" onclick="setStyle('swing')">Swing</button>
  </div>
  <details class="bot-panel" id="botPanel">
    <summary class="bot-summary">
      <span class="bot-mark">✦</span>
      <span class="bot-summary-copy"><b>Auto Trade</b><small>Strategy & risk controls</small></span>
      <span id="botState" class="bot-status">OFF</span>
      <span class="bot-chevron">⌄</span>
    </summary>
    <div class="bot-content">
      <div class="bot-enable-row">
        <div><b>Bot engine</b><small>Automatically enter qualified signals</small></div>
        <select id="botEnabled" aria-label="Bot status"><option value="false">OFF</option><option value="true">ON</option></select>
      </div>
      <div id="botExecutionInfo" class="hint" style="margin:8px 0 12px">Checking execution route…</div>
      <div class="bot-section">
        <div class="bot-section-title"><span>01</span> Strategy</div>
        <div class="bot-style-grid">
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="scalp"><span><b>Scalping</b><small>Short moves · 5m–15m</small></span></label>
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="day" checked><span><b>Day trade</b><small>Intraday · 15m–4h</small></span></label>
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="swing"><span><b>Swing</b><small>Multi-session · 4h–1d</small></span></label>
          
        </div>
        <input type="hidden" id="botStyle" value="day">
        <div class="row2"><div><label>Trade direction</label><select id="botDirection"><option value="both">Long + Short</option><option value="long">Long only</option><option value="short">Short only</option></select></div><div><label>Minimum quality</label><select id="botQuality"><option>A+</option><option selected>A</option><option>B</option></select></div></div>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>02</span> Entry filters</div>
        <div class="row2"><div><label>Minimum signal score</label><input id="botScore" type="number" min="60" max="100" value="75"></div><div><label>Minimum TP1 R:R</label><input id="botMinRR" type="number" min="1" max="10" step="0.1" value="1.5"></div></div>
        <label>Coin watchlist <small class="bot-help">Blank means all eligible coins</small></label><input id="botSymbols" placeholder="BTCUSDT, ETHUSDT, SOLUSDT">
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>03</span> Protection & exits</div>
        <div class="row2"><div><label>Standard trailing stop (%) <small class="bot-help">0 = off</small></label><input id="botTrail" type="number" min="0" max="5" step="0.1" value="0.8"></div><div></div></div>
        <label>Advanced protection settings <select id="botAdvanced"><option value="false">OFF</option><option value="true">ON</option></select></label>
        <div id="botAdvancedFields" style="display:none">
        <div class="row2"><div><label>SL % override (0 = signal)</label><input id="botAdvSL" type="number" min="0" max="50" step="0.1" value="0"></div><div><label>TP1 % override (0 = signal)</label><input id="botAdvTP1" type="number" min="0" max="100" step="0.1" value="0"></div></div>
        <div class="row2"><div><label>TP2 % override (0 = signal)</label><input id="botAdvTP2" type="number" min="0" max="200" step="0.1" value="0"></div><div><label>Limit Entry Offset % (0 = market)</label><input id="botAdvOffset" type="number" min="0" max="20" step="0.1" value="0"></div></div>
        <div class="row2"><div><label>Profit-lock activation %</label><input id="botAdvActivation" type="number" min="0.1" max="50" step="0.1" value="0.8"></div><div><label>Profit-lock callback %</label><input id="botAdvCallback" type="number" min="0.1" max="5" step="0.1" value="0.3"></div></div>
        <label><input id="botAdvProfitLock" type="checkbox"> Enable profit-lock trailing</label>
        <div class="bot-section-title" style="margin-top:14px">Optional Smart Trailing · ATR / Supertrend</div>
        <div class="row2"><div><label>Smart trailing mode</label><select id="botSmartTrailMode"><option value="off">OFF · use standard trailing</option><option value="atr">ATR adaptive</option><option value="supertrend">Supertrend line</option><option value="combined">ATR + Supertrend</option></select></div><div><label>Activation profit (%)</label><input id="botSmartTrailActivation" type="number" min="0.1" max="20" step="0.1" value="0.8"></div></div>
        <div class="row2"><div><label>ATR multiplier <small class="bot-help">Used in ATR / Combined modes</small></label><input id="botSmartTrailATR" type="number" min="0.5" max="6" step="0.1" value="2"></div><div><label>Indicator timeframe</label><select id="botSmartTrailTF"><option value="5m">5M</option><option value="15m" selected>15M</option><option value="1h">1H</option><option value="4h">4H</option></select></div></div>
        <small class="bot-help">Uses the last completed 15m candle. Stop only tightens; exchange-linked trades update native exchange SL and retain the last confirmed stop if an update fails. VPS monitoring must remain online for calculations.</small>
        <div class="bot-section-title" style="margin-top:14px">DCA & scale management</div>
        <div class="row2"><div><label>Auto DCA / Scale</label><select id="botDcaEnabled"><option value="false">OFF</option><option value="true">ON</option></select></div><div><label>Entry gap (%)</label><input id="botDcaGap" type="number" min="0.1" max="20" step="0.1" value="1.5"></div></div>
        <div class="row2"><div><label>Maximum add orders</label><input id="botDcaMax" type="number" min="1" max="10" value="2"></div><div><label>Martingale multiplier</label><input id="botDcaMultiplier" type="number" min="1" max="5" step="0.1" value="1.5"></div></div>
        <div class="row2"><div><label>DCA reference</label><select id="botDcaReference"><option value="original" selected>Original first entry</option><option value="average">Current average entry</option><option value="last">Previous DCA fill</option></select></div><div><label>Smart catch-up</label><select id="botDcaSmart"><option value="true" selected>ON</option><option value="false">OFF</option></select></div></div>
        <div class="bot-section-title" style="margin-top:14px">Optional Scalping · Full Exit</div>
        <label><input id="botScalpFullExit" type="checkbox"> Close 100% at one TP</label>
        <div class="row2"><div><label>TP % from average entry</label><input id="botScalpTP" type="number" min="0.05" max="20" step="0.05" value="0.5"></div><div><label>SL % from average entry</label><input id="botScalpSL" type="number" min="0.05" max="20" step="0.05" value="1"></div></div>
        <div class="row2"><div><label>DCA range from %</label><input id="botDcaMinPct" type="number" min="0" max="50" step="0.1" value="0"></div><div><label>DCA range up to % (0 = no cap)</label><input id="botDcaMaxPct" type="number" min="0" max="100" step="0.1" value="0"></div></div>
        <small class="bot-help">Adds to an existing bot position after each adverse price move by the configured gap. Adds are capped by order count and multiplier.</small>
        </div>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>04</span> Capital & trade limits</div>
        <div class="row2"><div><label>Position value (USDT)</label><input id="botAmount" type="number" min="5" max="1000000" step="any" value="50"></div><div><label>Max open bot trades</label><input id="botMaxOpen" type="number" min="1" max="100" value="2"></div></div>
        <div class="row2"><div><label>Max trades / coin / day</label><input id="botMaxSymbolDay" type="number" min="1" max="30" value="3"></div><div><label>Coin cooldown (minutes)</label><input id="botCooldown" type="number" min="0" max="1440" value="30"></div></div>
        <div class="row2"><div><label>Daily loss limit (%)</label><input id="botDailyLoss" type="number" min="0" max="20" step="0.1" value="2"></div><div></div></div>
      </div>
      <div class="bot-safety"><label><input id="botHedgeOpposite" type="checkbox"> <b>Allow opposite-side hedge entries</b></label><small>When enabled, a qualified opposite signal may open a separate LONG/SHORT position on the same coin without closing the existing one. Each side keeps independent SL, TP and trailing management. Requires exchange Hedge Mode; same-side duplicate entries remain blocked.</small><label style="margin-top:10px"><input id="botOpposite" type="checkbox" checked> Exit if a strong opposite signal appears (used only when Hedge Mode is OFF)</label><small>Daily loss guard pauses new entries after the configured bot loss limit.</small></div>
      <div class="bot-footer"><button class="btn good" onclick="saveBotSettings()">Save bot settings</button></div>
    </div>
  </details>
  <div class="note" id="status">Loading…</div>
  <div id="signalList"></div>
</section>

<section id="tab-trades" style="display:none">
  <div class="stats" id="tradeStats"></div>
  <div id="tradeList"></div>
</section>

<section id="tab-movers" style="display:none">
  <div class="mv-head"><div class="mv-controls"><button type="button" id="moversAdvancedBtn" class="mv-advanced-toggle" onclick="toggleMoversAdvanced(false)" aria-label="Top 20 advanced analysis" title="Top 20 advanced analysis"><svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3v18h18"/><path d="m19 9-5 5-4-4-5 5"/></svg></button><button type="button" id="moversAdvancedAllBtn" class="mv-advanced-toggle" onclick="toggleMoversAdvanced(true)" aria-label="All coins advanced analysis" title="Analyze all coins" ><svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m4 7 8-4 8 4-8 4-8-4Z"/><path d="m4 12 8 4 8-4"/><path d="m4 17 8 4 8-4"/></svg></button></div></div>
  <div class="sec">Top gainers</div><div class="mv" id="gainers"></div>
  <div class="sec">Top losers</div><div class="mv" id="losers"></div><div class="hint" id="moversAdvancedStatus" style="padding:0 12px 10px"></div><button type="button" id="moversLoadMoreBtn" class="mv-advanced-all" onclick="loadMoreMovers()" style="display:none;margin:0 12px 12px">Show 20 more coins</button>
</section>

<section id="tab-account" style="display:none">
  <div class="stats" id="accStats"></div>
  <div class="card">
    <div class="vals">
      <div><em>Start</em><strong id="aStart">—</strong></div>
      <div><em>Balance</em><strong id="aBal">—</strong></div>
      <div><em>Equity</em><strong id="aEq">—</strong></div>
      <div><em>Realized</em><strong id="aReal">—</strong></div>
    </div>
    <div class="actions"><button class="btn bad" onclick="clearAllAccountData()">Clear All Trade & Account Data</button></div>
    <div class="fund-tools">
      <input id="fundAmount" type="number" min="0.01" step="any" placeholder="Enter USDT amount">
      <div class="actions"><button class="btn good" onclick="adjustFunds('add')">＋ Add Funds</button><button class="btn bad" onclick="adjustFunds('remove')">− Remove Funds</button></div>
    </div>
  </div>
</section>

<section id="tab-exchanges" style="display:none">
  <div class="exchange-wrap">
    <div class="exchange-head">
      <div><h2>Exchange Connections</h2><p>Connect and inspect Demo or Live accounts. API secrets stay on the backend.</p></div>
      <div class="exchange-mode"><label for="exchangeMode">Account mode</label><select id="exchangeMode" onchange="changeExchangeMode()"><option value="demo">Demo</option><option value="live">Main / Live</option></select></div>
    </div>
    <details class="social-publishing-panel" id="socialPublishingPanel" open>
      <summary><b>Social &amp; Public Publishing</b><span class="hint">Telegram · Facebook Page · Binance Square · Running + Closed Trades</span></summary>
      <div class="social-publishing-body">
        <div class="exchange-warning">Set a separate profit/loss filter for each platform. Filters are preferences only; automatic publishing is not active until platform adapters and credentials are connected.</div>
        <div class="social-platform"><div class="social-platform-head"><b>Telegram</b><label><input type="checkbox" id="social_telegram_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_telegram_signals"> Auto-post signals</label><label><input type="checkbox" id="social_telegram_results"> Auto-post closed trades</label></div>
        <label>Closed trade filter</label><select id="social_telegram_filter"><option value="all">All closed trades · Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_telegram_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_telegram_running_filter"><option value="all">All running trades</option><option value="profit">Profit only · PnL above 0</option><option value="loss">Loss only · PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_telegram_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_telegram_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_telegram_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_telegram_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_telegram_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_telegram_daily_limit" min="1" max="500" value="20"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_telegram_gap" min="0" max="1440" value="5"></div></div></div><div class="social-platform"><div class="social-platform-head"><b>Facebook Page</b><label><input type="checkbox" id="social_facebook_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_facebook_signals"> Auto-post signals</label><label><input type="checkbox" id="social_facebook_results"> Auto-post closed trades</label></div>
        <label>Closed trade filter</label><select id="social_facebook_filter"><option value="all">All closed trades · Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_facebook_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_facebook_running_filter"><option value="all">All running trades</option><option value="profit">Profit only · PnL above 0</option><option value="loss">Loss only · PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_facebook_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_facebook_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_facebook_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_facebook_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_facebook_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_facebook_daily_limit" min="1" max="500" value="20"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_facebook_gap" min="0" max="1440" value="5"></div></div></div><div class="social-platform"><div class="social-platform-head"><b>Binance Square</b><label><input type="checkbox" id="social_binance_square_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_binance_square_signals"> Auto-post signals</label><label><input type="checkbox" id="social_binance_square_results"> Auto-post closed trades</label></div>
        <label>Closed trade filter</label><select id="social_binance_square_filter"><option value="all">All closed trades · Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_binance_square_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_binance_square_running_filter"><option value="all">All running trades</option><option value="profit">Profit only · PnL above 0</option><option value="loss">Loss only · PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_binance_square_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_binance_square_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_binance_square_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_binance_square_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_binance_square_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_binance_square_daily_limit" min="1" max="500" value="20"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_binance_square_gap" min="0" max="1440" value="5"></div></div></div>
        <div class="social-platform"><b>Bybit / ByX</b><span class="hint">Official public publishing API support is not yet verified.</span></div>
        <div class="row2"><div><label>Referral code (optional)</label><input id="social_referral_code" maxlength="80"></div><div><label>Result verification delay (minutes)</label><input type="number" id="social_result_delay" min="0" max="60" value="2"></div></div>
        <label><input type="checkbox" id="social_manual_approval" checked> Require manual approval for closed-trade posts</label>
        <div class="actions"><button class="btn good" onclick="saveSocialPublishingSettings()">Save publishing settings</button><span id="socialPublishingStatus" class="hint"></span></div>
      </div>
    </details>
    <div class="exchange-warning" id="exchangeModeWarning">Demo mode uses separate Demo/Testnet API credentials. Switching modes disables all exchange toggles.</div>
    <div class="exchange-grid" id="exchangeGrid"><div class="empty">Loading exchange status…</div></div>

    <div class="exchange-foot"><button class="btn dim" onclick="loadExchanges(true)">Refresh statuses</button><span id="exchangeUpdated" class="hint"></span></div>
    <div class="exchange-warning">Enabled exchanges receive Manual and Auto Trade orders independently. Demo and Live credentials are isolated. Orders are rejected per exchange when balance, market limits, leverage or native stop protection checks fail. Verify Demo mode before enabling Live.</div>

  </div>
</section>

<div id="toast"></div>
<div class="share-bg" id="shareBg" onclick="if(event.target===this)closeShare()"><div class="share-modal"><h3>Share Trade</h3><label class="hint" for="shareTemplate">Share card design</label><select id="shareTemplate" onchange="changeShareTemplate()"><option value="daily">Daily Signal</option><option value="binance">Binance Futures</option><option value="bybit">Bybit</option></select><div class="share-preview"><canvas id="shareCanvas" width="900" height="1080"></canvas></div><div class="actions"><button class="btn dim" onclick="closeShare()">Close</button><button class="btn good" onclick="saveShareCard()">Save Image</button></div><p class="hint">Save the trade card image to your device.</p></div></div>
<div class="modal-bg" id="modalBg">
  <div class="modal">
    <h3 id="mTitle">Open Trade</h3>
    <input type="hidden" id="m_symbol">
    <div class="row2">
      <div><label>Side</label><select id="m_side"><option value="LONG">LONG</option><option value="SHORT">SHORT</option></select></div>
      <div><label>Margin mode</label><select id="m_mm"><option value="CROSS">Cross</option><option value="ISOLATED">Isolated</option></select></div>
    </div>
    <div class="row2">
      <div><label>Order Type</label><select id="m_order_type" onchange="toggleOrderType()"><option value="MARKET">Market</option><option value="LIMIT">Limit</option><option value="SCALED_FLAT">Scaled · Equal Split</option><option value="SCALED_ASCENDING">Scaled · Ascending</option></select></div>
      <div><label style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">Leverage <span id="m_max_venue_badges" style="display:inline-flex;align-items:center;gap:5px"></span><label style="display:inline-flex;align-items:center;gap:4px;font-size:12px;font-weight:700;margin:0"><input type="checkbox" id="m_use_max_leverage" onchange="updateOrderPreview()" style="width:auto;margin:0"> Max</label></label><input type="number" id="m_lev" value="20" min="1" step="1" oninput="updateOrderPreview()"></div>
    </div>
    <div class="row2">
      <div><label id="m_entry_label">Entry</label><input type="number" id="m_entry" step="any" oninput="updateOrderPreview()"></div>
      <div><label>Market</label><input type="number" id="m_mkt" step="any" readonly style="opacity:.7"></div>
    </div>
    <div id="limit_hint" class="hint" style="display:none">Limit order remains pending until mark price reaches your limit.</div>
    <div class="row2">
      <div><label>Stop Loss</label><input type="number" id="m_sl" step="any" oninput="updateOrderPreview()"></div>
      <div><label>TP1</label><input type="number" id="m_tp1" step="any"></div>
    </div>
    <label>TP2</label><input type="number" id="m_tp2" step="any">
    <label>Size mode</label>
    <select id="m_mode" onchange="syncSizeMode();updateOrderPreview()">
      <option value="amount" selected>Amount USDT (notional)</option>
      <option value="margin">Margin USDT</option>
      <option value="risk">Risk % of balance</option>
      <option value="qty">Quantity</option>
    </select>
    <div id="box_amount"><label>Amount USDT</label><input type="number" id="m_amount" step="any" placeholder="e.g. 500" oninput="updateOrderPreview()"></div>
    <div id="box_margin" style="display:none"><label>Margin USDT</label><input type="number" id="m_margin" step="any" oninput="updateOrderPreview()"></div>
    <div id="box_risk" style="display:none">
      <label>Risk % <span id="riskVal">1%</span></label>
      <input type="range" id="m_risk" min="0.25" max="100" step="0.25" value="1" oninput="riskVal.textContent=this.value+'%';updateOrderPreview()">
    </div>
    <div id="box_qty" style="display:none"><label>Quantity</label><input type="number" id="m_qty" step="any" oninput="updateOrderPreview()"></div>
    <input type="hidden" id="m_scale" value="">
    <div id="scaledOrderFields" style="display:none">
    <div class="row2"><div><label>Number of Orders</label><input type="number" id="m_scale_n" min="2" max="100" placeholder="2–100" oninput="updateOrderPreview()"></div><div></div></div>
    <div class="row2" id="scaleRangeFields" style="display:none">
      <div><label>Lower Range Price</label><input type="number" id="m_scale_low" min="0" step="any" placeholder="Range low" oninput="updateOrderPreview()"></div>
      <div><label>Upper Range Price</label><input type="number" id="m_scale_high" min="0" step="any" placeholder="Range high" oninput="updateOrderPreview()"></div>
    </div>
    </div>
    <details class="trade-details" id="addAdvanced"><summary>Advanced Option</summary>
      <label><input type="checkbox" id="m_adv_dca"> Enable DCA</label>
      <div class="row2"><div><label>DCA gap %</label><input type="number" id="m_dca_gap" min="0.1" max="20" step="0.1" value="1.5"></div><div><label>Maximum DCA orders</label><input type="number" id="m_dca_max" min="1" max="10" value="2"></div></div>
      <div class="row2"><div><label>DCA multiplier (Martingale)</label><input type="number" id="m_dca_mult" min="1" max="5" step="0.1" value="1.5"></div><div><label>Limit Entry Offset %</label><input type="number" id="m_limit_offset" min="0" max="20" step="0.1" placeholder="Optional"></div></div>
      <div class="row2"><div><label>DCA trigger reference</label><select id="m_dca_reference"><option value="original" selected>Original first entry</option><option value="average">Current average entry</option><option value="last">Previous DCA fill</option></select></div><div><label>Smart catch-up</label><select id="m_dca_smart"><option value="true" selected>ON · one order after a large gap</option><option value="false">OFF</option></select></div></div>
      <div class="row2"><div><label>DCA lower price (optional)</label><input type="number" id="m_dca_low" min="0" step="any"></div><div><label>DCA upper price (optional)</label><input type="number" id="m_dca_high" min="0" step="any"></div></div>
      <div class="row2"><div><label>SL % override</label><input type="number" id="m_sl_pct" min="0" max="50" step="0.1" placeholder="Optional"></div><div><label>TP1 % override</label><input type="number" id="m_tp1_pct" min="0" max="100" step="0.1" placeholder="Optional"></div></div>
      <div class="row2"><div><label>TP2 % override</label><input type="number" id="m_tp2_pct" min="0" max="200" step="0.1" placeholder="Optional"></div><div><label>Profit-lock activation %</label><input type="number" id="m_profit_activation" min="0.1" max="50" step="0.1" value="0.8"></div></div>
      <label>Profit-lock callback %</label><input type="number" id="m_profit_callback" min="0.1" max="5" step="0.1" value="0.3">
      <label><input type="checkbox" id="m_profit_lock"> Enable profit-lock trailing</label>
      <div class="bot-section-title" style="margin-top:14px">Optional Smart Trailing · ATR / Supertrend</div>
      <div class="row2"><div><label>Smart trailing mode</label><select id="m_smart_trail_mode"><option value="off">OFF · standard trailing</option><option value="atr">ATR adaptive</option><option value="supertrend">Supertrend line</option><option value="combined">ATR + Supertrend</option></select></div><div><label>Activation profit (%)</label><input type="number" id="m_smart_trail_activation" min="0.1" max="20" step="0.1" value="0.8"></div></div>
      <div class="row2"><div><label>ATR multiplier</label><input type="number" id="m_smart_trail_atr" min="0.5" max="6" step="0.1" value="2"></div><div><label>Indicator timeframe</label><select id="m_smart_trail_tf"><option value="5m">5M</option><option value="15m" selected>15M</option><option value="1h">1H</option><option value="4h">4H</option></select></div></div>
      <p class="hint">Optional. Uses completed 15m candles. Stop only tightens. Exchange-linked positions require successful native SL updates.</p>
      <div class="bot-section-title" style="margin-top:14px">Optional Scalping · Full Exit</div>
      <label><input type="checkbox" id="m_scalp_full_exit"> Close 100% position at one TP (no partial TP1 / TP2)</label>
      <div class="row2"><div><label>TP % from average entry</label><input type="number" id="m_scalp_tp" min="0.05" max="20" step="0.05" value="0.5"></div><div><label>SL % from average entry</label><input type="number" id="m_scalp_sl" min="0.05" max="20" step="0.05" value="1"></div></div>
      <p class="hint">When enabled, TP and SL are recalculated from the new average entry after every DCA. TP closes the entire remaining position.</p>
      <p class="hint">DCA adds exposure. Maximum orders and order size are capped; use conservative values.</p>
    </details>
    <div id="order_preview" class="order-preview">POSITION VALUE  0 USDT · MARGIN 0 USDT · QTY 0.000000</div><div id="liq_preview" class="liq-preview" aria-live="polite">LIQUIDATION ESTIMATE · Enter position value and Stop Loss.</div><div id="scale_preview" class="scale-preview" style="display:none"></div>
    
    <div class="btns">
      <button class="btn dim" onclick="closeModal()">Cancel</button>
      <button class="btn good" onclick="submitTrade()">Open Trade</button>
    </div>
  </div>
</div>
<div class="modal-bg" id="manageBg"><div class="manage-modal"><h3 id="manageTitle">Manage Position</h3><input type="hidden" id="manageTradeId"><div id="manageTrailFields" style="display:none"><label>Activation Price (blank = from entry)</label><input type="number" id="manageTrailActivation" step="any" placeholder="Optional"><label>Callback Rate (%) · 0.1–5</label><input type="number" id="manageTrailRate" min="0" max="5" step="0.1" value="1"><p class="hint">Analysis suggestion: <b id="manageTrailSuggestion">—</b>. Prefilled from trailing analysis / ATR; you can edit it manually. Paper trades: set 0 to disable. Exchange-linked native trailing must be disabled directly in the exchange app.</p></div><div id="manageLevelsFields" style="display:none"><label>Stop Loss Price</label><input type="number" id="manageSL" step="any" oninput="syncLevelPct('sl','price')"><label>SL PNL % (loss magnitude) <span id="manageSLUSDT" style="color:var(--rd);font-weight:800"></span></label><input type="number" id="manageSLPct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('sl','pct')"><label>Take Profit 1 Price</label><input type="number" id="manageTP1" step="any" oninput="syncLevelPct('tp','price')"><label>TP1 PNL % <span id="manageTP1USDT" style="color:var(--gn);font-weight:800"></span></label><input type="number" id="manageTP1Pct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('tp','pct')"><label>Take Profit 2 (optional)</label><input type="number" id="manageTP2" step="any" oninput="syncLevelPct('tp2','price')"><label>TP2 PNL % <span id="manageTP2USDT" style="color:var(--gn);font-weight:800"></span></label><input type="number" id="manageTP2Pct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('tp2','pct')"></div><div class="btns"><button class="btn dim" onclick="closeManage()">Cancel</button><button class="btn good" onclick="saveManage()">Confirm</button></div></div></div>

<script>
let soundOn=true, voiceOn=true, style='all', lastSig='', spokenAlerts=new Set(), pinManual=false, autoScan=true;
function updateBotExecutionInfo(d){
 const el=document.getElementById('botExecutionInfo');if(!el)return;
 const names=(d.enabled_exchanges||[]).map(x=>String(x).toUpperCase()).join(', ');
 let msg=d.execution_mode==='EXCHANGE'?('Exchange routing ON · '+names+' · '+String(d.mode||'demo').toUpperCase()):'Paper simulation only · no exchange is currently enabled';
 const rt=d.runtime||{};
 if(rt.status){msg+=' · Last bot cycle: '+rt.status+' ('+(rt.opened||0)+' opened / '+(rt.attempted||0)+' attempted)';}
 if(rt.last_error)msg+=' · '+String(rt.last_error).slice(0,220);
 const rej=(rt.last_rejections||[]).slice(-2);
 const details=rej.map(x=>{const ex=Object.entries(x.exchange_results||{}).map(([k,v])=>k.toUpperCase()+': '+(v.reason||v.status||'unknown')).join('; ');return x.symbol+' '+x.side+': '+(ex||x.reason||'rejected');}).join(' | ');
 if(details)msg+=' · Details: '+details;
 el.textContent=msg;
}
async function refreshAutoTradeExecutionInfo(){try{const r=await fetch('/api/auto-trade',{cache:'no-store'});if(r.ok)updateBotExecutionInfo(await r.json());}catch(e){}}
async function loadBotSettings(){try{const d=await(await fetch('/api/auto-trade')).json(),c=d.config||{};updateBotExecutionInfo(d);botEnabled.value=String(!!c.enabled);botScore.value=c.min_score??75;botQuality.value=c.min_quality||'A';botStyle.value=['scalp','day','swing'].includes(c.trade_style)?c.trade_style:'day';document.querySelectorAll('input[name="botStyleChoice"]').forEach(x=>x.checked=x.value===botStyle.value);botDirection.value=c.direction||'both';botAmount.value=c.amount_usd??50;botMaxOpen.value=c.max_open??2;botTrail.value=c.trailing_pct??0.8;botMinRR.value=c.min_rr??1.5;botCooldown.value=c.cooldown_minutes??30;botMaxSymbolDay.value=c.max_symbol_trades_day??3;botDailyLoss.value=c.max_daily_loss_pct??2;botSymbols.value=c.symbols||'';botDcaEnabled.value=String(!!c.dca_enabled);botDcaGap.value=c.dca_gap_pct??1.5;botDcaMax.value=c.dca_max_orders??2;botDcaMultiplier.value=c.dca_multiplier??1.5;botDcaReference.value=c.dca_reference_mode||"original";botDcaSmart.value=String(c.dca_smart_catchup!==false);botScalpFullExit.checked=!!c.scalp_full_exit;botScalpTP.value=c.scalp_tp_pct??0.5;botScalpSL.value=c.scalp_sl_pct??1;botDcaMinPct.value=c.dca_range_min_pct??0;botDcaMaxPct.value=c.dca_range_max_pct??0;botAdvanced.value=String(!!c.advanced_enabled);botAdvancedFields.style.display=c.advanced_enabled?'block':'none';botAdvSL.value=c.advanced_sl_pct??0;botAdvTP1.value=c.advanced_tp1_pct??0;botAdvTP2.value=c.advanced_tp2_pct??0;botAdvOffset.value=c.advanced_limit_offset_pct??0;botAdvActivation.value=c.advanced_profit_activation_pct??0.8;botAdvCallback.value=c.advanced_profit_callback_pct??0.3;botAdvProfitLock.checked=c.advanced_profit_lock!==false;botSmartTrailMode.value=c.smart_trailing_mode||"off";botSmartTrailActivation.value=c.smart_trailing_activation_pct??0.8;botSmartTrailATR.value=c.smart_trailing_atr_multiplier??2;botSmartTrailTF.value=c.smart_trailing_timeframe||"15m";botOpposite.checked=c.exit_on_opposite!==false;botHedgeOpposite.checked=!!c.hedge_opposite_enabled;botState.textContent=c.enabled?'ON':'OFF';botState.style.color=c.enabled?'#53d5aa':'';}catch(e){}}
document.addEventListener('change',e=>{if(e.target.matches('input[name="botStyleChoice"]'))botStyle.value=e.target.value;});
document.getElementById('botAdvanced').addEventListener('change',()=>{botAdvancedFields.style.display=botAdvanced.value==='true'?'block':'none';});
async function saveBotSettings(){const p={advanced_enabled:botAdvanced.value==='true',advanced_sl_pct:+botAdvSL.value,advanced_tp1_pct:+botAdvTP1.value,advanced_tp2_pct:+botAdvTP2.value,advanced_limit_offset_pct:+botAdvOffset.value,advanced_profit_lock:botAdvProfitLock.checked,advanced_profit_activation_pct:+botAdvActivation.value,advanced_profit_callback_pct:+botAdvCallback.value,smart_trailing_mode:botSmartTrailMode.value,smart_trailing_activation_pct:+botSmartTrailActivation.value,smart_trailing_atr_multiplier:+botSmartTrailATR.value,smart_trailing_timeframe:botSmartTrailTF.value,enabled:botEnabled.value==='true',min_score:+botScore.value,min_quality:botQuality.value,trade_style:botStyle.value,direction:botDirection.value,amount_usd:+botAmount.value,max_open:+botMaxOpen.value,trailing_pct:+botTrail.value,min_rr:+botMinRR.value,cooldown_minutes:+botCooldown.value,max_symbol_trades_day:+botMaxSymbolDay.value,max_daily_loss_pct:+botDailyLoss.value,symbols:botSymbols.value,dca_enabled:botDcaEnabled.value==='true',dca_gap_pct:+botDcaGap.value,dca_max_orders:+botDcaMax.value,dca_multiplier:+botDcaMultiplier.value,dca_reference_mode:botDcaReference.value,dca_smart_catchup:botDcaSmart.value==="true",scalp_full_exit:botScalpFullExit.checked,scalp_tp_pct:+botScalpTP.value||0.5,scalp_sl_pct:+botScalpSL.value||1,dca_range_min_pct:+botDcaMinPct.value||0,dca_range_max_pct:+botDcaMaxPct.value||0,exit_on_opposite:botOpposite.checked,hedge_opposite_enabled:botHedgeOpposite.checked};try{const r=await fetch('/api/auto-trade',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(p)}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Bot settings failed');return;}botState.textContent=d.config.enabled?'ON':'OFF';botState.style.color=d.config.enabled?'#53d5aa':'';updateBotExecutionInfo(d);const route=d.execution_mode==='EXCHANGE'?((d.enabled_exchanges||[]).join(', ').toUpperCase()+' '+String(d.mode||'demo').toUpperCase()):'paper only · no exchange enabled';toast(d.config.enabled?'Auto Trade saved · '+route:'Auto Trade settings saved');}catch(e){toast('Could not save Auto Trade settings');}}
if('Notification'in window && Notification.permission==='default') Notification.requestPermission();

function speak(text){if(!voiceOn||!('speechSynthesis'in window))return;try{speechSynthesis.cancel();const u=new SpeechSynthesisUtterance(text);u.rate=1;u.lang='en-US';speechSynthesis.speak(u);}catch(e){}}
function beep(n=2){if(!soundOn)return;try{const c=new(window.AudioContext||window.webkitAudioContext);for(let i=0;i<n;i++)setTimeout(()=>{const o=c.createOscillator(),g=c.createGain();o.connect(g);g.connect(c.destination);o.type='sine';o.frequency.value=i%2?640:880;g.gain.value=.12;o.start();g.gain.exponentialRampToValueAtTime(.001,c.currentTime+.2);o.stop(c.currentTime+.2);},i*220);}catch(e){}}
function toast(m,ms=2800){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';setTimeout(()=>t.style.display='none',ms);}
function toggleSound(){soundOn=!soundOn;voiceOn=soundOn;soundBtn.textContent=soundOn?'Voice ON':'Voice OFF';if(soundOn)speak('Voice on');}
async function toggleAuto(){autoScan=!autoScan;await fetch('/api/auto-scan?enabled='+(autoScan?'true':'false'),{method:'POST'});autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';toast(autoScan?'Auto-scan started':'Auto-scan stopped');if(autoScan)runScan();}
function showTab(n){['signals','trades','movers','account','exchanges'].forEach(x=>{const el=document.getElementById('tab-'+x);if(el)el.style.display=x===n?'block':'none';});document.querySelectorAll('.tabs button').forEach(b=>b.classList.toggle('on',b.dataset.t===n));if(n==='trades')loadTrades();if(n==='movers')loadMovers();if(n==='account')loadAccount();if(n==='exchanges'){loadExchanges();loadSocialPublishingSettings();}}
function setStyle(s){style=s;pinManual=false;document.querySelectorAll('.filters button').forEach(b=>b.classList.toggle('on',b.dataset.s===s));loadSignals();}
function exchangeEscape(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function exchangeStatusLabel(s){return ({CONNECTED:'CONNECTED',NOT_CONFIGURED:'NOT CONFIGURED',INVALID_API:'INVALID API',PERMISSION_ERROR:'PERMISSION ERROR',IP_RESTRICTION:'IP RESTRICTION',NETWORK_ERROR:'NETWORK ERROR',RATE_LIMITED:'RATE LIMITED',CONNECTION_FAILED:'CONNECTION FAILED',UNSUPPORTED:'UNSUPPORTED'})[s]||s||'UNKNOWN';}
function exchangeStatusClass(s){return s==='CONNECTED'?'ok':(['INVALID_API','CONNECTION_FAILED','NETWORK_ERROR','IP_RESTRICTION'].includes(s)?'bad':'warn');}
function renderMaxLeverageLabel(){
 const host=document.getElementById('m_max_venue_badges');if(!host)return;
 const ids=window._enabledExchangeIds||[];
 const icons={binance:'<svg width="17" height="17" viewBox="0 0 24 24" aria-label="Binance"><g fill="#F0B90B"><path d="M12 2.2 15.1 5.3 12 8.4 8.9 5.3zM5.3 8.9 8.4 12l-3.1 3.1L2.2 12zM18.7 8.9 21.8 12l-3.1 3.1-3.1-3.1zM12 15.6l3.1 3.1-3.1 3.1-3.1-3.1zM12 9.5l2.5 2.5-2.5 2.5L9.5 12z"/></g></svg>',bybit:'<svg width="23" height="17" viewBox="0 0 32 20" aria-label="Bybit"><path fill="#F7A600" d="M2 2h12v5H7v3H2zM2 12h5v6H2zM14 2h5v7h-5zM14 12h5v6h-5z"/><path fill="#fff" d="M22 2h8v5h-8zM22 9h8v3h-8zM22 14h8v4h-8z"/></svg>'};
 host.innerHTML=ids.filter(id=>icons[id]).map(id=>'<span title="'+id.toUpperCase()+' enabled">'+icons[id]+'</span>').join('');
}
function exchangeFoldOpen(exchangeId,section){try{const saved=localStorage.getItem('daily-signal-exchange-fold:'+exchangeId+':'+section);return saved==='1'?' open':'';}catch(e){return '';}}
async function loadExchanges(force=false){
  const grid=document.getElementById('exchangeGrid');if(!grid)return;
  try{
    const r=await fetch('/api/exchanges'+(force?'?refresh=1':''),{cache:'no-store'}),d=await r.json();
    if(!r.ok||!d.ok)throw new Error(d.error||'Could not load exchange status');
    window._enabledExchangeIds=Object.entries(d.exchanges||{}).filter(([,x])=>!!x.enabled).map(([id])=>id);
     renderMaxLeverageLabel();
     const mode=document.getElementById('exchangeMode');if(mode)mode.value=d.mode||'demo';
    const warning=document.getElementById('exchangeModeWarning');
    refreshAutoTradeExecutionInfo();
    if(warning)warning.textContent=(d.mode==='live'?'LIVE MODE: real account data is shown. This screen does not place orders. Switching modes disables all exchange toggles.':'DEMO MODE: separate Demo/Testnet API credentials are required. Switching modes disables all exchange toggles.');
    grid.innerHTML=Object.entries(d.exchanges||{}).map(([id,x])=>{
      const bal=x.balance?'<div class="exchange-balance"><div><em>Total USDT</em><b>'+fmt(x.balance.total)+'</b></div><div><em>Available</em><b>'+fmt(x.balance.free)+'</b></div><div><em>Used</em><b>'+fmt(x.balance.used)+'</b></div></div>':'';
      const positions=(x.positions||[]).map(p=>{
        const side=String(p.side||'').toUpperCase(),long=side==='LONG';
        const rawPnl=Number(p.unrealized_pnl),pnl=Number.isFinite(rawPnl)?rawPnl:0;
        const pnlColor=pnl>0?'#16c784':pnl<0?'#f6465d':'var(--muted)';
        const value=p.position_value_usdt!=null?'$'+fmt(p.position_value_usdt)+' USDT':'—';
        const pnlLabel=(pnl>0?'+':'')+fmt(pnl)+' USDT';
        return '<div class="exchange-position"><div class="exchange-position-top"><div class="exchange-position-identity"><b>'+exchangeEscape(p.symbol)+'</b><small>Perpetual</small></div><span class="exchange-side-pill '+(long?'long':'short')+'">'+(long?'LONG':'SHORT')+'</span></div><div class="exchange-position-value"><em>Position Value</em><b>'+value+'</b></div><div class="exchange-position-metrics"><span><em>Entry Price</em><b>'+(p.entry_price!=null?fmt(p.entry_price):'—')+'</b></span><span><em>Mark Price</em><b>'+(p.mark_price!=null?fmt(p.mark_price):'—')+'</b></span><span><em>Quantity</em><b>'+fmt(p.contracts)+'</b></span><span><em>Leverage</em><b>'+(p.leverage!=null?fmt(p.leverage)+'x':'—')+'</b></span><span><em>Margin</em><b>'+(p.initial_margin!=null?fmt(p.initial_margin)+' USDT':'—')+'</b></span><span><em>Margin Mode</em><b>'+(p.margin_mode||'—')+'</b></span><span><em>Liq. Price</em><b>'+(p.liquidation_price!=null?fmt(p.liquidation_price):'—')+'</b></span><span><em>Exchange SL</em><b>'+(p.stop_loss!=null?fmt(p.stop_loss):'—')+'</b></span><span><em>Exchange TP</em><b>'+(p.take_profit!=null?fmt(p.take_profit):'—')+'</b></span></div><div class="exchange-position-pnl"><span><em>Unrealized PnL</em><b style="color:'+pnlColor+'">'+pnlLabel+'</b></span><small style="color:'+pnlColor+'">'+(pnl>0?'PROFIT':pnl<0?'LOSS':'BREAKEVEN')+'</small></div></div>';
      }).join('')||(x.positions_error?'<div class="hint">Unavailable: '+exchangeEscape(x.positions_error)+'</div>':'<div class="hint">No open positions reported</div>');
      const orders=(x.open_orders||[]).map(o=>'<div class="exchange-data-row exchange-order-row"><div><b>'+exchangeEscape(o.symbol)+' · '+exchangeEscape(o.side)+' '+exchangeEscape(o.type)+'</b><small>'+exchangeEscape(o.status)+' · '+(o.reduce_only?'Reduce-only · ':'')+(o.price?'Price '+fmt(o.price)+' · ':'')+(o.trigger_price?'Trigger '+fmt(o.trigger_price)+' · ':'')+'Filled '+fmt(o.filled||0)+' / '+fmt(o.amount||0)+'</small></div><b>'+fmt(o.remaining!=null?o.remaining:Math.max(0,Number(o.amount||0)-Number(o.filled||0)))+' left</b></div>').join('')||(x.orders_error?'<div class="hint">Unavailable: '+exchangeEscape(x.orders_error)+'</div>':'<div class="hint">No open orders reported</div>');
      const history=(x.recent_orders||[]).slice(0,10).map(o=>'<div class="exchange-data-row exchange-order-row"><div><b>'+exchangeEscape(o.symbol)+' · '+exchangeEscape(o.side)+' '+exchangeEscape(o.type)+'</b><small>'+exchangeEscape(o.status)+' · '+(o.price?'Price '+fmt(o.price):'Price —')+' · '+(o.trigger_price?'Trigger '+fmt(o.trigger_price)+' · ':'')+(o.reduce_only?'Reduce-only · ':'')+'Filled '+fmt(o.filled||0)+' / '+fmt(o.amount||0)+'</small></div><b>'+fmt(o.filled||0)+' filled</b></div>').join('')||(x.recent_orders_error?'<div class="hint">History unavailable: '+exchangeEscape(x.recent_orders_error)+'</div>':'');
      const blockedRows=(x.agreement_blocked_symbols||[]).map(item=>'<div class="exchange-blocked-row"><span><b>'+exchangeEscape(item.symbol)+'</b><small>Trading Terms required · new entries paused</small></span><button class="btn dim" onclick="clearAgreementBlock(\''+id+'\',\''+exchangeEscape(item.symbol)+'\')">Clear block</button></div>').join('');
      const blockedPanel=blockedRows?'<details class="exchange-data exchange-fold exchange-block-fold" data-fold-key="'+id+':agreement"><summary><span>Symbol agreement blocks</span><b>('+x.agreement_blocked_symbols.length+')</b><i>⌄</i></summary><div class="exchange-fold-body">'+blockedRows+'</div></details>':'';
      const active=x.enabled?'<span style="color:#4ade80;font-weight:800">ON</span>':'<span style="color:var(--muted)">OFF</span>';
      const fold=(section,title,count,content)=>'<details class="exchange-data exchange-fold" data-fold-key="'+id+':'+section+'"'+exchangeFoldOpen(id,section)+'><summary><span>'+title+'</span><b>('+count+')</b><i>⌄</i></summary><div class="exchange-fold-body">'+content+'</div></details>';
      const recent=history||'<div class="hint">No recent orders returned</div>';
      return '<div class="exchange-card"><div class="exchange-card-head"><h3>'+exchangeEscape(x.label||id)+'</h3><span class="exchange-status '+exchangeStatusClass(x.status)+'">'+exchangeStatusLabel(x.status)+'</span></div><div class="exchange-message">'+exchangeEscape(x.message||'')+'</div>'+blockedPanel+bal+fold('positions','Open Positions',(x.positions||[]).length,positions)+fold('orders','Open Orders',(x.open_orders||[]).length,orders)+fold('recent','Recent Orders',(x.recent_orders||[]).length,recent)+'<div class="exchange-toggle"><span>API connection</span>'+active+'</div><div class="exchange-actions"><button class="btn dim" onclick="testExchange(\''+id+'\')">Test API</button><button class="btn '+(x.enabled?'bad':'good')+'" onclick="toggleExchange(\''+id+'\','+(!x.enabled)+')">'+(x.enabled?'Turn OFF':'Turn ON')+'</button></div><div class="hint" style="margin-top:8px">Products: '+exchangeEscape((x.products||[]).join(' · '))+'</div></div>';
    }).join('')||'<div class="empty">No exchanges available</div>';
    grid.querySelectorAll('details[data-fold-key]').forEach(details=>details.addEventListener('toggle',()=>{try{localStorage.setItem('daily-signal-exchange-fold:'+details.dataset.foldKey,details.open?'1':'0');}catch(e){}}));
    const stamp=document.getElementById('exchangeUpdated');if(stamp)stamp.textContent='Updated '+new Date().toLocaleTimeString();
  }catch(e){grid.innerHTML='<div class="empty">Exchange status error: '+exchangeEscape(e.message)+'</div>';}
}
async function changeExchangeMode(){
  const mode=document.getElementById('exchangeMode').value;
  if(mode==='live'&&!confirm('Switch dashboard to LIVE account mode? All exchange toggles will be turned OFF. This does not place an order.')){document.getElementById('exchangeMode').value='demo';return;}
  try{const r=await fetch('/api/exchanges/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mode})}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Mode switch failed');toast('Switched to '+mode.toUpperCase()+' mode; all exchanges are OFF');loadExchanges(true);}catch(e){toast(e.message);loadExchanges();}
}
async function toggleExchange(id,enabled){
  try{const r=await fetch('/api/exchanges/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:{[id]:enabled}})}),d=await r.json();if(!r.ok||!d.ok){const f=d.failures&&d.failures[id];throw new Error((f&&f.message)||d.error||'Could not change exchange state');}toast(id.toUpperCase()+(enabled?' enabled':' disabled'));loadExchanges(true);}catch(e){toast(id.toUpperCase()+': '+e.message);loadExchanges(true);}
}
async function clearAgreementBlock(id,symbol){
  if(!confirm('Only continue if you have already accepted the required contract Trading Terms on '+id.toUpperCase()+'. Clear the local retry block for '+symbol+'?'))return;
  try{const r=await fetch('/api/exchanges/'+id+'/agreement-blocks/clear',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol})}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Could not clear block');toast(d.cleared?'Agreement block cleared for '+symbol:'No matching block found');loadExchanges(true);}catch(e){toast(e.message);}
}
async function testExchange(id){
  try{const r=await fetch('/api/exchanges/'+id+'/test',{method:'POST'}),d=await r.json();toast(id.toUpperCase()+': '+(d.status||d.error||'Test complete')+(d.message?' — '+d.message:''));loadExchanges(true);}catch(e){toast('API test failed: '+e.message);}
}
function fmt(n){return Number(n).toLocaleString(undefined,{maximumFractionDigits:2});}
function fmtPrice(n,precision){const v=Number(n);if(!Number.isFinite(v))return '—';const p=precision!=null&&Number.isInteger(Number(precision))?Math.max(0,Math.min(Number(precision),12)):8;return p===0?v.toFixed(0):v.toFixed(p).replace(/0+$/,'').replace(/\.$/,'');}
function fmtSymbolPrice(symbol,n,precision){return fmtPrice(n,precision);}
function trendBadge(value){
 const v=String(value||'N/A').toUpperCase(),map={UP:['↑ UP','var(--gn)'],DOWN:['↓ DOWN','var(--rd)'],SIDE:['→ SIDE','var(--gd)']};
 const item=map[v]||['— N/A','var(--mut)'];
 return '<b style="color:'+item[1]+'">'+item[0]+'</b>';
}
function tradeIndicatorHTML(t){
 const snap=t.closed_indicator_snapshot||t, trends=snap.timeframe_trends||t.timeframe_trends||{};
 const adx=Number(snap.signal_adx??t.signal_adx),rsi=Number(snap.signal_rsi??t.signal_rsi);
 const direction=v=>({UP:"↑",DOWN:"↓",FLAT:"→"})[String(v||"FLAT").toUpperCase()]||"→";
 const directionColor=v=>String(v||"FLAT").toUpperCase()==="UP"?"var(--gn)":String(v||"FLAT").toUpperCase()==="DOWN"?"var(--rd)":"var(--gd)";
 const adxDir=snap.signal_adx_direction||t.signal_adx_direction||"FLAT",rsiDir=snap.signal_rsi_direction||t.signal_rsi_direction||"FLAT";
 const adxColor=Number.isFinite(adx)?(adx>=25?'var(--gn)':'var(--gd)'):'var(--mut)';
 const rsiColor=Number.isFinite(rsi)?((rsi>=70||rsi<=30)?'var(--rd)':((rsi>=45&&rsi<=55)?'var(--gd)':'var(--gn)')):'var(--mut)';
 const entryTf=t.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(t.trade_style||'day').toLowerCase()]||'15m');
 const summary='<div class="sub"><b>Entry '+String(entryTf).toUpperCase()+'</b> · ADX <b style="color:'+adxColor+'">'+(Number.isFinite(adx)?adx.toFixed(1):'—')+'</b> <b title="ADX slope" style="color:'+directionColor(adxDir)+'">'+direction(adxDir)+'</b> · RSI <b style="color:'+rsiColor+'">'+(Number.isFinite(rsi)?rsi.toFixed(1):'—')+'</b> <b title="RSI slope" style="color:'+directionColor(rsiDir)+'">'+direction(rsiDir)+'</b>'+'</div>';
 return summary+timeframeHTML({timeframe_trends:trends,bias_1d:snap.bias_1d||t.bias_1d,bias_4h:snap.bias_4h||t.bias_4h,entry_timeframe:entryTf});
}

function tradePriceChangeTags(t,closed){
 const side=String(t.side||'LONG').toUpperCase(),mark=Number(closed?(t.close_price||t.current_price):(t.current_price));
 if(!(mark>0))return '';
 const tag=(label,base)=>{const entry=Number(base);if(!(entry>0))return '';const raw=(mark-entry)/entry*100,pct=side==='SHORT'?-raw:raw;return '<span class="tag '+(pct>=0?'up':'dn')+'" title="'+label+' from entry price">'+label+' '+(pct>=0?'+':'')+pct.toFixed(2)+'%</span>';};
 const avg=tag('Entry %',t.entry),history=Array.isArray(t.dca_history)?t.dca_history:[],hasDca=Number(t.dca_count||0)>0||history.length>1;
 const initial=hasDca?tag('Initial %',t.original_entry||(history[0]&&history[0].price)): '';
 return avg+initial;
}
function tradeLiquidationValue(t){
 if(t&&t.exchange_executions){const live=Object.values(t.exchange_executions).find(x=>x&&x.status==='OPEN'&&Number(x.actual_liquidation_price)>0);return live?Number(live.actual_liquidation_price):null;}
 return Number(t&&t.liquidation_price)>0?Number(t.liquidation_price):null;
}
function exchangeHasPendingOrders(t){
 return Object.values(t.exchange_executions||{}).some(x=>{
  const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);
  return rows.some(r=>r.status==='PENDING');
 });
}
function exchangeExecutionHTML(t){
 const rows=t.exchange_executions||{};
 const entries=Object.entries(rows).filter(([name,x])=>{
  const children=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);
  return children.some(order=>!!(order&&order.order_id));
 });
 if(!entries.length)return t.exchange_placing?'<section class="exchange-execution-card"><div class="exchange-execution-head"><b>Exchange order submission</b><span class="exchange-execution-live">PLACING</span></div><div class="exchange-execution-note">Order is being submitted in the background. This card will update after the exchange responds.</div></section>':(t.exchange_execution_error?'<section class="exchange-execution-card"><b>Exchange entry rejected</b><div class="exchange-execution-note">'+String(t.exchange_execution_error).slice(0,240)+'</div></section>':'');
 const price=v=>v==null||!Number.isFinite(Number(v))||Number(v)===0?'—':fmtSymbolPrice(t.symbol,v,t.price_precision);
 const items=entries.map(([name,x])=>{
  const entry=x.actual_entry_price||x.average_price||t.entry;
  const sl=x.actual_stop_loss;
  const slOK=!!(x.protection_verified&&Number(sl)>0);
  const trail=x.native_trailing?'SET ✓':(x.native_trailing_error?'FAILED':'NOT SET');
  const trailColor=x.native_trailing?'var(--gn)':(x.native_trailing_error?'var(--rd)':'var(--gd)');
  return '<div class="exchange-protection-venue"><b>'+name.toUpperCase()+' · '+String(x.status||'UNKNOWN')+'</b><div class="exchange-protection-grid">'+
   '<span><small>Entry</small><strong>'+price(entry)+'</strong></span>'+
   '<span><small>Stop Loss '+(slOK?'✓':'·')+'</small><strong class="'+(slOK?'ok':'warn')+'">'+price(sl||t.stop_loss)+'</strong></span>'+
   '<span><small>TP1 · VPS</small><strong class="warn">'+price(t.tp1)+' · APP</strong></span>'+
   '<span><small>TP2 · VPS</small><strong class="warn">'+price(t.tp2)+' · APP</strong></span>'+
   '<span><small>Trailing Stop</small><strong style="color:'+trailColor+'">'+trail+'</strong></span>'+
   '<span><small>Leverage</small><strong>'+(x.actual_leverage||x.leverage||'—')+'x '+(x.leverage_verified?'✓':'')+'</strong></span>'+
   '</div><div class="exchange-execution-lines">Position '+(x.actual_position_amount?fmt(x.actual_position_amount):'—')+' · Order $'+fmt(x.actual_notional||x.filled_notional||0)+' · Margin $'+fmt(x.margin_required||0)+' · Liq '+price(x.actual_liquidation_price)+' · uPnL '+(x.actual_unrealized_pnl==null?'—':fmt(x.actual_unrealized_pnl))+'</div>'+
   (x.reason?'<div class="exchange-execution-note">'+String(x.reason).slice(0,180)+'</div>':'')+'</div>';
 }).join('');
 const stale=entries.some(([name,x])=>x.stale_protection_order_ids&&x.stale_protection_order_ids.length);
 return '<section class="exchange-execution-card"><div class="exchange-execution-head"><span class="exchange-execution-mark">↗</span><div><b>'+String(t.exchange_mode||'').toUpperCase()+' · Exchange-linked position</b><small>Venue-reported values · protection state per exchange</small></div><span class="exchange-execution-live">LINKED</span></div>'+items+'<div class="exchange-execution-note">SL is submitted as native exchange protection. TP1/TP2 are app-managed partial exits and require the VPS to stay online; they are not native exchange orders. Trailing shows SET only after the exchange API acknowledges it. Verify protection directly in the exchange app.</div>'+(stale&&t.status==='CLOSED'?'<button class="btn dim" style="margin-top:8px" onclick="reconcileProtection(\''+t.id+'\')">Reconcile Protection Orders</button>':'')+'</section>';
}

function durationShort(start,end,seconds){let s=Number.isFinite(Number(seconds))&&seconds!=null?Math.max(0,Math.floor(Number(seconds))):null;if(s===null){const a=Date.parse(start||''),b=Date.parse(end||'');if(!Number.isFinite(a)||!Number.isFinite(b)||b<a)return '—';s=Math.floor((b-a)/1000);}const d=Math.floor(s/86400);s%=86400;const h=Math.floor(s/3600);s%=3600;const m=Math.floor(s/60);s%=60;return [[d,'D'],[h,'H'],[m,'M'],[s,'S']].filter(x=>x[0]>0).map(x=>x[0]+x[1]).join(' ')||'0S';}
function marketStructureHTML(m,p){
 if(!m)return '';
 const pressure=m.market_pressure||{},tfs=pressure.timeframes||{},multi=pressure.multi_exchange||{};
 const localLiq=(m.liquidations||{}).timeframes||{},ml=multi.marketlight||{},remoteLiq=ml.liquidations||{};
  const oiUsd=ml.open_interest_usd??multi.open_interest_usd??m.open_interest_usd;
  const oi1h=m.oi_change_1h_pct??m.oi_change_pct,oi4h=m.oi_change_4h_pct,oi24h=ml.oi_change_24h_pct??m.oi_change_24h_pct;
  const oiVenueCount=Number(multi.oi_venue_count??m.oi_coverage??0);
 const labels=['5m','15m','1h','4h','1d'];
 const fmt=(v,d=1)=>v==null||!Number.isFinite(Number(v))?'—':Number(v).toFixed(d);
 const compact=v=>{if(v==null||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(1)+'B':a>=1e6?(n/1e6).toFixed(1)+'M':a>=1e3?(n/1e3).toFixed(1)+'K':n.toFixed(0);};
 const cell=tf=>{const x=tfs[tf]||{},buy=Number(x.buy_usdt),sell=Number(x.sell_usdt),long=x.long_pct,short=x.short_pct;const bc=Number.isFinite(buy)&&Number.isFinite(sell)?(buy>=sell?'var(--gn)':'var(--rd)'):'var(--text)',sc=Number.isFinite(buy)&&Number.isFinite(sell)?(sell>=buy?'var(--rd)':'var(--gn)'):'var(--text)';const flow=(v,pct)=>v==null||!Number.isFinite(Number(v))?'—':compact(v)+(pct!=null?' '+fmt(pct)+'%':'');return '<tr><td style="font-weight:800;text-align:left;padding:2px 1px">'+tf+'</td><td style="text-align:left;color:var(--gn);font-weight:800;padding:2px 0">'+(long==null?'—':fmt(long)+'%')+'</td><td style="text-align:left;color:var(--rd);font-weight:800;padding:2px 0">'+(short==null?'—':fmt(short)+'%')+'</td><td style="padding:2px 0;white-space:nowrap;font-size:9px"><div style="display:grid;grid-template-columns:1fr auto 1fr;text-align:center;gap:2px"><span style="color:'+bc+';font-weight:700">'+flow(x.buy_usdt,x.buy_pct)+'</span><span style="opacity:.5">/</span><span style="color:'+sc+';font-weight:700">'+flow(x.sell_usdt,x.sell_pct)+'</span></div></td><td style="text-align:right;font-weight:800;color:'+bc+';padding:2px 1px">'+compact(x.total_volume_usdt)+'</td></tr>';};
 const hasRows=labels.some(tf=>tfs[tf]&&Object.values(tfs[tf]).some(v=>v!=null));
   const liqRow=tf=>{const remote=remoteLiq[tf]||{},local=localLiq[tf]||{},hasRemote=remote.long_usdt!=null||remote.short_usdt!=null,localReady=!!(m.liquidations&&m.liquidations.collected_since),hasLocal=localReady&&(local.long_usdt!=null||local.short_usdt!=null),chosen=hasRemote?remote:(hasLocal?local:null);const values=chosen?("<span style=\"white-space:nowrap\"><span style=\"color:var(--gn)\">L "+compact(chosen.long_usdt)+"</span> / <span style=\"color:var(--rd)\">S "+compact(chosen.short_usdt)+"</span></span>"):"<small style=\"opacity:.65\">No feed</small>";return "<span style=\"white-space:normal\"><b>"+tf.toUpperCase()+"</b> "+values+"</span>";};
 const box='margin-top:4px;padding:4px 4px;border:1px solid var(--bd,#263449);border-radius:7px;font-size:9px;line-height:1.25;min-width:0;width:100%;max-width:100%;box-sizing:border-box;overflow:hidden';
 const oiColor='var(--cyan)';
 const book=multi.book_imbalance_pct,bookColor=book==null?'var(--mut)':Number(book)>0?'var(--gn)':Number(book)<0?'var(--rd)':'var(--mut)';
 return '<div class="market-pressure" style="'+box+'"><b style="font-size:10px;letter-spacing:.04em">MARKET STRUCTURE</b>'+
 '<div style="width:100%;min-width:0;overflow:hidden"><table style="width:100%;min-width:0;table-layout:fixed;border-collapse:collapse;margin-top:2px;font-size:10px"><colgroup><col style="width:9%"><col style="width:15%"><col style="width:16%"><col style="width:40%"><col style="width:20%"></colgroup><thead><tr style="color:var(--mut);white-space:nowrap"><th style="text-align:left;padding:2px 1px;white-space:nowrap">TF</th><th style="text-align:left;padding:2px 0;white-space:nowrap">LONG %</th><th style="text-align:left;padding:2px 0;white-space:nowrap">SHORT %</th><th style="padding:2px 0;white-space:nowrap"><div style="display:grid;grid-template-columns:1fr auto 1fr;text-align:center;gap:2px"><b style="color:var(--gn)">BUY</b><span></span><b style="color:var(--rd)">SELL</b></div></th><th style="text-align:right;padding:2px 1px;white-space:nowrap">VOL</th></tr></thead><tbody>'+labels.map(cell).join('')+'</tbody></table></div>'+
 '<div style="display:flex;align-items:center;gap:6px 12px;flex-wrap:wrap;margin-top:7px;padding-top:6px;border-top:1px solid var(--bd,#263449)"><b>LIQ</b>'+['1h','4h','1d'].map(liqRow).join('')+'</div>'+
  '<div style="display:flex;gap:5px 12px;flex-wrap:wrap;margin-top:6px;padding-top:5px;border-top:1px solid var(--bd,#263449);font-size:10px"><span>OI TOTAL <b style="color:var(--text)">'+compact(oiUsd)+' USDT</b></span><span>1H <b style="color:'+oiColor+'">'+(oi1h==null?'—':(Number(oi1h)>0?'+':'')+fmt(oi1h)+'%')+'</b></span><span>4H <b style="color:'+oiColor+'">'+(oi4h==null?'—':(Number(oi4h)>0?'+':'')+fmt(oi4h)+'%')+'</b></span><span>24H <b style="color:'+oiColor+'">'+(oi24h==null?'—':(Number(oi24h)>0?'+':'')+fmt(oi24h)+'%')+'</b></span><span>Venues <b style="color:var(--text)">'+(oiVenueCount||'—')+'</b></span><span>Book <b style="color:'+bookColor+'">'+(book==null?'—':(Number(book)>0?'+':'')+fmt(book)+'%')+'</b></span></div>'+
 (hasRows?'':'<div style="opacity:.7;margin-top:4px">No market data yet</div>')+
 '</div>';
}
function timeframeHTML(s){
 const trends=s.timeframe_trends||{},items=['5m','15m','1h','4h','1d'].filter(tf=>trends[tf]).map(tf=>({label:tf.toUpperCase(),trend:trends[tf]}));
 const bias=v=>{const x=String(v||'').toLowerCase();return x==='bull'?'Bull':x==='bear'?'Bear':x?x[0].toUpperCase()+x.slice(1):'—';};
 const cls=v=>String(v||'').toLowerCase()==='bull'?'up':String(v||'').toLowerCase()==='bear'?'dn':'side';
 const htf='<span class="tf-chip '+(String(s.bias_1d).toLowerCase()==='bear'?'dn':String(s.bias_1d).toLowerCase()==='bull'?'up':'side')+'">HTF '+bias(s.bias_1d)+'/'+bias(s.bias_4h)+'</span>';
 const entry=s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||[s.style||'day'])[0]).toLowerCase()]||'15m');
 return '<div class="tf-strip">'+(items.map(x=>'<span class="tf-chip '+(x.trend==='UP'?'up':x.trend==='DOWN'?'dn':'side')+'">'+x.label+' '+x.trend+'</span>').join('')||'<span class="tf-chip side">TF —</span>')+htf+'</div>';
}
function marketSummaryHTML(t){
 const m=t.market_structure||t,price=(v)=>v==null?'—':fmtSymbolPrice(t.symbol,v,t.price_precision);
 const pct=(v)=>'<span class="'+(Number(v)>=0?'up':'dn')+'">'+(v==null?'—':(Number(v)>0?'+':'')+fmt(v)+'%')+'</span>';
 return '<div class="market-summary"><span class="ms-label">24H</span><span>O: <b class="open">'+price(t.daily_open)+'</b></span><span>H: <b class="high">'+price(t.daily_high)+'</b></span><span>L: <b class="low">'+price(t.daily_low)+'</b></span><span>7D '+pct(t.change_7d_pct)+'</span><span>30D '+pct(t.change_30d_pct)+'</span><span>1Y '+pct(t.change_1y_pct)+'</span><span>S: <b class="support">'+price(m.support)+'</b></span><span>R: <b class="resistance">'+price(m.resistance)+'</b></span></div>';
}
function setAcc(a){if(!a)return;sBal.textContent='$'+fmt(a.balance);sEq.textContent='$'+fmt(a.equity);sReal.textContent=(a.realized_pnl>=0?'+':'')+'$'+fmt(a.realized_pnl);sReal.className=a.realized_pnl>=0?'up':'dn';if(window.aStart){aStart.textContent='$'+fmt(a.start_balance);aBal.textContent='$'+fmt(a.balance);aEq.textContent='$'+fmt(a.equity);aReal.textContent=(a.realized_pnl>=0?'+':'')+'$'+fmt(a.realized_pnl);}}
function renderStats(st,el){if(!st||!el)return;el.innerHTML=`
  <div class="metric"><label>Trades</label><b>${st.total_trades||0}</b></div>
  <div class="metric"><label>Win / Loss</label><b class="up">${st.wins||0}</b> / <b class="dn">${st.losses||0}</b>${st.breakeven?` <small class="muted" title="Breakeven: closed trade with zero net profit or loss">· ${st.breakeven} Breakeven</small>`:""}</div>
  <div class="metric"><label>Win rate</label><b>${st.win_rate||0}%</b></div>
  <div class="metric"><label>Total PnL</label><b class="${(st.total_pnl||0)>=0?'up':'dn'}">${(st.total_pnl||0)>=0?'+':''}$${fmt(st.total_pnl||0)}</b></div>
  <div class="metric"><label>Open</label><b>${st.open||0}</b></div>
  <div class="metric"><label>Open Unrealized PnL</label><b class="${(st.unrealized_pnl||0)>=0?'up':'dn'}">${(st.unrealized_pnl||0)>=0?'+':''}${fmt(st.unrealized_pnl||0)}</b></div>`;}
function syncSizeMode(){const m=m_mode.value;box_amount.style.display=m==='amount'?'block':'none';box_margin.style.display=m==='margin'?'block':'none';box_risk.style.display=m==='risk'?'block':'none';box_qty.style.display=m==='qty'?'block':'none';updateOrderPreview();}
function setSide(side){m_side.value=side;const isLong=side==='LONG';sideLong.classList.toggle('selected',isLong);sideShort.classList.toggle('selected',!isLong);sideLong.setAttribute('aria-pressed',String(isLong));sideShort.setAttribute('aria-pressed',String(!isLong));updateOrderPreview();}
function actualOrderType(){return m_order_type.value==='MARKET'?'MARKET':'LIMIT';}
function toggleOrderType(){const selected=m_order_type.value;const lim=selected!=='MARKET';m_scale.value=selected==='SCALED_FLAT'?'flat':selected==='SCALED_ASCENDING'?'ascending':'';m_entry_label.textContent=lim?'Limit Price':'Market Entry';limit_hint.style.display=lim?'block':'none';m_entry.readOnly=!lim;if(!lim)m_entry.value=m_mkt.value||m_entry.value;document.getElementById('scaledOrderFields').style.display=m_scale.value?'block':'none';updateOrderPreview();}
function updateOrderPreview(){
 const endSpan='<'+'/span>',endDiv='<'+'/div>',endB='<'+'/b>';
 let px=+(m_entry.value||m_mkt.value||0);
 const lev=+m_lev.value||1,mode=m_mode.value,useMax=!!m_use_max_leverage.checked;
 const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
 if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
 document.getElementById('scaledOrderFields').style.display=m_scale.value?'block':'none';
 document.getElementById('scaleRangeFields').style.display=m_scale.value?'grid':'none';
 let notional=0;
 if(mode==='amount')notional=+m_amount.value||0;
 else if(mode==='margin')notional=(+m_margin.value||0)*lev;
 else if(mode==='qty')notional=(+m_qty.value||0)*px;
 else if(mode==='risk'){const bal=+(sBal.textContent||'').replace(/[^0-9.]/g,'')||10000;const risk=(+m_risk.value||1)/100*bal,dist=Math.abs(px-(+m_sl.value||px));notional=dist>0?risk/dist*px:0;}
 const qty=px>0?notional/px:0,margin=lev>0?notional/lev:0;
 order_preview.textContent=useMax?('POSITION VALUE  '+fmt(notional)+' USDT   ·   MARGIN / VENUE TIER   ·   QTY '+qty.toFixed(6)):('POSITION VALUE  '+fmt(notional)+' USDT   ·   MARGIN '+fmt(margin)+' USDT   ·   QTY '+qty.toFixed(6));
 const n=parseInt(m_scale_n.value||'',10),sm=m_scale.value,sp=document.getElementById('scale_preview');
 if(sm&&Number.isInteger(n)&&n>=2&&n<=50&&notional>0&&px>0){
   const market=+(m_mkt.value||0),rows=[];let totalQty=0;
   if(actualOrderType()!=='LIMIT'){
     sp.style.display='block';sp.innerHTML='<div class="hint">Scaled orders are available for Limit orders only.</div>';
   }else if(!(rangeLow>0&&rangeHigh>rangeLow)){
     sp.style.display='block';sp.innerHTML='<div class="hint">Enter a valid Lower Range and Upper Range to preview the order ladder.</div>';
   }else if(!(market>0)||((m_side.value==='LONG'&&rangeHigh>=market)||(m_side.value==='SHORT'&&rangeLow<=market))){
     sp.style.display='block';sp.innerHTML='<div class="hint">'+(market>0?'LONG range must be below market; SHORT range must be above market.':'Waiting for live market price.')+'</div>';
   }else{
     let cumulativeQty=0,cumulativeCost=0;
     for(let i=0;i<n;i++){
       const weight=sm==='ascending'?(i+1)/(n*(n+1)/2):1/n;
       const price=m_side.value==='LONG'?rangeHigh-(rangeHigh-rangeLow)*i/(n-1):rangeLow+(rangeHigh-rangeLow)*i/(n-1);
       const amount=notional*weight;
       const childQty=Math.round((amount/price)*1e6)/1e6;
       totalQty+=childQty;cumulativeQty+=childQty;cumulativeCost+=price*childQty;
       const avgAfter=cumulativeQty>0?cumulativeCost/cumulativeQty:0;
       rows.push('<div class="scale-row"><b>#'+(i+1)+endB+'<span>'+fmtPrice(price)+endSpan+'<span>$'+fmt(amount)+endSpan+'<span>'+childQty.toFixed(6)+endSpan+'<b>'+fmtPrice(avgAfter)+endB+endDiv);
     }
     const finalAverage=totalQty>0?cumulativeCost/totalQty:0;
     sp.style.display='block';
     sp.innerHTML='<div class="scale-row scale-head"><b>Step'+endB+'<span>Order Price'+endSpan+'<span>Amount'+endSpan+'<span>Qty'+endSpan+'<span>Avg Entry After Fill'+endSpan+endDiv+rows.join('')+'<div class="scale-row"><b>Total'+endB+'<span>—'+endSpan+'<b>$'+fmt(notional)+endB+'<b>'+totalQty.toFixed(6)+endB+'<b>'+fmtPrice(finalAverage)+endB+endDiv+'<div class="hint">Final average entry assumes every limit order fills at its preview price.</div>';
   }
 }else{sp.style.display='none';sp.innerHTML='';}
 clearTimeout(window._liqPreviewTimer);
 window._liqPreviewTimer=setTimeout(async()=>{
   try{
     if(!(notional>0&&px>0&&+m_sl.value>0)){liq_preview.textContent='LIQUIDATION ESTIMATE · Enter position value and Stop Loss.';return;}
     
     const pb={symbol:m_symbol.value,side:m_side.value,order_type:actualOrderType(),entry:px,limit_price:actualOrderType()==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value||0,leverage:lev,margin_mode:m_mm.value};
     if(mode==='amount')pb.amount_usd=+m_amount.value||0;
     else if(mode==='margin')pb.margin_usd=+m_margin.value||0;
     else if(mode==='qty')pb.quantity=+m_qty.value||0;
     else pb.risk_pct=+m_risk.value||1;
     const res=await fetch('/api/trade-preview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(pb)});
     const data=await res.json();
     liq_preview.textContent=data.ok?(data.liquidation_price?'UI balance Liq. est. '+fmt(data.liquidation_price)+' · '+data.liquidation_risk+' · '+(data.liquidation_distance_pct==null?'—':data.liquidation_distance_pct+'%')+' away · venue price after sync':(data.no_liquidation_price?'No liq. price at current cross equity · SAFE':'Liq. estimate unavailable · check size')):(data.error||'Liquidation preview unavailable');
   }catch(e){liq_preview.textContent='Liquidation preview unavailable';}
 },350);
}
function tv(sym){return 'BINANCE:'+String(sym).replace('/','').replace(':USDT','')+'.P';}
function openSignalChart(event,sym){if(Date.now()<(window._suppressSignalChartClickUntil||0)){if(event){event.preventDefault();event.stopPropagation();}return;}const card=event&&event.currentTarget?event.currentTarget.closest('.card'):null;toggleChart(card?card.querySelector('.chartbox')?.id:'',sym);}
function toggleChart(id,sym){
 const box=document.getElementById(id);if(!box)return;
 if(box.style.display==='block'){box.style.display='none';box.innerHTML='';return;}
 const symbol=tv(sym),url='https://www.tradingview.com/widgetembed/?symbol='+encodeURIComponent(symbol)+'&interval=15&hidesidetoolbar=1&hidetoptoolbar=1&theme=dark&style=1&withdateranges=1&allow_symbol_change=1';
 box.style.display='block';
 box.innerHTML='<iframe title="'+symbol+' TradingView chart" src="'+url+'" loading="eager" allowfullscreen referrerpolicy="no-referrer-when-downgrade"></iframe><div class="chart-fallback"><a target="_blank" rel="noopener" href="https://www.tradingview.com/chart/?symbol='+encodeURIComponent(symbol)+'">Open chart in TradingView</a></div>';
}
function startSignalCopy(event,sym,side){
 if(event.button!==undefined&&event.button!==0)return;
 clearTimeout(window._signalCopyTimer);window._signalCopyDidFire=false;
 window._signalCopyTimer=setTimeout(()=>{
  window._signalCopyDidFire=true;window._signalCopyTimer=null;window._suppressSignalChartClickUntil=Date.now()+1800;
  const sig=(window._signalCache||{})[String(sym)+'|'+String(side)];
  if(sig)copyPublicSignal(sig);else toast('Signal data unavailable — refresh signals');
 },850);
}
function finishSignalCopy(event){
 if(window._signalCopyDidFire){if(event){event.preventDefault();event.stopPropagation();}window._suppressSignalChartClickUntil=Date.now()+1800;window._signalCopyDidFire=false;return;}
 clearTimeout(window._signalCopyTimer);window._signalCopyTimer=null;
}
function cancelSignalCopy(){clearTimeout(window._signalCopyTimer);window._signalCopyTimer=null;window._signalCopyDidFire=false;}
function socialField(id){return document.getElementById(id);}
async function loadSocialPublishingSettings(){
 try{const r=await fetch('/api/social-publishing/settings',{cache:'no-store'}),d=await r.json();if(!r.ok||!d.ok)return;
  const c=d.settings||{};for(const [name,p] of Object.entries(c.platforms||{})){
   for(const [key,value] of Object.entries({enabled:p.enabled,signals:p.signals_enabled,results:p.results_enabled,filter:p.result_filter,min_profit:p.min_profit_usdt,max_loss:p.max_loss_usdt,running_enabled:p.running_enabled,running_filter:p.running_filter,running_min_profit:p.running_min_profit_usdt,running_max_loss:p.running_max_loss_usdt,running_post_mode:p.running_post_mode,daily_limit:p.daily_limit,gap:p.min_gap_minutes})){
    const el=socialField('social_'+name+'_'+key);if(el)el.type==='checkbox'?el.checked=!!value:el.value=value??'';
   }}
  socialField('social_referral_code').value=c.referral_code||'';socialField('social_result_delay').value=c.result_delay_minutes??2;
  socialField('social_manual_approval').checked=c.manual_approval!==false;
 }catch(e){}
}
async function saveSocialPublishingSettings(){
 const platforms={};for(const name of ['telegram','facebook','binance_square']){
  const get=k=>socialField('social_'+name+'_'+k);
  platforms[name]={enabled:get('enabled').checked,signals_enabled:get('signals').checked,results_enabled:get('results').checked,result_filter:get('filter').value,
   min_profit_usdt:Number(get('min_profit').value||0),max_loss_usdt:Number(get('max_loss').value||0),running_enabled:get('running_enabled').checked,
   running_filter:get('running_filter').value,running_min_profit_usdt:Number(get('running_min_profit').value||0),running_max_loss_usdt:Number(get('running_max_loss').value||0),
   running_post_mode:get('running_post_mode').value,daily_limit:Number(get('daily_limit').value||20),min_gap_minutes:Number(get('gap').value||5)};
 }
 const body={platforms,referral_code:socialField('social_referral_code').value,result_delay_minutes:Number(socialField('social_result_delay').value||2),manual_approval:socialField('social_manual_approval').checked};
 const status=socialField('socialPublishingStatus');status.textContent='Saving…';
 try{const r=await fetch('/api/social-publishing/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();
  if(!r.ok||!d.ok)throw new Error(d.error||'Save failed');status.textContent='Saved · publishing adapters are not active yet';toast('Publishing preferences saved');
 }catch(e){status.textContent=e.message||'Save failed';}
}
async function copyPublicSignal(s){
 const base=String(s.symbol||'').toUpperCase().replace('/','').replace(':USDT','').replace(/USDT$/,'');
 const selectedStyle=(typeof style!=='undefined'&&style!=='all')?String(style).toLowerCase():'';
 const styleName=String(s.trade_style||selectedStyle||(String(s.entry_timeframe||'15m').toLowerCase()==='5m'?'scalp':String(s.entry_timeframe||'15m').toLowerCase()==='1h'?'swing':'day')).toLowerCase();
 const styleMap={scalp:'SCALP',day:'DAY TRADE',swing:'SWING',hybrid:'HYBRID'};
 const styleLabel=selectedStyle?(styleMap[selectedStyle]||selectedStyle.toUpperCase()):((s.styles||[]).length?(s.styles||[]).map(x=>styleMap[String(x).toLowerCase()]||String(x).toUpperCase()).join(' / '):(styleMap[styleName]||styleName.toUpperCase()));
 const tf=s.entry_timeframe||({scalp:'5m',day:'15m',swing:'1h',hybrid:'15m'}[styleName]||'15m');
 const price=v=>v==null||v===''?'—':fmtSymbolPrice(s.symbol,v,s.price_precision);
 const low=s.entry_zone_low??(s.entry_zone&&s.entry_zone.low)??s.entry,high=s.entry_zone_high??(s.entry_zone&&s.entry_zone.high)??s.entry;
 const aliases={BTC:'Bitcoin',ETH:'Ethereum',BNB:'BNB',SOL:'Solana',XRP:'XRP',DOGE:'Dogecoin',ADA:'Cardano',LINK:'Chainlink',AVAX:'Avalanche',LTC:'Litecoin',TRX:'TRON',TON:'Toncoin',SUI:'Sui'};
 const coin=aliases[base]||base,side=String(s.side||'').toUpperCase();
 // Keep the coin mention useful and avoid redundant generic hashtags.
 // Binance Square can resolve the $COIN token mention to its coin page.
 const tokenTag='$'+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  (side==='LONG'?'🟢 LONG':'🔴 SHORT')+' — '+coin+' ('+base+'/USDT) · '+tokenTag,
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.'
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  tokenTag+' '+coin+' / '+base+'USDT · '+(side==='LONG'?'🟢 LONG':'🔴 SHORT'),
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.',
  '',
  hashtags
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  (side==='LONG'?'🟢 LONG':'🔴 SHORT')+' — '+coin+' ('+base+'/USDT) · '+tokenTag,
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.'
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  tokenTag+' '+coin+' / '+base+'USDT · '+(side==='LONG'?'🟢 LONG':'🔴 SHORT'),
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.',
  '',
  hashtags
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  (side==='LONG'?'🟢 LONG':'🔴 SHORT')+' — '+coin+' ('+base+'/USDT) · '+tokenTag,
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.'
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  tokenTag+' '+coin+' / '+base+'USDT · '+(side==='LONG'?'🟢 LONG':'🔴 SHORT'),
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.',
  '',
  hashtags
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  (side==='LONG'?'🟢 LONG':'🔴 SHORT')+' — '+coin+' ('+base+'/USDT) · '+tokenTag,
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.'
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)+base;
 const proof=[];
 const htf=String(s.htf_bias||s.bias_1d||s.bias_4h||'').trim();
 if(htf)proof.push('HTF: '+htf.toUpperCase());
 const structure=s.v5_structure||s.market_structure||{};
 const structureLabel=structure.bias||structure.structure||'';
 if(structureLabel)proof.push('Structure: '+String(structureLabel).toUpperCase());
 if(structure.bullish_bos||structure.bearish_bos)proof.push('BOS: '+(structure.bullish_bos?'Bullish':'Bearish'));
 const adx=Number(s.adx??s.signal_adx),rsi=Number(s.rsi??s.signal_rsi);
 if(Number.isFinite(adx)&&adx>0)proof.push('ADX: '+adx.toFixed(1));
 if(Number.isFinite(rsi)&&rsi>0)proof.push('RSI: '+rsi.toFixed(1));
 if(s.signal_score!=null||s.score!=null)proof.push('Signal Score: '+(s.signal_score??s.score));
 const plan=styleName==='scalp'?'Wait for a clear entry trigger, keep risk tight and consider securing partial profit at TP1.':styleName==='swing'?'Avoid chasing price; respect the stop level and manage the position as price approaches each target.':'Wait for entry confirmation, manage risk tightly and consider securing partial profit at TP1.';
 const out=[
  tokenTag+' '+coin+' / '+base+'USDT · '+(side==='LONG'?'🟢 LONG':'🔴 SHORT'),
  '📊 '+styleLabel+' · Entry TF '+String(tf).toUpperCase(),
  '',
  'Entry Zone: '+price(low)+(Number(high)!==Number(low)?' – '+price(high):''),
  'Stop Loss: '+price(s.stop_loss),
  'Take Profit 1: '+price(s.tp1),
  'Take Profit 2: '+price(s.tp2),
  'Risk : Reward: TP1 '+(s.rr==null?'—':'1:'+s.rr)+' | TP2 '+(s.rr2==null?'—':'1:'+s.rr2),
  ...(proof.length?['','🔎 ANALYSIS: '+proof.join(' · ')]:[]),
  '',
  '💡 '+plan,
  '⚠️ Educational setup, not a guaranteed outcome. Manage risk independently.',
  '',
  hashtags
 ].join('\\n');
 try{let copied=false;if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}if(!copied)throw new Error('Clipboard unavailable');toast('Signal levels copied');}catch(e){toast('Copy failed — allow clipboard access and try again');}
}
function cardHTML(s){
  const L=s.side==='LONG';const mp=s.market_price??s.entry;const lev=s.max_leverage;const cid='ch_'+s.symbol+'_'+(s.style||'day');
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score · '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' · ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure · ${s.v5_structure.bias||'neutral'} · BOS ${s.v5_structure.bullish_bos?'↑':s.v5_structure.bearish_bos?'↓':'—'} · Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'—'} · Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${s.side}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'—':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} · ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')} · Entry ${s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||['day'])[0]).toLowerCase()]||'15m')} · ADX <b style="color:${Number(s.adx)>=25?'var(--gn)':Number(s.adx)>=20?'var(--gd)':'var(--rd)'}">${s.adx??'—'}</b> <b title="ADX strength slope" style="color:${s.adx_direction==='UP'?'var(--gn)':s.adx_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.adx_direction==='UP'?'↑':s.adx_direction==='DOWN'?'↓':'→'}</b> · RSI <b style="color:${Number(s.rsi)>=55&&Number(s.rsi)<70?'var(--gn)':((Number(s.rsi)<=45&&Number(s.rsi)>30)||Number(s.rsi)>=70||Number(s.rsi)<=30)?'var(--rd)':'var(--gd)'}">${s.rsi??'—'}</b> <b title="RSI momentum slope" style="color:${s.rsi_direction==='UP'?'var(--gn)':s.rsi_direction==='DOWN'?'var(--rd)':'var(--gd)'}">${s.rsi_direction==='UP'?'↑':s.rsi_direction==='DOWN'?'↓':'→'}</b></div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'—')}</strong></div>
      <div><em>SL %</em><strong>${s.risk_pct==null?'—':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1 %</em><strong>${s.tp1_pct==null?'—':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2 %</em><strong>${s.tp2_pct==null?'—':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' · ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
async function loadSignals(){
  try{
    const d=await(await fetch('/api/signals?style='+style)).json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    status.textContent=d.scanning?'Scanning…':(d.error?'⚠️ '+d.error:`${d.count||0} signals · ${d.scanned_count||0} pairs · ${d.last_updated||''}${autoScan?' · auto':''}`);
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual) return; // keep manual analysis visible
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';return;}
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){beep(2);const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));}
    lastSig=h;
    list.innerHTML=d.signals.map(cardHTML).join('');
    refreshSignalMarketStructures(d.signals);
  }catch(e){status.textContent='Load failed';}
}
function runScan(){pinManual=false;toast('Scan started');fetch('/scan?top=26').then(()=>setTimeout(loadSignals,3000));}
async function analyzeManual(){
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'—'} · max ${d.max_leverage||'—'}x</div><div class="sub">ADX ${ind.adx??'—'} · RSI ${ind.rsi??'—'}</div><div class="sub">15M ${tr['15m']||'—'} · 1H ${tr['1h']||'—'} · 4H ${tr['4h']||'—'} · 1D ${tr['1d']||'—'} · HTF ${d.bias_1d||'—'}/${d.bias_4h||'—'}</div><div class="empty">${d.message||'NO TRADE — wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  for(const s of (signals||[]).slice(0,3)){
    const cid='ch_'+s.symbol+'_'+(s.style||'day');
    const target=document.getElementById('ms_'+cid);
    if(!target)continue;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)continue;
      const data=await response.json();
      if(data.ok&&data.market_structure)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  }
}
function openSignalTrade(symbol,side){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|'+String(side)];
  if(!signal){toast('Signal details expired. Refresh signals and try again.',5000);return;}
  openModal(signal);
}
function openModal(s){
  window._selectedSignal=s;
  window._selectedTradeStrategy=(style!=='all'?style:((s.styles||[]).find(x=>['scalp','day','swing'].includes(x))||'day'));
  mTitle.textContent=s.symbol;
  m_symbol.value=s.symbol; m_side.value=s.side; m_mm.value='CROSS'; m_order_type.value='MARKET';
  m_entry.value=s.market_price||s.entry; m_mkt.value=s.market_price||s.entry;
  m_sl.value=s.stop_loss; m_tp1.value=s.tp1; m_tp2.value=s.tp2||'';
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_profit_activation.value='0.8';m_profit_callback.value='0.5';
  m_lev.value=20; m_lev.removeAttribute('max'); m_use_max_leverage.checked=false; m_mode.value='amount'; m_amount.value=''; m_margin.value=''; m_qty.value=''; m_scale.value=''; m_scale_n.value=''; toggleOrderType(); syncSizeMode();
  modalBg.style.display='flex'; updateOrderPreview();
}
function closeModal(){modalBg.style.display='none';window._dcaParentTradeId=null;}
async function refreshModalMarket(){if(modalBg.style.display!=='flex'||!m_symbol.value)return;try{const d=await(await fetch('/api/market-price/'+encodeURIComponent(m_symbol.value))).json();if(d.price>0){m_mkt.value=d.price;if(m_order_type.value==='MARKET')m_entry.value=d.price;updateOrderPreview();}}catch(e){}}
async function submitTrade(){
  const submitBtn=document.querySelector('#modalBg .btns .btn.good');
  if(!submitBtn){toast('Open Trade button not found. Refresh the page and try again.',5000);return;}
  if(submitBtn.disabled)return;
  const mode=m_mode.value,typ=actualOrderType();
  let px=typ==='MARKET'?(+m_mkt.value||+m_entry.value):(+m_entry.value);
  const rangeLow=+m_scale_low.value||0,rangeHigh=+m_scale_high.value||0;
  if(m_scale.value&&rangeLow>0&&rangeHigh>rangeLow)px=(rangeLow+rangeHigh)/2;
  const size=mode==='amount'?+m_amount.value:mode==='margin'?+m_margin.value:mode==='qty'?+m_qty.value:+m_risk.value;
  if(!(px>0)){toast('Live market / limit price is not available');return;}
  if(!(size>0)){toast('Enter a valid order amount');return;}
  if(!(+m_sl.value>0)){toast('Enter a valid Stop Loss');return;}
  if(!(+m_tp1.value>0)){toast('Enter a valid TP1');return;}
  const adv=document.getElementById('addAdvanced').open,offset=adv?(+m_limit_offset.value||0):0;
  if(offset>0&&typ!=='LIMIT'){toast('Choose Limit order to use Limit Entry Offset');return;}
  if(offset>0&&m_scale.value){toast('Limit offset cannot be combined with scaled entry');return;}
  const signalMeta=window._selectedSignal||{};
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:+m_scalp_tp.value||0.5,scalp_sl_pct:+m_scalp_sl.value||1,dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2–100)');return;}
  if(body.scale_mode&&(!(rangeLow>0&&rangeHigh>rangeLow))){toast('Set a valid Lower Range and Upper Range');return;}
  if(body.scale_mode&&((m_side.value==='LONG'&&rangeHigh>=(+m_mkt.value||0))||(m_side.value==='SHORT'&&rangeLow<=(+m_mkt.value||0)))){toast('LONG range must be below market; SHORT range must be above market');return;}
  if(body.scale_mode&&body.scale_orders>=2&&!confirm('Place '+body.scale_orders+' separate pending orders?'))return;
  const dcaParent=window._dcaParentTradeId||null;
  if(dcaParent&&mode==='risk'){toast('For exchange-safe DCA, choose Position Value, Margin or Quantity sizing.');return;}
  const requestBody=dcaParent?{
    price:px,
    amount_usd:mode==='amount'?+m_amount.value:null,
    margin_usd:mode==='margin'?+m_margin.value:null,
    quantity:mode==='qty'?+m_qty.value:null
  }:body;
  submitBtn.disabled=true;submitBtn.textContent='Placing…';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued · syncing':(dcaParent?'DCA added':(d.pending?'Limit order placed':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?' DCA added':' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');void loadTrades();void loadSignals();}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed · HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' — ');toast(message,8000);}
  }catch(e){console.error('submitTrade',e);toast('Order request failed: '+(e.message||'network error'),5000);}
  finally{submitBtn.disabled=false;submitBtn.textContent='Open Trade';}
}
function tradeNodeKey(node){
  if(!node||node.nodeType!==1)return null;
  return node.id||node.getAttribute('data-trade-id')||node.getAttribute('data-key')||null;
}
function patchTradeNode(current,fresh){
  if(current.nodeType!==fresh.nodeType)return fresh.cloneNode(true);
  if(current.nodeType===3||current.nodeType===8){
    if(current.nodeValue!==fresh.nodeValue)current.nodeValue=fresh.nodeValue;
    return current;
  }
  if(current.nodeType!==1)return current;
  if(current.tagName!==fresh.tagName)return fresh.cloneNode(true);
  for(const attr of [...current.attributes])if(!fresh.hasAttribute(attr.name))current.removeAttribute(attr.name);
  for(const attr of [...fresh.attributes])if(current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
  const oldChildren=[...current.childNodes],used=new Set();
  let cursor=current.firstChild;
  for(const freshChild of [...fresh.childNodes]){
    const key=tradeNodeKey(freshChild);
    let match=null;
    if(key)match=oldChildren.find(node=>!used.has(node)&&tradeNodeKey(node)===key)||null;
    if(!match&&cursor&&!used.has(cursor)&&cursor.nodeType===freshChild.nodeType&&(cursor.nodeType!==1||cursor.tagName===freshChild.tagName))match=cursor;
    if(!match)match=oldChildren.find(node=>!used.has(node)&&node.nodeType===freshChild.nodeType&&(node.nodeType!==1||node.tagName===freshChild.tagName))||null;
    if(match){
      used.add(match);
      const patched=patchTradeNode(match,freshChild);
      if(patched!==match)current.replaceChild(patched,match);
      if(patched!==cursor)current.insertBefore(patched,cursor);
      cursor=patched.nextSibling;
    }else{
      const added=freshChild.cloneNode(true);
      current.insertBefore(added,cursor);
      cursor=added.nextSibling;
    }
  }
  for(const child of oldChildren)if(!used.has(child)&&child.parentNode===current)current.removeChild(child);
  return current;
}
function patchTradeList(html){
  const anchor=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>{
    const r=node.getBoundingClientRect();return r.bottom>0&&r.top<window.innerHeight;
  });
  const anchorId=anchor&&anchor.getAttribute('data-trade-id');
  const anchorTop=anchor?anchor.getBoundingClientRect().top:null;
  const holder=tradeList.cloneNode(false);
  holder.innerHTML=html;
  patchTradeNode(tradeList,holder);
  if(anchorId&&anchorTop!==null){
    const next=[...tradeList.querySelectorAll('[data-trade-id]')].find(node=>node.getAttribute('data-trade-id')===anchorId);
    if(next){const delta=next.getBoundingClientRect().top-anchorTop;if(Math.abs(delta)>0.5)window.scrollBy(0,delta);}
  }
}
async function loadTrades(){
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    const pendingExpanded=document.getElementById('pendingOrdersDetails')?.open||false;
    const openExpanded=document.getElementById('openTradesDetails')?.open??true;
    const closedExpanded=document.getElementById('closedTradesDetails')?.open??false;
    const response=await fetch('/api/trades',{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account);
    renderStats(d.stats,tradeStats);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
    // Do not replace interactive controls while the user is selecting text.
    const selection=window.getSelection();
    if(selection&&!selection.isCollapsed)return;
  const chartIsOpen=!!document.querySelector('#tradeList .chartbox[style*="display: block"]');
  const manageIsOpen=document.getElementById('manageBg')?.style.display==='flex';
  if(chartIsOpen||manageIsOpen)return;
  const open=(d.trades||[]).filter(t=>t.status==='OPEN');
  const pending=(d.trades||[]).filter(t=>t.status==='PENDING');
  const rejected=(d.trades||[]).filter(t=>t.status==='REJECTED');
  const closed=(d.trades||[]).filter(t=>t.status==='CLOSED');
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+') <button class="btn bad" style="float:right" onclick="cancelAllPending(event)">Cancel All</button></summary>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} · ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} · ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} · Value $ ${fmt(t.notional)} · Qty ${t.qty} · ${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>Placing…</button>':'<button class="btn dim" onclick="cancelPending(\''+t.id+'\')">Cancel</button>'}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details class="trade-section"><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' · REJECTED · '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'—');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        <span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span><span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">⚠ '+t.analysis_alert+'</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit · callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'—':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt(t.notional||((t.current_price||t.entry)*(t.qty||0)))}</strong></div>
<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"—"}</strong></div>
        <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div>
        <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div>
                <div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${t.qty}</strong></div>
        <div><em>${t.exchange_executions?'Reference Risk':'Trade Amount'}</em><strong>${fmt(t.exchange_executions?t.risk_usd:(t.notional||((Number(t.entry)||0)*(Number(t.qty)||0))))}</strong></div>
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"—":fmt(t.liquidation_distance_pct)+"%"}</strong></div>

        <div><em>Trail</em><strong>${trail}${t.trailing_active?" · ACTIVE":""}</strong></div>
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'—'}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      <div class="actions">
        <button class="btn good" onclick="addDcaTrade('${t.id}')">Add Trade / DCA</button>
        <button class="btn bad" onclick="closeTrade('${t.id}')">Close</button>
        ${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}
        ${'<button class="btn dim" onclick="trailPrompt(\''+t.id+'\','+(t.callback_rate||t.trailing_pct||0)+','+(t.trailing_activation_price||0)+')">Trailing Stop</button>'}
        <button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        <button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnl=Number(t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0))))||0,exit=Number(t.close_price)||Number(t.current_price)||0;
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'—';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'—';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> <span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span> <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'—':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} · ${t.hit==="EXCHANGE_POSITION_CLOSED"?"Exchange Position Closed":(t.hit||"Closed").replace(/_/g," ")}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnl>=0?'+':''}${fmt(pnl)}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'—'}</strong></div><div><em>Quantity</em><strong>${fmt(t.qty)}</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} · ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} · ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'—'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' · '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'—')+'%':'—'}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
  }).join('');h+='</details>';}
  patchTradeList(h||'<div class="empty">No trades</div>');
  for(const oldNode of openCharts){const fresh=document.getElementById(oldNode.id);if(fresh)fresh.replaceWith(oldNode);}
  }catch(e){console.error('loadTrades',e);}finally{clearTimeout(timeout);window._loadingTrades=false;}
}

function addDcaTrade(id){
  const t=(window._tradeCache||{})[String(id)];
  if(!t||t.status!=='OPEN'){toast('Running trade details are unavailable');return;}
  const market=Number(t.current_price)||Number(t.entry)||0;
  const signal={
    symbol:t.symbol,side:t.side,market_price:market,entry:market,
    stop_loss:t.stop_loss,tp1:t.tp1,tp2:t.tp2||null,
    adx_direction:t.signal_adx_direction||"FLAT",rsi_direction:t.signal_rsi_direction||"FLAT",
    max_leverage:Number(t.max_leverage)||Number(t.leverage)||20,
    styles:[t.trade_style||'day'],adx:t.signal_adx,rsi:t.signal_rsi,
    timeframe_trends:t.timeframe_trends||{},bias_1d:t.bias_1d,bias_4h:t.bias_4h
  };
  window._dcaParentTradeId=String(id);
  openModal(signal);
  mTitle.textContent='Add Trade / DCA · '+t.symbol;
  m_mm.value=t.margin_mode||'CROSS';
  m_lev.value=Number(t.leverage)||20;
  m_lev.removeAttribute('max');
  m_use_max_leverage.checked=!!t.use_max_leverage;
  m_sl.value=t.stop_loss||'';
  m_tp1.value=t.tp1||'';
  m_tp2.value=t.tp2||'';
  m_mode.value='amount';m_amount.value='';m_margin.value='';m_qty.value='';
  m_order_type.value='MARKET';toggleOrderType();syncSizeMode();
  updateOrderPreview();
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';shareBg.style.display='flex';drawShareCard(t);}
function changeShareTemplate(){localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);if(window._sharingTrade)drawShareCard(window._sharingTrade);}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#21d6a0',red='#ff5d70',gold='#d7b56d',lev=Number(t.leverage)||1;
 const qty=Number(t.qty)||0,notional=Number(t.notional)||(Number(t.entry)||0)*qty,margin=Number(t.margin)||(notional/lev),pnlPct=margin>0?pnl/margin*100:0;
 const bg=ctx.createLinearGradient(0,0,w,h);bg.addColorStop(0,'#101a2b');bg.addColorStop(.52,'#0a1220');bg.addColorStop(1,'#070b13');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 function rr(x,y,ww,hh,r,fill,stroke,lw=1){ctx.beginPath();ctx.roundRect(x,y,ww,hh,r);ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=lw;ctx.stroke();}}
 function txt(v,x,y,z,col,weight='600',align='left'){ctx.fillStyle=col;ctx.font=weight+' '+z+'px Inter,Arial,sans-serif';ctx.textAlign=align;ctx.fillText(String(v),x,y);ctx.textAlign='left';}
 rr(24,24,w-48,h-48,30,'#0b1322','#34445c',2);
 const accent=ctx.createLinearGradient(64,0,836,0);accent.addColorStop(0,gold);accent.addColorStop(.5,'#4a7890');accent.addColorStop(1,'#1dd6a0');rr(64,54,772,5,3,accent);
 txt('DAILY SIGNAL',68,105,29,'#f4f7fb','800');txt('TRADE PERFORMANCE',68,134,15,'#91a2ba','600');txt('LIVE TRADE CARD',832,103,14,gold,'700','right');
 rr(64,166,772,112,20,'#121f32','#2a3b53');
 const side=String(t.side||'').toUpperCase(),sideColor=side==='LONG'?green:red;
 txt(t.symbol||'—',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' · '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'—';txt('Opened '+stamp+(closed&&t.closed_at?' · Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAABJRU5ErkJggg==';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 window._shareCardReady=Promise.all([addQr(binanceQr,260,'BINANCE FUTURES','1010539895','#f0b90b'),addQr(bybitQr,640,'BYBIT','AJR5EMO','#f5f7fb')]);
}
function shareCardTimestamp(value){
 const d=value?new Date(value):new Date();
 if(!Number.isFinite(d.getTime()))return '—';
 const p=n=>String(n).padStart(2,'0');
 return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate())+' '+p(d.getHours())+':'+p(d.getMinutes())+':'+p(d.getSeconds());
}
function shareVenueLeverage(t,venue){
 const executions=t&&t.exchange_executions;
 if(executions&&Object.keys(executions).length){
  const ordered=[venue,...Object.keys(executions).filter(id=>id!==venue)];
  for(const id of ordered){
   const ex=executions[id];if(!ex)continue;
   const direct=Number(ex.leverage);if(Number.isFinite(direct)&&direct>0)return direct;
   const rows=(Array.isArray(ex.entry_orders)?ex.entry_orders:[ex]).concat(ex.add_orders||[]);
   for(const row of rows){const lev=Number(row&&row.leverage);if(Number.isFinite(lev)&&lev>0)return lev;}
  }
  return null;
 }
 return Number(t&&t.leverage)>0?Number(t.leverage):null;
}
function drawBinanceShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,green='#27c997',red='#f6465d',lev=shareVenueLeverage(t,'binance');
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=2242;c.height=3072;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,1121,1536);ctx.drawImage(bg,0,0,1121,1536);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(18,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const name='Win Ratio 100% VIP Trader';
   tx(name,202,140,43,'#fff','700',850);
   tx(shareCardTimestamp(closed?(t.closed_at||t.created_at):(t.created_at||Date.now())),202,274,29,'#e8e8e8','400');
   const sym=String(t.symbol||'BTCUSDT').replace('/','').replace(':USDT','').replace(':','');
   tx(sym+' Perpetual',68,510,61,'#fff','700',980);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',68,585,41,side==='LONG'?green:red,'500');
   tx('|',184,585,41,'#555','400');
   tx((lev||'—')+'x',230,585,41,'#ddd','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' USDT',68,760,88,positive?green:red,'700',900);
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   tx((pct>=0?'+':'')+fmt(pct)+'%',68,865,55,positive?green:red,'700');
   tx('Entry Price',68,1002,34,'#999','400');
   tx(closed?'Average Close Price':'Mark Price',550,1002,34,'#999','400');
    // Clean the template's erased sample-price residue without touching the price text.
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),68,1070,47,'#fff','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),550,1070,47,'#fff','500');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,1121,1536);resolve();};
  bg.src='/share_assets/binance_template.webp';
 });
}
function drawBybitShareCard(t){
 const c=shareCanvas,ctx=c.getContext('2d'),closed=t.status==='CLOSED';
 const pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
 const positive=pnl>=0,lev=shareVenueLeverage(t,'bybit'),green='#00c27a',red='#ff3855';
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   c.width=1174;c.height=1696;ctx.scale(2,2);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.clearRect(0,0,587,848);ctx.drawImage(bg,0,0,587,848);
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(15,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   tx('Win Ratio 100% VIP Trader',80,126,20,'#fff','700',465);
   const sym=String(t.symbol||'—').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'—')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
   tx(closed?'Realized P&L(USDT)':'Unrealized P&L(USDT)',37,282,21,'#85858b','500');
   tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl)),37,357,63,positive?green:red,'700',330);
   tx('Entry Price',37,430,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),37,464,29,'#fff','600');
   tx(closed?'Exit Price':'Mark Price',37,505,21,'#85858b','500');
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),37,540,29,'#fff','600');
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#171719';ctx.fillRect(0,0,587,848);resolve();};
  bg.src='/share_assets/bybit_template.webp';
 });
}
function shareFileName(){const t=window._sharingTrade||{};return (t.symbol||'trade')+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' · '+(closed?'Closed':'Running')+' · Entry '+fmtPrice(t.entry)+' · '+(closed?'Close ':'Mark ')+fmtPrice(exit)+' · PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' · Exchange estimate':' · Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast('Closed');speak('Trade closed');setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
async function applySuggestedTrail(id,activationPct,callbackPct){const t=(window._tradeCache||{})[String(id)]||{};const entry=Number(t.entry)||0;if(!(entry>0))return;const act=entry*(String(t.side).toUpperCase()==='LONG'?1+activationPct/100:1-activationPct/100);try{const r=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({callback_rate:callbackPct,trailing_activation_price:act,profit_lock_enabled:true,profit_activation_pct:activationPct,profit_callback_pct:callbackPct})}),d=await r.json();if(r.ok&&d.ok){toast('Suggested trailing protection applied');loadTrades();}else toast(d.error||'Could not apply trailing');}catch(e){toast('Could not apply trailing');}}
function suggestedCallbackRate(t){
 const existing=Number(t&&(t.callback_rate||t.trailing_pct));
 if(Number.isFinite(existing)&&existing>0)return Math.max(0.1,Math.min(5,existing));
 const suggested=Number(t&&t.trailing_recommendation&&t.trailing_recommendation.callback_pct);
 if(Number.isFinite(suggested)&&suggested>0)return Math.max(0.1,Math.min(5,suggested));
 const atr=Number(t&&t.management_atr),reference=Number(t&&(t.current_price||t.entry));
 if(Number.isFinite(atr)&&atr>0&&Number.isFinite(reference)&&reference>0)return Math.max(0.1,Math.min(5,Number((atr/reference*125).toFixed(2))));
 const style=String(t&&t.trade_style||'day').toLowerCase();
 return style==='scalp'?0.3:style==='swing'?0.8:0.5;
}
function trailPrompt(id,cur,activation){
 const t=(window._tradeCache||{})[String(id)]||{};
 manageTradeId.value=id;manageTitle.textContent='Trailing Stop';manageLevelsFields.style.display='none';manageTrailFields.style.display='block';
 manageTrailActivation.value=activation||'';
 const rate=Number(cur)>0?Math.max(0.1,Math.min(5,Number(cur))):suggestedCallbackRate(t);
 manageTrailRate.value=rate.toFixed(2);
 const hint=document.getElementById('manageTrailSuggestion');
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' · ATR-based':' · analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1–5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
async function editLevels(id,sl,tp1,tp2){
 const t=(window._tradeCache||{})[String(id)]||{};manageTradeId.value=id;manageTitle.textContent='Stop Loss / Take Profit';
 manageTrailFields.style.display='none';manageLevelsFields.style.display='block';window._manageEntry=Number(t.entry)||0;window._manageSide=String(t.side||'LONG').toUpperCase();
 manageSL.value=sl;manageTP1.value=tp1;manageTP2.value=tp2||'';syncLevelPct('sl','price');syncLevelPct('tp','price');syncLevelPct('tp2','price');
 window._manageOriginalLevels={sl:Number(sl),tp1:Number(tp1),tp2:Number(tp2)||0};updateLevelEstimates();manageBg.style.display='flex';
}
function updateLevelEstimates(){
 const t=(window._tradeCache||{})[String(manageTradeId.value)]||{};
 const entry=Number(window._manageEntry)||Number(t.entry)||0,qty=Number(t.qty)||0,side=String(window._manageSide||t.side||'LONG').toUpperCase();
 const estimate=(price)=>{const p=Number(price);if(!(entry>0&&qty>0&&Number.isFinite(p)&&p>0))return null;return (p-entry)*qty*(side==='LONG'?1:-1);};
 [['manageSLUSDT',manageSL.value,'sl'],['manageTP1USDT',manageTP1.value,'tp'],['manageTP2USDT',manageTP2.value,'tp']].forEach(([id,price,kind])=>{
  const el=document.getElementById(id);if(!el)return;const pnl=estimate(price);
  el.textContent=pnl===null?'—':(pnl>=0?'+':'−')+'$'+fmt(Math.abs(pnl))+' USDT';
  el.style.color=pnl===null?'var(--mut)':kind==='sl'?'var(--rd)':(pnl>=0?'var(--gn)':'var(--rd)');
 });
}
function syncLevelPct(kind,source){
 const isSL=kind==='sl',isTP2=kind==='tp2',priceEl=isSL?manageSL:(isTP2?manageTP2:manageTP1),pctEl=isSL?manageSLPct:(isTP2?manageTP2Pct:manageTP1Pct),entry=Number(window._manageEntry)||0,side=window._manageSide||'LONG';
 if(entry>0){
  if(source==='price'){const p=Number(priceEl.value);if(p>0){const pct=side==='LONG'?(isSL?(entry-p)/entry*100:(p-entry)/entry*100):(isSL?(p-entry)/entry*100:(entry-p)/entry*100);pctEl.value=Number.isFinite(pct)?Math.max(0,pct).toFixed(3):'';}}
  else{const pct=Number(pctEl.value);if(pct>=0){const f=pct/100,p=side==='LONG'?(isSL?entry*(1-f):entry*(1+f)):(isSL?entry*(1+f):entry*(1-f));priceEl.value=p>0?Number(p.toPrecision(10)):'';}}
 }
 updateLevelEstimates();
}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset,{cache:'no-store'}),d=await r.json();
  let advancedDataChanged=false;
  if(d.data){
   const cache=window._moversAdvancedData||(window._moversAdvancedData={});
   for(const [symbol,analysis] of Object.entries(d.data)){
    if(JSON.stringify(cache[symbol])!==JSON.stringify(analysis)){
     cache[symbol]=analysis;advancedDataChanged=true;
    }
   }
  }
  if(status){
   if(d.rate_limited)status.textContent='Binance rate limit · retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':'Top 20 Gainers + Top 20 Losers')+' · '+(d.ready||0)+' / '+(d.requested||0)+' ready · '+(d.coverage||0)+' cached'+(d.loading?' · processing in small batches':' · complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,5000);
  else if(d.rate_limited)setTimeout(pollMoversAdvanced,Math.max(15000,(d.retry_after_seconds||60)*1000));
  else window._moversAdvancedRunning=false;
 }catch(e){
  window._moversAdvancedRunning=false;
  if(status)status.textContent='Advanced data unavailable: '+(e.message||'request failed');
 }
}
async function pollMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 await requestMoversAdvanced();
}
function toggleMoversAdvanced(all){
 const wantAll=!!all, same=window._moversAdvancedAll===wantAll;
 if(window._moversAdvanced&&same){
  window._moversAdvanced=false;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed','false');
  if(every)every.setAttribute('aria-pressed','false');
  loadMovers();
  return;
 }
 if(!window._moversAdvanced&&same&&(window._moversAdvancedRunning||Object.keys(window._moversAdvancedData||{}).length)){
  window._moversAdvanced=true;
  const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
  if(top)top.setAttribute('aria-pressed',String(!wantAll));
  if(every)every.setAttribute('aria-pressed',String(wantAll));
  loadMovers();
  if(!window._moversAdvancedRunning)requestMoversAdvanced();
  return;
 }
 startMoversAdvanced(wantAll);
}
async function startMoversAdvanced(all){
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Starting all Movers analysis in small batches…':'Starting Top 20 Gainers + Top 20 Losers analysis…';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '—';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return '—';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' – '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' · Target 1: '+mvPriceValue(a.plan_target_1)+' · Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }
function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' · '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scan…</div>';
 gainers.innerHTML=mk(m.gainers||[],true);losers.innerHTML=mk(m.losers||[],false);
 gainers.scrollLeft=gainScroll;losers.scrollLeft=lossScroll;
 const more=document.getElementById('moversLoadMoreBtn');if(more)more.style.display='none';
}

async function clearAllAccountData(){
  const password=prompt('Enter account password to clear all trade history and reset the paper account:');
  if(password===null)return;
  if(!confirm('Permanently delete all OPEN, PENDING and CLOSED paper trades and reset account balance?'))return;
  try{
    const response=await fetch('/api/account/data',{method:'DELETE',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
    const data=await response.json();
    if(!response.ok||!data.ok){toast(data.error||'Clear failed');return;}
    toast('All paper-trade data cleared');loadAccount();loadTrades();
  }catch(e){toast('Clear failed: '+(e.message||'network error'));}
}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' · ');alertBar.textContent='ALERT · '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(refreshAutoTradeExecutionInfo,20000);
loadSignals();
setInterval(()=>{if(!pinManual)loadSignals();},20000);
setInterval(checkAlerts,10000);
setInterval(refreshModalMarket,1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},8000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)
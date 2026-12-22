#!/usr/bin/env python3
"""Daily Signal by Tuhinfay ΓÇö auto-scan, SQLite, live trades"""

from fastapi import FastAPI, Query, BackgroundTasks, Request, UploadFile, File, Form
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, FileResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional, Dict, Any, List
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field
import pandas as pd
import uvicorn, os, json, traceback, uuid, threading, time as time_mod, secrets, asyncio, re

# Load .env before importing scanner modules: scanner.__init__ eagerly imports
# SignalEngine/config, so the normal exchange_manager loader below is too late.
_early_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
try:
    with open(_early_env_path, "r", encoding="utf-8") as _early_env_file:
        for _early_env_line in _early_env_file:
            _early_env_line = _early_env_line.strip()
            if not _early_env_line or _early_env_line.startswith("#") or "=" not in _early_env_line:
                continue
            _early_env_key, _early_env_value = _early_env_line.split("=", 1)
            _early_env_key = _early_env_key.strip()
            _early_env_value = _early_env_value.strip().strip('"').strip("'")
            if _early_env_key and _early_env_key not in os.environ:
                os.environ[_early_env_key] = _early_env_value
except OSError:
    pass

from scanner.binance_client import BinanceClient
from scanner.liquidation_feed import start_liquidation_feed, get_liquidation_summary
from scanner.multi_exchange_data import get_multi_exchange_context
from scanner.order_flow import get_order_flow_context, get_cvd_snapshot, run_order_flow_loop
from scanner.signal_engine import SignalEngine
from scanner.v5_analysis import apply_recent_market_context, qualify_v5_signal
from scanner.risk_sizing import calculate_position_size
from scanner.forward_validation import evaluate_forward_trades
from scanner.indicators import add_indicators, get_latest, get_prev
from scanner.trade_management import adaptive_stop_candidate
from scanner.movers_analysis import analyze_daily_history, select_mover_page
from scanner import db
from scanner import signal_analytics
from scanner import exchange_manager
from scanner import execution_manager
from scanner import social_publishing
from scanner import broadcast as broadcast_manager
from scanner.us_stocks import scan_us_stocks, provider_status as us_stock_provider_status
from scanner.spot_market import scan_spot_signals
from scanner.spot_trading import create_paper_position, mark_paper_positions, normalize_spot_symbol, close_paper_position
exchange_manager.load_local_env()  # Load local credentials before APP_USERNAME / APP_PASSWORD are read.
import config

app = FastAPI(title="Daily Signal by Tuhinfay", version="4.0.0")

BINANCE_SHARE_CARD_ASSETS = {
    'binance_1': '1797007080626-6558c33f08584e62aff9f490acb2390c.png',
    'binance_2': '1797007279525-b34e9b5c94a246e29e3a760a4b4fd7a0.png',
}

@app.get('/share_assets/cleaned/{template_id}.jpg')
async def cleaned_share_asset(template_id: str):
    if template_id not in BINANCE_SHARE_CARD_ASSETS:
        return JSONResponse({'error': 'Not found'}, status_code=404)
    try:
        content = social_publishing.get_clean_binance_template_bytes(template_id)
        media_type = 'image/png' if content.startswith(b'\x89PNG\r\n\x1a\n') else 'image/jpeg'
        return Response(content=content, media_type=media_type,
                        headers={'Cache-Control': 'no-store, max-age=0, must-revalidate'})
    except Exception as exc:
        return JSONResponse({'error': str(exc)[:160]}, status_code=404)


@app.get('/share_assets/{filename}')
async def share_asset(filename: str):
    allowed = set(BINANCE_SHARE_CARD_ASSETS.values()) | {'bybit_template.webp'}
    if filename not in allowed:
        return JSONResponse({'error': 'Not found'}, status_code=404)
    path = os.path.join(os.path.dirname(__file__), 'share_assets', filename)
    if not os.path.isfile(path):
        return JSONResponse({'error': 'Not found'}, status_code=404)
    with open(path, 'rb') as asset_file:
        signature = asset_file.read(12)
    if signature.startswith(b'\x89PNG\r\n\x1a\n'):
        media_type = 'image/png'
    elif signature.startswith(b'RIFF') and signature[8:12] == b'WEBP':
        media_type = 'image/webp'
    else:
        media_type = 'image/jpeg' if filename.lower().endswith(('.jpg', '.jpeg')) else 'image/webp'
    return FileResponse(path, media_type=media_type, headers={'Cache-Control': 'public, max-age=86400'})

# Conservative price-move buffer for a post-TP1 stop; actual costs vary by venue and account tier.
TP1_PROFIT_LOCK_BUFFER_PCT = 0.25
TP1_CLOSE_PCT = 40.0
TP2_REMAINING_CLOSE_PCT = 50.0  # 50% of the remaining 60% = 30% of the original position.

# Per-trade execution locks prevent overlapping manual and automatic order actions.
_exchange_action_locks_guard = threading.Lock()
_exchange_action_locks = {}


def _exchange_action_lock(trade):
    key = str((trade or {}).get("id") or id(trade))
    with _exchange_action_locks_guard:
        return _exchange_action_locks.setdefault(key, threading.Lock())

# Cross-origin access is disabled unless an operator explicitly allowlists trusted
# dashboard origins. Same-origin browser requests do not require CORS.
_ALLOWED_ORIGINS = [x.strip().rstrip("/") for x in os.environ.get("APP_ALLOWED_ORIGINS", "").split(",") if x.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_ALLOWED_ORIGINS,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Requested-With"],
    allow_credentials=True,
    max_age=600,
)

# Backend-only password authentication with an HttpOnly session cookie.
# Keep the requested temporary default password; configure a strong APP_PASSWORD
# before exposing this dashboard publicly.
import hmac, hashlib
_APP_PASSWORD = os.environ.get("APP_PASSWORD", "4980")
_APP_USERNAME = os.environ.get("APP_USERNAME", "admin")
_SESSION_COOKIE = "daily_signal_session"
_SESSION_TTL = 12 * 60 * 60
_session_secret = os.environ.get("APP_SESSION_SECRET", "").strip().encode("utf-8")
# A process-random fallback prevents predictable session forgery when no secret is
# configured. Sessions are intentionally invalidated on process restart in that case.
_SESSION_SIGNING_KEY = hashlib.sha256(_session_secret).digest() if _session_secret else secrets.token_bytes(32)
_LOGIN_FAILURE_LIMIT = 5
_LOGIN_WINDOW_SECONDS = 15 * 60
_LOGIN_LOCK_SECONDS = 15 * 60
_LOGIN_ATTEMPTS = {}
_LOGIN_ATTEMPTS_LOCK = threading.Lock()

@app.middleware("http")
async def add_security_headers(request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    return response

def _login_client_key(request):
    # Do not trust arbitrary X-Forwarded-For values supplied by clients.
    return str(getattr(getattr(request, "client", None), "host", None) or "unknown")[:96]

def _login_lock_remaining(client_key):
    now = time_mod.monotonic()
    with _LOGIN_ATTEMPTS_LOCK:
        state = _LOGIN_ATTEMPTS.get(client_key)
        if not state:
            return 0
        blocked_until = float(state.get("blocked_until") or 0)
        if blocked_until > now:
            return max(1, int(blocked_until - now + 0.999))
        if blocked_until:
            # Start a fresh attempt window after the lockout expires.
            _LOGIN_ATTEMPTS.pop(client_key, None)
            return 0
        if now - float(state.get("window_started") or now) >= _LOGIN_WINDOW_SECONDS:
            _LOGIN_ATTEMPTS.pop(client_key, None)
        return 0

def _record_login_failure(client_key):
    now = time_mod.monotonic()
    with _LOGIN_ATTEMPTS_LOCK:
        if len(_LOGIN_ATTEMPTS) > 4096:
            expired = [key for key, value in _LOGIN_ATTEMPTS.items()
                       if now - float(value.get("window_started") or now) >= _LOGIN_WINDOW_SECONDS
                       and float(value.get("blocked_until") or 0) <= now]
            for key in expired:
                _LOGIN_ATTEMPTS.pop(key, None)
        state = _LOGIN_ATTEMPTS.get(client_key)
        if not state or now - float(state.get("window_started") or now) >= _LOGIN_WINDOW_SECONDS:
            state = {"window_started": now, "failures": 0, "blocked_until": 0}
        state["failures"] = int(state.get("failures") or 0) + 1
        if state["failures"] >= _LOGIN_FAILURE_LIMIT:
            state["blocked_until"] = now + _LOGIN_LOCK_SECONDS
        _LOGIN_ATTEMPTS[client_key] = state
        return max(1, int(state["blocked_until"] - now + 0.999)) if state.get("blocked_until") else 0

LOGIN_PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Daily Signal ┬╖ Login</title><style>\n*{box-sizing:border-box}body{margin:0;min-height:100vh;display:grid;place-items:center;background:#060a12;color:#eef3ff;font:15px system-ui,sans-serif}.panel{width:min(360px,calc(100% - 40px));padding:28px;border:1px solid #25334a;border-radius:16px;background:#0c1322;box-shadow:0 18px 60px #0008}h1{font-size:21px;margin:0 0 8px}p{color:#93a4bf;margin:0 0 22px}.field{width:100%;padding:13px;margin:7px 0 14px;border:1px solid #34435d;border-radius:9px;background:#060a12;color:#fff;font-size:16px}.btn{width:100%;padding:13px;border:0;border-radius:9px;background:#0891b2;color:white;font-weight:800;font-size:15px}.err{color:#fb7185;min-height:20px;margin-top:12px}\n
/* Premium Social & Public Publishing workspace */
.social-publishing-panel{margin:16px 0 18px;border:1px solid rgba(76,190,210,.24);border-radius:18px;background:radial-gradient(ellipse at 5% 0%,rgba(29,125,151,.16),transparent 42%),linear-gradient(145deg,#111d2e 0%,#0b1423 72%);box-shadow:0 16px 38px rgba(0,0,0,.22);overflow:hidden}
.social-publishing-panel>summary{position:relative;display:flex;align-items:center;gap:12px;min-height:70px;padding:15px 16px;list-style:none;cursor:pointer;background:linear-gradient(100deg,rgba(26,55,76,.7),rgba(15,26,43,.35))}
.social-publishing-panel>summary::-webkit-details-marker{display:none}
.social-publishing-panel>summary:before{content:'Γåù';display:grid;place-items:center;flex:0 0 40px;width:40px;height:40px;border:1px solid rgba(72,211,202,.28);border-radius:13px;background:linear-gradient(145deg,rgba(32,177,173,.2),rgba(40,102,155,.2));color:#66e0d2;font-size:21px;font-weight:800}
.social-publishing-panel>summary b{display:block;color:#f0f6ff;font-size:15px;letter-spacing:.01em}
.social-publishing-panel>summary .hint{display:block;margin-top:4px;color:#92a8bf;font-size:10px;line-height:1.4}
.social-publishing-panel>summary:after{content:'Γîä';margin-left:auto;color:#83a6bd;font-size:21px;transition:transform .2s}
.social-publishing-panel[open]>summary{border-bottom:1px solid rgba(130,160,190,.14)}
.social-publishing-panel[open]>summary:after{transform:rotate(180deg)}
.social-publishing-body{padding:14px;display:grid;gap:12px}
.social-publishing-body>.exchange-warning{margin:0;padding:11px 13px;border-color:rgba(59,130,246,.22);background:rgba(30,64,104,.16);color:#a9bdd2;border-radius:12px}
.social-platform{position:relative;isolation:isolate;border:1px solid rgba(125,153,184,.19);border-radius:15px;padding:14px;display:grid;gap:11px;background:linear-gradient(145deg,rgba(24,39,60,.88),rgba(12,21,36,.94));box-shadow:inset 0 1px rgba(255,255,255,.025),0 8px 22px rgba(0,0,0,.12)}
.social-platform:before{content:'';position:absolute;z-index:-1;left:0;top:13px;bottom:13px;width:3px;border-radius:0 5px 5px 0;background:linear-gradient(#58d8c6,#3985c9)}
.social-platform-head{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:1px 0 10px 7px;border-bottom:1px solid rgba(140,165,190,.13)}
.social-platform-head>b{font-size:14px;letter-spacing:.01em;color:#edf5ff}
.social-platform-head label{display:flex;align-items:center;gap:7px;padding:6px 9px;border:1px solid rgba(148,163,184,.16);border-radius:20px;background:rgba(2,8,18,.28);font-size:10px;font-weight:750;color:#b8c8d9}
.social-publishing-body label{font-size:11px;color:#b8c8d9}
.social-publishing-body input:not([type=checkbox]),.social-publishing-body select{width:100%;min-height:39px;margin-top:5px;padding:9px 10px;border:1px solid #30435a;border-radius:9px;background:#091321;color:#edf5ff;font-size:11px;box-sizing:border-box}
.social-publishing-body input:focus,.social-publishing-body select:focus{outline:none;border-color:#45c9c1;box-shadow:0 0 0 3px rgba(69,201,193,.1)}
.social-publishing-body input[type=checkbox]{width:15px;height:15px;margin:0;accent-color:#38c6b7;vertical-align:middle}
.social-platform .row2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:0}
.social-platform .row2>label{display:flex;align-items:center;gap:7px;padding:9px 10px;border:1px solid rgba(125,153,184,.13);border-radius:9px;background:rgba(2,8,18,.2)}
.social-platform .row2>div{min-width:0}
.social-running{display:grid;gap:9px;padding:11px;border:1px solid rgba(56,189,173,.17);border-radius:11px;background:linear-gradient(130deg,rgba(15,89,86,.12),rgba(16,35,54,.2))}
.social-running>b{font-size:11px;color:#6bd9cb;letter-spacing:.035em}
.social-running>label:first-of-type{display:flex;align-items:center;gap:7px}
.social-running .row2{margin:0}
.social-publishing-body>.row2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:0}
.social-publishing-body>.row2>div{min-width:0}
.social-publishing-body>.row2>div>label{display:block}
.social-publishing-body>.row2>div input{width:100%}
.social-publishing-body>.row2>label{display:flex;align-items:center;gap:8px}
.social-publishing-body .hint{font-size:10px;line-height:1.5;color:#8ea5bd}
.social-publishing-body .actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;padding-top:3px}
.social-publishing-body .actions .btn{min-height:40px;padding:10px 16px;border-radius:11px;background:linear-gradient(120deg,#168f91,#2877b7);box-shadow:0 7px 18px rgba(19,128,151,.2);font-weight:800}
.social-credential-note{display:flex;gap:11px;align-items:flex-start;padding:13px;border:1px solid rgba(245,177,77,.22);border-radius:13px;background:linear-gradient(120deg,rgba(105,74,26,.16),rgba(33,36,46,.35))}
.social-credential-note>span{display:grid;place-items:center;flex:0 0 30px;height:30px;border-radius:9px;background:rgba(245,177,77,.12);color:#f3c477;font-size:16px;font-weight:900}
.social-credential-note b{display:block;margin-bottom:4px;color:#f1d29b;font-size:11px}
.social-credential-note small{display:block;color:#aebbd0;font-size:10px;line-height:1.55}
@media(max-width:520px){.social-publishing-body{padding:11px}.social-platform{padding:12px}.social-platform .row2,.social-publishing-body>.row2{grid-template-columns:1fr}.social-platform-head{align-items:center}.social-publishing-panel>summary{padding:13px}.social-publishing-panel>summary:before{flex-basis:36px;width:36px;height:36px}}
</style></head><body><form class="panel" id="login"><h1>Daily Signal</h1><p>Sign in to open your trading dashboard</p><label>Username<input class="field" name="username" value="admin" autocomplete="username" required></label><label>Password<input class="field" name="password" type="password" autocomplete="current-password" autofocus required></label><button class="btn" id="submit">Login</button><div class="err" id="error"></div></form><script>\ndocument.getElementById('login').addEventListener('submit',async e=>{e.preventDefault();const b=document.getElementById('submit'),err=document.getElementById('error');b.disabled=true;b.textContent='CheckingΓÇª';err.textContent='';try{const f=new FormData(e.target),r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:f.get('username'),password:f.get('password')})});const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Login failed');window.location.replace('/');}catch(x){err.textContent=x.message||'Could not sign in';b.disabled=false;b.textContent='Login';}});\n</script></body></html>"""

def _make_session_token():
    expires = str(int(time_mod.time()) + _SESSION_TTL)
    sig = hmac.new(_SESSION_SIGNING_KEY, expires.encode(), hashlib.sha256).hexdigest()
    return expires + "." + sig

def _valid_session(token):
    try:
        expires, supplied = token.split(".", 1)
        if int(expires) < int(time_mod.time()) or int(expires) > int(time_mod.time()) + _SESSION_TTL + 60:
            return False
        expected = hmac.new(_SESSION_SIGNING_KEY, expires.encode(), hashlib.sha256).hexdigest()
        return secrets.compare_digest(supplied, expected)
    except Exception:
        return False

@app.middleware("http")
async def require_dashboard_password(request, call_next):
    if request.method == "OPTIONS" or request.url.path in ("/api/login", "/health"):
        return await call_next(request)
    if _valid_session(request.cookies.get(_SESSION_COOKIE, "")):
        return await call_next(request)
    if request.url.path in ("/broadcast", "/api/broadcast/data"):
        token = request.query_params.get("token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if broadcast_manager.token_valid(token):
            return await call_next(request)
    from fastapi.responses import HTMLResponse, JSONResponse
    if request.url.path == "/":
        return HTMLResponse(LOGIN_PAGE, headers={"Cache-Control":"no-store"})
    return JSONResponse({"ok":False,"error":"Session expired. Please log in again."}, status_code=401)

@app.post("/api/login")
async def dashboard_login(request: Request, body: Dict[str, Any]):
    client_key = _login_client_key(request)
    retry_after = _login_lock_remaining(client_key)
    if retry_after:
        return JSONResponse({"ok": False, "error": "Too many login attempts. Try again later."},
                            status_code=429, headers={"Retry-After": str(retry_after)})
    username = str(body.get("username") or "")
    password = str(body.get("password") or "")
    valid = secrets.compare_digest(username, _APP_USERNAME) and secrets.compare_digest(password, _APP_PASSWORD)
    if not valid:
        retry_after = _record_login_failure(client_key)
        if retry_after:
            return JSONResponse({"ok": False, "error": "Too many login attempts. Try again later."},
                                status_code=429, headers={"Retry-After": str(retry_after)})
        return JSONResponse({"ok":False,"error":"Incorrect username or password"}, status_code=401)
    with _LOGIN_ATTEMPTS_LOCK:
        _LOGIN_ATTEMPTS.pop(client_key, None)
    response = JSONResponse({"ok":True})
    # Secure cookies on HTTPS deployments, including reverse proxies.
    forwarded_proto = request.headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
    force_secure = os.environ.get("APP_COOKIE_SECURE", "").strip().lower() in ("1", "true", "yes", "on")
    secure_cookie = force_secure or request.url.scheme == "https" or forwarded_proto == "https"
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


def _sync_exchange_take_profits(trade, only_slots=None):
    """Keep independent, reduce-only TP1/TP2 triggers installed at each venue."""
    executions = trade.get("exchange_executions") or {}
    if not executions:
        return {"ok": True, "failures": {}}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    side = str(trade.get("side") or "").upper()
    tp1_close_pct = 100.0 if trade.get("scalp_full_exit") else max(1.0, min(float(trade.get("tp1_close_pct") or TP1_CLOSE_PCT), 99.0))
    tp2_fraction_after_tp1 = max(0.0, min(float(trade.get("tp2_remaining_close_pct") or TP2_REMAINING_CLOSE_PCT), 99.0)) / 100.0
    failures = {}
    wanted_slots = set(only_slots or ("tp1", "tp2"))
    active_rows = [(exchange_id, row) for exchange_id, row in executions.items() if row.get("status") == "OPEN"]
    tp1_was_filled = bool(trade.get("tp1_filled"))
    # Read native order state first. This prevents the VPS from duplicating a
    # partial close that the exchange already executed while the app was offline.
    for exchange_id, row in active_rows:
        ids = row.get("take_profit_order_ids") or {}
        for slot in ("tp1", "tp2"):
            order_id = ids.get(slot)
            if not order_id or row.get(slot + "_order_filled"):
                continue
            try:
                state = execution_manager.fetch_protection_order_status(
                    execution=row, exchange_id=exchange_id, mode=mode, order_id=order_id)
                row[slot + "_order_status"] = state.get("status")
                if state.get("status") in ("closed", "filled"):
                    row[slot + "_order_filled"] = True
                    row[slot + "_order_filled_at"] = datetime.now(timezone.utc).isoformat()
                elif state.get("status") in ("canceled", "cancelled", "expired", "rejected"):
                    row[slot + "_protection_error"] = "EXCHANGE_TP_ORDER_" + state.get("status", "inactive").upper()
            except Exception as exc:
                row[slot + "_order_status_error"] = str(exc)[:180]
    if active_rows:
        for slot in ("tp1", "tp2"):
            if all(row.get(slot + "_order_filled") for _, row in active_rows):
                trade[slot + "_filled"] = True
                trade.setdefault(slot + "_filled_at", datetime.now(timezone.utc).isoformat())
    if trade.get("tp1_filled") and not tp1_was_filled:
        try:
            social_publishing.enqueue_auto_event("win", trade)
        except Exception as social_exc:
            print("[social-publishing] TP1 win event skipped:", str(social_exc)[:180])
    for exchange_id, row in active_rows:
        actual_qty = float(row.get("actual_position_amount") or 0)
        if actual_qty <= 0:
            continue
        specs = []
        if ("tp1" in wanted_slots and trade.get("tp1") and not trade.get("tp1_filled")
                and not row.get("tp1_order_filled")):
            fraction = 1.0 if trade.get("scalp_full_exit") else tp1_close_pct / 100.0
            specs.append(("tp1", float(trade["tp1"]), fraction))
        if ("tp2" in wanted_slots and trade.get("tp2") and not trade.get("tp2_filled")
                and not row.get("tp2_order_filled")):
            fraction = (tp2_fraction_after_tp1 if trade.get("tp1_filled")
                        else (1.0 - tp1_close_pct / 100.0) * tp2_fraction_after_tp1)
            if fraction > 0:
                specs.append(("tp2", float(trade["tp2"]), fraction))
        for slot, target, fraction in specs:
            ids = row.get("take_profit_order_ids") or {}
            old_price = float((row.get("take_profit_prices") or {}).get(slot) or 0)
            old_amount = float((row.get("take_profit_amounts") or {}).get(slot) or 0)
            expected_amount = actual_qty * fraction
            amount_changed = old_amount <= 0 or abs(old_amount - expected_amount) > max(1e-8, expected_amount * 0.005)
            if (ids.get(slot) and abs(old_price - target) <= max(1e-10, abs(target) * 1e-9)
                    and not amount_changed and not row.get(slot + "_protection_error")):
                continue
            last_attempt = row.get(slot + "_protection_last_attempt")
            if last_attempt:
                try:
                    if (datetime.now(timezone.utc) - datetime.fromisoformat(last_attempt)).total_seconds() < 30:
                        continue
                except Exception:
                    pass
            row[slot + "_protection_last_attempt"] = datetime.now(timezone.utc).isoformat()
            try:
                row.update(execution_manager.update_position_take_profit(
                    execution=row, exchange_id=exchange_id, mode=mode, side=side,
                    take_profit=target, amount_fraction=fraction, order_slot=slot))
                row["take_profit_position_amount"] = actual_qty
                row.pop(slot + "_protection_error", None)
            except Exception as exc:
                row[slot + "_protection_error"] = str(exc)[:220]
                failures[exchange_id + ":" + slot] = row[slot + "_protection_error"]
    trade["take_profit_protection_failures"] = failures
    trade["take_profit_protection_updated_at"] = datetime.now(timezone.utc).isoformat()
    return {"ok": not failures, "failures": failures}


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
    trade["exchange_accounting_enabled"] = True
    trade["exchange_executions"] = results
    trade["exchange_max_leverage"] = {key: row.get("max_leverage") for key, row in results.items()}
    trade["leverage_verified_by_exchange"] = {key: False for key in results}
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    successful = [x for x in results.values() if x.get("status") in ("OPEN", "PENDING")]
    filled_rows = [x for x in successful if float(x.get("filled_amount") or 0) > 0 and float(x.get("average_price") or 0) > 0]
    if filled_rows:
        rates = _binance_main_fee_rates(trade.get("symbol") or "")
        entry_fee_estimate = sum(float(x.get("filled_notional") or 0) * float(rates.get("taker") or 0.0005) for x in filled_rows)
        trade["trading_fees_usdt"] = round(float(trade.get("trading_fees_usdt") or 0) + entry_fee_estimate, 8)
        trade["fee_rate_source"] = rates.get("source")
        trade["fee_rates_verified"] = bool(rates.get("verified"))
    filled_qty = sum(float(x.get("filled_amount") or 0) for x in filled_rows)
    filled_cost = sum(float(x.get("filled_notional") or 0) for x in filled_rows)
    if filled_qty > 0 and filled_cost > 0:
        trade["entry"] = round(filled_cost / filled_qty, 12)
        trade["qty"] = round(filled_qty, 12)
        trade["notional"] = round(filled_cost, 8)
        trade["margin"] = round(filled_cost / max(1, int(trade.get("leverage") or 1)), 8)
        _sync_initial_entry_reference(trade, trade["entry"], filled_qty, filled_cost)
        trade["filled_at"] = datetime.now(timezone.utc).isoformat()
        trade["exchange_entry_synced"] = True
    if not successful:
        details = "; ".join(
            f"{exchange_id.upper()}: {row.get('reason') or row.get('status') or 'REJECTED'}"
            for exchange_id, row in results.items()
        )
        error = "No eligible exchange accepted this symbol"
        if details:
            error += " ΓÇö " + details
        return {"ok": False, "error": error, "exchange_results": results}
    trade["status"] = "OPEN" if any(x.get("status") == "OPEN" for x in successful) else "PENDING"
    trade["exchange_execution_summary"] = {
        "success": len(successful), "rejected": len(results) - len(successful),
        "mode": state["mode"], "target_notional_usd": round(target_notional, 2),
    }
    # Native exchange TP triggers protect filled positions even if the VPS stops.
    # Pending entries are reconciled once the venue confirms their actual position.
    tp_sync = _sync_exchange_take_profits(trade)
    if tp_sync.get("failures"):
        trade["take_profit_protection_warning"] = tp_sync["failures"]
    return {"ok": True, "exchange_results": results}

def _sync_initial_entry_reference(trade, average_entry, qty=None, notional=None):
    """Before the first DCA, keep all three references anchored to the confirmed first fill."""
    if int(trade.get("dca_count") or 0) > 0:
        return
    history = trade.get("dca_history") or []
    if len(history) > 1:
        return
    try:
        fill = float(average_entry or 0)
        if fill <= 0:
            return
        trade["original_entry"] = fill
        trade["dca_reference_entry"] = fill
        trade["previous_dca_fill"] = fill
        if history:
            history[0]["price"] = fill
            if qty is not None:
                history[0]["qty"] = round(float(qty), 12)
            if notional is not None:
                history[0]["notional"] = round(float(notional), 8)
                history[0]["margin"] = round(float(notional) / max(1, int(trade.get("leverage") or 1)), 8)
    except (TypeError, ValueError, OverflowError, IndexError):
        return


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


def _execute_exchange_add_unlocked(trade, notional, price, auto_dca=False):
    state = {"mode": trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]}
    executions = trade.get("exchange_executions") or {}
    enabled = [key for key, row in executions.items() if row.get("status") == "OPEN"]
    if not enabled:
        return {"ok": False, "error": "No exchange position is currently open for DCA"}
    batch_id = f"{trade.get('id') or trade.get('symbol')}:{datetime.now(timezone.utc).timestamp():.6f}"
    def _one(exchange_id):
        parent = executions[exchange_id]
        try:
            result = execution_manager.execute_add(
                execution=parent, exchange_id=exchange_id, mode=state["mode"],
                symbol=trade["symbol"], side=trade["side"],
                notional_usd=float(notional), reference_price=float(price))
        except Exception as exc:
            result = {"status": "REJECTED", "reason": str(exc)[:220],
                      "symbol": trade.get("symbol"), "requested_notional": round(float(notional), 8),
                      "created_at": datetime.now(timezone.utc).isoformat()}
        return exchange_id, result
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=min(len(enabled), 4), thread_name_prefix="exchange-dca") as pool:
        results = dict(pool.map(_one, enabled))
    accepted = []
    for exchange_id, row in results.items():
        parent = executions[exchange_id]
        row["dca_batch_id"] = batch_id
        row["auto_dca"] = bool(auto_dca)
        row["dca_counted"] = False
        parent.setdefault("add_orders", []).append(row)
        if row.get("status") == "OPEN":
            parent["actual_position_amount"] = row.get("actual_position_amount")
            parent["actual_entry_price"] = row.get("actual_entry_price")
            parent["actual_mark_price"] = row.get("actual_mark_price")
            for field in ("stop_order_id", "stop_loss", "native_stop", "native_stop_type",
                          "stale_protection_order_ids", "native_trailing_order_id",
                          "native_trailing", "native_trailing_type", "native_trailing_callback_rate",
                          "dca_protection_verified", "dca_protection_error",
                          "dca_trailing_verified", "dca_trailing_error"):
                if row.get(field) is not None:
                    parent[field] = row.get(field)
            accepted.append(exchange_id)
        elif row.get("status") == "PENDING":
            accepted.append(exchange_id)
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    reasons = "; ".join(f"{key.upper()}: {row.get('reason') or row.get('status') or 'REJECTED'}"
                        for key, row in results.items() if row.get("status") not in ("OPEN", "PENDING"))
    return {"ok": bool(accepted), "results": results, "batch_id": batch_id,
            "pending": any(x.get("status") == "PENDING" for x in results.values()),
            "error": None if accepted else (reasons or "DCA rejected by all active exchanges")}

def _execute_exchange_add(trade, notional, price, auto_dca=False):
    lock = _exchange_action_lock(trade)
    if not lock.acquire(blocking=False):
        return {"ok": False, "error": "Another exchange action is already running for this trade"}
    try:
        return _execute_exchange_add_unlocked(trade, notional, price, auto_dca=auto_dca)
    finally:
        lock.release()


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


def _execute_exchange_reduce_unlocked(trade, fraction=1.0):
    executions = trade.get("exchange_executions") or {}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    cancel_result = _cancel_exchange_pending(trade)
    if not cancel_result.get("ok"):
        return {"ok": False, "failures": cancel_result.get("failures"), "error": "Pending entry orders could not all be canceled"}
    active = [key for key, row in executions.items() if row.get("status") == "OPEN"]
    if not active:
        return {"ok": False, "error": "No active exchange orders or positions"}
    def _reduce_one(exchange_id):
        row = executions[exchange_id]
        try:
            result = execution_manager.execute_reduce(
                execution=row, exchange_id=exchange_id, mode=mode,
                side=trade["side"], fraction=fraction)
            previous_estimate = float(row.get("estimated_realized_pnl") or 0)
            row.update(result)
            if float(result.get("closed_notional") or 0) > 0:
                rates = _binance_main_fee_rates(trade.get("symbol") or "")
                fee_estimate = float(result.get("closed_notional") or 0) * float(rates.get("taker") or 0.0005)
                with _exchange_fee_estimate_lock:
                    trade["trading_fees_usdt"] = round(float(trade.get("trading_fees_usdt") or 0) + fee_estimate, 8)
                    trade["fee_rate_source"] = rates.get("source")
                    trade["fee_rates_verified"] = bool(rates.get("verified"))
            if "stale_protection_orders" in result:
                row["stale_protection_order_ids"] = list(result.get("stale_protection_orders") or [])
            if result.get("estimated_realized_pnl") is not None:
                row["estimated_realized_pnl"] = round(previous_estimate + float(result["estimated_realized_pnl"]), 8)
            if float(result.get("closed_amount") or 0) > 0:
                row["close_history_pending"] = True
                row["close_history_checked_at"] = None
            if result.get("status") == "CLOSED":
                try:
                    cleanup = execution_manager.cancel_protection_orders(
                        execution={**row, "side": trade["side"]}, exchange_id=exchange_id, mode=mode)
                    row.update(cleanup)
                    row["protection_reconcile_pending"] = bool(row.get("stale_protection_order_ids"))
                    row["protection_cleanup_checked_at"] = datetime.now(timezone.utc).isoformat()
                    row.pop("protection_cleanup_error", None)
                except Exception as cleanup_exc:
                    row["protection_reconcile_pending"] = True
                    row["protection_cleanup_error"] = str(cleanup_exc)[:220]
                row["status"] = "CLOSED"
                row.update({
                    "actual_close_price": result.get("average_price"),
                    "actual_closed_amount": result.get("closed_amount"),
                    "close_history_pending": True,
                    "close_history_checked_at": None,
                })
            else:
                row["status"] = "OPEN"
                row["amount"] = result.get("remaining_amount")
        except Exception as exc:
            row["close_error"] = str(exc)[:240]
            return exchange_id, row["close_error"]
        return exchange_id, None

    # Each venue has an independent position and API client. Close them in
    # parallel so the slowest exchange, not the sum of all exchange latencies,
    # determines the market-order submission time.
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=min(len(active), 4), thread_name_prefix="exchange-close") as pool:
        outcomes = list(pool.map(_reduce_one, active))
    failures = {exchange_id: error for exchange_id, error in outcomes if error}
    trade["estimated_exchange_realized_pnl"] = round(sum(float(x.get("estimated_realized_pnl") or 0) for x in executions.values()), 8)
    known_net = [
        float(row.get("net_realized_pnl"))
        for row in executions.values()
        if row.get("net_realized_pnl") is not None
    ]
    trade["realized_pnl"] = round(sum(known_net), 8) if known_net else None
    trade["pnl_sync_pending"] = any(row.get("close_history_pending") for row in executions.values())
    trade["pnl_source"] = "exchange_fills_fees_funding" if known_net and not trade["pnl_sync_pending"] else "exchange_close_history_pending"
    trade["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
    remaining = [x for x in executions.values() if x.get("status") in ("OPEN", "PENDING")]
    # A partial reduction is successful while the remaining position stays OPEN.
    reductions_confirmed = all(float(executions[key].get("closed_amount") or 0) > 0 and executions[key].get("status") in ("OPEN", "CLOSED") for key in active)
    full_exit = float(fraction) >= 0.999999
    return {"ok": not failures and reductions_confirmed and (not full_exit or not remaining), "failures": failures, "remaining": len(remaining), "partial": not full_exit and reductions_confirmed}


def _execute_exchange_reduce(trade, fraction=1.0):
    lock = _exchange_action_lock(trade)
    if not lock.acquire(blocking=False):
        return {"ok": False, "failures": {}, "error": "Another exchange action is already running for this trade"}
    try:
        return _execute_exchange_reduce_unlocked(trade, fraction=fraction)
    finally:
        lock.release()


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


def _native_trailing_config_needs_update(row: Dict[str, Any], exchange_id: str,
                                             callback_rate: float, activation_price: float,
                                             actual_contracts: float) -> bool:
    """Only replace venue-native trailing when its requested config or covered size changed."""
    if not row.get("native_trailing"):
        return True
    try:
        if abs(float(row.get("native_trailing_callback_rate") or 0) - float(callback_rate)) >= 1e-9:
            return True
        stored_activation = row.get("native_trailing_requested_activation_price")
        if stored_activation is None:
            stored_activation = row.get("native_trailing_activation_price")
        if abs(float(stored_activation or 0) - float(activation_price or 0)) >= 1e-9:
            return True
        # Binance trailingStopMarket orders carry a fixed quantity. Recreate only
        # when DCA or a partial close changes the actual position size.
        if exchange_id == "binance":
            stored_amount = row.get("native_trailing_amount")
            if stored_amount is None or abs(float(stored_amount) - float(actual_contracts)) > max(1e-10, abs(float(actual_contracts)) * 1e-8):
                return True
    except (TypeError, ValueError, OverflowError):
        return True
    return False



_exchange_fee_estimate_lock = threading.RLock()


def _binance_main_fee_rates(symbol: str) -> Dict[str, Any]:
    """One Binance Main USDΓôê-M fee schedule for every app trading mode."""
    try:
        from scanner.exchange_manager import get_binance_main_fee_rates
        return get_binance_main_fee_rates(symbol)
    except Exception as exc:
        print("[fee] Binance Main rate lookup unavailable:", str(exc)[:160])
        return {"maker": 0.0002, "taker": 0.0005,
                "source": "BINANCE_REGULAR_USER_FALLBACK", "verified": False}


def _record_paper_trade_fee(trade: Dict[str, Any], notional: float,
                            liquidity: str, event_id: str) -> float:
    """Debit a paper fill fee once; fees are notional-based, never margin-based."""
    if trade.get("exchange_executions"):
        return 0.0
    try:
        value = abs(float(notional or 0))
    except (TypeError, ValueError):
        return 0.0
    if value <= 0:
        return 0.0
    rates = _binance_main_fee_rates(trade.get("symbol") or "")
    kind = "maker" if str(liquidity).lower() == "maker" else "taker"
    rate = float(rates.get(kind) or rates.get("taker") or 0.0005)
    fee = round(value * rate, 8)
    if fee <= 0:
        return 0.0
    with _exchange_fee_estimate_lock:
        ledger = trade.setdefault("fee_ledger", [])
        if any(str(row.get("event_id")) == str(event_id) for row in ledger):
            return 0.0
        ledger.append({
            "event_id": str(event_id), "liquidity": kind, "notional_usdt": round(value, 8),
            "rate": rate, "fee_usdt": fee, "source": rates.get("source"),
            "verified": bool(rates.get("verified")),
            "created_at": datetime.now(timezone.utc).isoformat(),
        })
        trade["trading_fees_usdt"] = round(sum(float(x.get("fee_usdt") or 0) for x in ledger), 8)
        trade["fee_rate_source"] = rates.get("source")
        trade["fee_rates_verified"] = bool(rates.get("verified"))
        trade["last_fee_at"] = ledger[-1]["created_at"]
        _account["balance"] = round(float(_account.get("balance") or 0) - fee, 2)
        _account["realized_pnl"] = round(float(_account.get("realized_pnl") or 0) - fee, 2)
        trade["realized_pnl"] = round(float(trade.get("realized_pnl") or 0) - fee, 8)
    return fee


def _apply_exchange_realized_accounting(trade: Dict[str, Any]) -> float:
    """Apply cumulative confirmed exchange net PnL to the shared account exactly once."""
    known = [
        float(row.get("net_realized_pnl"))
        for row in (trade.get("exchange_executions") or {}).values()
        if row.get("net_realized_pnl") is not None
    ]
    if not known:
        return 0.0
    cumulative = round(sum(known), 8)
    if not trade.get("exchange_accounting_enabled"):
        # Legacy closed trades are baselined, never retroactively credited to
        # the account during an upgrade. Existing open trades are enabled by
        # the sync loop before their next reduction.
        trade["exchange_accounted_realized_pnl"] = cumulative
        return 0.0
    applied = float(trade.get("exchange_accounted_realized_pnl") or 0.0)
    delta = round(cumulative - applied, 8)
    if abs(delta) < 1e-8:
        return 0.0
    _account["balance"] = round(float(_account.get("balance") or 0.0) + delta, 2)
    _account["realized_pnl"] = round(float(_account.get("realized_pnl") or 0.0) + delta, 2)
    trade["exchange_accounted_realized_pnl"] = cumulative
    _calc_equity()
    db.save_trades_and_account([trade], _account)
    return delta


_EXCHANGE_POSITION_POLL_SECONDS = 10.0


def _exchange_position_poll_due(row: Dict[str, Any], now=None) -> bool:
    """Throttle expensive per-position REST reconciliation while keeping closure detection bounded."""
    stamp = (row or {}).get("position_checked_at")
    if not stamp:
        return True
    try:
        checked_at = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
        current = now or datetime.now(timezone.utc)
        return (current - checked_at).total_seconds() >= _EXCHANGE_POSITION_POLL_SECONDS
    except (TypeError, ValueError):
        return True


def _sync_exchange_execution_state():
    """Reconcile pending orders and open positions from each selected venue."""
    changed = 0
    for trade in list(_trades.values()):
        if trade.get("exchange_action_in_progress") in ("CLOSE", "DCA"):
            continue
        executions = trade.get("exchange_executions") or {}
        if not executions or trade.get("status") not in ("OPEN", "PENDING", "CLOSED"):
            continue
        if trade.get("status") in ("OPEN", "PENDING") and not trade.get("exchange_accounting_enabled"):
            legacy_net = [
                float(row.get("net_realized_pnl"))
                for row in executions.values()
                if row.get("net_realized_pnl") is not None
            ]
            trade["exchange_accounting_enabled"] = True
            trade["exchange_accounted_realized_pnl"] = round(sum(legacy_net), 8)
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
                if row.get("status") == "CLOSED" and row.get("protection_reconcile_pending"):
                    last_cleanup = row.get("protection_reconcile_last_attempt")
                    retry_cleanup = True
                    if last_cleanup:
                        try:
                            retry_cleanup = (datetime.now(timezone.utc) - datetime.fromisoformat(last_cleanup)).total_seconds() >= 10
                        except Exception:
                            retry_cleanup = True
                    if retry_cleanup:
                        row["protection_reconcile_last_attempt"] = datetime.now(timezone.utc).isoformat()
                        try:
                            row.update(execution_manager.cancel_protection_orders(
                                execution=row, exchange_id=exchange_id, mode=mode))
                            row["protection_reconcile_pending"] = bool(row.get("stale_protection_order_ids"))
                            row.pop("protection_reconcile_error", None)
                        except Exception as protection_exc:
                            row["protection_reconcile_error"] = str(protection_exc)[:180]
                        trade_changed = True
                if row.get("status") == "OPEN":
                    if _exchange_position_poll_due(row):
                        # Stamp before I/O too, so a failed venue request is not retried every 5s.
                        row["position_checked_at"] = datetime.now(timezone.utc).isoformat()
                        pos = execution_manager.fetch_position_state(
                            execution=row, exchange_id=exchange_id, mode=mode, side=trade["side"])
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
                            configured_activation = float(trade.get("trailing_activation_price") or trade.get("entry") or 0)
                            if (not trade.get("trailing_activation_price") and not trade.get("tp1_filled")
                                    and trade.get("profit_lock_enabled") and float(trade.get("profit_activation_pct") or 0) > 0):
                                activation_pct = float(trade.get("profit_activation_pct") or 0) / 100.0
                                avg_entry = float(trade.get("entry") or pos.get("entry_price") or 0)
                                configured_activation = avg_entry * (1 + activation_pct if str(trade.get("side")).upper() == "LONG" else 1 - activation_pct)
                            actual_contracts = float(pos.get("contracts") or 0)
                            if row.get("native_trailing"):
                                activation_mark = float(row.get("native_trailing_requested_activation_price") or row.get("native_trailing_activation_price") or configured_activation or 0)
                                live_mark = float(pos.get("mark_price") or pos.get("markPrice") or row.get("actual_mark_price") or 0)
                                if activation_mark <= 0 or (str(trade.get("side") or "").upper() == "LONG" and live_mark >= activation_mark) or (str(trade.get("side") or "").upper() == "SHORT" and live_mark <= activation_mark):
                                    row["native_trailing_activation_reached"] = True
                                    row.setdefault("native_trailing_activated_at", datetime.now(timezone.utc).isoformat())
                                    trade["trailing_active"] = True
                                    trade["trailing_activation_price"] = activation_mark or trade.get("trailing_activation_price")
                            if configured_trailing >= 0.1:
                                needs_trailing_update = _native_trailing_config_needs_update(
                                    row, exchange_id, min(configured_trailing, 5.0),
                                    configured_activation, actual_contracts)
                                last_attempt = row.get("native_trailing_last_attempt")
                                retry_ready = True
                                if last_attempt:
                                    try:
                                        retry_ready = (datetime.now(timezone.utc) - datetime.fromisoformat(last_attempt)).total_seconds() >= 30
                                    except Exception:
                                        retry_ready = True
                                if needs_trailing_update and retry_ready:
                                    row["native_trailing_last_attempt"] = datetime.now(timezone.utc).isoformat()
                                    try:
                                        row.update(execution_manager.update_position_trailing(
                                            execution=row, exchange_id=exchange_id, mode=mode,
                                            side=trade["side"], callback_rate=min(configured_trailing, 5.0),
                                            activation_price=configured_activation))
                                        row.pop("native_trailing_error", None)
                                    except Exception as trailing_exc:
                                        # Keep the last confirmed exchange-side protection state.
                                        # A failed update must not make an existing trailing order look removed.
                                        row["native_trailing_error"] = str(trailing_exc)[:220]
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
                                last_checked = row.get("close_history_checked_at")
                                should_retry_history = True
                                if last_checked:
                                    try:
                                        should_retry_history = (datetime.now(timezone.utc) - datetime.fromisoformat(last_checked)).total_seconds() >= 10
                                    except Exception:
                                        should_retry_history = True
                                row["status"] = "CLOSED"
                                row["close_reason"] = "EXCHANGE_POSITION_CLOSED"
                                row.setdefault("closed_at", datetime.now(timezone.utc).isoformat())
                                if row.get("protection_reconcile_pending") or not row.get("protection_cleanup_checked_at"):
                                    try:
                                        cleanup = execution_manager.cancel_protection_orders(
                                            execution={**row, "side": trade["side"]}, exchange_id=exchange_id, mode=mode)
                                        row.update(cleanup)
                                        row["protection_reconcile_pending"] = bool(row.get("stale_protection_order_ids"))
                                        row["protection_cleanup_checked_at"] = datetime.now(timezone.utc).isoformat()
                                        row.pop("protection_cleanup_error", None)
                                    except Exception as cleanup_exc:
                                        row["protection_reconcile_pending"] = True
                                        row["protection_cleanup_error"] = str(cleanup_exc)[:220]
                                if should_retry_history:
                                    try:
                                        close_summary = execution_manager.fetch_position_close_summary(
                                            execution=row, exchange_id=exchange_id, mode=mode,
                                            side=trade["side"], entry_price=row.get("actual_entry_price") or row.get("average_price"))
                                        row["close_history_checked_at"] = datetime.now(timezone.utc).isoformat()
                                        if close_summary.get("available"):
                                            row.update({
                                                "actual_close_price": close_summary.get("close_price"),
                                                "actual_closed_amount": close_summary.get("closed_amount"),
                                                "gross_realized_pnl": close_summary.get("gross_realized_pnl"),
                                                "trading_fees": close_summary.get("trading_fees"),
                                                "fee_rate_source": close_summary.get("fee_rate_source"),
                                                "fee_rates_verified": close_summary.get("fee_rates_verified"),
                                                "funding_pnl": close_summary.get("funding_pnl"),
                                                "net_realized_pnl": close_summary.get("net_realized_pnl"),
                                                "close_order_ids": close_summary.get("close_order_ids") or [],
                                                "close_order_types": close_summary.get("close_order_types") or [],
                                                "close_order_details": close_summary.get("close_order_details") or [],
                                                "accounting_status": close_summary.get("accounting_status"),
                                                "close_history_pending": close_summary.get("net_realized_pnl") is None,
                                            })
                                        else:
                                            row["close_history_pending"] = True
                                            row["close_history_error"] = close_summary.get("reason") or "Closing fills not returned yet"
                                    except Exception as history_exc:
                                        row["close_history_pending"] = True
                                        row["close_history_error"] = str(history_exc)[:180]
                        trade_changed = True
                elif row.get("status") == "CLOSED" and (
                    row.get("close_history_pending") or row.get("protection_reconcile_pending")
                ):
                    if row.get("protection_reconcile_pending"):
                        last_cleanup = row.get("protection_cleanup_checked_at")
                        retry_cleanup = True
                        if last_cleanup:
                            try:
                                retry_cleanup = (datetime.now(timezone.utc) - datetime.fromisoformat(
                                    last_cleanup.replace("Z", "+00:00"))).total_seconds() >= 10
                            except Exception:
                                retry_cleanup = True
                        if retry_cleanup:
                            try:
                                cleanup = execution_manager.cancel_protection_orders(
                                    execution={**row, "side": trade["side"]},
                                    exchange_id=exchange_id, mode=mode)
                                row.update(cleanup)
                                row["protection_reconcile_pending"] = bool(row.get("stale_protection_order_ids"))
                                row["protection_cleanup_checked_at"] = datetime.now(timezone.utc).isoformat()
                                row.pop("protection_cleanup_error", None)
                            except Exception as cleanup_exc:
                                row["protection_reconcile_pending"] = True
                                row["protection_cleanup_error"] = str(cleanup_exc)[:220]
                            trade_changed = True
                    last_checked = row.get("close_history_checked_at")
                    retry_history = True
                    if last_checked:
                        try:
                            retry_history = (datetime.now(timezone.utc) - datetime.fromisoformat(last_checked)).total_seconds() >= 10
                        except Exception:
                            retry_history = True
                    if retry_history:
                        close_summary = execution_manager.fetch_position_close_summary(
                            execution=row, exchange_id=exchange_id, mode=mode,
                            side=trade["side"], entry_price=row.get("actual_entry_price") or row.get("average_price"))
                        row["close_history_checked_at"] = datetime.now(timezone.utc).isoformat()
                        if close_summary.get("available"):
                            row.update({
                                "actual_close_price": close_summary.get("close_price"),
                                "actual_closed_amount": close_summary.get("closed_amount"),
                                "gross_realized_pnl": close_summary.get("gross_realized_pnl"),
                                "trading_fees": close_summary.get("trading_fees"),
                                "funding_pnl": close_summary.get("funding_pnl"),
                                "net_realized_pnl": close_summary.get("net_realized_pnl"),
                                "close_order_ids": close_summary.get("close_order_ids") or [],
                                "close_order_types": close_summary.get("close_order_types") or [],
                                "close_order_details": close_summary.get("close_order_details") or [],
                                "fee_rate_source": close_summary.get("fee_rate_source"),
                                "fee_rates_verified": close_summary.get("fee_rates_verified"),
                                "accounting_status": close_summary.get("accounting_status"),
                                "close_history_pending": close_summary.get("net_realized_pnl") is None,
                            })
                            if row["close_history_pending"]:
                                row["close_history_error"] = "Exchange fills found, but fee-adjusted net PnL is incomplete"
                            else:
                                row.pop("close_history_error", None)
                        else:
                            row["close_history_pending"] = True
                            row["close_history_error"] = close_summary.get("reason") or "Closing fills not returned yet"
                        trade_changed = True
                    trade_changed = True
                if row.get("status") == "OPEN" and row.get("close_history_pending"):
                    last_checked = row.get("close_history_checked_at")
                    retry_history = True
                    if last_checked:
                        try:
                            retry_history = (datetime.now(timezone.utc) - datetime.fromisoformat(
                                str(last_checked).replace("Z", "+00:00"))).total_seconds() >= 10
                        except Exception:
                            retry_history = True
                    if retry_history:
                        try:
                            close_summary = execution_manager.fetch_position_close_summary(
                                execution=row, exchange_id=exchange_id, mode=mode,
                                side=trade["side"], entry_price=row.get("actual_entry_price") or row.get("average_price"))
                            row["close_history_checked_at"] = datetime.now(timezone.utc).isoformat()
                            if close_summary.get("available"):
                                row.update({
                                    "actual_close_price": close_summary.get("close_price"),
                                    "actual_closed_amount": close_summary.get("closed_amount"),
                                    "gross_realized_pnl": close_summary.get("gross_realized_pnl"),
                                    "trading_fees": close_summary.get("trading_fees"),
                                    "funding_pnl": close_summary.get("funding_pnl"),
                                    "net_realized_pnl": close_summary.get("net_realized_pnl"),
                                    "close_order_ids": close_summary.get("close_order_ids") or [],
                                    "close_order_types": close_summary.get("close_order_types") or [],
                                    "accounting_status": close_summary.get("accounting_status"),
                                    "close_history_pending": close_summary.get("net_realized_pnl") is None,
                                })
                                if row["close_history_pending"]:
                                    row["close_history_error"] = "Exchange fills found, but fee-adjusted net PnL is incomplete"
                                else:
                                    row.pop("close_history_error", None)
                            else:
                                row["close_history_pending"] = True
                                row["close_history_error"] = close_summary.get("reason") or "Closing fills not returned yet"
                        except Exception as history_exc:
                            row["close_history_pending"] = True
                            row["close_history_error"] = str(history_exc)[:180]
                        trade_changed = True
            except Exception as exc:
                row["last_sync_error"] = str(exc)[:200]
                trade_changed = True
        active_positions = [x for x in executions.values() if x.get("status") == "OPEN" and x.get("actual_position_amount") and x.get("actual_entry_price")]
        if active_positions:
            total_qty = sum(float(x.get("actual_position_amount") or 0) for x in active_positions)
            total_cost = sum(float(x.get("actual_position_amount") or 0) * float(x.get("actual_entry_price") or 0) for x in active_positions)
            if total_qty > 0:
                trade["entry"] = round(total_cost / total_qty, 12)
                trade["qty"] = round(total_qty, 12)
                trade["notional"] = round(total_cost, 8)
                trade["margin"] = round(total_cost / max(1, int(trade.get("leverage") or 1)), 8)
                _sync_initial_entry_reference(trade, trade["entry"], total_qty, total_cost)
                trade["exchange_entry_synced"] = True
        # Recreate only the TP level whose price or covered position size changed.
        # This also repairs missed TP updates after a DCA or temporary network outage.
        tp_sync = _sync_exchange_take_profits(trade)
        if tp_sync.get("failures"):
            trade["take_profit_protection_warning"] = tp_sync["failures"]
        pending_batch = trade.get("auto_dca_pending_batch_id")
        if pending_batch:
            batch_children = [child for venue in executions.values()
                              for child in (venue.get("add_orders") or [])
                              if child.get("auto_dca") and child.get("dca_batch_id") == pending_batch]
            if batch_children and all(child.get("status") != "PENDING" for child in batch_children):
                filled_children = [child for child in batch_children
                                   if child.get("status") == "OPEN" and float(child.get("filled_amount") or 0) > 0]
                before_qty = float(trade.get("auto_dca_pending_before_qty") or 0)
                before_entry = float(trade.get("auto_dca_pending_before_entry") or trade.get("entry") or 0)
                after_qty = float(trade.get("qty") or 0)
                after_entry = float(trade.get("entry") or 0)
                add_qty = max(0.0, after_qty - before_qty)
                add_cost = max(0.0, after_qty * after_entry - before_qty * before_entry)
                if filled_children and add_qty <= 1e-12:
                    trade["last_dca_rejection"] = "Exchange confirmed the DCA order but the position update is not visible yet; duplicate DCA is paused pending reconciliation"
                    trade["last_dca_rejection_at"] = datetime.now(timezone.utc).isoformat()
                    trade_changed = True
                else:
                    if filled_children:
                        fill_price = add_cost / add_qty if add_cost > 0 else (
                            sum(float(x.get("filled_notional") or 0) for x in filled_children) /
                            max(1e-12, sum(float(x.get("filled_amount") or 0) for x in filled_children)))
                        trade["dca_count"] = int(trade.get("dca_count") or 0) + 1
                        trade["previous_dca_fill"] = round(fill_price, 12)
                        trade["dca_last_filled_at"] = datetime.now(timezone.utc).isoformat()
                        if trade.get("auto_dca_pending_trigger_mode") == "HYBRID_SMART":
                            trade["dca_last_zone_id"] = trade.get("auto_dca_pending_zone_id")
                            trade["dca_zone_rearmed"] = False
                        trade.setdefault("dca_history", []).append({
                            "price": round(fill_price, 12), "qty": round(add_qty, 8),
                            "notional": round(add_cost or sum(float(x.get("filled_notional") or 0) for x in filled_children), 8),
                            "margin": round((add_cost or 0) / max(1, float(trade.get("leverage") or 1)), 8),
                            "created_at": datetime.now(timezone.utc).isoformat(), "auto": True, "exchange": True,
                            "trigger_mode": trade.get("auto_dca_pending_trigger_mode", "TRADITIONAL"),
                            "reason": trade.get("auto_dca_pending_reason"),
                            "zone_id": trade.get("auto_dca_pending_zone_id"),
                        })
                        for child in batch_children:
                            child["dca_counted"] = True
                        trade.pop("last_dca_rejection", None)
                        trade.pop("last_dca_rejection_at", None)
                    else:
                        trade["last_dca_rejection"] = "; ".join(
                            str(x.get("reason") or x.get("status") or "DCA not filled") for x in batch_children)[:240]
                        trade["last_dca_rejection_at"] = datetime.now(timezone.utc).isoformat()
                    trade["auto_dca_pending"] = False
                    trade.pop("auto_dca_pending_batch_id", None)
                    trade.pop("auto_dca_pending_before_qty", None)
                    trade.pop("auto_dca_pending_before_entry", None)
                    trade.pop("auto_dca_pending_reason", None)
                    trade.pop("auto_dca_pending_trigger_mode", None)
                    trade.pop("auto_dca_pending_zone_id", None)
                    trade_changed = True
        if trade.get("status") in ("OPEN", "PENDING"):
            filled_entry_notional = 0.0
            for venue_row in executions.values():
                order_rows = list(venue_row.get("entry_orders") or [venue_row]) if isinstance(venue_row.get("entry_orders"), list) else [venue_row]
                order_rows.extend(venue_row.get("add_orders") or [])
                for order_row in order_rows:
                    filled_value = float(order_row.get("filled_notional") or 0)
                    if filled_value <= 0:
                        filled_value = float(order_row.get("filled_amount") or 0) * float(order_row.get("average_price") or 0)
                    filled_entry_notional += max(0.0, filled_value)
            if filled_entry_notional > 0:
                rates = _binance_main_fee_rates(trade.get("symbol") or "")
                entry_fee_estimate = filled_entry_notional * float(rates.get("taker") or 0.0005)
                trade["trading_fees_usdt"] = round(max(float(trade.get("trading_fees_usdt") or 0), entry_fee_estimate), 8)
                trade["fee_rate_source"] = rates.get("source")
                trade["fee_rates_verified"] = bool(rates.get("verified"))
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
            if trade["status"] == "CLOSED":
                if not trade.get("closed_at"):
                    _freeze_trade_market_context(trade)
                    trade["closed_at"] = datetime.now(timezone.utc).isoformat()
                close_rows = [x for x in executions.values() if x.get("status") == "CLOSED"]
                prices = [(float(x.get("actual_closed_amount") or 0), float(x.get("actual_close_price") or 0)) for x in close_rows if float(x.get("actual_closed_amount") or 0) > 0 and float(x.get("actual_close_price") or 0) > 0]
                total_closed = sum(q for q, _ in prices)
                if total_closed > 0:
                    trade["close_price"] = round(sum(q * p for q, p in prices) / total_closed, 12)
                net_rows = [x.get("net_realized_pnl") for x in close_rows]
                if close_rows and all(v is not None for v in net_rows):
                    trade["realized_pnl"] = round(sum(float(v) for v in net_rows), 8)
                    trade["pnl_source"] = "exchange_fills_fees_funding"
                    trade["pnl_sync_pending"] = False
                else:
                    trade["realized_pnl"] = None
                    trade["pnl_sync_pending"] = True
                    trade["pnl_source"] = "exchange_close_history_pending"
                reason = _infer_exchange_close_reason(trade, float(trade.get("close_price") or 0))
                trade["close_reason"] = reason
                if not trade.get("hit") or trade.get("hit") == "EXCHANGE_POSITION_CLOSED":
                    trade["hit"] = reason
                tp1_reached = reason in ("TP1", "TP2", "TP3", "TP1_TRAILING", "TP2_TRAILING", "TP3_TRAILING") or bool(trade.get("tp1_filled"))
                if tp1_reached:
                    trade["tp1_filled"] = True
                    trade.setdefault("tp1_filled_at", trade.get("closed_at") or datetime.now(timezone.utc).isoformat())
                    if not trade.get("tp1_social_event_enqueued_at"):
                        try:
                            social_settings = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
                            social_platforms = social_settings.get("platforms") if isinstance(social_settings, dict) else {}
                            has_win_destination = any(
                                isinstance(cfg, dict) and cfg.get("enabled") and cfg.get("win_enabled")
                                for cfg in (social_platforms or {}).values()
                            )
                            if has_win_destination:
                                social_publishing.enqueue_auto_event("win", trade)
                                trade["tp1_social_event_enqueued_at"] = datetime.now(timezone.utc).isoformat()
                        except Exception as social_exc:
                            trade["tp1_social_event_error"] = str(social_exc)[:180]
                trade["unrealized_pnl"] = 0.0
        known_net_rows = [
            float(row.get("net_realized_pnl"))
            for row in executions.values()
            if row.get("net_realized_pnl") is not None
        ]
        if known_net_rows:
            trade["realized_pnl"] = round(sum(known_net_rows), 8)
            trade["pnl_source"] = "exchange_fills_fees_funding"
            closed_rows = [row for row in executions.values() if row.get("status") == "CLOSED"]
            trade["pnl_sync_pending"] = any(
                row.get("close_history_pending") or row.get("net_realized_pnl") is None
                for row in closed_rows
            ) or any(row.get("close_history_pending") for row in executions.values())
        _apply_exchange_realized_accounting(trade)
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
        time_mod.sleep(5)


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
    return {"platforms": {name: {"enabled": False, "signals_enabled": False, "results_enabled": False, "win_enabled": False, "daily_summary_enabled": False,
        "result_filter": "all", "min_profit_usdt": 0.0, "max_loss_usdt": 0.0,
        "running_enabled": False, "running_filter": "all", "running_min_profit_usdt": 0.0,
        "running_max_loss_usdt": 0.0, "running_post_mode": "once",
        "daily_limit": 100 if name == "binance_square" else 20,
        "min_gap_minutes": 15 if name == "binance_square" else 5}
        for name in ("telegram", "facebook", "binance_square")},
        "referral_code": "", "result_delay_minutes": 2, "manual_approval": False,
        "signal_time_filter_enabled": True, "signal_time_mode": "ranges",
        "signal_time_ranges": [{"from": "05:00", "to": "00:00"}],
        "signal_time_hours": [], "signal_time_defaults_version": 1,
        "mover_posting_enabled": False, "mover_posting_universe": "both",
        "mover_posting_mode": "schedule", "mover_posting_start": "06:00", "mover_posting_end": "00:00",
        "coin_daily_limit": 1, "coin_repost_mode": "until_resolved",
        "post_template_mode": "default", "post_template_id": "classic",
        "enabled_post_templates": ["classic", "hook_market", "minimal_clean", "analysis_brief",
            "analysis_deep", "no_emoji_pro", "levels_first", "community_question",
            "trader_journal", "hashtag_discovery", "premium_thesis", "hook_plan",
            "trade_card", "discussion", "how_read", "long_short_poll", "if_then",
            "risk_lesson", "closed_result", "pretrade_checklist"],
        "hashtag_mode": "template", "follow_mode": "template",
        "event_post_templates": {
            "tp_hit": {"template_id": "tp_hit_classic"},
            "daily_summary": {"template_id": "daily_summary_classic"},
            "profit": {"template_id": "profit_classic"},
            "closed_trade": {"template_id": "closed_trade_classic"},
        }}


def _get_social_publishing_settings():
    import re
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
            for key in ("enabled", "signals_enabled", "results_enabled", "win_enabled", "daily_summary_enabled", "running_enabled"): merged[key] = bool(merged.get(key))
            defaults["platforms"][name] = merged
        defaults["referral_code"] = str(saved.get("referral_code") or "")[:80]
        defaults["result_delay_minutes"] = max(0, min(60, int(saved.get("result_delay_minutes", 2))))
        defaults["manual_approval"] = False
        legacy_empty_schedule = (not saved.get("signal_time_defaults_version")
            and not saved.get("signal_time_ranges") and not saved.get("signal_time_hours"))
        defaults["signal_time_filter_enabled"] = bool(saved.get("signal_time_filter_enabled", defaults["signal_time_filter_enabled"]))
        defaults["signal_time_mode"] = saved.get("signal_time_mode") if saved.get("signal_time_mode") in ("ranges", "hours") else "ranges"
        defaults["coin_daily_limit"] = max(1, min(100, int(saved.get("coin_daily_limit", 1))))
        defaults["coin_repost_mode"] = saved.get("coin_repost_mode") if saved.get("coin_repost_mode") in ("daily_limit", "until_resolved") else "until_resolved"
        defaults["post_template_mode"] = saved.get("post_template_mode") if saved.get("post_template_mode") in ("default", "selected", "random") else "default"
        allowed_templates = set(social_publishing._SIGNAL_TEMPLATE_IDS)
        defaults["post_template_id"] = saved.get("post_template_id") if saved.get("post_template_id") in allowed_templates else "classic"
        selected_templates = saved.get("enabled_post_templates") if isinstance(saved.get("enabled_post_templates"), list) else list(allowed_templates)
        original_templates = {"classic", "hook_market", "minimal_clean", "analysis_brief", "analysis_deep",
            "no_emoji_pro", "levels_first", "community_question", "trader_journal", "hashtag_discovery", "premium_thesis"}
        if set(selected_templates) == original_templates:
            selected_templates = list(allowed_templates)
        defaults["enabled_post_templates"] = [item for item in selected_templates if item in allowed_templates] or ["classic"]
        custom_rows = saved.get("custom_post_templates") if isinstance(saved.get("custom_post_templates"), list) else []
        clean_custom = []
        for row in custom_rows[:10]:
            if not isinstance(row, dict): continue
            template_id = str(row.get("id") or "").strip().lower()
            name = str(row.get("name") or "Custom template").strip()[:48]
            template_body = str(row.get("body") or "")[:5000]
            if re.fullmatch(r"custom_[a-z0-9_]{1,32}", template_id) and template_body.strip():
                clean_custom.append({"id": template_id, "name": name, "body": template_body})
        defaults["custom_post_templates"] = clean_custom
        if saved.get("post_template_id") in {row["id"] for row in clean_custom}:
            defaults["post_template_id"] = saved.get("post_template_id")
        defaults["enabled_post_templates"] = list(dict.fromkeys(defaults["enabled_post_templates"] + [row["id"] for row in clean_custom if row["id"] in selected_templates]))
        defaults["hashtag_mode"] = saved.get("hashtag_mode") if saved.get("hashtag_mode") in ("template", "none", "light", "standard", "extended") else "template"
        defaults["follow_mode"] = saved.get("follow_mode") if saved.get("follow_mode") in ("template", "always", "never") else "template"
        defaults["mover_posting_enabled"] = bool(saved.get("mover_posting_enabled", False))
        defaults["mover_posting_universe"] = saved.get("mover_posting_universe") if saved.get("mover_posting_universe") in ("both", "gainers", "losers") else "both"
        defaults["mover_posting_mode"] = saved.get("mover_posting_mode") if saved.get("mover_posting_mode") in ("schedule", "always") else "schedule"
        for key, fallback in (("mover_posting_start", "06:00"), ("mover_posting_end", "00:00")):
            value = str(saved.get(key) or fallback)
            defaults[key] = value if re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value) else fallback
        saved_event_templates = saved.get("event_post_templates") if isinstance(saved.get("event_post_templates"), dict) else {}
        for category, allowed in social_publishing.EVENT_POST_TEMPLATE_OPTIONS.items():
            row = saved_event_templates.get(category) if isinstance(saved_event_templates.get(category), dict) else {}
            candidate = str(row.get("template_id") or defaults["event_post_templates"][category]["template_id"])
            defaults["event_post_templates"][category] = {"template_id": candidate if candidate in allowed else defaults["event_post_templates"][category]["template_id"]}
        ranges = saved.get("signal_time_ranges") if isinstance(saved.get("signal_time_ranges"), list) else list(defaults["signal_time_ranges"])
        clean_ranges = []
        import re
        for row in ranges[:24]:
            if isinstance(row, dict) and re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", str(row.get("from") or "")) and re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", str(row.get("to") or "")):
                if row["from"] != row["to"]: clean_ranges.append({"from": row["from"], "to": row["to"]})
        defaults["signal_time_ranges"] = clean_ranges
        hours = saved.get("signal_time_hours") if isinstance(saved.get("signal_time_hours"), list) else []
        defaults["signal_time_hours"] = sorted({int(h) for h in hours if str(h).isdigit() and 0 <= int(h) <= 23})
        if legacy_empty_schedule:
            defaults["signal_time_filter_enabled"] = True
            defaults["signal_time_mode"] = "ranges"
            defaults["signal_time_ranges"] = [{"from": "05:00", "to": "00:00"}]
            defaults["signal_time_hours"] = []
    except Exception: pass
    return defaults


@app.get("/api/social-publishing/settings")
def get_social_publishing_settings():
    credentials = social_publishing.credential_status()
    return {"ok": True, "settings": _get_social_publishing_settings(), "credentials": credentials,
            "publishing_ready": {name: bool(row.get("configured")) for name, row in credentials.items()}}

@app.post("/api/social-publishing/preview")
def preview_social_signal_post(body: Dict[str, Any]):
    settings = _get_social_publishing_settings()
    category = str(body.get("category") or "").lower()
    if category in social_publishing.EVENT_POST_TEMPLATE_OPTIONS:
        row = settings.get("event_post_templates", {}).get(category, {})
        template_id = str(body.get("template_id") or row.get("template_id") or "")
        samples = {
            "tp_hit": {"symbol":"BTCUSDT","side":"LONG","entry":87500,"tp1":88900,"status":"OPEN"},
            "daily_summary": {"signals":42,"rejected":8,"wins":24,"losses":6,"running":12,"resolved":30,"win_rate":80.0,"estimated_roi":3.25},
            "profit": {"symbol":"BTCUSDT","side":"LONG","entry":87500,"current_price":88900,"unrealized_pnl":14.2},
            "closed_trade": {"symbol":"BTCUSDT","side":"LONG","entry":87500,"average_close_price":88900,"realized_pnl":14.2,"status":"CLOSED","tp1_hit":True},
        }
        return {"ok": True, "category": category, "template_id": template_id,
                "text": social_publishing.render_event_post(category, samples[category], template_id)}
    mode = settings.get("post_template_mode", "default")
    custom_rows = settings.get("custom_post_templates") if isinstance(settings.get("custom_post_templates"), list) else []
    custom_by_id = {str(row.get("id")): row for row in custom_rows if isinstance(row, dict) and row.get("id")}
    allowed = [x for x in settings.get("enabled_post_templates", []) if x in social_publishing._SIGNAL_ONLY_TEMPLATE_IDS or x in custom_by_id]
    if not allowed:
        allowed = ["classic"]
    explicit_template = str(body.get("template_id") or "")
    if explicit_template and (explicit_template in social_publishing._SIGNAL_TEMPLATE_IDS or explicit_template in custom_by_id):
        template_id = explicit_template
    elif mode == "random":
        template_id = secrets.choice(allowed)
    elif mode == "selected":
        template_id = settings.get("post_template_id", "classic")
    else:
        template_id = "classic"
    payload = body.get("signal") if isinstance(body.get("signal"), dict) else body
    if template_id in custom_by_id:
        text = social_publishing.render_custom_signal_post(payload, custom_by_id[template_id])
    else:
        text = social_publishing.render_signal_post(payload, template_id,
            hashtag_mode=settings.get("hashtag_mode", "template"),
            follow_mode=settings.get("follow_mode", "template"))
    return {"ok": True, "template_id": template_id, "text": text}


@app.post("/api/social-publishing/manual-mover-preview")
def preview_manual_mover_signal(body: Dict[str, Any]):
    """Load the latest currently tagged main signal from the selected top-mover side."""
    universe = str(body.get("universe") or "both").lower()
    if universe not in ("both", "gainers", "losers"):
        return JSONResponse({"ok": False, "error": "Choose Top Gainers, Top Losers or Both."}, status_code=400)
    current_groups = _current_mover_groups(_cache)
    if current_groups is None:
        return JSONResponse({"ok": False, "error": "Current Binance Futures Top Movers data is stale. Refresh market data and try again."}, status_code=409)
    allowed_groups = {"GAINER", "LOSER"} if universe == "both" else {"GAINER" if universe == "gainers" else "LOSER"}
    current_changes = {}
    for group, key in (("GAINER", "gainers"), ("LOSER", "losers")):
        for row in list(_cache.get(key) or [])[:MOVER_MEMBERSHIP_PER_SIDE]:
            if isinstance(row, dict):
                symbol = _normalize_mover_symbol(row.get("symbol"))
                if symbol:
                    current_changes[symbol] = float(row.get("change") or 0)
    candidates = []
    for row in (_cache.get("signals") or []):
        if not isinstance(row, dict):
            continue
        symbol = _normalize_mover_symbol(row.get("symbol"))
        group = current_groups.get(symbol)
        if group in allowed_groups:
            candidate = dict(row)
            candidate["mover_group"] = group
            candidate["mover_change_pct"] = round(current_changes.get(symbol, 0.0), 2)
            candidates.append(candidate)
    if not candidates:
        return JSONResponse({"ok": False, "error": "No qualified main signal is currently available for the selected Top Movers group."}, status_code=404)
    candidates.sort(key=lambda row: (int(row.get("score") or 0), str(row.get("created_at") or "")), reverse=True)
    payload = candidates[0]
    settings = _get_social_publishing_settings()
    template_id = str(body.get("template_id") or settings.get("post_template_id") or "classic")
    custom_rows = settings.get("custom_post_templates") if isinstance(settings.get("custom_post_templates"), list) else []
    custom = next((row for row in custom_rows if isinstance(row, dict) and row.get("id") == template_id), None)
    if custom:
        message = social_publishing.render_custom_signal_post(payload, custom)
    else:
        if template_id not in social_publishing._SIGNAL_TEMPLATE_IDS:
            template_id = "classic"
        message = social_publishing.render_signal_post(payload, template_id,
            hashtag_mode=settings.get("hashtag_mode", "template"),
            follow_mode=settings.get("follow_mode", "template"))
    return {"ok": True, "symbol": payload.get("symbol"), "side": payload.get("side"),
            "mover_group": payload.get("mover_group"), "mover_change_pct": payload.get("mover_change_pct"),
            "score": payload.get("score"), "template_id": template_id, "text": message}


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
        clean["platforms"][name] = {key: merged[key] for key in ("enabled", "signals_enabled", "results_enabled", "win_enabled", "daily_summary_enabled",
            "result_filter", "min_profit_usdt", "max_loss_usdt", "running_enabled", "running_filter",
            "running_min_profit_usdt", "running_max_loss_usdt", "running_post_mode", "daily_limit", "min_gap_minutes")}
        for key in ("enabled", "signals_enabled", "results_enabled", "win_enabled", "daily_summary_enabled", "running_enabled"): clean["platforms"][name][key] = bool(clean["platforms"][name][key])
    clean["referral_code"] = str(body.get("referral_code") or "")[:80]
    try: clean["result_delay_minutes"] = max(0, min(60, int(body.get("result_delay_minutes", 2))))
    except (ValueError, TypeError): clean["result_delay_minutes"] = 2
    clean["manual_approval"] = False
    clean["signal_time_filter_enabled"] = bool(body.get("signal_time_filter_enabled", False))
    clean["signal_time_mode"] = body.get("signal_time_mode") if body.get("signal_time_mode") in ("ranges", "hours") else "ranges"
    clean["coin_repost_mode"] = body.get("coin_repost_mode") if body.get("coin_repost_mode") in ("daily_limit", "until_resolved") else "until_resolved"
    try: clean["coin_daily_limit"] = max(1, min(100, int(body.get("coin_daily_limit", 1))))
    except (ValueError, TypeError): clean["coin_daily_limit"] = 1
    allowed_templates = set(social_publishing._SIGNAL_TEMPLATE_IDS)
    clean["post_template_mode"] = body.get("post_template_mode") if body.get("post_template_mode") in ("default", "selected", "random") else "default"
    clean["post_template_id"] = body.get("post_template_id") if body.get("post_template_id") in allowed_templates else "classic"
    selected_templates = body.get("enabled_post_templates") if isinstance(body.get("enabled_post_templates"), list) else ["classic"]
    custom_rows = body.get("custom_post_templates") if isinstance(body.get("custom_post_templates"), list) else []
    clean_custom = []
    for row in custom_rows[:10]:
        if not isinstance(row, dict): continue
        template_id = str(row.get("id") or "").strip().lower()
        name = str(row.get("name") or "Custom template").strip()[:48]
        template_body = str(row.get("body") or "")[:5000]
        if not re.fullmatch(r"custom_[a-z0-9_]{1,32}", template_id):
            return JSONResponse({"ok": False, "error": "Custom template IDs must start with custom_ and use letters, numbers or underscores."}, status_code=400)
        if not template_body.strip():
            return JSONResponse({"ok": False, "error": "Custom template body cannot be empty."}, status_code=400)
        clean_custom.append({"id": template_id, "name": name, "body": template_body})
    if len({row["id"] for row in clean_custom}) != len(clean_custom):
        return JSONResponse({"ok": False, "error": "Custom template IDs must be unique."}, status_code=400)
    clean["custom_post_templates"] = clean_custom
    allowed_templates = allowed_templates | {row["id"] for row in clean_custom}
    clean["post_template_id"] = body.get("post_template_id") if body.get("post_template_id") in allowed_templates else "classic"
    clean["enabled_post_templates"] = [item for item in selected_templates if item in allowed_templates] or ["classic"]
    clean["hashtag_mode"] = body.get("hashtag_mode") if body.get("hashtag_mode") in ("template", "none", "light", "standard", "extended") else "template"
    clean["follow_mode"] = body.get("follow_mode") if body.get("follow_mode") in ("template", "always", "never") else "template"
    clean["mover_posting_enabled"] = bool(body.get("mover_posting_enabled", False))
    clean["mover_posting_universe"] = body.get("mover_posting_universe") if body.get("mover_posting_universe") in ("both", "gainers", "losers") else "both"
    clean["mover_posting_mode"] = body.get("mover_posting_mode") if body.get("mover_posting_mode") in ("schedule", "always") else "schedule"
    for key, fallback in (("mover_posting_start", "06:00"), ("mover_posting_end", "00:00")):
        value = str(body.get(key) or fallback)
        if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value):
            return JSONResponse({"ok": False, "error": "Use valid Bangladesh time in HH:MM format for Top Gainers/Losers posting."}, status_code=400)
        clean[key] = value
    if clean["mover_posting_start"] == clean["mover_posting_end"]:
        return JSONResponse({"ok": False, "error": "Top Gainers/Losers start and end times cannot be the same. Use Always ON for all-day posting."}, status_code=400)
    incoming_event_templates = body.get("event_post_templates") if isinstance(body.get("event_post_templates"), dict) else {}
    clean["event_post_templates"] = {}
    for category, allowed in social_publishing.EVENT_POST_TEMPLATE_OPTIONS.items():
        row = incoming_event_templates.get(category) if isinstance(incoming_event_templates.get(category), dict) else {}
        candidate = str(row.get("template_id") or "")
        default_id = next((item for item in allowed if item.endswith("_classic")), sorted(allowed)[0])
        clean["event_post_templates"][category] = {"template_id": candidate if candidate in allowed else default_id}
    clean["signal_time_ranges"] = []
    for row in (body.get("signal_time_ranges") if isinstance(body.get("signal_time_ranges"), list) else [])[:24]:
        if not isinstance(row, dict): continue
        start, end = str(row.get("from") or ""), str(row.get("to") or "")
        if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", start) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", end) or start == end:
            return JSONResponse({"ok": False, "error": "Use valid 24-hour time ranges; start and end cannot match."}, status_code=400)
        clean["signal_time_ranges"].append({"from": start, "to": end})
    hours = body.get("signal_time_hours") if isinstance(body.get("signal_time_hours"), list) else []
    clean["signal_time_hours"] = sorted({int(h) for h in hours if str(h).isdigit() and 0 <= int(h) <= 23})
    clean["signal_time_defaults_version"] = 1
    db.set_meta("social_publishing_settings", json.dumps(clean, separators=(",", ":")))
    credentials = social_publishing.credential_status()
    return {"ok": True, "settings": clean, "publishing_ready": {name: bool(row.get("configured")) for name, row in credentials.items()}}


@app.post("/api/social-publishing/credentials")
def save_social_publishing_credentials(body: Dict[str, Any]):
    platform = str(body.get("platform") or "").lower()
    try:
        return {"ok": True, "credentials": social_publishing.save_credentials(platform, body)}
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        return JSONResponse({"ok": False, "error": social_publishing.safe_error(exc)}, status_code=500)


@app.post("/api/social-publishing/test")
def test_social_publishing_connection(body: Dict[str, Any]):
    try:
        return social_publishing.test_connection(str(body.get("platform") or "").lower())
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        return JSONResponse({"ok": False, "error": social_publishing.safe_error(exc)}, status_code=400)


@app.post("/api/social-publishing/publish")
async def publish_social_post(
    platform: str = Form(...),
    text: str = Form(...),
    attachment: UploadFile | None = File(default=None),
):
    try:
        image_bytes = None
        filename = "attachment.png"
        content_type = "image/png"
        if attachment and attachment.filename:
            content_type = str(attachment.content_type or "").lower()
            if content_type not in ("image/jpeg", "image/png", "image/webp", "image/gif"):
                return JSONResponse({"ok": False, "error": "Only JPG, PNG, WEBP or GIF image attachments are supported"}, status_code=400)
            image_bytes = await attachment.read(8 * 1024 * 1024 + 1)
            if len(image_bytes) > 8 * 1024 * 1024:
                return JSONResponse({"ok": False, "error": "Image attachment must be 8 MB or smaller"}, status_code=413)
            filename = os.path.basename(attachment.filename) or "attachment"
            if not image_bytes:
                return JSONResponse({"ok": False, "error": "Selected image is empty"}, status_code=400)
        return social_publishing.publish_post(platform, text, image_bytes, filename, content_type)
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        return JSONResponse({"ok": False, "error": social_publishing.safe_error(exc)}, status_code=400)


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
    "scan_started_at": None, "scan_estimate_seconds": None,
    "scan_last_duration_seconds": None,
    "error": None, "scanned_count": 0,
    "gainers": [], "losers": [], "prices": {}, "movers_updated_at": 0.0,
    "auto_scan": True,
}
_spot_signal_cache: Dict[str, Any] = {"signals": [], "updated_at": 0.0, "scanning": False, "error": None, "scanned_count": 0, "universe_size": 0}
_spot_scan_lock = threading.Lock()
_SPOT_START_BALANCE = 1000.0
_spot_book: Dict[str, Any] = {"cash_usdt": _SPOT_START_BALANCE, "equity_usdt": _SPOT_START_BALANCE,
    "start_balance_usdt": _SPOT_START_BALANCE, "realized_pnl_usdt": 0.0, "positions": []}
_spot_book_lock = threading.RLock()
_spot_price_cache: Dict[str, float] = {}
_spot_auto_config: Dict[str, Any] = {"enabled": False, "amount_usd": 25.0, "max_open": 2,
    "min_score": 75, "max_daily_loss_pct": 2.0, "trade_style": "all",
    "dca_enabled": False, "dca_mode": "hybrid", "dca_gap_pct": 1.5,
    "dca_max_orders": 100, "dca_multiplier": 1.0, "dca_reference_mode": "original",
    "dca_zone_timeframe": "1h+4h", "dca_atr_multiplier": 1.0,
    "dca_confirmation_score": 2, "dca_fixed_fallback": True, "dca_cooldown_seconds": 300}
_spot_execution_config: Dict[str, Any] = {"enabled": False, "exchange": "binance", "mode": "demo"}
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
_scan_duration_samples: List[float] = []
_scan_max_leverage: Dict[str, Optional[int]] = {}
_daily_open_cache: Dict[str, Dict[str, float]] = {}
_symbol_price_precision: Dict[str, int] = {}
_symbol_qty_step: Dict[str, float] = {}
_market_structure_cache: Dict[str, Dict[str, Any]] = {}
_market_structure_refresh_at: Dict[str, float] = {}
_market_structure_rotation = 0
_daily_market_context_cache: Dict[str, Dict[str, Any]] = {}
_trade_indicator_refresh_at: Dict[str, float] = {}
_trade_indicator_frames: Dict[str, Dict[str, Any]] = {}
_trade_indicator_ws_calc_at: Dict[tuple, float] = {}
_trade_indicator_ws_last_at: Dict[tuple, float] = {}
_trade_indicator_binance_last_at: Dict[tuple, float] = {}
_trade_indicator_rest_candle_at: Dict[tuple, Any] = {}
_TRADE_INDICATOR_REST_REFRESH_SECONDS = 60.0
_TRADE_INDICATOR_REST_BATCH_SIZE = 4

_CACHE_BOUND_LOCK = threading.RLock()


def _bounded_cache_put(cache, key, value, limit):
    """Insert/update a cache entry and evict the oldest entry beyond its hard cap."""
    with _CACHE_BOUND_LOCK:
        cache.pop(key, None)
        cache[key] = value
        while len(cache) > max(1, int(limit)):
            cache.pop(next(iter(cache)), None)


_TRADE_INDICATOR_LOOP_SLEEP_SECONDS = 5.0
_TRADE_INDICATOR_WS_CALC_INTERVAL_SECONDS = 1.0
_open_trade_rotation = 0
_movers_advanced_cache: Dict[str, Any] = {"data": {}, "updated_at": 0.0, "updated_by_symbol": {}, "symbols": 0, "errors": 0, "retry_after": 0.0}
_movers_advanced_lock = threading.Lock()
MOVER_MEMBERSHIP_PER_SIDE = 20
MOVER_DATA_MAX_AGE_SECONDS = 300

def _order_flow_symbols():
    """Stream scanned Binance Futures candidates before V5 qualification.

    This avoids a circular dependency where V5 needs fresh CVD to qualify a
    signal, but the CVD stream previously subscribed only to already-qualified
    signals. Keep open positions first and the candidate list stable between scans.
    """
    open_symbols = sorted({
        _market_symbol_key(t.get("symbol")) for t in list(_trades.values())
        if t.get("status") == "OPEN" and t.get("symbol")
        and str(t.get("market_type") or "FUTURES").upper() == "FUTURES"
    })
    scan_symbols = sorted({
        _market_symbol_key(symbol) for symbol in (_cache.get("order_flow_scan_symbols") or [])
        if symbol
    })
    signal_symbols = sorted({
        _market_symbol_key(signal.get("symbol")) for signal in (_cache.get("signals") or [])
        if signal.get("symbol")
    })
    return list(dict.fromkeys(x for x in (open_symbols + scan_symbols + signal_symbols) if x))[:40]


def _freeze_trade_market_context(trade: Dict[str, Any]) -> None:
    """Freeze indicator and market context snapshots at the exact local close event."""
    snapshot_at = datetime.now(timezone.utc).isoformat()
    symbol = _market_symbol_key(str(trade.get("symbol") or ""))
    order_flow = get_order_flow_context(symbol)
    trade["closed_indicator_snapshot"] = {
        "signal_adx": trade.get("signal_adx"),
        "signal_rsi": trade.get("signal_rsi"),
        "signal_di_plus": trade.get("signal_di_plus"),
        "signal_di_minus": trade.get("signal_di_minus"),
        "signal_atr": trade.get("signal_atr"),
        "signal_vwap": trade.get("signal_vwap"),
        "signal_adx_direction": trade.get("signal_adx_direction", "FLAT"),
        "signal_rsi_direction": trade.get("signal_rsi_direction", "FLAT"),
        "timeframe_trends": {tf: (trade.get("timeframe_trends") or {}).get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")},
        "bias_1d": trade.get("bias_1d") or "N/A",
        "bias_4h": trade.get("bias_4h") or "N/A",
        "indicator_updated_at": trade.get("indicator_updated_at"),
        "funding_snapshot": order_flow.get("funding"),
    }
    trade["closed_indicator_snapshot_at"] = snapshot_at
    trade["indicator_frozen"] = True
    snapshot = dict(_market_structure_cache.get(symbol) or trade.get("market_structure") or {})
    order_flow = get_order_flow_context(symbol)
    snapshot.update(_daily_market_context_cache.get(symbol) or {})
    snapshot["order_flow"] = order_flow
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
        "signal_di_plus": trade.get("signal_di_plus"),
        "signal_di_minus": trade.get("signal_di_minus"),
        "signal_atr": trade.get("signal_atr"),
        "signal_vwap": trade.get("signal_vwap"),
        "signal_adx_direction": trade.get("signal_adx_direction", "FLAT"),
        "signal_rsi_direction": trade.get("signal_rsi_direction", "FLAT"),
        "timeframe_trends": dict(trade.get("timeframe_trends") or {}),
        "bias_1d": trade.get("bias_1d") or "N/A",
        "bias_4h": trade.get("bias_4h") or "N/A",
        "indicator_updated_at": trade.get("indicator_updated_at"),
        "funding_snapshot": order_flow.get("funding"),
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


def _multi_timeframe_support_resistance(frames: Dict[str, Any], price: float) -> Dict[str, Any]:
    """Nearest confirmed pivot support/resistance across 15m, 1h, 4h and 1d."""
    try:
        mark = float(price or 0)
        if mark <= 0:
            return {"support": None, "resistance": None}
        supports, resistances = [], []
        for timeframe in ("15m", "1h", "4h", "1d"):
            levels = _nearest_support_resistance(frames.get(timeframe), mark)
            if levels.get("support") is not None:
                supports.append((float(levels["support"]), timeframe))
            if levels.get("resistance") is not None:
                resistances.append((float(levels["resistance"]), timeframe))
        support = max(supports, key=lambda item: item[0]) if supports else (None, None)
        resistance = min(resistances, key=lambda item: item[0]) if resistances else (None, None)
        return {"support": support[0], "resistance": resistance[0],
                "support_timeframe": support[1], "resistance_timeframe": resistance[1]}
    except (TypeError, ValueError, KeyError, IndexError, OverflowError):
        return {"support": None, "resistance": None}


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
    positions = [position for position in positions if position.get("status") == "OPEN"]
    if not positions:
        return
    key = _market_symbol_key(symbol)
    now = time_mod.monotonic()
    last_refresh = _trade_indicator_refresh_at.get(key)
    if last_refresh is not None and now - float(last_refresh) < _TRADE_INDICATOR_REST_REFRESH_SECONDS:
        return
    _bounded_cache_put(_trade_indicator_refresh_at, key, now, 300)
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
    _bounded_cache_put(_trade_indicator_frames, key, {tf: frame.copy() for tf, frame in frames.items()}, 150)
    trends = _timeframe_trend_map(frames)
    # Keep the active UTC daily candle context from get_daily_market_context().
    # The indicator frames below intentionally contain completed candles only.
    def _indicator_value(frame, column):
        try:
            if frame is None or len(frame) < 52:
                return None
            # BinanceClient.fetch_ohlcv already returns completed candles.
            # Do not drop a second candle: that made REST fallback one full bar stale.
            completed = add_indicators(frame.copy())
            value = float(get_latest(completed).get(column))
            precision = 8 if column == "atr" else 1
            return round(value, precision) if value == value and abs(value) != float("inf") else None
        except (TypeError, ValueError, KeyError, OverflowError):
            return None
    def _direction(frame, column):
        try:
            if frame is None or len(frame) < 52:
                return "FLAT"
            # The REST frame is already closed-candle-only.
            completed = add_indicators(frame.copy())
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
        live_price = float(position.get("current_price") or _cache.get("prices", {}).get(key) or 0)
        if live_price > 0:
            sr_levels = _multi_timeframe_support_resistance(frames, live_price)
            market_snapshot = dict(position.get("market_structure") or _market_structure_cache.get(key) or {})
            market_snapshot.update(sr_levels)
            position["market_structure"] = market_snapshot
            _bounded_cache_put(_market_structure_cache, key, market_snapshot, 300)
        # REST is a candle-close fallback only. Each timeframe is independently
        # guarded so a healthy 5m stream cannot mask a stale 1h/4h stream.
        previous = dict(position.get("timeframe_trends") or {})
        previous.update({tf: trend for tf, trend in trends.items() if trend != "N/A"})
        position["timeframe_trends"] = {tf: previous.get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")}
        adx_tf = "1h" if style == "scalp" else "4h"
        rsi_tf = "15m" if style == "scalp" else "4h" if style == "swing" else "1h"
        entry_tf = str(position.get("entry_timeframe") or {"scalp": "5m", "day": "15m", "swing": "1h"}.get(style, "15m")).lower()
        rest_updated = False
        def _rest_candle_is_new(tf):
            frame = frames.get(tf)
            if frame is None or len(frame) < 52:
                return False
            try:
                candle_at = frame.index[-1]
                cache_key = (key, tf, id(position))
                ws_key = (key, tf)
                # Only Binance activity suppresses REST candle-close fallback; Bybit is backup-only.
                ws_fresh = (time_mod.monotonic() - _trade_indicator_binance_last_at.get(ws_key, 0.0)) < 15.0
                if ws_fresh or _trade_indicator_rest_candle_at.get(cache_key) == candle_at:
                    return False
                _bounded_cache_put(_trade_indicator_rest_candle_at, cache_key, candle_at, 600)
                return True
            except (TypeError, ValueError, IndexError):
                return False
        rest_new_frames = {tf: _rest_candle_is_new(tf) for tf in {adx_tf, rsi_tf, entry_tf}}
        if rest_new_frames.get(adx_tf):
            adx_frame = frames.get(adx_tf)
            for field, column in (("signal_adx", "adx"), ("signal_di_plus", "di_plus"), ("signal_di_minus", "di_minus")):
                value = _indicator_value(adx_frame, column)
                if value is not None:
                    position[field] = value
            position["signal_adx_direction"] = _direction(adx_frame, "adx")
            rest_updated = True
        if rest_new_frames.get(rsi_tf):
            rsi_frame = frames.get(rsi_tf)
            value = _indicator_value(rsi_frame, "rsi")
            if value is not None:
                position["signal_rsi"] = value
            position["signal_rsi_direction"] = _direction(rsi_frame, "rsi")
            rest_updated = True
        if rest_new_frames.get(entry_tf):
            entry_frame = frames.get(entry_tf)
            value = _indicator_value(entry_frame, "atr")
            if value is not None:
                position["signal_atr"] = value
            vwap_value = _indicator_value(entry_frame, "vwap")
            if vwap_value is not None:
                position["signal_vwap"] = vwap_value
            rest_updated = True
        management_tf = str(position.get("smart_trailing_timeframe") or "15m").lower()
        if rest_updated:
            position["indicator_source"] = "REST_CANDLE_CLOSE"
            position["indicator_exchange"] = "BINANCE_FUTURES"
            position["indicator_updated_at"] = stamp
        management_frame = frames.get(management_tf)
        if management_frame is not None and len(management_frame) >= 50:
            try:
                # Only the last completed candle is allowed to move a protective stop.
                # management_frame is already filtered to completed candles by BinanceClient.
                completed = add_indicators(management_frame.copy())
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
        if rest_updated:
            position["indicator_updated_at"] = stamp
        db.save_trade(position)



def trade_indicator_loop():
    """Warm and refresh indicator history for active signals and open trades."""
    client = None
    cursor = 0
    while _monitor_running:
        try:
            grouped = {}
            for position in list(_trades.values()):
                if position.get("status") == "OPEN" and position.get("symbol"):
                    key = _market_symbol_key(position["symbol"])
                    grouped.setdefault(key, []).append(position)
            symbols = _active_trade_indicator_symbols()
            if symbols:
                if client is None:
                    client = BinanceClient(futures=True)
                batch = [symbols[(cursor + offset) % len(symbols)] for offset in range(min(_TRADE_INDICATOR_REST_BATCH_SIZE, len(symbols)))]
                cursor = (cursor + len(batch)) % len(symbols)
                for symbol in batch:
                    _refresh_open_trade_indicators(client, symbol, grouped.get(symbol, []))
                    if client.rate_limited:
                        # A rate-limited CCXT client stays marked as limited. Recreate
                        # it on the next pass so REST candle fallback can recover.
                        try:
                            client.exchange.close()
                        except Exception:
                            pass
                        client = None
                        break
            time_mod.sleep(_TRADE_INDICATOR_LOOP_SLEEP_SECONDS)
        except Exception as exc:
            print(f"[trade-indicators] background refresh failed: {exc}")
            time_mod.sleep(12)



def _active_trade_indicator_symbols():
    return sorted({
        _market_symbol_key(position.get("symbol")).upper()
        for position in list(_trades.values())
        if position.get("status") == "OPEN" and position.get("symbol")
    } - {""})


def _active_trade_indicator_streams():
    """Subscribe only to the timeframes that currently open trades consume."""
    streams = set()
    allowed = {"5m", "15m", "1h", "4h", "1d"}
    for position in list(_trades.values()):
        if position.get("status") != "OPEN" or not position.get("symbol"):
            continue
        symbol = _market_symbol_key(position.get("symbol")).lower()
        if not symbol:
            continue
        style = str(position.get("trade_style") or "day").lower()
        adx_tf = "1h" if style == "scalp" else "4h"
        rsi_tf = "15m" if style == "scalp" else "4h" if style == "swing" else "1h"
        entry_tf = str(position.get("entry_timeframe") or {
            "scalp": "5m", "day": "15m", "swing": "1h"
        }.get(style, "15m")).lower()
        management_tf = str(position.get("smart_trailing_timeframe") or "15m").lower()
        for timeframe in {adx_tf, rsi_tf, entry_tf, management_tf} & allowed:
            streams.add(f"{symbol}@kline_{timeframe}")
    return sorted(streams)



def _active_trade_indicator_bybit_topics():
    """Mirror Binance's minimal open-trade timeframe set for the Bybit backup feed."""
    intervals = {"5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"}
    topics = []
    for stream in _active_trade_indicator_streams():
        try:
            symbol, timeframe = stream.split("@kline_", 1)
        except ValueError:
            continue
        interval = intervals.get(timeframe)
        if symbol and interval:
            topics.append(f"kline.{interval}.{symbol}")
    return sorted(set(topics))


def _apply_trade_indicator_kline(symbol: str, timeframe: str, candle: Dict[str, Any], source: str = "BINANCE") -> None:
    """Update intrabar indicators from the preferred live feed; only Binance confirms candle closes."""
    key = _market_symbol_key(symbol)
    source = str(source or "BINANCE").upper()
    now = time_mod.monotonic()
    if not any(
        position.get("status") == "OPEN" and _market_symbol_key(position.get("symbol")) == key
        for position in _trades.values()
    ):
        return
    cache_key = (key, timeframe)
    if source == "BINANCE":
        _bounded_cache_put(_trade_indicator_binance_last_at, cache_key, now, 600)
    elif source == "BYBIT" and now - _trade_indicator_binance_last_at.get(cache_key, 0.0) < 3.0:
        return  # Binance is healthy; ignore backup ticks to prevent venue mixing.
    calc_key = (key, timeframe, source)
    if now - _trade_indicator_ws_calc_at.get(calc_key, 0.0) < _TRADE_INDICATOR_WS_CALC_INTERVAL_SECONDS:
        return
    _bounded_cache_put(_trade_indicator_ws_calc_at, calc_key, now, 900)
    base_frame = (_trade_indicator_frames.get(key) or {}).get(timeframe)
    if base_frame is None or len(base_frame) < 52:
        return
    try:
        live_frame = base_frame.copy()
        candle_time = pd.to_datetime(int(candle.get("t")), unit="ms")
        # Ignore delayed ticks from an older candle; never roll the cache backwards.
        if len(live_frame.index) and candle_time < live_frame.index[-1]:
            return
        columns = ["open", "high", "low", "close", "volume"]
        values = [float(candle[name]) for name in ("o", "h", "l", "c", "v")]
        live_frame.loc[candle_time, columns] = values
        live_frame = live_frame.sort_index()
        # Carry the forming candle forward so the next candle starts from a complete,
        # contiguous history instead of waiting for the next REST refresh.
        keep = max(60, int(config.CANDLE_LIMIT.get(timeframe, 120)))
        _indicator_cache = _trade_indicator_frames.get(key) or {}
        _bounded_cache_put(_indicator_cache, timeframe, live_frame.iloc[-keep:].copy(), 5)
        _bounded_cache_put(_trade_indicator_frames, key, _indicator_cache, 150)
        enriched = add_indicators(live_frame)
        row, previous = get_latest(enriched), get_prev(enriched, 1)
        if not row:
            return

        def _finite_value(source, name):
            try:
                value = float(source.get(name))
                return value if value == value and abs(value) != float("inf") else None
            except (TypeError, ValueError, AttributeError):
                return None

        stamp = datetime.now(timezone.utc).isoformat()
        candle_closed = source == "BINANCE" and bool(candle.get("x"))
        for position in list(_trades.values()):
            if position.get("status") != "OPEN" or _market_symbol_key(position.get("symbol")) != key:
                continue
            style = str(position.get("trade_style") or "day").lower()
            adx_tf = "1h" if style == "scalp" else "4h"
            rsi_tf = "15m" if style == "scalp" else "4h" if style == "swing" else "1h"
            entry_tf = str(position.get("entry_timeframe") or {"scalp": "5m", "day": "15m", "swing": "1h"}.get(style, "15m")).lower()
            management_tf = str(position.get("smart_trailing_timeframe") or "15m").lower()
            indicator_updated = timeframe in (adx_tf, rsi_tf, entry_tf, management_tf)
            if timeframe == adx_tf:
                for field, column in (("signal_adx", "adx"), ("signal_di_plus", "di_plus"), ("signal_di_minus", "di_minus")):
                    value = _finite_value(row, column)
                    if value is not None:
                        position[field] = round(value, 1)
                current_adx, previous_adx = _finite_value(row, "adx"), _finite_value(previous, "adx")
                if current_adx is not None and previous_adx is not None:
                    delta = current_adx - previous_adx
                    position["signal_adx_direction"] = "UP" if delta > 0.10 else "DOWN" if delta < -0.10 else "FLAT"
            if timeframe == rsi_tf:
                value = _finite_value(row, "rsi")
                if value is not None:
                    position["signal_rsi"] = round(value, 1)
                current_rsi, previous_rsi = _finite_value(row, "rsi"), _finite_value(previous, "rsi")
                if current_rsi is not None and previous_rsi is not None:
                    delta = current_rsi - previous_rsi
                    position["signal_rsi_direction"] = "UP" if delta > 0.05 else "DOWN" if delta < -0.05 else "FLAT"
            if timeframe == entry_tf:
                value = _finite_value(row, "atr")
                if value is not None:
                    position["signal_atr"] = round(value, 8)
                vwap_value = _finite_value(row, "vwap")
                if vwap_value is not None:
                    position["signal_vwap"] = round(vwap_value, 12)
            if timeframe == management_tf:
                management_atr = _finite_value(row, "atr")
                management_supertrend = _finite_value(row, "supertrend")
                management_direction = _finite_value(row, "supertrend_direction")
                if management_atr is not None:
                    position["management_atr"] = round(management_atr, 8)
                if management_supertrend is not None:
                    position["management_supertrend"] = round(management_supertrend, 8)
                if management_direction is not None:
                    position["management_supertrend_direction"] = int(management_direction)
                position["management_indicator_timeframe"] = management_tf
            if indicator_updated:
                if source == "BINANCE":
                    _bounded_cache_put(_trade_indicator_ws_last_at, (key, timeframe), time_mod.monotonic(), 600)
                position["indicator_source"] = "WEBSOCKET" if source == "BINANCE" else "WEBSOCKET_BACKUP"
                position["indicator_exchange"] = "BINANCE_FUTURES" if source == "BINANCE" else "BYBIT_LINEAR"
                position["indicator_live_timeframe"] = timeframe
                position["indicator_updated_at"] = stamp
            # Persist candle-close snapshots only; intrabar updates stay in RAM.
            if candle_closed and indicator_updated:
                db.save_trade(position)

    except Exception as exc:
        print(f"[trade-indicator-ws] {key} {timeframe}: {exc}")


def trade_indicator_websocket_loop():
    """Subscribe to live Futures klines; REST-based completed candles remain the fallback."""
    while _monitor_running:
        connection = None
        streams = _active_trade_indicator_streams()
        if not streams:
            time_mod.sleep(2)
            continue
        try:
            import websocket
            url = "wss://fstream.binance.com/market/stream?streams=" + "/".join(streams)
            connection = websocket.create_connection(url, timeout=5, enable_multithread=True)
            connection.settimeout(1)
            last_message_at = time_mod.monotonic()
            print(f"[trade-indicator-ws] connected to {len(streams)} kline streams")
            while _monitor_running:
                if _active_trade_indicator_streams() != streams:
                    break
                try:
                    raw = connection.recv()
                except websocket.WebSocketTimeoutException:
                    if time_mod.monotonic() - last_message_at >= 15.0:
                        print("[trade-indicator-ws] no market messages for 15s; reconnecting")
                        break
                    continue
                if not raw:
                    break
                last_message_at = time_mod.monotonic()
                payload = json.loads(raw)
                data = payload.get("data", payload) if isinstance(payload, dict) else {}
                kline = data.get("k") if isinstance(data, dict) else None
                if not isinstance(kline, dict):
                    continue
                _apply_trade_indicator_kline(
                    str(kline.get("s") or data.get("s") or ""),
                    str(kline.get("i") or ""),
                    kline,
                )
        except Exception as exc:
            print(f"[trade-indicator-ws] disconnected; REST fallback remains active: {exc}")
            time_mod.sleep(5)
        finally:
            try:
                if connection is not None:
                    connection.close()
            except Exception:
                pass


def trade_indicator_bybit_websocket_loop():
    """Bybit V5 is intrabar-only backup; Binance remains the sole candle-close authority."""
    while _monitor_running:
        connection = None
        topics = _active_trade_indicator_bybit_topics()
        if not topics:
            time_mod.sleep(2)
            continue
        try:
            import websocket
            connection = websocket.create_connection(
                "wss://stream.bybit.com/v5/public/linear", timeout=5, enable_multithread=True)
            connection.settimeout(1)
            for offset in range(0, len(topics), 10):
                connection.send(json.dumps({"op": "subscribe", "args": topics[offset:offset + 10]}))
            print(f"[trade-indicator-bybit] connected backup for {len(topics)} kline topics")
            last_message_at = time_mod.monotonic()
            last_ping_at = last_message_at
            while _monitor_running:
                if _active_trade_indicator_bybit_topics() != topics:
                    break
                now = time_mod.monotonic()
                if now - last_ping_at >= 20:
                    connection.send(json.dumps({"op": "ping"}))
                    last_ping_at = now
                try:
                    raw = connection.recv()
                except websocket.WebSocketTimeoutException:
                    if time_mod.monotonic() - last_message_at >= 30:
                        print("[trade-indicator-bybit] no backup messages for 30s; reconnecting")
                        break
                    continue
                if not raw:
                    break
                last_message_at = time_mod.monotonic()
                payload = json.loads(raw)
                topic = str(payload.get("topic") or "")
                if not topic.startswith("kline.") or not isinstance(payload.get("data"), list):
                    continue
                parts = topic.split(".")
                if len(parts) != 3:
                    continue
                interval = {"5": "5m", "15": "15m", "60": "1h", "240": "4h", "D": "1d"}.get(parts[1])
                if not interval:
                    continue
                for item in payload.get("data") or []:
                    if not isinstance(item, dict):
                        continue
                    # Bybit confirm is deliberately ignored: only Binance may close a candle.
                    candle = {
                        "t": item.get("start"), "o": item.get("open"), "h": item.get("high"),
                        "l": item.get("low"), "c": item.get("close"), "v": item.get("volume"),
                        "x": False,
                    }
                    if candle["t"] is None or any(candle[k] is None for k in ("o", "h", "l", "c", "v")):
                        continue
                    _apply_trade_indicator_kline(parts[2], interval, candle, source="BYBIT")
        except Exception as exc:
            print(f"[trade-indicator-bybit] backup disconnected: {str(exc)[:180]}")
            time_mod.sleep(5)
        finally:
            try:
                if connection is not None:
                    connection.close()
            except Exception:
                pass


_bot_config = {
    "enabled": False, "symbols": "", "mover_universe": "all", "min_score": 75, "min_quality": "A",
    "amount_usd": 50.0, "max_open": 2, "trailing_pct": 0.0,
    "exit_on_opposite": True, "hedge_opposite_enabled": False, "trade_style": "day",
    "cooldown_minutes": 60, "max_symbol_trades_day": 2, "max_daily_loss_pct": 2.0,
    "min_rr": 1.5, "direction": "both", "entry_mode": "market", "entry_offset_pct": 0.2,
    "advanced_enabled": False, "advanced_sl_pct": 0.0, "advanced_tp1_pct": 0.0,
    "advanced_tp2_pct": 0.0, "advanced_limit_offset_pct": 0.0,
    "advanced_profit_lock": False, "advanced_profit_activation_pct": 0.8,
    "advanced_profit_callback_pct": 0.3, "dca_range_min_pct": 0.0,
    "dca_range_max_pct": 0.0, "dca_enabled": False, "dca_gap_pct": 1.5,
    "dca_max_orders": 2, "dca_multiplier": 1.0, "dca_reference_mode": "original",
    "dca_smart_catchup": True, "dca_mode": "traditional", "dca_zone_timeframe": "1h+4h",
    "dca_atr_multiplier": 1.0, "dca_confirmation_score": 2, "dca_fixed_fallback": True,
    "dca_cooldown_seconds": 300, "scalp_full_exit": False, "scalp_tp_pct": 0.5,
    "scalp_sl_pct": 1.0, "smart_trailing_mode": "off",
    "smart_trailing_activation_pct": 0.8, "smart_trailing_atr_multiplier": 2.0,
    "smart_trailing_timeframe": "15m",
    "schedule_enabled": False, "schedule_start": "", "schedule_end": "",
    "schedule_timezone": "Asia/Dhaka",
}
_auto_trade_runtime = {}
_auto_trade_runtime_lock = threading.RLock()

def _restore_auto_trade_config(raw):
    """Load persisted Auto Trade settings without changing legacy defaults."""
    try:
        saved = json.loads(raw or "{}") if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        saved = {}
    restored = dict(saved) if isinstance(saved, dict) else {}
    restored.setdefault("entry_mode", "offset_limit" if float(restored.get("advanced_limit_offset_pct") or 0) > 0 else "market")
    restored.setdefault("entry_offset_pct", float(restored.get("advanced_limit_offset_pct") or 0.2))
    restored.setdefault("mover_universe", "all")
    if str(restored.get("mover_universe") or "all").strip().lower() not in ("all", "both", "gainers", "losers"):
        restored["mover_universe"] = "all"
    else:
        restored["mover_universe"] = str(restored.get("mover_universe") or "all").strip().lower()
    return restored


def _auto_trade_schedule_status(cfg=None, now=None):
    """Return whether new entries are allowed by the optional Asia/Dhaka window."""
    cfg = cfg if isinstance(cfg, dict) else _bot_config
    if not bool(cfg.get("schedule_enabled")):
        return True, "Schedule OFF"
    try:
        zone = ZoneInfo("Asia/Dhaka")
        current = now.astimezone(zone) if now is not None else datetime.now(zone)
        start_raw = str(cfg.get("schedule_start") or "").strip()
        end_raw = str(cfg.get("schedule_end") or "").strip()
        if not start_raw or not end_raw:
            return False, "Schedule ON but start/end date-time is missing"
        def parse_local(raw):
            value = datetime.fromisoformat(raw)
            if value.tzinfo is None:
                value = value.replace(tzinfo=zone)
            return value.astimezone(zone)
        start = parse_local(start_raw)
        end = parse_local(end_raw)
        if end <= start:
            return False, "Schedule end must be later than start"
        if current < start:
            return False, "Waiting for scheduled start ┬╖ " + start.strftime("%Y-%m-%d %H:%M")
        if current > end:
            return False, "Scheduled window has ended"
        return True, "Scheduled entry window active"
    except Exception:
        return False, "Invalid schedule date/time ┬╖ use Bangladesh local time"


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
    market_type: str = "FUTURES"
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
    dca_mode: Optional[str] = "traditional"
    dca_zone_timeframe: Optional[str] = "1h+4h"
    dca_atr_multiplier: Optional[float] = 1.0
    dca_confirmation_score: Optional[int] = 2
    dca_fixed_fallback: bool = True
    dca_cooldown_seconds: Optional[int] = 300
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
    signal_di_plus: Optional[float] = None
    signal_di_minus: Optional[float] = None
    signal_atr: Optional[float] = None
    signal_vwap: Optional[float] = None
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


class SpotPaperCreate(BaseModel):
    symbol: str
    entry: float
    stop_loss: float
    tp1: float
    tp2: Optional[float] = None
    notional: float = Field(default=50.0, gt=0, le=1000000)
    order_type: str = "MARKET"
    limit_price: Optional[float] = None
    scale_mode: Optional[str] = None
    scale_orders: Optional[int] = None
    scale_lower_price: Optional[float] = None
    scale_upper_price: Optional[float] = None
    dca_enabled: bool = False
    dca_mode: str = "hybrid"
    dca_gap_pct: float = 1.5
    dca_max_orders: int = 100
    dca_multiplier: float = 1.0
    dca_reference_mode: str = "original"
    dca_zone_timeframe: str = "1h+4h"
    dca_atr_multiplier: float = 1.0
    dca_confirmation_score: int = 2
    dca_fixed_fallback: bool = True
    dca_cooldown_seconds: int = 300


class SpotFundsAdjustment(BaseModel):
    action: str
    amount: float = Field(gt=0)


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
    open_positions = [t for t in _trades.values() if t.get("status") == "OPEN"]
    u = sum(float(t.get("unrealized_pnl") or 0) for t in open_positions)
    used_margin = sum(max(0.0, float(t.get("margin") or 0)) for t in open_positions)
    equity = float(_account.get("balance") or 0) + u
    _account["used_margin"] = round(used_margin, 2)
    _account["equity"] = round(equity, 2)
    _account["available_balance"] = round(max(0.0, equity - used_margin), 2)


def _closed_trade_pnl(trade: Dict[str, Any]) -> float:
    """Recorded realized PnL, with price-based fallback for legacy closed trades."""
    if trade.get("exchange_executions") and trade.get("pnl_sync_pending"):
        confirmed = [
            float(row.get("net_realized_pnl"))
            for row in (trade.get("exchange_executions") or {}).values()
            if row.get("net_realized_pnl") is not None
        ]
        return round(sum(confirmed), 8) if confirmed else 0.0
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


def _stats(market_type: Optional[str] = None) -> Dict[str, Any]:
    scoped_trades = list(_trades.values())
    if market_type:
        requested_market = str(market_type).upper()
        scoped_trades = [t for t in scoped_trades
                         if str(t.get("market_type") or "FUTURES").upper() == requested_market]
    closed = [t for t in scoped_trades if t.get("status") == "CLOSED" and t.get("hit") != "RESET"]
    pnl_values = [_closed_trade_pnl(t) for t in closed]
    wins = sum(1 for pnl in pnl_values if pnl > 0)
    losses = sum(1 for pnl in pnl_values if pnl < 0)
    breakeven = len(closed) - wins - losses
    open_trades = [t for t in scoped_trades if t.get("status") == "OPEN"]
    realized_open_pnl = sum(
        sum(float(row.get("net_realized_pnl")) for row in (t.get("exchange_executions") or {}).values()
            if row.get("net_realized_pnl") is not None)
        if t.get("exchange_executions") else float(t.get("realized_pnl") or 0)
        for t in open_trades
    )
    total_pnl = sum(pnl_values) + realized_open_pnl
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
        "realized_open_pnl": round(realized_open_pnl, 2),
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


def _traditional_dca_trigger_plan(position: Dict[str, Any], mark: float, cfg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Original percentage-gap DCA trigger; references remain backward compatible."""
    try:
        mark = float(mark or 0)
        entry = float(position.get("entry") or 0)
        side = str(position.get("side") or "").upper()
        adds = int(position.get("dca_count") or 0)
        if mark <= 0 or entry <= 0 or side not in ("LONG", "SHORT"):
            return None
        gap = max(0.1, min(float(cfg.get("dca_gap_pct") or 1.5), 20.0)) / 100.0
        max_adds = max(1, min(int(cfg.get("dca_max_orders") or 2), 100))
        if adds >= max_adds or position.get("auto_dca_pending"):
            return None
        history = position.get("dca_history") or []
        ref_mode = str(cfg.get("dca_reference_mode") or position.get("dca_reference_mode") or "original").lower()
        if ref_mode not in ("original", "average", "last"):
            ref_mode = "original"
        original = float(position.get("original_entry") or position.get("dca_reference_entry") or
                         (history[0].get("price") if history else entry) or entry)
        step = max(1, int(position.get("dca_next_step") or (adds + 1)))
        if ref_mode == "original":
            anchor, threshold = original, gap * step
        elif ref_mode == "average":
            anchor, threshold = entry, gap
        else:
            anchor = float(position.get("previous_dca_fill") or
                           (history[-1].get("price") if history else entry) or entry)
            threshold = gap
        if anchor <= 0:
            return None
        triggered = mark <= anchor * (1 - threshold) if side == "LONG" else mark >= anchor * (1 + threshold)
        if bool(cfg.get("dca_smart_catchup", position.get("dca_smart_catchup", True))) and ref_mode != "original" and position.get("dca_wait_rearm"):
            recovered = mark >= anchor * (1 - threshold) if side == "LONG" else mark <= anchor * (1 + threshold)
            if recovered:
                position["dca_wait_rearm"] = False
            return None
        adverse_pct = ((original - mark) / original * 100.0) if side == "LONG" else ((mark - original) / original * 100.0)
        range_min = max(0.0, float(cfg.get("dca_range_min_pct") or 0))
        range_max = max(0.0, float(cfg.get("dca_range_max_pct") or 0))
        lower, upper = float(position.get("dca_lower_price") or 0), float(position.get("dca_upper_price") or 0)
        in_range = (not lower or mark >= lower) and (not upper or mark <= upper)
        if not triggered or adverse_pct < range_min or (range_max and adverse_pct > range_max) or not in_range:
            return None
        return {"step": step, "adds": adds, "original": original, "ref_mode": ref_mode,
                "anchor": anchor, "adverse_pct": adverse_pct, "gap": gap,
                "trigger_mode": "TRADITIONAL", "reason": f"Fixed {gap * 100:.2f}% gap from {ref_mode} reference"}
    except (TypeError, ValueError, OverflowError, IndexError, AttributeError):
        return None


def _dca_swing_zone(frame, side, mark, timeframe):
    """Find the nearest confirmed swing support/resistance from completed candles."""
    if frame is None or len(frame) < 35:
        return None
    try:
        data = frame.copy().sort_index()
        # Exclude the currently-forming candle; pivot points use only completed bars.
        if len(data) > 35:
            data = data.iloc[:-1]
        highs = pd.to_numeric(data["high"], errors="coerce")
        lows = pd.to_numeric(data["low"], errors="coerce")
        closes = pd.to_numeric(data["close"], errors="coerce")
        volumes = pd.to_numeric(data["volume"], errors="coerce") if "volume" in data else pd.Series(0.0, index=data.index)
        previous_close = closes.shift(1)
        true_range = pd.concat([(highs - lows), (highs - previous_close).abs(),
                                (lows - previous_close).abs()], axis=1).max(axis=1)
        atr_series = true_range.rolling(14).mean()
        atr = float(atr_series.iloc[-1])
        if not (atr > 0 and mark > 0):
            return None
        start = max(2, len(data) - 55)
        pivots = []
        for i in range(start, len(data) - 2):
            lo_window = float(lows.iloc[i-2:i+3].min())
            hi_window = float(highs.iloc[i-2:i+3].max())
            if side == "LONG":
                value = float(lows.iloc[i])
                if value <= lo_window and value < mark:
                    pivots.append((value, str(data.index[i])))
            else:
                value = float(highs.iloc[i])
                if value >= hi_window and value > mark:
                    pivots.append((value, str(data.index[i])))
        if not pivots:
            return None
        center, pivot_time = (max(pivots, key=lambda x: x[0]) if side == "LONG" else min(pivots, key=lambda x: x[0]))
        half_width = max(atr * 0.22, mark * 0.0005)
        delta = closes.diff()
        gains = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
        losses = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
        rs = gains / losses.replace(0, float("nan"))
        rsi = 100 - (100 / (1 + rs))
        last_rsi = float(rsi.iloc[-1]) if pd.notna(rsi.iloc[-1]) else 50.0
        prev_rsi = float(rsi.iloc[-2]) if len(rsi) > 1 and pd.notna(rsi.iloc[-2]) else last_rsi
        vol_avg = float(volumes.iloc[-21:-1].mean()) if len(volumes) > 21 else 0.0
        vol_last = float(volumes.iloc[-1] or 0)
        return {
            "timeframe": timeframe, "center": center, "pivot_time": pivot_time,
            "lower": center - half_width, "upper": center + half_width,
            "atr": atr, "last_open": float(data["open"].iloc[-1]),
            "last_close": float(closes.iloc[-1]), "last_high": float(highs.iloc[-1]),
            "last_low": float(lows.iloc[-1]), "rsi": last_rsi, "previous_rsi": prev_rsi,
            "volume_ratio": (vol_last / vol_avg) if vol_avg > 0 else 0.0,
        }
    except (TypeError, ValueError, KeyError, IndexError, OverflowError):
        return None


def _hybrid_smart_dca_plan(position, mark, cfg):
    """1H+4H confluence, ATR-sized zones and live confirmation; fallback only if data is absent."""
    key = _market_symbol_key(position.get("symbol"))
    frames = _trade_indicator_frames.get(key) or {}
    side = str(position.get("side") or "").upper()
    zone_1h = _dca_swing_zone(frames.get("1h"), side, float(mark or 0), "1H")
    zone_4h = _dca_swing_zone(frames.get("4h"), side, float(mark or 0), "4H")
    if not zone_1h or not zone_4h:
        return {"fallback": True, "reason": "1H/4H zone history unavailable; Fixed % fallback"}
    tolerance = max(zone_1h["atr"], zone_4h["atr"]) * 1.5
    if abs(zone_1h["center"] - zone_4h["center"]) > tolerance:
        return {"wait": True, "reason": "1H and 4H zones are not aligned"}
    center = zone_4h["center"] * 0.6 + zone_1h["center"] * 0.4
    zone_id = f"{side}:{zone_4h['pivot_time']}:{zone_1h['pivot_time']}"
    raw_cooldown = cfg.get("dca_cooldown_seconds", position.get("dca_cooldown_seconds", 300))
    cooldown = max(0, min(int(300 if raw_cooldown is None else raw_cooldown), 3600))
    last_fill_at = position.get("dca_last_filled_at")
    if last_fill_at and cooldown:
        try:
            elapsed = (datetime.now(timezone.utc) - datetime.fromisoformat(str(last_fill_at))).total_seconds()
            if elapsed < cooldown:
                return {"wait": True, "reason": f"DCA cooldown active ({int(cooldown - elapsed)}s remaining)"}
        except Exception:
            pass
    atr_multiplier = max(0.5, min(float(cfg.get("dca_atr_multiplier") or 1.0), 3.0))
    half_width = max((zone_1h["upper"] - zone_1h["lower"]) / 2,
                     (zone_4h["upper"] - zone_4h["lower"]) / 2) * atr_multiplier
    lower, upper = center - half_width, center + half_width
    lower_limit, upper_limit = float(position.get("dca_lower_price") or 0), float(position.get("dca_upper_price") or 0)
    if (lower_limit and mark < lower_limit) or (upper_limit and mark > upper_limit):
        return {"wait": True, "reason": "Outside configured DCA price range"}
    mark = float(mark or 0)
    last_zone_id = position.get("dca_last_zone_id")
    if last_zone_id == zone_id and not position.get("dca_zone_rearmed"):
        outside_zone = mark < lower - zone_1h["atr"] * 0.5 or mark > upper + zone_1h["atr"] * 0.5
        if outside_zone:
            position["dca_zone_rearmed"] = True
        else:
            return {"wait": True, "reason": "This Smart DCA zone has already been used; waiting for a fresh retest"}
    if side == "LONG":
        invalidated = zone_1h["last_close"] < lower - zone_1h["atr"] * 0.5
        touched = zone_1h["last_low"] <= upper and lower - zone_1h["atr"] * 0.25 <= mark <= upper + zone_1h["atr"] * 0.35
        candle_ok = zone_1h["last_close"] > zone_1h["last_open"] and zone_1h["last_close"] >= center
        rsi_ok = zone_1h["rsi"] >= zone_1h["previous_rsi"] and zone_1h["rsi"] >= 35
    else:
        invalidated = zone_1h["last_close"] > upper + zone_1h["atr"] * 0.5
        touched = zone_1h["last_high"] >= lower and lower - zone_1h["atr"] * 0.35 <= mark <= upper + zone_1h["atr"] * 0.25
        candle_ok = zone_1h["last_close"] < zone_1h["last_open"] and zone_1h["last_close"] <= center
        rsi_ok = zone_1h["rsi"] <= zone_1h["previous_rsi"] and zone_1h["rsi"] <= 65
    if invalidated:
        return {"wait": True, "reason": "Smart DCA zone invalidated"}
    volume_ok = zone_1h["volume_ratio"] >= 0.8
    score = int(candle_ok) + int(rsi_ok) + int(volume_ok)
    required = max(1, min(int(cfg.get("dca_confirmation_score") or 2), 3))
    if not touched or score < required:
        return {"wait": True, "reason": f"Waiting for zone confirmation ({score}/{required})"}
    adds = int(position.get("dca_count") or 0)
    max_adds = max(1, min(int(cfg.get("dca_max_orders") or 2), 100))
    if adds >= max_adds or position.get("auto_dca_pending"):
        return None
    original = float(position.get("original_entry") or position.get("dca_reference_entry") or position.get("entry") or 0)
    adverse_pct = abs(original - mark) / original * 100 if original > 0 else 0.0
    range_min = max(0.0, float(cfg.get("dca_range_min_pct") or 0))
    range_max = max(0.0, float(cfg.get("dca_range_max_pct") or 0))
    if adverse_pct < range_min or (range_max and adverse_pct > range_max):
        return {"wait": True, "reason": "Outside configured DCA adverse-move range"}
    return {
        "triggered": True, "step": max(1, int(position.get("dca_next_step") or adds + 1)),
        "adds": adds, "original": original, "ref_mode": str(cfg.get("dca_reference_mode") or "original"),
        "anchor": center, "adverse_pct": adverse_pct,
        "gap": max(0.1, min(float(cfg.get("dca_gap_pct") or 1.5), 20.0)) / 100.0,
        "trigger_mode": "HYBRID_SMART", "reason": f"1H+4H zone + ATR + confirmation {score}/3",
        "zone_id": zone_id,
        "zone": {"lower": lower, "upper": upper, "center": center, "timeframes": ["1h", "4h"],
                 "atr_1h": zone_1h["atr"], "atr_4h": zone_4h["atr"], "confirmation_score": score},
    }


def _auto_dca_trigger_plan(position: Dict[str, Any], mark: float, cfg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Select Hybrid Smart or the original percentage-gap engine for a position."""
    mode = str(cfg.get("dca_mode") or position.get("dca_mode") or "traditional").lower()
    if mode == "hybrid":
        raw_cooldown = cfg.get("dca_cooldown_seconds", position.get("dca_cooldown_seconds", 300))
        cooldown = max(0, min(int(300 if raw_cooldown is None else raw_cooldown), 3600))
        last_fill_at = position.get("dca_last_filled_at")
        if last_fill_at and cooldown:
            try:
                elapsed = (datetime.now(timezone.utc) - datetime.fromisoformat(str(last_fill_at))).total_seconds()
                if elapsed < cooldown:
                    return None
            except Exception:
                pass
    if mode == "hybrid" and not bool(cfg.get("dca_fixed_fallback", position.get("dca_fixed_fallback", True))):
        smart = _hybrid_smart_dca_plan(position, mark, cfg)
        return smart if smart and smart.get("triggered") else None
    if mode == "hybrid":
        smart = _hybrid_smart_dca_plan(position, mark, cfg)
        if smart and smart.get("triggered"):
            return smart
        if not smart or not smart.get("fallback"):
            return None
        fallback = _traditional_dca_trigger_plan(position, mark, cfg)
        if fallback:
            fallback["trigger_mode"] = "HYBRID_FALLBACK"
            fallback["reason"] = smart.get("reason") or "Smart zone data unavailable; Fixed % fallback"
        return fallback
    return _traditional_dca_trigger_plan(position, mark, cfg)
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


def _normalize_mover_symbol(symbol):
    value = str(symbol or "").strip().upper().replace("/", "").replace(":USDT", "")
    return value[:-4] if value.endswith("USDT") else value


def _current_mover_groups(cache=None, now=None):
    """Return the shared visible Top-20 membership snapshot, or None when stale."""
    cache = cache if isinstance(cache, dict) else _cache
    updated_at = float(cache.get("movers_updated_at") or 0)
    current = time_mod.time() if now is None else float(now)
    if updated_at <= 0 or current - updated_at > MOVER_DATA_MAX_AGE_SECONDS or current < updated_at:
        return None
    groups = {}
    for group, key in (("GAINER", "gainers"), ("LOSER", "losers")):
        for row in list(cache.get(key) or [])[:MOVER_MEMBERSHIP_PER_SIDE]:
            if not isinstance(row, dict):
                continue
            normalized = _normalize_mover_symbol(row.get("symbol"))
            if normalized:
                groups[normalized] = group
    return groups


def _auto_trade_mover_universe_allows(symbol, cfg=None, cache=None, now=None):
    """Use the same fresh Top-20 Movers snapshot that tags Main Signals and Social Posts."""
    cfg = cfg if isinstance(cfg, dict) else _bot_config
    mode = str(cfg.get("mover_universe", "all") or "all").strip().lower()
    if mode not in ("all", "both", "gainers", "losers"):
        mode = "all"
    if mode == "all":
        return True, None
    groups = _current_mover_groups(cache=cache, now=now)
    if groups is None:
        return False, "Fresh Binance Futures Top Gainers/Losers list is unavailable"
    wanted = _normalize_mover_symbol(symbol)
    if not wanted:
        return False, "Missing symbol"
    group = groups.get(wanted)
    allowed = group in ("GAINER", "LOSER") if mode == "both" else group == ("GAINER" if mode == "gainers" else "LOSER")
    return (True, None) if allowed else (False, "Coin is not in the selected current Top-20 Movers list")


def _run_paper_auto_bot(signals):
    cfg = _bot_config
    if not cfg.get("enabled"): return
    engine_info = _auto_trade_engine_info()
    runtime = {
        **engine_info,
        "status": "SCANNING",
        "signal_count": len(signals or []),
        "mover_universe": str(cfg.get("mover_universe") or "all").lower(),
        "mover_filter_skips": 0,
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
    from zoneinfo import ZoneInfo
    bd_tz = ZoneInfo("Asia/Dhaka")
    today = now.astimezone(bd_tz).date()
    def _trade_bd_date(value):
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(bd_tz).date()
        except Exception:
            return None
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
        bot_closed_today = [t for t in _trades.values()
                            if t.get("auto_trade") and t.get("status") == "CLOSED" and _trade_bd_date(t.get("closed_at")) == today]
        daily_closed_pnl = sum(float(t.get("realized_pnl") or 0) for t in bot_closed_today)
        open_unrealized_pnl = 0.0
        for open_trade in opened:
            if open_trade.get("status") != "OPEN":
                continue
            venue_unrealized = [float(row.get("actual_unrealized_pnl") or 0)
                                for row in (open_trade.get("exchange_executions") or {}).values()
                                if row.get("status") == "OPEN" and row.get("actual_unrealized_pnl") is not None]
            open_unrealized_pnl += sum(venue_unrealized) if venue_unrealized else float(open_trade.get("unrealized_pnl") or 0)
        daily_bot_pnl = daily_closed_pnl + open_unrealized_pnl
        daily_loss_guard_active = bool(max_daily_loss and daily_bot_pnl <= -max_daily_loss)
        daily_loss_detail = {
            "limit_usdt": round(max_daily_loss, 2),
            "closed_realized_today_usdt": round(daily_closed_pnl, 2),
            "open_unrealized_usdt": round(open_unrealized_pnl, 2),
            "combined_usdt": round(daily_bot_pnl, 2),
            "timezone": "Asia/Dhaka",
        }
        runtime["daily_loss_guard"] = daily_loss_detail
        if cfg.get("dca_enabled"):
            gap = max(0.1, min(float(cfg.get("dca_gap_pct") or 1.5), 20.0)) / 100.0
            max_adds = max(1, min(int(cfg.get("dca_max_orders") or 2), 100))
            multiplier = max(1.0, min(float(cfg.get("dca_multiplier") or 1.5), 5.0))
            for position in list(opened):
                if daily_loss_guard_active:
                    break
                if not position.get("auto_trade") or position.get("status") != "OPEN" or position.get("tp1_filled"): continue
                adds = int(position.get("dca_count") or 0)
                if adds >= max_adds: continue
                mark = float(_cache.get("prices", {}).get(position.get("symbol")) or position.get("current_price") or 0)
                entry0 = float(position.get("entry") or 0)
                if mark <= 0 or entry0 <= 0: continue
                side0 = str(position.get("side") or "").upper()
                plan = _auto_dca_trigger_plan(position, mark, cfg)
                if not plan:
                    continue
                step = plan["step"]
                original = plan["original"]
                ref_mode = plan["ref_mode"]
                adverse_pct = plan["adverse_pct"]
                base_notional = float(position.get("auto_dca_base_usd") or cfg.get("amount_usd") or 50)
                add_notional = base_notional * (multiplier ** adds)
                lev0 = max(1, int(position.get("leverage") or 1))
                add_margin = add_notional / lev0
                if not position.get("exchange_executions") and add_margin > max(0.0, float(_account.get("balance") or 0)):
                    position["last_dca_rejection"] = f"Insufficient paper balance for DCA margin (need {add_margin:.2f} USDT)"
                    position["last_dca_rejection_at"] = now.isoformat()
                    db.save_trade(position)
                    continue
                old_qty = float(position.get("qty") or 0)
                if position.get("exchange_executions"):
                    execution_result = _execute_exchange_add(position, add_notional, mark, auto_dca=True)
                    if not execution_result.get("ok"):
                        position["last_dca_rejection"] = execution_result.get("error")
                        position["last_dca_rejection_at"] = now.isoformat()
                        db.save_trade(position)
                        continue
                    if execution_result.get("pending"):
                        position["auto_dca_pending"] = True
                        position["auto_dca_pending_batch_id"] = execution_result.get("batch_id")
                        position["auto_dca_pending_before_qty"] = old_qty
                        position["auto_dca_pending_before_entry"] = entry0
                        position["auto_dca_pending_reason"] = plan.get("reason")
                        position["auto_dca_pending_trigger_mode"] = plan.get("trigger_mode", "TRADITIONAL")
                        position["auto_dca_pending_zone_id"] = plan.get("zone_id")
                        position["last_dca_pending_at"] = now.isoformat()
                        db.save_trade(position)
                        continue
                    active_rows = [x for x in (position.get("exchange_executions") or {}).values()
                                   if x.get("status") == "OPEN" and x.get("actual_position_amount") and x.get("actual_entry_price")]
                    actual_qty = sum(float(x.get("actual_position_amount") or 0) for x in active_rows)
                    actual_cost = sum(float(x.get("actual_position_amount") or 0) * float(x.get("actual_entry_price") or 0) for x in active_rows)
                    if actual_qty <= old_qty + 1e-12 or actual_cost <= 0:
                        position["auto_dca_pending"] = True
                        position["auto_dca_pending_batch_id"] = execution_result.get("batch_id")
                        position["auto_dca_pending_before_qty"] = old_qty
                        position["auto_dca_pending_before_entry"] = entry0
                        position["auto_dca_pending_reason"] = plan.get("reason")
                        position["auto_dca_pending_trigger_mode"] = plan.get("trigger_mode", "TRADITIONAL")
                        position["auto_dca_pending_zone_id"] = plan.get("zone_id")
                        position["last_dca_pending_at"] = now.isoformat()
                        db.save_trade(position)
                        continue
                    new_qty = actual_qty
                    position["entry"] = round(actual_cost / actual_qty, 12)
                    position["qty"] = round(new_qty, 12)
                    add_qty = max(0.0, new_qty - old_qty)
                    actual_add_cost = max(0.0, actual_cost - (old_qty * entry0))
                    add_fill_price = actual_add_cost / add_qty if add_qty > 0 else mark
                    add_notional = actual_add_cost if actual_add_cost > 0 else add_notional
                    for venue in (position.get("exchange_executions") or {}).values():
                        for child in venue.get("add_orders") or []:
                            if child.get("dca_batch_id") == execution_result.get("batch_id"):
                                child["dca_counted"] = True
                else:
                    add_qty = add_notional / mark
                    new_qty = old_qty + add_qty
                    if new_qty <= 0: continue
                    position["entry"] = round((entry0 * old_qty + mark * add_qty) / new_qty, 8)
                    position["qty"] = round(new_qty, 8)
                    add_fill_price = mark
                avg_entry = float(position["entry"])
                if float(position.get("sl_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["sl_pct_setting"]) / 100.0
                    position["stop_loss"] = avg_entry * (1-p if position.get("side") == "LONG" else 1+p)
                    if not position.get("trailing_active") and not position.get("smart_trailing_last_stop"):
                        position["initial_stop_loss"] = position["stop_loss"]
                if float(position.get("tp1_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["tp1_pct_setting"]) / 100.0
                    position["tp1"] = avg_entry * (1+p if position.get("side") == "LONG" else 1-p)
                if float(position.get("tp2_pct_setting") or 0) > 0 and not position.get("exchange_executions"):
                    p = float(position["tp2_pct_setting"]) / 100.0
                    position["tp2"] = avg_entry * (1+p if position.get("side") == "LONG" else 1-p)
                position["notional"] = round(float(position.get("notional") or 0) + add_notional, 2)
                position["margin"] = round(float(position.get("margin") or 0) + add_margin, 2)
                position["dca_count"] = adds + 1
                position.pop("last_dca_rejection", None)
                position.pop("last_dca_rejection_at", None)
                if bool(cfg.get("dca_smart_catchup", True)) and ref_mode == "original" and gap > 0 and original > 0:
                    skipped_steps = int(max(0.0, adverse_pct) / (gap * 100.0))
                    position["dca_next_step"] = max(step + 1, skipped_steps + 1)
                else:
                    position["dca_next_step"] = max(1, step + 1) if ref_mode == "original" else 1
                if bool(cfg.get("dca_smart_catchup", True)) and ref_mode != "original":
                    position["dca_wait_rearm"] = True
                position["auto_dca_base_usd"] = base_notional
                position["previous_dca_fill"] = round(float(add_fill_price), 12)
                position["dca_last_filled_at"] = now.isoformat()
                if plan.get("trigger_mode") == "HYBRID_SMART":
                    position["dca_last_zone_id"] = plan.get("zone_id")
                    position["dca_zone_rearmed"] = False
                position.setdefault("dca_history", []).append({"price": round(float(add_fill_price), 12), "qty": round(add_qty, 8), "notional": round(add_notional, 8), "margin": round(add_margin, 8), "created_at": now.isoformat(), "auto": True, "exchange": bool(position.get("exchange_executions")), "trigger_mode": plan.get("trigger_mode", "TRADITIONAL"), "reason": plan.get("reason"), "zone_id": plan.get("zone_id")})
                if not position.get("exchange_executions"):
                    _record_paper_trade_fee(position, add_notional, "taker", "auto-bot-dca:" + str(position.get("id")) + ":" + str(adds + 1))
                else:
                    rates = _binance_main_fee_rates(position.get("symbol") or "")
                    position["trading_fees_usdt"] = round(float(position.get("trading_fees_usdt") or 0) + add_notional * float(rates.get("taker") or 0.0005), 8)
                    position["fee_rate_source"] = rates.get("source")
                    position["fee_rates_verified"] = bool(rates.get("verified"))
                position["current_price"] = mark
                if position.get("scalp_full_exit"):
                    tp_raw = position.get("scalp_tp_pct")
                    sl_raw = position.get("scalp_sl_pct")
                    tp_pct = float(cfg.get("scalp_tp_pct", 0.5) if tp_raw is None else tp_raw) / 100.0
                    sl_pct = float(cfg.get("scalp_sl_pct", 1.0) if sl_raw is None else sl_raw) / 100.0
                    avg = float(position.get("entry") or entry0)
                    if tp_pct > 0:
                        position["tp1"] = round(avg * (1 + tp_pct if side0 == "LONG" else 1 - tp_pct), 8)
                    if sl_pct > 0:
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
        if daily_loss_guard_active:
            runtime.update({"status": "PAUSED_DAILY_LOSS", "last_error": f"Daily loss guard active: realized {daily_closed_pnl:.2f} + open unrealized {open_unrealized_pnl:.2f} USDT", "daily_loss_guard": daily_loss_detail})
            print(f"[auto-bot] daily loss guard active: {daily_bot_pnl:.2f} USDT; DCA and new entries paused")
        max_open = 0 if daily_loss_guard_active else max(1, min(int(cfg.get("max_open") or 2), 100))
        schedule_open, schedule_message = _auto_trade_schedule_status(cfg)
        runtime["schedule"] = {"enabled": bool(cfg.get("schedule_enabled")),
                               "timezone": "Asia/Dhaka", "message": schedule_message}
        if not schedule_open:
            runtime.update({"status": "SCHEDULE_PAUSED", "last_error": schedule_message})
            _store_auto_trade_runtime(runtime)
            return
        for sig in sorted(signals or [], key=lambda x: int(x.get("score") or 0), reverse=True):
            if len(opened) >= max_open: break
            sym, side = str(sig.get("symbol") or "").upper(), str(sig.get("side") or "").upper()
            if not sym or (symbols and sym not in symbols): continue
            mover_allowed, mover_reason = _auto_trade_mover_universe_allows(sym, cfg=cfg)
            if not mover_allowed:
                runtime["mover_filter_skips"] += 1
                if mover_reason and "unavailable" in mover_reason.lower():
                    runtime["last_error"] = mover_reason
                continue
            direction = str(cfg.get("direction") or "both").lower()
            if direction == "long" and side != "LONG": continue
            if direction == "short" and side != "SHORT": continue
            if strategy not in (sig.get("styles") or []): continue
            if int(sig.get("score") or 0) < int(cfg.get("min_score") or 75): continue
            if float(sig.get("rr") or 0) < float(cfg.get("min_rr") or 1.5): continue
            symbol_history = [t for t in _trades.values() if t.get("auto_trade") and t.get("symbol") == sym]
            symbol_today = [t for t in symbol_history if _trade_bd_date(t.get("created_at")) == today]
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
            entry_mode = str(cfg.get("entry_mode") or "market").lower()
            if entry_mode not in ("market", "signal_limit", "offset_limit"):
                entry_mode = "market"
            offset_pct = max(0.0, min(float(cfg.get("entry_offset_pct", cfg.get("advanced_limit_offset_pct", 0.2)) or 0), 20.0))
            signal_entry = float(sig.get("entry") or entry)
            if entry_mode == "signal_limit":
                limit_px = signal_entry
            elif entry_mode == "offset_limit" and offset_pct > 0:
                limit_px = signal_entry * (1 - offset_pct/100 if side == "LONG" else 1 + offset_pct/100)
            else:
                limit_px = None
            order_entry = limit_px or entry
            # If custom SL/TP percentages are enabled, calculate them from the actual requested order price.
            if sl_pct > 0: sl = order_entry * (1 - sl_pct/100 if side == "LONG" else 1 + sl_pct/100)
            if tp1_pct > 0: tp = order_entry * (1 + tp1_pct/100 if side == "LONG" else 1 - tp1_pct/100)
            tp2 = sig.get("tp2")
            if tp2_pct > 0: tp2 = order_entry * (1 + tp2_pct/100 if side == "LONG" else 1 - tp2_pct/100)
            scalp_mode = bool(cfg.get("scalp_full_exit", False) and strategy == "scalp")
            if scalp_mode:
                scalp_tp_value = float(cfg.get("scalp_tp_pct", 0.5) if cfg.get("scalp_tp_pct") is not None else 0.5)
                scalp_sl_value = float(cfg.get("scalp_sl_pct", 1.0) if cfg.get("scalp_sl_pct") is not None else 1.0)
                if scalp_tp_value == 0: tp = float(sig.get("tp1") or tp)
                if scalp_sl_value == 0: sl = float(sig.get("stop_loss") or sl)
            req = TradeCreate(
                symbol=sym, side=side, trade_style=strategy, entry=order_entry, stop_loss=sl, tp1=tp, tp2=tp2,
                order_type="LIMIT" if limit_px else "MARKET", limit_price=limit_px,
                leverage=min(_symbol_leverage_cap(sym), int(sig.get("max_leverage") or 20)),
                use_max_leverage=True,
                quantity=quantity,
                amount_usd=None if strategy == "hybrid" else float(cfg.get("amount_usd") or 50),
                risk_pct=None, advanced_enabled=advanced,
                dca_enabled=bool(cfg.get("dca_enabled")),
                dca_gap_pct=cfg.get("dca_gap_pct"), dca_max_orders=cfg.get("dca_max_orders"), dca_multiplier=cfg.get("dca_multiplier"),
                dca_reference_mode=cfg.get("dca_reference_mode"), dca_smart_catchup=bool(cfg.get("dca_smart_catchup", True)),
                dca_mode=cfg.get("dca_mode", "traditional"), dca_zone_timeframe=cfg.get("dca_zone_timeframe", "1h+4h"),
                dca_atr_multiplier=cfg.get("dca_atr_multiplier", 1.0), dca_confirmation_score=cfg.get("dca_confirmation_score", 2),
                dca_fixed_fallback=bool(cfg.get("dca_fixed_fallback", True)), dca_cooldown_seconds=cfg.get("dca_cooldown_seconds", 300),
                scalp_full_exit=bool(cfg.get("scalp_full_exit", False) and strategy == "scalp"), scalp_tp_pct=cfg.get("scalp_tp_pct"), scalp_sl_pct=cfg.get("scalp_sl_pct"),
                dca_lower_price=None, dca_upper_price=None,
                sl_pct=sl_pct, tp1_pct=tp1_pct, tp2_pct=tp2_pct,
                profit_lock_enabled=bool(cfg.get("advanced_profit_lock")) if advanced else False,
                profit_activation_pct=cfg.get("advanced_profit_activation_pct"), profit_callback_pct=cfg.get("advanced_profit_callback_pct"),
                smart_trailing_mode=cfg.get("smart_trailing_mode", "off"), smart_trailing_activation_pct=cfg.get("smart_trailing_activation_pct", 0.8), smart_trailing_atr_multiplier=cfg.get("smart_trailing_atr_multiplier", 2.0), smart_trailing_timeframe=cfg.get("smart_trailing_timeframe", "15m"),
                note=f"Auto Bot ┬╖ {engine_info['execution_mode'].lower()} execution",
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
                print(f"[auto-bot] exchange entry rejected {sym} {side}: {rejection['reason']} ┬╖ {rejection['exchange_results']}")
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
                threshold = int(cfg.get("min_score") or 75)
                if (trade.get("status") != "OPEN" or not trade.get("auto_trade") or not sig
                        or sig.get("side") == trade.get("side")
                        or int(sig.get("score") or 0) < threshold):
                    continue
                price = float(_cache.get("prices", {}).get(trade.get("symbol")) or trade.get("current_price") or trade.get("entry") or 0)
                qty = float(trade.get("qty") or 0)
                entry = float(trade.get("entry") or 0)
                pnl = (price-entry)*qty if trade.get("side") == "LONG" else (entry-price)*qty
                exit_side = str(sig.get("side") or "").upper()
                exit_score = int(sig.get("score") or 0)
                detail = f"Strong opposite {exit_side} signal (score {exit_score}, threshold {threshold})"
                trade["pending_exit_reason"] = "OPPOSITE_SIGNAL_EXIT"
                trade["pending_exit_detail"] = detail
                trade["exit_signal_side"] = exit_side
                trade["exit_signal_score"] = exit_score
                trade["exit_signal_threshold"] = threshold
                trade["exit_triggered_at"] = datetime.now(timezone.utc).isoformat()
                if trade.get("exchange_executions"):
                    exchange_close = _execute_exchange_reduce(trade, fraction=1.0)
                    if not exchange_close.get("ok"):
                        trade.pop("pending_exit_reason", None)
                        trade.pop("pending_exit_detail", None)
                        trade["last_exit_error"] = exchange_close.get("failures") or "Exchange close not confirmed"
                        db.save_trade(trade)
                        continue
                else:
                    _record_paper_trade_fee(trade, qty * price, "taker", "auto-signal-exit:" + str(trade.get("id")))
                    _account["balance"] = round(float(_account.get("balance") or 0)+pnl, 2)
                    _account["realized_pnl"] = round(float(_account.get("realized_pnl") or 0)+pnl, 2)
                _freeze_trade_market_context(trade)
                trade.update({
                    "status": "CLOSED",
                    "hit": "OPPOSITE_SIGNAL_EXIT",
                    "close_reason": "OPPOSITE_SIGNAL_EXIT",
                    "exit_reason_detail": detail,
                    "close_price": price,
                    "realized_pnl": None if trade.get("exchange_executions") else round(float(trade.get("realized_pnl") or 0)+pnl, 4),
                    "pnl_sync_pending": bool(trade.get("exchange_executions")),
                    "pnl_source": "exchange_price_estimate_excludes_fees_and_funding" if trade.get("exchange_executions") else "paper_simulation",
                    "unrealized_pnl": 0.0,
                    "closed_at": datetime.now(timezone.utc).isoformat(),
                    "needs_alert": True,
                })
                trade.pop("pending_exit_reason", None)
                trade.pop("pending_exit_detail", None)
                db.save_trade(trade)
        _calc_equity(); db.save_account(_account)
        if daily_loss_guard_active:
            runtime["status"] = "PAUSED_DAILY_LOSS"
            runtime["last_error"] = f"Daily loss guard active: {daily_bot_pnl:.2f} USDT"
        elif runtime["opened"]:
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
    scan_started_monotonic = time_mod.monotonic()
    _cache["scan_started_at"] = time_mod.time()
    samples = _scan_duration_samples[-5:]
    _cache["scan_estimate_seconds"] = round(sum(samples) / len(samples), 1) if samples else None
    _cache["error"] = None
    try:
        client = BinanceClient(futures=True)
        engine = SignalEngine()
        pairs = client.get_top_usdt_pairs(top_n=top_n, min_volume=config.MIN_VOLUME_USDT)
        # Feed the order-flow worker from the scan universe, not only the final
        # qualified signal list; V5 uses CVD as evidence during qualification.
        _cache["order_flow_scan_symbols"] = sorted({symbol for symbol, _ in pairs if symbol})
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
            _cache["movers_updated_at"] = time_mod.time()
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
            if data:
                _bounded_cache_put(_trade_indicator_frames, _market_symbol_key(symbol), {
                    tf: frame.copy() for tf, frame in data.items()
                }, 150)
            if len(data) < 4:
                continue
            try:
                try:
                    px = client.get_current_price(symbol)
                except Exception as price_error:
                    px = None
                    print(f"scan price enrichment {symbol}: {price_error}")
                if px is None:
                    try:
                        px = float(data["5m"]["close"].iloc[-1])
                    except Exception:
                        px = None
                try:
                    max_leverage = client.get_max_leverage(symbol)
                except Exception as leverage_error:
                    max_leverage = None
                    print(f"scan leverage enrichment {symbol}: {leverage_error}")
                if max_leverage is not None:
                    _scan_max_leverage[symbol] = max_leverage
                if px is not None:
                    prices[symbol] = px
                for style_name in (("hybrid",) if getattr(config, "V5_ENABLED", False) else ("scalp", "day", "swing")):
                    r = engine.analyze_pair(symbol, data, volume_24h=vol, style=style_name)
                    if not r: continue
                    r["timeframe_trends"] = _timeframe_trend_map(data)
                    r["entry_timeframe"] = {"scalp": "5m", "day": "15m", "swing": "1h", "hybrid": "15m"}.get(style_name, "15m")
                    r["market_price"] = px or r["entry"]
                    try:
                        daily_change_pct = client.get_24h_change_pct(symbol)
                    except Exception as change_error:
                        daily_change_pct = None
                        print(f"scan 24h-change enrichment {symbol}: {change_error}")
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
                    r["trade_style"] = style_name
                    r["summary"] = f"{r.get('setup','')} ┬╖ {style_name.upper()} ┬╖ RR TP1 1:{r['rr']} / TP2 1:{r.get('rr_tp2', 0)} ┬╖ SL {r['risk_pct']}% ┬╖ TP1 {r['tp1_pct']}%"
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
        open_symbols = list(dict.fromkeys(
            _market_symbol_key(t.get("symbol")) for t in _trades.values()
            if t.get("status") == "OPEN" and _market_symbol_key(t.get("symbol"))
        ))
        signal_symbols = list(dict.fromkeys(
            _market_symbol_key(x.get("symbol")) for x in sorted(signals, key=lambda x: x["score"], reverse=True)
            if _market_symbol_key(x.get("symbol"))
        ))
        open_batch = []
        if open_symbols:
            position_start = _open_trade_rotation % len(open_symbols)
            rotated_open = open_symbols[position_start:] + open_symbols[:position_start]
            open_batch = rotated_open[:5]
            _open_trade_rotation = (position_start + max(1, len(open_batch))) % len(open_symbols)
        signal_slots = max(0, 10 - len(open_batch))
        signal_batch = []
        if signal_symbols and signal_slots:
            start_at = _market_structure_rotation % len(signal_symbols)
            rotated_signals = signal_symbols[start_at:] + signal_symbols[:start_at]
            signal_batch = rotated_signals[:signal_slots]
            _market_structure_rotation = (start_at + max(1, len(signal_batch))) % len(signal_symbols)
        priority_symbols = []
        for index in range(max(len(open_batch), len(signal_batch))):
            if index < len(open_batch):
                priority_symbols.append(open_batch[index])
            if index < len(signal_batch):
                priority_symbols.append(signal_batch[index])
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
            constraints = client.get_order_constraints(sym) if not client.rate_limited else {}
            if constraints.get("qty_step") is not None and float(constraints.get("qty_step") or 0) > 0:
                _symbol_qty_step[sym] = float(constraints["qty_step"])
            funding = context.get("funding_rate")
            oi_change = context.get("oi_change_pct")
            # Cache for My Trades independently of whether this symbol produced a signal.
            daily_context = client.get_daily_market_context(sym, prices.get(sym))
            _bounded_cache_put(_daily_market_context_cache, _market_symbol_key(sym), daily_context, 300)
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
                "order_flow": get_order_flow_context(sym),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            _bounded_cache_put(_market_structure_cache, _market_symbol_key(sym), structure_snapshot, 300)
            _bounded_cache_put(_market_structure_refresh_at, _market_symbol_key(sym), time_mod.monotonic(), 300)
            # Keep running-trade context live; closed trades are immutable.
            open_symbol_positions = [
                position for position in _trades.values()
                if position.get("status") == "OPEN"
                and _market_symbol_key(position.get("symbol")) == _market_symbol_key(sym)
            ]
            for position in open_symbol_positions:
                position["market_structure"] = dict(structure_snapshot)
                for field in ("daily_open", "daily_high", "daily_low", "rolling_24h_open", "rolling_24h_high", "rolling_24h_low", "change_1d_pct", "change_2d_pct", "change_7d_pct", "change_30d_pct", "change_1y_pct"):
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
                if constraints.get("qty_step") is not None and float(constraints.get("qty_step") or 0) > 0:
                    _symbol_qty_step[sym] = float(constraints["qty_step"])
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
        raw_candidate_count = len(signals)
        v5_rejections = {}
        market_context_cache_reused = 0
        filtered = []
        for item in signals:
            if "hybrid" in (item.get("styles") or []):
                cache_key = _market_symbol_key(item.get("symbol"))
                cached_market = _market_structure_cache.get(cache_key) or {}
                refreshed_at = _market_structure_refresh_at.get(cache_key)
                cache_age = (time_mod.monotonic() - float(refreshed_at)) if refreshed_at is not None else None
                market_context_cache_reused += apply_recent_market_context(item, cached_market, cache_age, max_age_seconds=60.0)
                flow_context = get_order_flow_context(item.get("symbol"))
                item, qualified, reason = qualify_v5_signal(item, {
                    "funding_rate": item.get("funding_rate"),
                    "oi_change_pct": item.get("oi_change_1h_pct"),
                    "book_imbalance_pct": item.get("orderbook_imbalance_pct"),
                    "spread_pct": item.get("spread_pct"),
                    "mark_price": item.get("mark_price"),
                    "cvd": flow_context.get("cvd"),
                    "footprint": flow_context.get("footprint"),
                    "style": "hybrid",
                })
                if not qualified:
                    reason_key = str(reason or "unknown")[:120]
                    v5_rejections[reason_key] = v5_rejections.get(reason_key, 0) + 1
                    continue
            else:
                if int(item.get("score", 0)) < config.MIN_SCORE:
                    continue
                aligned = ((item.get("side") == "LONG" and item.get("bias_1d") == "bull" and item.get("bias_4h") == "bull") or
                           (item.get("side") == "SHORT" and item.get("bias_1d") == "bear" and item.get("bias_4h") == "bear"))
                item["quality"] = "A+" if item["score"] >= 72 and aligned else ("A" if item["score"] >= 62 or aligned else "B")
            filtered.append(item)
        signals = filtered
        scan_diagnostics = {
            "symbols_scanned": len(pairs),
            "raw_candidates": raw_candidate_count,
            "qualified_signals": len(signals),
            "v5_rejections": v5_rejections,
            "market_context_cache_fields_reused": market_context_cache_reused,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        _cache["scan_diagnostics"] = scan_diagnostics
        print("[scan-diagnostics]", scan_diagnostics)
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
                advice = "OPPOSITE SIGNAL ┬╖ Review closing or reducing this position"
                side_now = str(position.get("side") or "").upper()
                profitable_side = mark > entry if side_now == "LONG" else (mark < entry if side_now == "SHORT" else False)
                if pnl > 0 and profitable_side and entry > 0:
                    old_sl = float(position.get("stop_loss") or 0)
                    improves = old_sl < entry if side_now == "LONG" else (old_sl > entry if side_now == "SHORT" else False)
                    if improves:
                        position["stop_loss"] = entry
                        position["auto_sl_protected"] = True
                        advice = "PROFIT PROTECTED ┬╖ SL moved to breakeven after opposite signal"
                        db.save_trade(position)
            elif not opposite and score >= 75 and pnl < 0:
                advice = "DCA WATCH ┬╖ Directional analysis still agrees; review risk before adding"
            elif pnl > 0 and entry > 0 and mark > 0:
                side_now = str(position.get("side") or "").upper()
                favorable = mark > entry if side_now == "LONG" else mark < entry
                profit_pct = abs(mark-entry)/entry*100 if favorable else 0
                if favorable and profit_pct >= 0.5:
                    callback_pct = max(0.2, min(1.5, profit_pct * 0.25))
                    activation_pct = max(0.5, min(profit_pct * 0.5, profit_pct))
                    position["trailing_recommendation"] = {"activation_profit_pct": round(activation_pct,2), "callback_pct": round(callback_pct,2), "based_on_profit_pct": round(profit_pct,2), "mark_price": mark}
                    advice = f"PROFIT TRAIL SUGGESTION ┬╖ Activate +{activation_pct:.2f}% ┬╖ Callback {callback_pct:.2f}% (review before applying)"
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
        scan_marker = _cache.get("scan_started_at")
        _cache["signal_analytics_scan_id"] = str(scan_marker) if scan_marker is not None else None
        try:
            signal_analytics.record_scan(signals, prices, scan_id=scan_marker)
        except Exception as analytics_exc:
            print("[signal-analytics] scan update skipped:", str(analytics_exc)[:180])
        mover_groups = _current_mover_groups(_cache)
        mover_changes = {}
        if mover_groups is not None:
            for group, rows in (("GAINER", _cache.get("gainers") or []), ("LOSER", _cache.get("losers") or [])):
                for row in list(rows)[:MOVER_MEMBERSHIP_PER_SIDE]:
                    if not isinstance(row, dict):
                        continue
                    mover_symbol = _normalize_mover_symbol(row.get("symbol"))
                    if mover_symbol:
                        mover_changes[mover_symbol] = float(row.get("change") or 0)
        for public_signal in signals:
            signal_symbol = _normalize_mover_symbol(public_signal.get("symbol"))
            mover_group = mover_groups.get(signal_symbol) if mover_groups is not None else None
            if mover_group:
                public_signal["mover_group"] = mover_group
                public_signal["mover_change_pct"] = round(mover_changes.get(signal_symbol, 0.0), 2)
            else:
                public_signal.pop("mover_group", None)
                public_signal.pop("mover_change_pct", None)
            try: social_publishing.enqueue_auto_event("signal", public_signal)
            except Exception as social_exc: print("[social-publishing] signal post skipped:", str(social_exc)[:180])
        _run_paper_auto_bot(signals)
        _cache["last_updated"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        _cache["scanned_count"] = len(pairs)
    except Exception as e:
        _cache["error"] = str(e)
        traceback.print_exc()
    finally:
        elapsed = max(0.0, time_mod.monotonic() - scan_started_monotonic)
        _cache["scan_last_duration_seconds"] = round(elapsed, 1)
        _scan_duration_samples.append(elapsed)
        del _scan_duration_samples[:-5]
        _cache["scan_estimate_seconds"] = round(sum(_scan_duration_samples) / len(_scan_duration_samples), 1)
        _cache["scan_started_at"] = None
        _cache["scanning"] = False
        _scan_lock.release()



def auto_scan_loop():
    while _monitor_running:
        try:
            social_publishing.publish_daily_summary()
        except Exception as summary_exc:
            print("[social-publishing] daily summary check skipped:", str(summary_exc)[:160])
        if _cache.get("auto_scan"):
            try:
                run_scan(26)
            except Exception as e:
                print("auto scan", e)
            # Wait 90 seconds after each completed scan; the shared scan lock prevents overlap.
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


def _classify_trailing_exit_hit(trigger: Optional[str], side: str, entry: float,
                               initial_stop: float, current_stop: float,
                               trailing_active: bool, smart_trailing_active: bool,
                               tp1_filled: bool) -> tuple[Optional[str], bool]:
    """Label exits caused by a moved trailing/profit-lock stop without guessing."""
    # TP1/TP2 are target fills, never trailing-stop exits. Only classify an SL
    # as trailing when the actual stop price moved from its original level.
    if trigger != "SL" or initial_stop <= 0 or current_stop <= 0:
        return trigger, False
    tolerance = max(1e-12, initial_stop * 1e-9)
    moved = (current_stop > initial_stop + tolerance) if side == "LONG" else (current_stop < initial_stop - tolerance)
    if not moved:
        return trigger, False
    profitable_stop = current_stop > entry if side == "LONG" else current_stop < entry
    return ("TP_TRAILING" if profitable_stop else "SL_TRAILING"), True


def _infer_exchange_close_reason(trade: Dict[str, Any], close_price: float) -> str:
    """Resolve explicit app exits and matched exchange protection fills before price heuristics."""
    try:
        explicit = str(trade.get("pending_exit_reason") or trade.get("close_reason") or trade.get("hit") or "").upper()
        if explicit in ("AUTO_SIGNAL_EXIT", "OPPOSITE_SIGNAL_EXIT"):
            return "OPPOSITE_SIGNAL_EXIT"
        if explicit in ("MANUAL_EXIT", "LIQUIDATION"):
            return explicit
        price = float(close_price or 0)
        entry = float(trade.get("entry") or 0)
        side = str(trade.get("side") or "").upper()
        if price <= 0 or entry <= 0 or side not in ("LONG", "SHORT"):
            return "EXCHANGE_POSITION_CLOSED"

        def _favorable():
            return (price > entry) if side == "LONG" else (price < entry)

        def _stop_exit_reason():
            initial_stop = float(trade.get("initial_stop_loss") or 0)
            current_stop = float(trade.get("stop_loss") or 0)
            label, _ = _classify_trailing_exit_hit(
                "SL", side, entry, initial_stop, current_stop,
                bool(trade.get("trailing_active")),
                bool(trade.get("smart_trailing_last_stop")),
                bool(trade.get("tp1_filled")),
            )
            if label and label != "SL":
                return label
            return "SL"

        for row in (trade.get("exchange_executions") or {}).values():
            close_ids = {str(value) for value in (row.get("close_order_ids") or []) if value}
            tp_ids = row.get("take_profit_order_ids") or {}
            for slot, order_id in tp_ids.items():
                if order_id and str(order_id) in close_ids:
                    slot_name = str(slot).lower()
                    return "TP3" if slot_name == "tp3" else "TP2" if slot_name == "tp2" else "TP1"
            primary_tp = row.get("take_profit_order_id")
            if primary_tp and str(primary_tp) in close_ids:
                return "TP1"
            trailing_id = row.get("native_trailing_order_id")
            if trailing_id and str(trailing_id) in close_ids:
                return "TP_TRAILING" if _favorable() else "SL_TRAILING"
            stop_id = row.get("stop_order_id")
            if stop_id and str(stop_id) in close_ids:
                return _stop_exit_reason()

            for detail in (row.get("close_order_details") or []):
                stop_type = str(detail.get("stop_order_type") or "").upper()
                if "TRAIL" in stop_type:
                    return "TP_TRAILING" if _favorable() else "SL_TRAILING"
                if "TAKE" in stop_type or "PROFIT" in stop_type:
                    trigger = float(detail.get("trigger_price") or 0)
                    tp3 = float(trade.get("tp3") or 0)
                    tp2 = float(trade.get("tp2") or 0)
                    if tp3 > 0 and trigger and ((side == "LONG" and trigger >= tp3 * 0.998) or (side == "SHORT" and trigger <= tp3 * 1.002)):
                        return "TP3"
                    if tp2 > 0 and trigger and ((side == "LONG" and trigger >= tp2 * 0.998) or (side == "SHORT" and trigger <= tp2 * 1.002)):
                        return "TP2"
                    return "TP1"
                if "STOP" in stop_type:
                    return _stop_exit_reason()

            for order_type in (row.get("close_order_types") or []):
                normalized_type = str(order_type).upper()
                if "TRAIL" in normalized_type:
                    return "TP_TRAILING" if _favorable() else "SL_TRAILING"
                if "TAKE_PROFIT" in normalized_type or normalized_type in ("TP", "LIMIT_MAKER"):
                    tp3 = float(trade.get("tp3") or 0)
                    tp2 = float(trade.get("tp2") or 0)
                    if tp3 > 0 and ((side == "LONG" and price >= tp3 * 0.9985) or (side == "SHORT" and price <= tp3 * 1.0015)):
                        return "TP3"
                    if tp2 > 0 and ((side == "LONG" and price >= tp2 * 0.9985) or (side == "SHORT" and price <= tp2 * 1.0015)):
                        return "TP2"
                    return "TP1"
                if normalized_type.startswith("STOP"):
                    return _stop_exit_reason()

            # Bybit position-level trailing has no ordinary order ID. The monitor
            # records when its activation threshold was crossed, so a later
            # favorable exchange close can be labelled as a probable trail exit.
            if row.get("native_trailing") and row.get("native_trailing_activation_reached") and _favorable():
                return "TP_TRAILING"

        atr = float(trade.get("management_atr") or trade.get("signal_atr") or 0)
        tolerance = max(0.0015, min(0.005, (atr / price) * 0.25 if atr > 0 else 0.0015))
        tp3 = float(trade.get("tp3") or 0)
        tp2 = float(trade.get("tp2") or 0)
        tp1 = float(trade.get("tp1") or 0)
        stop = float(trade.get("stop_loss") or 0)
        if side == "LONG":
            if tp3 > 0 and price >= tp3 * (1 - tolerance): return "TP3"
            if tp2 > 0 and price >= tp2 * (1 - tolerance): return "TP2"
            if tp1 > 0 and price >= tp1 * (1 - tolerance): return "TP1"
            stop_touched = stop > 0 and price <= stop * (1 + tolerance)
        else:
            if tp3 > 0 and price <= tp3 * (1 + tolerance): return "TP3"
            if tp2 > 0 and price <= tp2 * (1 + tolerance): return "TP2"
            if tp1 > 0 and price <= tp1 * (1 + tolerance): return "TP1"
            stop_touched = stop > 0 and price >= stop * (1 - tolerance)
        if stop_touched:
            return _stop_exit_reason()
    except (TypeError, ValueError, OverflowError):
        pass
    return "EXCHANGE_POSITION_CLOSED"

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
                matching["previous_dca_fill"] = round(float(limit_px), 12)
                matching.setdefault("dca_history", []).append({"price": limit_px, "qty": add_qty, "notional": round(limit_px * add_qty, 2), "margin": t.get("margin", 0), "created_at": datetime.now(timezone.utc).isoformat(), "manual": True})
                _record_paper_trade_fee(matching, limit_px * add_qty, t.get("limit_fee_liquidity") or "taker", "limit-merge:" + str(t.get("id")))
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
            _record_paper_trade_fee(t, float(t.get("qty") or 0) * limit_px, t.get("limit_fee_liquidity") or "taker", "limit-entry:" + str(t.get("id")))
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

        # Manual positions call the shared DCA planner so Advanced Option supports Hybrid Smart.
            adds = int(t.get("dca_count") or 0)
            dca_cfg = {
                "dca_mode": t.get("dca_mode", "traditional"),
                "dca_gap_pct": t.get("dca_gap_pct"), "dca_max_orders": t.get("dca_max_orders"),
                "dca_reference_mode": t.get("dca_reference_mode"), "dca_smart_catchup": t.get("dca_smart_catchup", True),
                "dca_atr_multiplier": t.get("dca_atr_multiplier", 1.0),
                "dca_confirmation_score": t.get("dca_confirmation_score", 2),
                "dca_fixed_fallback": t.get("dca_fixed_fallback", True),
                "dca_cooldown_seconds": t.get("dca_cooldown_seconds", 300),
            }
            plan = _auto_dca_trigger_plan(t, price, dca_cfg)
            adverse = bool(plan)
            step = int((plan or {}).get("step") or t.get("dca_next_step") or (adds + 1))
            ref_mode = str((plan or {}).get("ref_mode") or t.get("dca_reference_mode") or "original")
            original = float((plan or {}).get("original") or t.get("original_entry") or t.get("dca_reference_entry") or entry)
            gap = max(0.001, min(float(t.get("dca_gap_pct") or 1.5), 20.0)) / 100.0
            adverse_from_original = float((plan or {}).get("adverse_pct") or 0.0)
            lower, upper = float(t.get("dca_lower_price") or 0), float(t.get("dca_upper_price") or 0)
            in_range = (not lower or price >= lower) and (not upper or price <= upper)
            base = float(t.get("auto_dca_base_usd") or t.get("notional") or 0)
            add_notional = base * (max(1.0, min(float(t.get("dca_multiplier") or 1.5), 5.0)) ** adds)
            add_margin = add_notional / max(1, int(t.get("leverage") or 1))
            if adverse and in_range and add_notional > 0:
                old_qty = float(t.get("qty") or 0)
                old_entry = float(t.get("entry") or entry)
                add_fill_price = float(price)
                if t.get("exchange_executions"):
                    exchange_add = _execute_exchange_add(t, add_notional, price, auto_dca=True)
                    if not exchange_add.get("ok"):
                        t["last_dca_rejection"] = exchange_add.get("error") or "Exchange rejected automatic DCA"
                        t["last_dca_rejection_at"] = datetime.now(timezone.utc).isoformat()
                        db.save_trade(t)
                        continue
                    if exchange_add.get("pending"):
                        t["auto_dca_pending"] = True
                        t["auto_dca_pending_batch_id"] = exchange_add.get("batch_id")
                        t["auto_dca_pending_before_qty"] = old_qty
                        t["auto_dca_pending_before_entry"] = old_entry
                        t["auto_dca_pending_reason"] = (plan or {}).get("reason")
                        t["auto_dca_pending_trigger_mode"] = (plan or {}).get("trigger_mode", "TRADITIONAL")
                        t["auto_dca_pending_zone_id"] = (plan or {}).get("zone_id")
                        db.save_trade(t)
                        continue
                    active_rows = [x for x in (t.get("exchange_executions") or {}).values()
                                   if x.get("status") == "OPEN" and x.get("actual_position_amount") and x.get("actual_entry_price")]
                    actual_qty = sum(float(x.get("actual_position_amount") or 0) for x in active_rows)
                    actual_cost = sum(float(x.get("actual_position_amount") or 0) * float(x.get("actual_entry_price") or 0) for x in active_rows)
                    if actual_qty <= old_qty + 1e-12 or actual_cost <= 0:
                        t["auto_dca_pending"] = True
                        t["auto_dca_pending_batch_id"] = exchange_add.get("batch_id")
                        t["auto_dca_pending_before_qty"] = old_qty
                        t["auto_dca_pending_before_entry"] = old_entry
                        t["auto_dca_pending_reason"] = (plan or {}).get("reason")
                        t["auto_dca_pending_trigger_mode"] = (plan or {}).get("trigger_mode", "TRADITIONAL")
                        t["auto_dca_pending_zone_id"] = (plan or {}).get("zone_id")
                        db.save_trade(t)
                        continue
                    new_qty = actual_qty
                    add_qty = actual_qty - old_qty
                    add_fill_price = max(0.0, actual_cost - old_qty * old_entry) / add_qty if add_qty > 0 else price
                    if add_qty > 0:
                        rates = _binance_main_fee_rates(t.get("symbol") or "")
                        add_fee_estimate = max(0.0, actual_cost - old_qty * old_entry) * float(rates.get("taker") or 0.0005)
                        t["trading_fees_usdt"] = round(float(t.get("trading_fees_usdt") or 0) + add_fee_estimate, 8)
                        t["fee_rate_source"] = rates.get("source")
                        t["fee_rates_verified"] = bool(rates.get("verified"))
                    t["entry"] = round(actual_cost / actual_qty, 12)
                    t["qty"] = round(new_qty, 12)
                    t["notional"] = round(actual_cost, 8)
                    t["margin"] = round(actual_cost / max(1, int(t.get("leverage") or 1)), 8)
                else:
                    if add_margin > max(0.0, float(_account.get("balance") or 0)):
                        t["last_dca_rejection"] = f"Insufficient paper balance for DCA margin (need {add_margin:.2f} USDT)"
                        t["last_dca_rejection_at"] = datetime.now(timezone.utc).isoformat()
                        db.save_trade(t)
                        continue
                    add_qty = add_notional / price
                    new_qty = old_qty + add_qty
                    if new_qty <= 0:
                        continue
                    t["entry"] = round((old_entry * old_qty + price * add_qty) / new_qty, 8)
                    t["qty"] = round(new_qty, 8)
                    t["notional"] = round(float(t.get("notional") or 0) + add_notional, 2)
                    t["margin"] = round(float(t.get("margin") or 0) + add_margin, 2)
                if new_qty > 0:
                    t["dca_count"] = adds + 1
                    t["previous_dca_fill"] = round(float(add_fill_price), 12)
                    t["dca_last_filled_at"] = datetime.now(timezone.utc).isoformat()
                    if (plan or {}).get("trigger_mode") == "HYBRID_SMART":
                        t["dca_last_zone_id"] = (plan or {}).get("zone_id")
                        t["dca_zone_rearmed"] = False
                    t.setdefault("dca_history", []).append({
                        "price": round(float(add_fill_price), 12), "qty": round(add_qty, 8),
                        "notional": round(add_qty * float(add_fill_price), 8),
                        "margin": round(add_qty * float(add_fill_price) / max(1, int(t.get("leverage") or 1)), 8),
                        "created_at": datetime.now(timezone.utc).isoformat(), "auto": True,
                        "exchange": bool(t.get("exchange_executions")),
                        "trigger_mode": (plan or {}).get("trigger_mode", "TRADITIONAL"),
                        "reason": (plan or {}).get("reason"),
                        "zone_id": (plan or {}).get("zone_id"),
                    })
                    if not t.get("exchange_executions"):
                        _record_paper_trade_fee(t, add_qty * float(add_fill_price), "taker", "auto-dca:" + str(t.get("id")) + ":" + str(adds + 1))
                    entry = float(t["entry"]); qty = float(t["qty"])
                    if t.get("dca_smart_catchup") and ref_mode == "original" and gap > 0 and original > 0:
                        skipped_steps = int(max(0.0, adverse_from_original) / (gap * 100.0))
                        t["dca_next_step"] = max(step + 1, skipped_steps + 1)
                    else:
                        t["dca_next_step"] = max(1, step + 1) if ref_mode == "original" else 1
                    if t.get("dca_smart_catchup") and ref_mode != "original":
                        t["dca_wait_rearm"] = True
                    if t.get("scalp_full_exit"):
                        tp_pct = float(0.5 if t.get("scalp_tp_pct") is None else t.get("scalp_tp_pct")) / 100.0
                        sl_pct = float(1.0 if t.get("scalp_sl_pct") is None else t.get("scalp_sl_pct")) / 100.0
                        if tp_pct > 0:
                            t["tp1"] = round(entry * (1 + tp_pct if side == "LONG" else 1 - tp_pct), 8)
                        if sl_pct > 0:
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
        if t.get("tp1_filled") and t.get("profit_lock_enabled") and t.get("exchange_executions") and not t.get("tp1_exchange_stop_verified"):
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
        # Exchange-backed callback trailing is server-side at the venue. Do not
        # simulate a second local trailing stop that competes with the exchange order.
        if callback > 0 and not t.get("exchange_executions"):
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

        # Persist the worst adverse price excursion while the position is open.
        # This is price-based max drawdown from the current average entry, not account-equity drawdown.
        if entry > 0:
            adverse_pct = max(0.0, ((entry - price) if side == "LONG" else (price - entry)) / entry * 100.0)
            t["max_drawdown_pct"] = round(max(float(t.get("max_drawdown_pct") or 0.0), adverse_pct), 4)
            adverse_key = "max_adverse_price"
            prior_adverse = float(t.get(adverse_key) or price)
            t[adverse_key] = min(prior_adverse, price) if side == "LONG" else max(prior_adverse, price)

        previous_hit = t.get("hit")
        if side == "LONG":
            pnl = (price - entry) * qty
            t["pnl_pct"] = round(((price - entry) / entry) * 100 * lev, 3)
            exchange_tp_managed = bool(t.get("exchange_executions"))
            trigger = "SL" if price <= float(t.get("stop_loss") or 0) else (
                "TP1" if t.get("tp1") and price >= float(t["tp1"]) and not t.get("tp1_filled") and not exchange_tp_managed else (
                    "TP2" if t.get("tp2") and price >= float(t["tp2"]) and not t.get("tp2_filled") and not exchange_tp_managed else None
                )
            )
        else:
            pnl = (entry - price) * qty
            t["pnl_pct"] = round(((entry - price) / entry) * 100 * lev, 3)
            exchange_tp_managed = bool(t.get("exchange_executions"))
            trigger = "SL" if price >= float(t.get("stop_loss") or float("inf")) else (
                "TP1" if t.get("tp1") and price <= float(t["tp1"]) and not t.get("tp1_filled") and not exchange_tp_managed else (
                    "TP2" if t.get("tp2") and price <= float(t["tp2"]) and not t.get("tp2_filled") and not exchange_tp_managed else None
                )
            )

        initial_stop = float(t.get("initial_stop_loss") or 0)
        current_stop = float(t.get("stop_loss") or 0)
        hit_label, trailing_exit = _classify_trailing_exit_hit(
            trigger, side, entry, initial_stop, current_stop,
            bool(t.get("trailing_active")), bool(t.get("smart_trailing_last_stop")),
            bool(t.get("tp1_filled")))
        if trailing_exit:
            t["trailing_exit"] = True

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
                _record_paper_trade_fee(t, close_qty * price, "taker", "tp1:" + str(t.get("id")))
                _account["balance"] = round(float(_account.get("balance", 0)) + realized_partial, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + realized_partial, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + realized_partial, 4)
            t["qty"] = round(remaining_qty, 8)
            t["margin"] = round(float(t.get("margin") or 0) * (remaining_qty / qty), 2)
            t["notional"] = round(entry * remaining_qty, 2)
            t["tp1_filled"] = True
            t["tp1_filled_at"] = datetime.now(timezone.utc).isoformat()
            try:
                social_publishing.enqueue_auto_event("win", t)
            except Exception as social_exc:
                print("[social-publishing] TP1 win event skipped:", str(social_exc)[:180])
            if t.get("scalp_full_exit"):
                if t.get("exchange_executions"):
                    close_rows = [x for x in (t.get("exchange_executions") or {}).values() if x.get("status") == "CLOSED"]
                    net_rows = [x.get("net_realized_pnl") for x in close_rows]
                    pnl_ready = bool(close_rows) and all(value is not None for value in net_rows)
                    t["realized_pnl"] = round(sum(float(value) for value in net_rows), 8) if pnl_ready else None
                    t["pnl_sync_pending"] = not pnl_ready
                    t["pnl_source"] = "exchange_fills_fees_funding" if pnl_ready else "exchange_close_history_pending"
                    close_prices = [(float(x.get("actual_closed_amount") or 0), float(x.get("actual_close_price") or 0)) for x in close_rows if float(x.get("actual_closed_amount") or 0) > 0 and float(x.get("actual_close_price") or 0) > 0]
                    close_qty = sum(q for q, _ in close_prices)
                    t["close_price"] = round(sum(q * p for q, p in close_prices) / close_qty, 12) if close_qty > 0 else None
                _freeze_trade_market_context(t)
                t.update({"status":"CLOSED","hit":("SCALP_TP_TRAILING" if hit_label.endswith("_TRAILING") else "SCALP_TP"),"unrealized_pnl":0.0,"close_price":(t.get("close_price") if t.get("exchange_executions") else price),"needs_alert":True,"closed_at":datetime.now(timezone.utc).isoformat()})
                t["updated_at"] = datetime.now(timezone.utc).isoformat()
                _update_trade_liquidation_fields(t)
                changed = True
                continue
            t["hit"] = hit_label
            # TP1 partial close is independent from optional profit-lock trailing.
            # Never enable or install a trailing stop when the trade setting is OFF.
            if t.get("profit_lock_enabled"):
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
                _record_paper_trade_fee(t, qty * close_pct / 100.0 * price, "taker", "tp2:" + str(t.get("id")))
                _account["balance"] = round(float(_account.get("balance", 0)) + partial_pnl, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + partial_pnl, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + partial_pnl, 4)
            closed_qty = qty * close_pct / 100.0
            remaining_qty = max(0.0, qty - closed_qty)
            t["qty"] = round(remaining_qty, 8)
            t["margin"] = round(float(t.get("margin") or 0) * (remaining_qty / qty), 2)
            t["notional"] = round(entry * remaining_qty, 2)
            t["tp2_filled"] = True
            t["hit"] = hit_label
            if t.get("exchange_executions") and t.get("profit_lock_enabled"):
                _apply_tp1_exchange_profit_lock(t)  # resize the optional profit-lock stop to the remaining runner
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
                close_rows = [x for x in (t.get("exchange_executions") or {}).values() if x.get("status") == "CLOSED"]
                net_rows = [x.get("net_realized_pnl") for x in close_rows]
                pnl_ready = bool(close_rows) and all(value is not None for value in net_rows)
                t["realized_pnl"] = round(sum(float(value) for value in net_rows), 8) if pnl_ready else None
                t["pnl_sync_pending"] = not pnl_ready
                t["pnl_source"] = "exchange_fills_fees_funding" if pnl_ready else "exchange_close_history_pending"
                close_prices = [(float(x.get("actual_closed_amount") or 0), float(x.get("actual_close_price") or 0)) for x in close_rows if float(x.get("actual_closed_amount") or 0) > 0 and float(x.get("actual_close_price") or 0) > 0]
                close_qty = sum(q for q, _ in close_prices)
                t["close_price"] = round(sum(q * p for q, p in close_prices) / close_qty, 12) if close_qty > 0 else None
            else:
                _record_paper_trade_fee(t, qty * price, "taker", "sl-close:" + str(t.get("id")))
                _account["balance"] = round(float(_account.get("balance", 0)) + pnl, 2)
                _account["realized_pnl"] = round(float(_account.get("realized_pnl", 0)) + pnl, 2)
                t["realized_pnl"] = round(float(t.get("realized_pnl") or 0) + pnl, 4)
            _freeze_trade_market_context(t)
            t.update({
                "status": "CLOSED", "hit": hit_label, "unrealized_pnl": 0.0,
                "close_price": (t.get("close_price") if t.get("exchange_executions") else float(t.get("current_price") or t.get("entry") or 0)),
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


_live_trade_persist_state = {}
_live_trade_persist_lock = threading.Lock()


def _persist_live_prices(symbols):
    now = time_mod.monotonic()
    for t in list(_trades.values()):
        trade_symbol = str(t.get("symbol", "")).upper().replace("/", "").split(":")[0]
        status = str(t.get("status") or "").upper()
        if status not in ("OPEN", "CLOSED") or trade_symbol not in symbols:
            continue
        trade_id = str(t.get("id") or "")
        if not trade_id:
            continue
        with _live_trade_persist_lock:
            state = _live_trade_persist_state.setdefault(trade_id, {})
            last_saved = float(state.get("saved_at") or 0)
            last_running_post = float(state.get("running_post_at") or 0)
            last_status = state.get("status")
            # Persist volatile mark/PnL fields at a bounded cadence. Status changes
            # (especially OPEN -> CLOSED) are always persisted immediately.
            should_save = status != last_status or (status == "OPEN" and now - last_saved >= 5.0)
            should_post_running = status == "OPEN" and now - last_running_post >= 60.0
            if should_save:
                state["saved_at"] = now
                state["status"] = status
            if should_post_running:
                state["running_post_at"] = now
        if should_post_running or (status == "CLOSED" and last_status != "CLOSED"):
            try:
                social_publishing.enqueue_auto_event("running" if status == "OPEN" else "closed", t)
            except Exception as social_exc:
                print("[social-publishing] trade post skipped:", str(social_exc)[:180])
        if should_save:
            try:
                db.save_trade(t)
            except Exception as persist_exc:
                print("[trade-persist] save skipped:", str(persist_exc)[:180])
    _calc_equity()
    # Mark-price callbacks can arrive several times per second. Account equity
    # is volatile, but persisting the whole account on every callback creates
    # avoidable SQLite/PostgreSQL write pressure. Trade status/balance mutations
    # are persisted by their own paths; this snapshot is refreshed at most every
    # five seconds from the live-price path.
    global _live_account_last_persist
    try:
        if now - float(_live_account_last_persist or 0) >= 5.0:
            db.save_account(_account)
            _live_account_last_persist = now
    except NameError:
        db.save_account(_account)
        _live_account_last_persist = now



# Keep the mark-price websocket reader free while exchange exits are executing.
from concurrent.futures import ThreadPoolExecutor as _PriceThreadPoolExecutor
_price_task_pool = _PriceThreadPoolExecutor(max_workers=4, thread_name_prefix="trade-price")
_price_task_lock = threading.Lock()
_price_task_latest = {}
_price_task_active = set()
_price_task_dirty = set()


def _drain_trade_price_updates(symbol):
    key = str(symbol).upper().replace("/", "").split(":")[0]
    while True:
        with _price_task_lock:
            price = _price_task_latest.pop(key, None)
            if price is None:
                _price_task_active.discard(key)
                return
        try:
            if _apply_trade_price(key, price):
                with _price_task_lock:
                    _price_task_dirty.add(key)
        except Exception as exc:
            print(f"[trade-price] {key} update failed: {str(exc)[:180]}")


def _queue_trade_price_update(symbol, price):
    key = str(symbol).upper().replace("/", "").split(":")[0]
    try:
        value = float(price)
    except (TypeError, ValueError):
        return
    if not key or value <= 0:
        return
    with _price_task_lock:
        _price_task_latest[key] = value
        if key in _price_task_active:
            return
        _price_task_active.add(key)
    _price_task_pool.submit(_drain_trade_price_updates, key)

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
                                _queue_trade_price_update(symbol, price)
                    except (ValueError, TypeError, AttributeError) as parse_error:
                        print(f"[price-ws] ignored malformed message: {parse_error}")

                now = time_mod.monotonic()
                # A connected socket can go quiet without disconnecting. Do not let
                # that suppress all price updates: use a conservative REST fallback.
                if now - ws_last_message >= 8 and now - last_rest_poll >= 10:
                    for symbol in symbols:
                        price = client.get_mark_price(symbol)
                        if price is not None:
                            _queue_trade_price_update(symbol, price)
                    last_rest_poll = now
                    _price_monitor_status["last_rest_update"] = datetime.now(timezone.utc).isoformat()
                    _price_monitor_status["state"] = "connected-rest-watchdog"
                with _price_task_lock:
                    dirty.update(_price_task_dirty)
                    _price_task_dirty.clear()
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
                if price is not None:
                    _queue_trade_price_update(symbol, price)
            with _price_task_lock:
                rest_dirty.update(_price_task_dirty)
                _price_task_dirty.clear()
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
                    context_24h = client.get_24h_market_context(symbol)
                    daily_change = context_24h.get("change_24h_pct")
                    if daily_change is None:
                        daily_change = client.get_24h_change_pct(symbol)
                    if daily_change is not None or any(context_24h.get(field) is not None for field in ("rolling_24h_open", "rolling_24h_high", "rolling_24h_low")):
                        cached_context = {"change": daily_change, "ts": now}
                        cached_context.update({field: context_24h.get(field) for field in ("rolling_24h_open", "rolling_24h_high", "rolling_24h_low")})
                        _bounded_cache_put(_daily_open_cache, symbol, cached_context, 300)
                        for trade in _trades.values():
                            if trade.get("status") != "OPEN" or _market_symbol_key(trade.get("symbol")) != symbol:
                                continue
                            for field in ("rolling_24h_open", "rolling_24h_high", "rolling_24h_low"):
                                if context_24h.get(field) is not None:
                                    trade[field] = context_24h[field]
                            if daily_change is not None:
                                trade["daily_change_pct"] = daily_change
                            db.save_trade(trade)
                except Exception as exc:
                    print(f"[trade-daily-change] {symbol}: {exc}")
        except Exception as exc:
            print(f"[trade-daily-cache] cycle failed: {exc}")
        time_mod.sleep(15)


@app.on_event("startup")
def startup():
    global _monitor_running, _account, _trades
    db.init_db(getattr(config, "DEMO_BALANCE", 10000))
    social_publishing.start_worker()  # Resume any durable publishing outbox items after DB initialization.
    _account = db.load_account()
    _trades = db.load_trades()
    global _spot_book
    try:
        saved_spot = json.loads(db.get_meta("spot_paper_book_v1", "{}") or "{}")
        if isinstance(saved_spot, dict) and isinstance(saved_spot.get("positions"), list):
            _spot_book.update(saved_spot)
        saved_spot_auto = json.loads(db.get_meta("spot_auto_trade_config_v1", "{}") or "{}")
        if isinstance(saved_spot_auto, dict): _spot_auto_config.update(saved_spot_auto)
        saved_spot_exec = json.loads(db.get_meta("spot_execution_config_v1", "{}") or "{}")
        if isinstance(saved_spot_exec, dict): _spot_execution_config.update(saved_spot_exec)
    except Exception as exc:
        print(f"[startup] Spot settings restore failed: {str(exc)[:160]}")
    # Restore the user's saved preference; auto-scan state must not be reset on deploy.
    try:
        _cache["auto_scan"] = db.get_meta("auto_scan", "1") == "1"
        try:
            _bot_config.update(_restore_auto_trade_config(db.get_meta("auto_trade_config", "{}")))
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
    threading.Thread(target=spot_paper_monitor_loop, name="spot-paper-monitor", daemon=True).start()
    threading.Thread(target=daily_open_cache_loop, daemon=True).start()
    threading.Thread(target=trade_indicator_loop, daemon=True).start()
    threading.Thread(target=trade_indicator_websocket_loop, daemon=True).start()
    threading.Thread(target=trade_indicator_bybit_websocket_loop, daemon=True).start()
    threading.Thread(target=lambda: run_order_flow_loop(_order_flow_symbols, lambda: _monitor_running), daemon=True).start()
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
        "order_flow": get_order_flow_context(clean),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    _bounded_cache_put(_market_structure_cache, clean, snapshot, 300)
    _bounded_cache_put(_market_structure_refresh_at, clean, now, 300)
    return {"ok": True, "market_structure": snapshot, "cached": False}


@app.get("/api/signals/indicators")
async def api_signal_indicators():
    """Lightweight live indicator and order-flow snapshots for visible signal cards."""
    rows = []
    for item in (_cache.get("signals") or []):
        symbol = _market_symbol_key(item.get("symbol"))
        market = dict(_market_structure_cache.get(symbol) or item.get("market_structure") or {})
        market["order_flow"] = get_order_flow_context(symbol)
        rows.append({
            "symbol": item.get("symbol"), "side": item.get("side"),
            "trade_style": item.get("trade_style") or item.get("style") or ((item.get("styles") or ["day"])[0]),
            "entry_timeframe": item.get("entry_timeframe"),
            "price_precision": _symbol_price_precision.get(symbol),
            "market_price": _cache.get("prices", {}).get(symbol) or item.get("market_price") or item.get("entry"),
            "adx": item.get("adx"), "di_plus": item.get("di_plus"), "di_minus": item.get("di_minus"),
            "rsi": item.get("rsi"), "atr": item.get("atr"), "vwap": item.get("vwap"),
            "adx_direction": item.get("adx_direction", "FLAT"),
            "rsi_direction": item.get("rsi_direction", "FLAT"),
            "funding": market["order_flow"].get("funding"),
            "market_structure": market,
            "indicator_source": item.get("indicator_source"),
            "indicator_updated_at": item.get("indicator_updated_at"),
        })
    return {"signals": rows}



@app.get("/api/signals")
def api_signals(style: str = Query("all")):
    # Recovery path: if a scan completed while tracking was off or the scan hook
    # failed, the first signal-page request records that completed cached scan once.
    analytics_scan_id = _cache.get("signal_analytics_scan_id")
    if analytics_scan_id and _cache.get("signals"):
        try:
            signal_analytics.record_scan(
                _cache["signals"], _cache.get("prices") or {}, scan_id=analytics_scan_id
            )
        except Exception as analytics_exc:
            print("[signal-analytics] API fallback update skipped:", str(analytics_exc)[:180])
    open_keys = {(t["symbol"], t["side"]) for t in _trades.values() if t.get("status") == "OPEN"}
    out = []
    for s in _cache["signals"]:
        s2 = dict(s)
        s2["market_type"] = "FUTURES"
        s2["already_added"] = (s["symbol"], s["side"]) in open_keys
        s2["market_structure"] = dict(_market_structure_cache.get(_market_symbol_key(s2.get("symbol"))) or s2.get("market_structure") or {})
        flow = dict(s2["market_structure"].get("order_flow") or {})
        flow["cvd"] = get_cvd_snapshot(_market_symbol_key(s2.get("symbol")))
        s2["market_structure"]["order_flow"] = flow
        # Keep the initial signal response local and lightweight. Market structure,
        # liquidation and cross-venue context are refreshed asynchronously by their
        # dedicated endpoints after the signal cards are already visible.
        s2["price_precision"] = _symbol_price_precision.get(str(s2.get("symbol") or ""))
        s2["qty_step"] = _symbol_qty_step.get(str(s2.get("symbol") or ""))
        if s2["symbol"] in _cache.get("prices", {}):
            s2["market_price"] = _cache["prices"][s2["symbol"]]
        if style != "all" and style not in (s2.get("styles") or []):
            continue
        out.append(s2)
    _calc_equity()
    return {
        "last_updated": _cache["last_updated"], "scanning": _cache["scanning"],
        "scan_started_at": _cache.get("scan_started_at"),
        "scan_estimate_seconds": _cache.get("scan_estimate_seconds"),
        "auto_scan": _cache["auto_scan"], "error": _cache["error"],
        "scanned_count": _cache["scanned_count"], "count": len(out),
        "signals": out, "gainers": _cache.get("gainers", []), "losers": _cache.get("losers", []),
        "account": _account, "stats": _stats(),
    }


def _spot_scan_worker():
    try:
        result = scan_spot_signals(limit=8)
        _spot_signal_cache.update({"signals": result.get("signals") or [],
            "updated_at": result.get("updated_at") or time_mod.time(),
            "scanned_count": int(result.get("scanned_count") or 0),
            "universe_size": int(result.get("universe_size") or 0), "error": result.get("error")})
    except Exception as exc:
        _spot_signal_cache["error"] = str(exc)[:240]
        print("[spot-scan] failed:", str(exc)[:240])
    finally:
        _spot_signal_cache["scanning"] = False
        _spot_scan_lock.release()


def _start_spot_scan():
    if not _spot_scan_lock.acquire(blocking=False):
        return False
    _spot_signal_cache["scanning"] = True
    try:
        threading.Thread(target=_spot_scan_worker, name="spot-signal-scan", daemon=True).start()
        return True
    except Exception:
        _spot_signal_cache["scanning"] = False
        _spot_scan_lock.release()
        raise


@app.get("/api/spot/signals")
def api_spot_signals(style: str = Query("all")):
    updated_at = float(_spot_signal_cache.get("updated_at") or 0)
    if not _spot_signal_cache.get("scanning") and time_mod.time() - updated_at > 180:
        _start_spot_scan()
    signals = [dict(item) for item in (_spot_signal_cache.get("signals") or [])
               if style == "all" or style in (item.get("styles") or [])]
    return {"market_type": "SPOT",
            "last_updated": datetime.fromtimestamp(updated_at, timezone.utc).isoformat() if updated_at else None,
            "scanning": bool(_spot_signal_cache.get("scanning")),
            "error": _spot_signal_cache.get("error"),
            "scanned_count": _spot_signal_cache.get("scanned_count", 0),
            "count": len(signals), "signals": signals, "gainers": [], "losers": [],
            "auto_scan": False, "account": _account, "stats": _stats()}


@app.post("/api/spot/scan")
def api_spot_scan():
    started = _start_spot_scan()
    return {"ok": True, "started": started, "scanning": bool(_spot_signal_cache.get("scanning"))}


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



def _spot_book_snapshot():
    with _spot_book_lock:
        open_positions = [p for p in _spot_book.get("positions", []) if p.get("status") == "OPEN"]
        equity = float(_spot_book.get("cash_usdt") or 0) + sum(float(p.get("remaining_qty") or 0) * float(p.get("current_price") or p.get("entry") or 0) for p in open_positions)
        _spot_book["equity_usdt"] = round(equity, 8)
        return json.loads(json.dumps(_spot_book))


def _persist_spot_book():
    with _spot_book_lock:
        db.set_meta("spot_paper_book_v1", json.dumps(_spot_book, separators=(",", ":"), default=str))


def _spot_trade_stats(book=None):
    book = book or _spot_book_snapshot()
    rows = book.get("positions") or []
    closed = [p for p in rows if p.get("status") == "CLOSED"]
    wins = sum(1 for p in closed if float(p.get("realized_pnl") or 0) > 0)
    losses = sum(1 for p in closed if float(p.get("realized_pnl") or 0) < 0)
    return {"total_trades": len(closed), "wins": wins, "losses": losses,
            "breakeven": len(closed)-wins-losses,
            "win_rate": round(wins/max(1,wins+losses)*100,1),
            "total_pnl": round(float(book.get("realized_pnl_usdt") or 0),2),
            "unrealized_pnl": round(sum(float(p.get("unrealized_pnl") or 0) for p in rows if p.get("status")=="OPEN"),2),
            "open": sum(1 for p in rows if p.get("status")=="OPEN")}


@app.get("/api/spot/paper")
def api_spot_paper():
    book = _spot_book_snapshot()
    return {"ok": True, "market_type": "SPOT", "account": book,
            "auto_trade": dict(_spot_auto_config), "execution": dict(_spot_execution_config),
            "stats": _spot_trade_stats(book)}


@app.post("/api/spot/paper/trades")
def api_create_spot_paper_trade(body: SpotPaperCreate):
    try:
        symbol = normalize_spot_symbol(body.symbol).replace("/", "")
        price = float(body.entry or _spot_price_cache.get(symbol) or 0)
        if price <= 0:
            try:
                import ccxt
                public_client=ccxt.binance({"enableRateLimit":True,"timeout":6000,"options":{"defaultType":"spot"}})
                price=float(public_client.fetch_ticker(normalize_spot_symbol(symbol)).get("last") or 0)
                public_client.close()
                if price>0:_spot_price_cache[symbol]=price
            except Exception:
                price=0
        entry = float(body.limit_price if str(body.order_type).upper()=="LIMIT" and body.limit_price else price)
        if price <= 0 or entry <= 0:
            return JSONResponse({"ok":False,"error":"Spot market price is not available"},status_code=503)
        order_type=str(body.order_type or "MARKET").upper()
        dca_cfg={"dca_enabled":bool(body.dca_enabled),"dca_mode":str(body.dca_mode or "hybrid").lower(),
            "dca_gap_pct":max(.1,min(float(body.dca_gap_pct or 1.5),20)),
            "dca_max_orders":max(1,min(int(body.dca_max_orders or 100),100)),
            "dca_multiplier":max(1,min(float(body.dca_multiplier or 1),5)),
            "dca_reference_mode":str(body.dca_reference_mode or "original").lower(),
            "dca_zone_timeframe":"1h+4h","dca_atr_multiplier":max(.5,min(float(body.dca_atr_multiplier or 1),3)),
            "dca_confirmation_score":max(1,min(int(body.dca_confirmation_score or 2),3)),
            "dca_fixed_fallback":bool(body.dca_fixed_fallback),
            "dca_cooldown_seconds":max(0,min(int(body.dca_cooldown_seconds or 300),86400))}
        if dca_cfg["dca_mode"] not in ("traditional","hybrid","smart"): dca_cfg["dca_mode"]="hybrid"
        if dca_cfg["dca_reference_mode"] not in ("original","previous"): dca_cfg["dca_reference_mode"]="original"
        created=[]
        with _spot_book_lock:
            if order_type in ("SCALED_FLAT","SCALED_ASCENDING"):
                n=int(body.scale_orders or 0); low=float(body.scale_lower_price or 0); high=float(body.scale_upper_price or 0)
                if not 2<=n<=100 or not (0<low<high<price):
                    raise ValueError("Scaled Spot BUY needs 2–100 orders and a valid price range below market")
                mode="flat" if order_type=="SCALED_FLAT" else "ascending"
                weights=[1/n]*n if mode=="flat" else [(i+1)/(n*(n+1)/2) for i in range(n)]
                if float(body.notional)*1.001>float(_spot_book.get("cash_usdt") or 0):
                    raise ValueError("Insufficient Spot paper USDT balance for scaled orders")
                parent_id=str(uuid.uuid4())[:8]
                for i,weight in enumerate(weights):
                    child_price=high-(high-low)*i/(n-1); child_notional=float(body.notional)*weight
                    child=create_paper_position(_spot_book,symbol=symbol,entry=child_price,stop_loss=body.stop_loss,
                        tp1=body.tp1,tp2=body.tp2,notional=child_notional,order_type="LIMIT",
                        limit_price=child_price,trade_id=str(uuid.uuid4())[:8])
                    child.update(dca_cfg);child["dca_base_notional"]=float(body.notional);child.update({"scale_mode":mode,"scale_order_index":i+1,"scale_orders":n,
                        "scale_parent_id":parent_id,"scale_lower_price":low,"scale_upper_price":high,
                        "created_at":datetime.now(timezone.utc).isoformat()})
                    created.append(child)
            else:
                if order_type not in ("MARKET","LIMIT"): raise ValueError("Choose Market, Limit or a Scaled order type")
                trade=create_paper_position(_spot_book,symbol=symbol,entry=entry,stop_loss=body.stop_loss,
                    tp1=body.tp1,tp2=body.tp2,notional=body.notional,order_type=order_type,
                    limit_price=body.limit_price,trade_id=str(uuid.uuid4())[:8])
                trade.update(dca_cfg);trade["dca_base_notional"]=float(body.notional);trade["current_price"]=price if trade.get("status")=="OPEN" else None
                trade["created_at"]=datetime.now(timezone.utc).isoformat();created.append(trade)
            _spot_book["positions"] = (_spot_book.get("positions") or [])[-499:]
            _spot_book["equity_usdt"] = round(float(_spot_book.get("cash_usdt") or 0) + sum(float(x.get("remaining_qty") or 0)*float(x.get("current_price") or x.get("entry") or 0) for x in _spot_book["positions"] if x.get("status")=="OPEN"),8)
            db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
        return {"ok":True,"trade":created[0],"trades":created,"scaled":len(created)>1,"account":_spot_book_snapshot()}
    except (ValueError,TypeError,OverflowError) as exc:
        return JSONResponse({"ok":False,"error":str(exc)},status_code=400)


@app.post("/api/spot/paper/trades/{tid}/dca")
def api_spot_paper_dca(tid: str, body: Dict[str,Any]):
    try:
        from scanner.spot_trading import add_paper_dca
        amount=float(body.get("notional") or 0)
        with _spot_book_lock:
            pos=next((p for p in _spot_book.get("positions",[]) if str(p.get("id"))==str(tid)),None)
            if not pos: return JSONResponse({"ok":False,"error":"Spot trade not found"},status_code=404)
            symbol=str(pos.get("symbol") or "").upper()
            price=float(_spot_price_cache.get(symbol) or pos.get("current_price") or 0)
            if price<=0: return JSONResponse({"ok":False,"error":"Current Spot price unavailable"},status_code=503)
            updated=add_paper_dca(_spot_book,tid,price,amount,reason="MANUAL")
            db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
        return {"ok":True,"trade":updated,"account":_spot_book_snapshot()}
    except (TypeError,ValueError,OverflowError) as exc:
        return JSONResponse({"ok":False,"error":str(exc)},status_code=400)


@app.post("/api/spot/paper/trades/{tid}/close")
def api_close_spot_paper_trade(tid: str):
    try:
        with _spot_book_lock:
            pos=next((p for p in _spot_book.get("positions",[]) if str(p.get("id"))==str(tid)),None)
            if not pos: return JSONResponse({"ok":False,"error":"Spot trade not found"},status_code=404)
            symbol=str(pos.get("symbol") or "").upper()
            price=float(_spot_price_cache.get(symbol) or pos.get("current_price") or pos.get("entry") or 0)
            if price<=0: return JSONResponse({"ok":False,"error":"Current Spot price unavailable"},status_code=503)
            closed=close_paper_position(_spot_book,tid,price)
            db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
        return {"ok":True,"trade":closed,"account":_spot_book_snapshot()}
    except ValueError as exc:
        return JSONResponse({"ok":False,"error":str(exc)},status_code=400)


@app.delete("/api/spot/paper/trades/{tid}")
def api_cancel_spot_paper_trade(tid: str):
    with _spot_book_lock:
        pos=next((p for p in _spot_book.get("positions",[]) if str(p.get("id"))==str(tid)),None)
        if not pos: return JSONResponse({"ok":False,"error":"Spot trade not found"},status_code=404)
        if pos.get("status")!="PENDING": return JSONResponse({"ok":False,"error":"Only pending Spot limit orders can be canceled"},status_code=409)
        pos.update({"status":"CANCELED","close_reason":"Canceled before fill"})
        db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
    return {"ok":True,"trade":pos}


@app.patch("/api/spot/paper/trades/{tid}")
def api_update_spot_paper_trade(tid: str, body: Dict[str,Any]):
    try:
        with _spot_book_lock:
            pos=next((p for p in _spot_book.get("positions",[]) if str(p.get("id"))==str(tid)),None)
            if not pos or pos.get("status")!="OPEN": return JSONResponse({"ok":False,"error":"Open Spot position not found"},status_code=404)
            sl=float(body.get("stop_loss",pos.get("stop_loss")) or 0)
            tp1=float(body.get("tp1",pos.get("tp1")) or 0)
            tp2=float(body.get("tp2",pos.get("tp2") or 0)) or None
            from scanner.spot_trading import validate_levels
            validate_levels(float(pos.get("average_entry") or pos.get("entry")),sl,tp1,tp2)
            pos.update({"stop_loss":sl,"tp1":tp1,"tp2":tp2})
            db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
        return {"ok":True,"trade":pos}
    except (TypeError,ValueError) as exc:
        return JSONResponse({"ok":False,"error":str(exc)},status_code=400)


@app.post("/api/spot/paper/funds")
def api_spot_paper_funds(body: SpotFundsAdjustment):
    action = str(body.action or "").lower(); amount=float(body.amount)
    if action not in ("add","remove"):
        return JSONResponse({"ok":False,"error":"Action must be add or remove"},status_code=400)
    if not (amount>0 and amount<float("inf")):
        return JSONResponse({"ok":False,"error":"Enter a finite amount greater than zero"},status_code=400)
    with _spot_book_lock:
        cash=float(_spot_book.get("cash_usdt") or 0)
        if action=="remove" and amount>cash:
            return JSONResponse({"ok":False,"error":"Cannot remove more than available Spot cash"},status_code=400)
        _spot_book["cash_usdt"]=round(cash+(amount if action=="add" else -amount),8)
        _spot_book["start_balance_usdt"] = round(float(_spot_book.get("start_balance_usdt") or 0)+(amount if action=="add" else -amount),8)
        _spot_book["equity_usdt"]=_spot_book["cash_usdt"]+sum(float(p.get("remaining_qty") or 0)*float(p.get("current_price") or p.get("entry") or 0) for p in _spot_book.get("positions",[]) if p.get("status")=="OPEN")
        db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
    return {"ok":True,"account":_spot_book_snapshot()}


@app.get("/api/spot/auto-trade")
def api_get_spot_auto_trade():
    return {"ok":True,"config":dict(_spot_auto_config),"runtime":{"execution_mode":"SPOT_PAPER_ONLY","live_enabled":False}}


@app.post("/api/spot/auto-trade")
def api_set_spot_auto_trade(body: Dict[str,Any]):
    try:
        _spot_auto_config.update({"enabled":bool(body.get("enabled",False)),
            "amount_usd":max(5.0,min(float(body.get("amount_usd",25)),100000.0)),
            "max_open":max(1,min(int(body.get("max_open",2)),20)),
            "min_score":max(60,min(int(body.get("min_score",75)),100)),
            "max_daily_loss_pct":max(0.0,min(float(body.get("max_daily_loss_pct",2)),20.0)),
            "trade_style":str(body.get("trade_style") or "all").lower(),
            "dca_enabled":bool(body.get("dca_enabled",False)),
            "dca_mode":str(body.get("dca_mode") or "hybrid").lower(),
            "dca_gap_pct":max(.1,min(float(body.get("dca_gap_pct",1.5)),20)),
            "dca_max_orders":max(1,min(int(body.get("dca_max_orders",100)),100)),
            "dca_multiplier":max(1,min(float(body.get("dca_multiplier",1)),5)),
            "dca_reference_mode":str(body.get("dca_reference_mode") or "original").lower(),
            "dca_zone_timeframe":"1h+4h","dca_atr_multiplier":max(.5,min(float(body.get("dca_atr_multiplier",1)),3)),
            "dca_confirmation_score":max(1,min(int(body.get("dca_confirmation_score",2)),3)),
            "dca_fixed_fallback":bool(body.get("dca_fixed_fallback",True)),
            "dca_cooldown_seconds":max(0,min(int(body.get("dca_cooldown_seconds",300)),86400))})
        if _spot_auto_config["trade_style"] not in ("all","scalp","day","swing"):
            _spot_auto_config["trade_style"]="all"
        if _spot_auto_config["dca_mode"] not in ("traditional","hybrid","smart"): _spot_auto_config["dca_mode"]="hybrid"
        if _spot_auto_config["dca_reference_mode"] not in ("original","previous"): _spot_auto_config["dca_reference_mode"]="original"
    except (TypeError,ValueError):
        return JSONResponse({"ok":False,"error":"Invalid Spot Auto Trade settings"},status_code=400)
    db.set_meta("spot_auto_trade_config_v1",json.dumps(_spot_auto_config))
    return {"ok":True,"config":dict(_spot_auto_config),"runtime":{"execution_mode":"SPOT_PAPER_ONLY","live_enabled":False}}


@app.get("/api/spot/execution/settings")
def api_get_spot_execution_settings():
    return {"ok":True,"config":dict(_spot_execution_config),"supported_exchanges":["binance","bybit"],
            "protection_policy":"Live/demo order submission is blocked unless CCXT confirms native Spot SL and TP support."}


@app.post("/api/spot/execution/settings")
def api_set_spot_execution_settings(body: Dict[str,Any]):
    exchange=str(body.get("exchange") or "binance").lower(); mode=str(body.get("mode") or "demo").lower()
    if exchange not in ("binance","bybit") or mode not in ("demo","live"):
        return JSONResponse({"ok":False,"error":"Choose Binance or Bybit and Demo or Live"},status_code=400)
    # Keep the exchange adapter selectable for preflight, but never allow order
    # submission until exchange-specific OCO/TP-SL lifecycle reconciliation exists.
    _spot_execution_config.update({"exchange":exchange,"mode":mode,"enabled":False})
    db.set_meta("spot_execution_config_v1",json.dumps(_spot_execution_config))
    return {"ok":True,"config":dict(_spot_execution_config),"note":"Spot exchange order routing is LOCKED. Paper trading is active; live/demo order placement will be enabled only after native protection and order lifecycle reconciliation are verified."}


@app.post("/api/spot/execution/entry")
def api_spot_live_entry(body: Dict[str,Any]):
    return JSONResponse({"ok":False,"error":"SPOT_EXECUTION_LOCKED: exchange-specific TP/SL order placement, fill reconciliation and emergency-close handling are not yet verified. No order was submitted."},status_code=409)


def spot_paper_monitor_loop():
    """Independent Spot ticker, paper SL/TP and Spot-only auto-entry worker."""
    import ccxt
    client=ccxt.binance({"enableRateLimit":True,"timeout":8000,"options":{"defaultType":"spot"}})
    dca_candle_cache={}
    while _monitor_running:
        try:
            with _spot_book_lock:
                symbols=sorted({str(p.get("symbol") or "").upper() for p in _spot_book.get("positions",[]) if p.get("status") in ("OPEN","PENDING")})
            for symbol in symbols:
                try:
                    ticker=client.fetch_ticker(normalize_spot_symbol(symbol))
                    price=float(ticker.get("last") or 0)
                    if price>0: _spot_price_cache[symbol]=price
                except Exception as exc:
                    print(f"[spot-price] {symbol}: {str(exc)[:120]}")
            if symbols:
                with _spot_book_lock:
                    events=mark_paper_positions(_spot_book,_spot_price_cache)
                    if events:
                        _spot_book["positions"]=_spot_book.get("positions",[])[-500:]
                        db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
            # Per-position Spot DCA uses the isolated cash wallet and cached 1H/4H candles.
            with _spot_book_lock:
                dca_positions=[dict(p) for p in _spot_book.get("positions",[]) if p.get("status")=="OPEN" and p.get("dca_enabled") and not p.get("tp1_filled")]
            for snapshot in dca_positions:
                symbol=str(snapshot.get("symbol") or "").upper(); mark=float(_spot_price_cache.get(symbol) or snapshot.get("current_price") or 0)
                if not symbol or mark<=0: continue
                cfg={**_spot_auto_config,**{k:snapshot.get(k) for k in ("dca_mode","dca_gap_pct","dca_max_orders","dca_multiplier","dca_reference_mode","dca_zone_timeframe","dca_atr_multiplier","dca_confirmation_score","dca_fixed_fallback","dca_cooldown_seconds") if snapshot.get(k) is not None}}
                cache=dca_candle_cache.get(symbol,{})
                if str(cfg.get("dca_mode")) in ("hybrid","smart") and time_mod.time()-float(cache.get("ts") or 0)>60:
                    try:
                        pair=normalize_spot_symbol(symbol)
                        cache={"1h":client.fetch_ohlcv(pair,"1h",limit=30),"4h":client.fetch_ohlcv(pair,"4h",limit=30),"ts":time_mod.time()}
                        dca_candle_cache[symbol]=cache
                    except Exception as exc: print(f"[spot-dca-candles] {symbol}: {str(exc)[:100]}")
                from scanner.spot_trading import spot_dca_trigger_plan,add_paper_dca
                plan=spot_dca_trigger_plan(snapshot,mark,cfg,cache.get("1h"),cache.get("4h"))
                if plan.get("triggered"):
                    amount=float(snapshot.get("dca_base_notional") or snapshot.get("original_notional") or snapshot.get("notional") or 0)*max(1,min(float(cfg.get("dca_multiplier") or 1),5))
                    with _spot_book_lock:
                        live=next((p for p in _spot_book.get("positions",[]) if str(p.get("id"))==str(snapshot.get("id")) and p.get("status")=="OPEN"),None)
                        if live and not live.get("dca_pending"):
                            live["dca_pending"]=True
                            try:
                                add_paper_dca(_spot_book,str(live["id"]),mark,amount,reason=str(plan.get("reason") or "AUTO"))
                                live["dca_zone_1h"]=plan.get("zone_1h");live["dca_zone_4h"]=plan.get("zone_4h")
                                live["dca_pending"]=False
                            except Exception as exc:
                                live["dca_pending"]=False;live["last_dca_rejection"]=str(exc)[:200]
                            db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
            # Spot Auto Trade is intentionally paper-only and consumes Spot BUY signals only.
            cfg=_spot_auto_config
            if cfg.get("enabled"):
                if time_mod.time()-float(_spot_signal_cache.get("updated_at") or 0)>180:
                    _start_spot_scan()
                with _spot_book_lock:
                    open_rows=[p for p in _spot_book.get("positions",[]) if p.get("status") in ("OPEN","PENDING")]
                    day_rows=[p for p in _spot_book.get("positions",[]) if p.get("status")=="CLOSED" and str(p.get("closed_at") or "")[:10]==datetime.now(timezone.utc).date().isoformat()]
                    day_loss=sum(min(0.0,float(p.get("realized_pnl") or 0)) for p in day_rows)
                    loss_limit=float(_spot_book.get("start_balance_usdt") or 1000)*float(cfg.get("max_daily_loss_pct") or 2)/100
                    if len(open_rows)<int(cfg.get("max_open") or 2) and abs(day_loss)<loss_limit:
                        for sig in list(_spot_signal_cache.get("signals") or []):
                            if len(open_rows)>=int(cfg.get("max_open") or 2): break
                            symbol=str(sig.get("symbol") or "").upper()
                            if not symbol or any(p.get("symbol")==symbol and p.get("status") in ("OPEN","PENDING") for p in _spot_book.get("positions",[])): continue
                            if str(sig.get("side") or "").upper()!="LONG" or int(sig.get("score") or 0)<int(cfg.get("min_score") or 75): continue
                            style=str(sig.get("trade_style") or (sig.get("styles") or ["day"])[0]).lower()
                            if cfg.get("trade_style") not in ("all",style): continue
                            price=float(_spot_price_cache.get(symbol) or sig.get("market_price") or sig.get("entry") or 0)
                            sl=float(sig.get("stop_loss") or 0); tp=float(sig.get("tp1") or 0)
                            if price<=0 or not (sl<price<tp): continue
                            try:
                                pos=create_paper_position(_spot_book,symbol=symbol,entry=price,stop_loss=sl,tp1=tp,
                                    tp2=sig.get("tp2"),notional=float(cfg.get("amount_usd") or 25),trade_id=str(uuid.uuid4())[:8])
                                pos["auto_trade"]=True; pos["signal_score"]=sig.get("score"); pos["trade_style"]=style
                                for key in ("dca_enabled","dca_mode","dca_gap_pct","dca_max_orders","dca_multiplier","dca_reference_mode","dca_zone_timeframe","dca_atr_multiplier","dca_confirmation_score","dca_fixed_fallback","dca_cooldown_seconds"): pos[key]=cfg.get(key)
                                pos["dca_base_notional"]=float(cfg.get("amount_usd") or 25)
                                pos["current_price"]=price; open_rows.append(pos)
                            except ValueError:
                                continue
                    db.set_meta("spot_paper_book_v1",json.dumps(_spot_book,separators=(",",":"),default=str))
        except Exception as exc:
            print(f"[spot-monitor] cycle failed: {str(exc)[:180]}")
        time_mod.sleep(5)
    try: client.close()
    except Exception: pass


@app.get("/api/movers/advanced")
def api_movers_advanced(
    force: bool = Query(False),
    limit: int = Query(20, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=1000),
    side: str = Query("both", pattern="^(both|gainers|losers)$"),
):
    """Return cached data immediately and refresh requested Movers in small batches."""
    now = time_mod.time()
    cached = _movers_advanced_cache
    gainers = list(_cache.get("gainers") or [])
    losers = list(_cache.get("losers") or [])
    symbols = (select_mover_page(gainers, [], offset=offset, limit=limit) if side == "gainers"
               else select_mover_page([], losers, offset=offset, limit=limit) if side == "losers"
               else select_mover_page(gainers, losers, offset=offset, limit=limit))
    data = cached.get("data") or {}
    updated_by_symbol = cached.get("updated_by_symbol") or {}
    stale = [
        symbol for symbol in symbols
        if force or symbol not in data or
        now - float(updated_by_symbol.get(symbol) or 0) >= 900
    ]
    ready = sum(1 for symbol in symbols if symbol in data and symbol not in stale)
    response_data = {symbol: data[symbol] for symbol in symbols if symbol in data}
    total = len(gainers) if side == "gainers" else len(losers) if side == "losers" else max(len(gainers), len(losers))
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
        worker_symbols = stale[:20]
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
def set_auto_trade(body: Dict[str, Any]):
    try:
        _bot_config.update({
            "enabled": bool(body.get("enabled", False)),
            "symbols": str(body.get("symbols") or "").upper().replace(" ", "")[:500],
            "mover_universe": str(body.get("mover_universe") or "all").strip().lower(),
            "min_score": max(60, min(int(body.get("min_score", 75)), 100)),
            "min_quality": str(body.get("min_quality") or "A").upper(),
            "trade_style": str(body.get("trade_style") or "day").lower(),
            "direction": str(body.get("direction") or "both").lower(),
            "entry_mode": str(body.get("entry_mode") or "market").lower(),
            "entry_offset_pct": max(0.0, min(float(body.get("entry_offset_pct", 0.2)), 20.0)),
            "advanced_enabled": bool(body.get("advanced_enabled", False)),
            "advanced_sl_pct": max(0.0, min(float(body.get("advanced_sl_pct", 0)), 100.0)),
            "advanced_tp1_pct": max(0.0, min(float(body.get("advanced_tp1_pct", 0)), 100.0)),
            "advanced_tp2_pct": max(0.0, min(float(body.get("advanced_tp2_pct", 0)), 200.0)),
            "advanced_limit_offset_pct": max(0.0, min(float(body.get("entry_offset_pct", body.get("advanced_limit_offset_pct", 0))), 20.0)),
            "advanced_profit_lock": bool(body.get("advanced_profit_lock", False)),
            "advanced_profit_activation_pct": max(0.1, min(float(body.get("advanced_profit_activation_pct", 0.8)), 50.0)),
            "advanced_profit_callback_pct": max(0.1, min(float(body.get("advanced_profit_callback_pct", 0.3)), 5.0)),
            "amount_usd": max(5.0, min(float(body.get("amount_usd", 50)), 1000000.0)),
            "max_open": max(1, min(int(body.get("max_open", 2)), 100)),
            "max_symbol_trades_day": max(1, min(int(body.get("max_symbol_trades_day", 2)), 30)),
            "cooldown_minutes": max(0, min(int(body.get("cooldown_minutes", 60)), 1440)),
            "max_daily_loss_pct": max(0.0, min(float(body.get("max_daily_loss_pct", 2.0)), 20.0)),
            "min_rr": max(1.0, min(float(body.get("min_rr", 1.5)), 10.0)),
            "trailing_pct": max(0.0, min(float(body.get("trailing_pct", 0.0)), 5.0)),
            "exit_on_opposite": bool(body.get("exit_on_opposite", True)),
            "hedge_opposite_enabled": bool(body.get("hedge_opposite_enabled", False)),
            "dca_enabled": bool(body.get("dca_enabled", False)),
            "dca_mode": str(body.get("dca_mode") or "traditional").lower() if str(body.get("dca_mode") or "traditional").lower() in ("traditional", "hybrid") else "traditional",
            "dca_zone_timeframe": "1h+4h",
            "dca_atr_multiplier": max(0.5, min(float(body.get("dca_atr_multiplier", 1.0)), 3.0)),
            "dca_confirmation_score": max(1, min(int(body.get("dca_confirmation_score", 2)), 3)),
            "dca_fixed_fallback": bool(body.get("dca_fixed_fallback", True)),
            "dca_cooldown_seconds": max(0, min(int(body.get("dca_cooldown_seconds", 300)), 3600)),
            "dca_gap_pct": max(0.1, min(float(body.get("dca_gap_pct", 1.5)), 20.0)),
            "dca_max_orders": max(1, min(int(body.get("dca_max_orders", 2)), 100)),
            "dca_multiplier": max(1.0, min(float(body.get("dca_multiplier", 1.0)), 5.0)),
            "dca_reference_mode": str(body.get("dca_reference_mode") or "original").lower() if str(body.get("dca_reference_mode") or "original").lower() in ("original", "average", "last") else "original",
            "dca_smart_catchup": bool(body.get("dca_smart_catchup", True)),
            "dca_range_min_pct": max(0.0, min(float(body.get("dca_range_min_pct", 0)), 50.0)),
            "dca_range_max_pct": max(0.0, min(float(body.get("dca_range_max_pct", 0)), 100.0)),
            "scalp_full_exit": bool(body.get("scalp_full_exit", False)),
            "scalp_tp_pct": max(0.0, min(float(body.get("scalp_tp_pct", 0.5)), 20.0)),
            "scalp_sl_pct": max(0.0, min(float(body.get("scalp_sl_pct", 1.0)), 20.0)),
            "smart_trailing_mode": str(body.get("smart_trailing_mode") or "off").lower() if str(body.get("smart_trailing_mode") or "off").lower() in ("off", "atr", "supertrend", "combined") else "off",
            "smart_trailing_activation_pct": max(0.1, min(float(body.get("smart_trailing_activation_pct", 0.8)), 20.0)),
            "smart_trailing_atr_multiplier": max(0.5, min(float(body.get("smart_trailing_atr_multiplier", 2.0)), 6.0)),
            "smart_trailing_timeframe": str(body.get("smart_trailing_timeframe") or "15m").lower() if str(body.get("smart_trailing_timeframe") or "15m").lower() in ("5m", "15m", "1h", "4h") else "15m",
            "schedule_enabled": bool(body.get("schedule_enabled", False)),
            "schedule_start": str(body.get("schedule_start") or "").strip()[:32],
            "schedule_end": str(body.get("schedule_end") or "").strip()[:32],
            "schedule_timezone": "Asia/Dhaka",
        })
        if _bot_config["dca_range_max_pct"] and _bot_config["dca_range_max_pct"] < _bot_config["dca_range_min_pct"]:
            return JSONResponse({"ok":False,"error":"DCA range maximum must be greater than minimum"},status_code=400)
        if _bot_config["schedule_enabled"]:
            active, schedule_message = _auto_trade_schedule_status(_bot_config)
            if not active and "missing" not in schedule_message and "Invalid" not in schedule_message and "later" not in schedule_message:
                # Future or expired windows are valid saved settings; they simply pause entries.
                pass
            elif not active:
                return JSONResponse({"ok": False, "error": schedule_message}, status_code=400)

        if _bot_config["mover_universe"] not in ("both", "gainers", "losers", "all"):
            _bot_config["mover_universe"] = "all"
        if _bot_config["trade_style"] not in ("scalp", "day", "swing"): _bot_config["trade_style"] = "day"
        if _bot_config["entry_mode"] not in ("market", "signal_limit", "offset_limit"):
            _bot_config["entry_mode"] = "market"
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
        flow_context = get_order_flow_context(sym)
        r, qualified, reason = qualify_v5_signal(r, {
            "funding_rate": r.get("funding_rate"),
            "oi_change_pct": r.get("oi_change_1h_pct"),
            "book_imbalance_pct": r.get("orderbook_imbalance_pct"),
            "spread_pct": r.get("spread_pct"),
            "mark_price": mark_price,
            "cvd": flow_context.get("cvd"),
            "footprint": flow_context.get("footprint"),
            "style": selected_style,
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
                "message": f"NO TRADE ΓÇö no {selected_style} confluence now"}
    r["market_price"] = (r.get("mark_price") if selected_style == "hybrid" else None) or px or r["entry"]
    r["timeframe_trends"] = _timeframe_trend_map(data)
    r["price_precision"] = client.get_price_precision(sym)
    if r["price_precision"] is not None:
        _symbol_price_precision[sym] = r["price_precision"]
    order_constraints = client.get_order_constraints(sym)
    r["qty_step"] = order_constraints.get("qty_step")
    if r["qty_step"] is not None and float(r["qty_step"] or 0) > 0:
        _symbol_qty_step[sym] = float(r["qty_step"])
    daily_context = client.get_daily_market_context(sym, px)
    _bounded_cache_put(_daily_market_context_cache, _market_symbol_key(sym), daily_context, 300)
    strategy_tf = {"scalp": "15m", "day": "1h", "swing": "4h", "hybrid": "1h"}[selected_style]
    r.update(daily_context)
    r.update(_nearest_support_resistance(data.get(strategy_tf), px or r.get("entry")))
    r["market_structure"] = {**daily_context, **client.get_order_book_context(sym), **client.get_market_structure_context(sym), **client.get_global_derivatives_context(sym)}
    r["market_structure"].update({k: r.get(k) for k in ("support", "resistance")})
    r["market_structure"]["market_pressure"] = client.get_market_pressure_context(sym)
    multi_exchange = get_multi_exchange_context(sym)
    r["market_structure"]["market_pressure"]["multi_exchange"] = multi_exchange
    r["market_structure"]["liquidations"] = get_liquidation_summary(sym)
    _bounded_cache_put(_market_structure_cache, _market_symbol_key(sym), r["market_structure"], 300)
    # Match Binance USDΓôê-M rolling 24h ticker percentage, not the UTC 1d candle open.
    change_24h_pct = client.get_24h_change_pct(sym)
    if change_24h_pct is not None:
        r["daily_change_pct"] = change_24h_pct
    r["max_leverage"] = lev
    r["liquidity"] = liq
    r["styles"] = [selected_style]
    r["trade_style"] = selected_style
    r["summary"] = f"{r.get('setup','')} ┬╖ {selected_style.upper()} ┬╖ RR TP1 1:{r['rr']} / TP2 1:{r.get('rr_tp2', 0)} ┬╖ SL {r['risk_pct']}% ┬╖ TP1 {r['tp1_pct']}%"
    try:
        signal_analytics.record_scan([r], {sym: px or r.get("market_price") or r.get("entry")})
    except Exception as analytics_exc:
        print("[signal-analytics] manual analysis update skipped:", str(analytics_exc)[:180])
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


@app.get("/api/signal-analytics")
def api_signal_analytics(
    period: str = Query("today"), style: str = Query("all"),
    side: str = Query("all"), outcome: str = Query("all"),
    drawdown: str = Query("all"), symbol: str = Query("all"),
    timeframe: str = Query("all"), min_score: Optional[int] = Query(None),
    max_score: Optional[int] = Query(None), amount: float = Query(1.0, ge=0.01, le=1000000),
    quality: str = Query("all"), milestone: str = Query("all"),
):
    allowed = {
        "period": ("today", "yesterday", "7d", "30d", "90d", "all"),
        "style": ("all", "scalp", "day", "swing"),
        "side": ("all", "LONG", "SHORT"),
        "outcome": ("all", "win", "loss", "running", "expired"),
        "drawdown": ("all", "zero", "0-0.5", "0.5-1", "1-2", "2-5", "5+"),
        "timeframe": ("all", "5m", "15m", "1h", "4h", "1d"),
        "quality": ("all", "A+", "A", "B", "C", "UNKNOWN"),
        "milestone": ("all", "tp1", "tp2", "tp3", "sl", "tp1_sl", "full"),
    }
    return signal_analytics.summary(
        period if period in allowed["period"] else "today",
        style if style in allowed["style"] else "all",
        side if side in allowed["side"] else "all",
        outcome if outcome in allowed["outcome"] else "all",
        drawdown if drawdown in allowed["drawdown"] else "all",
        symbol=symbol, timeframe=timeframe if timeframe in allowed["timeframe"] else "all",
        min_score=min_score, max_score=max_score, amount=amount,
        quality=quality if quality in allowed["quality"] else "all",
        milestone=milestone if milestone in allowed["milestone"] else "all",
    )


@app.post("/api/signal-analytics/settings")
def update_signal_analytics_settings(body: Dict[str, Any]):
    return signal_analytics.set_enabled(bool(body.get("enabled", True)))


@app.delete("/api/signal-analytics")
def clear_signal_analytics():
    return signal_analytics.clear()


@app.get("/api/broadcast/settings")
def api_broadcast_settings():
    return broadcast_manager.get_settings()


@app.post("/api/broadcast/settings")
def update_broadcast_settings(body: Dict[str, Any]):
    return broadcast_manager.set_enabled(bool(body.get("enabled", False)))


@app.post("/api/broadcast/token")
def create_broadcast_token():
    return broadcast_manager.rotate_token()


@app.get("/api/broadcast/profiles")
def list_broadcast_profiles():
    return broadcast_manager.get_settings()


@app.post("/api/broadcast/profiles")
def create_broadcast_profile(body: Dict[str, Any]):
    return broadcast_manager.create_profile(body.get("label"), body.get("platform"),
        body.get("content", "all"), body.get("rotation_seconds", 30))


@app.patch("/api/broadcast/profiles/{profile_id}")
def update_broadcast_profile(profile_id: str, body: Dict[str, Any]):
    return broadcast_manager.update_profile(profile_id, **body)


@app.delete("/api/broadcast/profiles/{profile_id}")
def delete_broadcast_profile(profile_id: str):
    return broadcast_manager.revoke_profile(profile_id)


@app.get("/broadcast")
def broadcast_screen():
    return FileResponse(os.path.join(os.path.dirname(__file__), "broadcast.html"),
                        media_type="text/html", headers={"Cache-Control": "no-store"})


@app.get("/api/broadcast/data")
def api_broadcast_data(request: Request):
    token = request.query_params.get("token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    profile = broadcast_manager.profile_for_token(token)
    settings = broadcast_manager.get_settings()
    if not settings.get("enabled") or not profile:
        return JSONResponse({"ok": False, "error": "Broadcast is disabled"}, status_code=403)
    prices = _cache.get("prices") or {}
    def public_trade(t):
        item = dict(t or {})
        symbol = str(item.get("symbol") or "").upper().replace("/", "").split(":")[0]
        return {
            "symbol": symbol, "side": item.get("side"), "strategy": item.get("strategy") or item.get("style"),
            "entry": item.get("entry_price") or item.get("entry"), "current_price": prices.get(symbol) or item.get("current_price") or item.get("mark_price"),
            "mark_price": item.get("mark_price"), "leverage": item.get("leverage") or item.get("effective_leverage"),
            "position_value": item.get("position_value") or item.get("notional"), "margin": item.get("margin"),
            "unrealized_pnl": item.get("unrealized_pnl") or item.get("pnl"), "realized_pnl": item.get("realized_pnl"),
            "pnl_pct": item.get("pnl_pct") or item.get("roe_pct"), "stop_loss": item.get("stop_loss") or item.get("sl"),
            "tp1": item.get("tp1"), "tp2": item.get("tp2"), "tp3": item.get("tp3"), "duration": item.get("duration"),
            "quantity": item.get("quantity") or item.get("position_amount"), "margin_type": item.get("margin_type") or item.get("margin_mode"),
            "liquidation_price": item.get("liquidation_price"), "breakeven_price": item.get("breakeven_price"),
            "exchange": item.get("exchange"), "entry_timeframe": item.get("entry_timeframe") or item.get("timeframe"),
            "status": item.get("status"), "closed_at": item.get("closed_at"),
        }
    opened = [public_trade(t) for t in _trades.values() if t.get("status") == "OPEN"]
    closed = [public_trade(t) for t in _trades.values() if t.get("status") == "CLOSED"]
    signals = []
    for item in (_cache.get("signals") or []):
        signals.append({"symbol": item.get("symbol"), "side": item.get("side"), "strategy": item.get("trade_style") or item.get("style"),
            "entry": item.get("entry"), "current_price": prices.get(str(item.get("symbol") or "").upper()) or item.get("market_price"),
            "stop_loss": item.get("stop_loss"), "tp1": item.get("tp1"), "tp2": item.get("tp2")})
    return {"signals": signals, "open": opened, "closed": closed, "profile": {
        "id": profile.get("id"), "label": profile.get("label"), "platform": profile.get("platform"),
        "content": profile.get("content", "all"), "rotation_seconds": profile.get("rotation_seconds", 30)},
        "updated_at": datetime.now(timezone.utc).isoformat()}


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


@app.delete("/api/trades/rejected")
async def clear_rejected_trades():
    removed = []
    for tid, trade in list(_trades.items()):
        if str(trade.get("status") or "").upper() == "REJECTED":
            removed.append(tid)
            _trades.pop(tid, None)
            db.delete_trade(tid)
    _calc_equity()
    db.save_account(_account)
    return {"ok": True, "deleted": len(removed), "account": _account}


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
    # The explicit Clear All action resets the separate Spot paper wallet too.
    with _spot_book_lock:
        _spot_book.clear()
        _spot_book.update({"cash_usdt": _SPOT_START_BALANCE, "equity_usdt": _SPOT_START_BALANCE,
            "start_balance_usdt": _SPOT_START_BALANCE, "realized_pnl_usdt": 0.0, "positions": []})
        _spot_auto_config["enabled"] = False
        _spot_execution_config["enabled"] = False
        db.set_meta("spot_paper_book_v1", json.dumps(_spot_book, separators=(",", ":")))
        db.set_meta("spot_auto_trade_config_v1", json.dumps(_spot_auto_config))
        db.set_meta("spot_execution_config_v1", json.dumps(_spot_execution_config))
    return {"ok": True, "deleted": True, "account": _account, "spot_account": _spot_book_snapshot()}


@app.get("/api/trades")
def api_trades(market_type: str = Query("FUTURES")):
    market_type = str(market_type or "FUTURES").upper()
    if market_type not in ("FUTURES", "SPOT"):
        return JSONResponse({"ok": False, "error": "market_type must be FUTURES or SPOT"}, status_code=400)
    if market_type == "SPOT":
        book = _spot_book_snapshot()
        trades = [dict(t) for t in book.get("positions", [])]
        for trade in trades:
            trade["market_type"] = "SPOT"
            trade["price_precision"] = _symbol_price_precision.get(str(trade.get("symbol") or "").upper())
            trade["opened_at"] = trade.get("filled_at") or trade.get("created_at")
        return JSONResponse({"trades": trades, "account": book, "market_type": "SPOT", "stats": _spot_trade_stats(book)},
            headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})
    # This endpoint must remain local/fast: never make Binance network calls while
    # rendering the trade list. Daily-open context is best-effort from background
    # cache only; live mark prices are maintained by price_monitor_loop().
    _calc_equity()
    trades = [dict(trade) for trade in _trades.values()
              if str(trade.get("market_type") or "FUTURES").upper() == market_type]
    for trade in trades:
        trade["market_type"] = str(trade.get("market_type") or "FUTURES").upper()
        symbol = _market_symbol_key(trade.get("symbol"))
        trade["price_precision"] = _symbol_price_precision.get(symbol)
        trade["qty_step"] = _symbol_qty_step.get(symbol) or trade.get("qty_step")
        if trade.get("status") == "OPEN":
            # Only open trades get live market updates. Closed trade snapshots stay frozen.
            trade["market_structure"] = dict(_market_structure_cache.get(symbol) or trade.get("market_structure") or {})
            trade.update(_daily_market_context_cache.get(symbol) or {})
            trade["market_structure"].update(_daily_market_context_cache.get(symbol) or {})
            live_price = float(trade.get("current_price") or 0)
            daily_open = float(trade.get("daily_open") or 0)
            two_day_base = float(trade.get("daily_2d_base_close") or 0)
            if live_price > 0 and daily_open > 0:
                trade["change_1d_pct"] = round((live_price / daily_open - 1.0) * 100.0, 2)
            if live_price > 0 and two_day_base > 0:
                trade["change_2d_pct"] = round((live_price / two_day_base - 1.0) * 100.0, 2)
            trade["market_structure"]["liquidations"] = get_liquidation_summary(symbol)
            trade["market_structure"]["order_flow"] = get_order_flow_context(symbol)
            pressure = trade["market_structure"].setdefault("market_pressure", {})
            pressure["multi_exchange"] = get_multi_exchange_context(symbol)
            cached = _daily_open_cache.get(symbol)
            if cached and cached.get("change") is not None:
                trade["daily_change_pct"] = cached["change"]
        trade["opened_at"] = _trade_opened_at(trade)
        trade["duration_seconds"] = _trade_duration_seconds(trade)
    return JSONResponse(
        {"trades": trades, "account": (_account if market_type == "FUTURES" else None),
         "market_type": market_type, "stats": _stats(market_type)},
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
    _bounded_cache_put(_modal_price_cache, sym, {"price": price, "ts": now}, 300)
    return {"symbol": sym, "price": price}


@app.post("/api/trade-preview")
async def api_trade_preview(body: TradeCreate):
    if str(body.market_type or "FUTURES").upper() != "FUTURES":
        return JSONResponse({"ok": False, "error": "Spot paper trading is not enabled on the Futures order route"}, status_code=409)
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
        p = min(float(body.sl_pct), 99.99 if side == "LONG" else 100.0) / 100.0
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
    market_type = str(body.market_type or "FUTURES").upper()
    if market_type != "FUTURES":
        return JSONResponse({"ok": False, "error": "Spot paper trading is not enabled yet; refusing to route Spot through Futures execution"}, status_code=409)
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
        if body.sl_pct and body.sl_pct > 0 and not (body.scalp_full_exit and str(body.trade_style or "day").lower() == "scalp" and float(0 if body.scalp_sl_pct is None else body.scalp_sl_pct) == 0):
            p = min(float(body.sl_pct), 99.99 if side == "LONG" else 100.0) / 100.0
            body.stop_loss = entry_price * (1 - p if side == "LONG" else 1 + p)
        if body.tp1_pct and body.tp1_pct > 0 and not (body.scalp_full_exit and str(body.trade_style or "day").lower() == "scalp" and float(0 if body.scalp_tp_pct is None else body.scalp_tp_pct) == 0):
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
        "id": tid, "market_type": "FUTURES", "symbol": sym, "side": side, "position_mode": "HEDGE", "order_type": order_type, "order_price": entry_price if order_type == "LIMIT" else None, "limit_price": entry_price if order_type == "LIMIT" else None,
        "entry": entry_price, "stop_loss": body.stop_loss, "initial_stop_loss": body.stop_loss, "tp1": body.tp1, "tp2": body.tp2,
        "limit_fee_liquidity": ("maker" if ((side == "LONG" and entry_price < market_reference) or (side == "SHORT" and entry_price > market_reference)) else "taker") if order_type == "LIMIT" else None,
        "tp1_close_pct": TP1_CLOSE_PCT, "tp2_remaining_close_pct": TP2_REMAINING_CLOSE_PCT,
        "tp1_filled": False, "tp2_filled": False,
        "leverage": lev, "use_max_leverage": bool(body.use_max_leverage), "max_leverage": (None if active_exchanges else max_lev), "leverage_verified": (False if active_exchanges else max_lev is not None), "margin_mode": margin_mode,
        "trade_style": (str(body.trade_style).lower() if str(body.trade_style or "").lower() in ("scalp", "day", "swing") else "day"),
        "entry_timeframe": (body.entry_timeframe if body.entry_timeframe in ("5m", "15m", "1h", "4h", "1d") else {"scalp":"5m","day":"15m","swing":"1h"}.get(str(body.trade_style or "day").lower(),"15m")),
        "signal_adx": body.signal_adx, "signal_rsi": body.signal_rsi,
        "signal_di_plus": body.signal_di_plus, "signal_di_minus": body.signal_di_minus,
        "signal_atr": body.signal_atr, "signal_vwap": body.signal_vwap,
        "signal_adx_direction": body.signal_adx_direction if body.signal_adx_direction in ("UP", "DOWN", "FLAT") else "FLAT",
        "signal_rsi_direction": body.signal_rsi_direction if body.signal_rsi_direction in ("UP", "DOWN", "FLAT") else "FLAT",
        "timeframe_trends": {tf: (body.timeframe_trends or {}).get(tf, "N/A") for tf in ("5m", "15m", "1h", "4h", "1d")}, "bias_1d": body.bias_1d or "N/A", "bias_4h": body.bias_4h or "N/A",
        "qty": round(qty, 6), "margin": round(margin, 2), "notional": round(notional, 2),
        "risk_usd": round(risk_usd, 2), "liquidity": liq,
        "trailing_pct": (max(0.1, min(float(body.profit_callback_pct or 0.5), 5.0)) if body.advanced_enabled and body.profit_lock_enabled else None), "callback_rate": (max(0.1, min(float(body.profit_callback_pct or 0.5), 5.0)) if body.advanced_enabled and body.profit_lock_enabled else None), "trailing_activation_price": None,
        "trailing_active": False, "peak_price": entry_price, "trough_price": entry_price,
        "advanced_enabled": bool(body.advanced_enabled),
        "dca_reference_entry": entry_price,
        "advanced_dca_enabled": bool(body.dca_enabled),
        "dca_gap_pct": max(0.1, min(float(body.dca_gap_pct or 1.5), 20.0)),
        "dca_max_orders": max(1, min(int(body.dca_max_orders or 2), 100)),
        "dca_multiplier": max(1.0, min(float(body.dca_multiplier or 1.5), 5.0)),
        "dca_reference_mode": (str(body.dca_reference_mode or "original").lower() if str(body.dca_reference_mode or "original").lower() in ("original","average","last") else "original"),
        "dca_smart_catchup": bool(body.dca_smart_catchup),
        "dca_mode": (str(body.dca_mode or "traditional").lower() if str(body.dca_mode or "traditional").lower() in ("traditional","hybrid") else "traditional"),
        "dca_zone_timeframe": "1h+4h",
        "dca_atr_multiplier": max(0.5, min(float(body.dca_atr_multiplier or 1.0), 3.0)),
        "dca_confirmation_score": max(1, min(int(body.dca_confirmation_score or 2), 3)),
        "dca_fixed_fallback": bool(body.dca_fixed_fallback),
        "dca_cooldown_seconds": max(0, min(int(300 if body.dca_cooldown_seconds is None else body.dca_cooldown_seconds), 3600)),
        "dca_next_step": 1,
        "original_entry": entry_price,
        "scalp_full_exit": bool(body.scalp_full_exit and str(body.trade_style or "day").lower() == "scalp"),
        "scalp_tp_pct": max(0.0,min(float(0.5 if body.scalp_tp_pct is None else body.scalp_tp_pct),20.0)),
        "scalp_sl_pct": max(0.0,min(float(1.0 if body.scalp_sl_pct is None else body.scalp_sl_pct),20.0)),
        "dca_lower_price": float(body.dca_lower_price or 0) or None,
        "dca_upper_price": float(body.dca_upper_price or 0) or None,
        "auto_dca_base_usd": round(notional, 2),
        "sl_pct_setting": (0.0 if (body.scalp_full_exit and str(body.trade_style or "day").lower() == "scalp" and float(0 if body.scalp_sl_pct is None else body.scalp_sl_pct) == 0) else min(100.0, float(body.sl_pct or 0))) if body.advanced_enabled else 0,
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
        "previous_dca_fill": entry_price,
        "note": body.note or "", "status": "OPEN", "hit": None, "needs_alert": False,
        "current_price": entry_price if order_type == "MARKET" else None, "pnl_pct": 0.0, "unrealized_pnl": 0.0,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "dca_count": 0,
    }
    if trade.get("scalp_full_exit"):
        tp_pct = float(trade.get("scalp_tp_pct") or 0) / 100.0
        sl_pct = float(trade.get("scalp_sl_pct") or 0) / 100.0
        if tp_pct > 0:
            trade["tp1"] = round(entry_price * (1 + tp_pct if side == "LONG" else 1 - tp_pct), 8)
        if sl_pct > 0:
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
                    "limit_fee_liquidity": ("maker" if ((side == "LONG" and child_price < market_price) or (side == "SHORT" and child_price > market_price)) else "taker"),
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
            trade["exchange_accounting_enabled"] = True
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
        existing_trade["previous_dca_fill"] = round(float(entry_price), 12)
        existing_trade["dca_last_filled_at"] = datetime.now(timezone.utc).isoformat()
        existing_trade["dca_zone_rearmed"] = True
        existing_trade.setdefault("dca_history", []).append({"price": round(float(entry_price), 12), "qty": round(qty, 8), "notional": round(notional, 2), "margin": round(margin, 2), "created_at": datetime.now(timezone.utc).isoformat(), "manual": True})
        if body.advanced_enabled:
            existing_trade.update({"advanced_enabled": True, "advanced_dca_enabled": bool(body.dca_enabled), "dca_gap_pct": max(0.1,min(float(body.dca_gap_pct or 1.5),20.0)), "dca_max_orders": max(1,min(int(body.dca_max_orders or 2),100)), "dca_multiplier": max(1.0,min(float(body.dca_multiplier or 1.5),5.0)), "dca_reference_mode": (str(body.dca_reference_mode or "original").lower() if str(body.dca_reference_mode or "original").lower() in ("original","average","last") else "original"), "dca_smart_catchup": bool(body.dca_smart_catchup), "dca_mode": (str(body.dca_mode or "traditional").lower() if str(body.dca_mode or "traditional").lower() in ("traditional","hybrid") else "traditional"), "dca_zone_timeframe": "1h+4h", "dca_atr_multiplier": max(0.5,min(float(body.dca_atr_multiplier or 1.0),3.0)), "dca_confirmation_score": max(1,min(int(body.dca_confirmation_score or 2),3)), "dca_fixed_fallback": bool(body.dca_fixed_fallback), "dca_cooldown_seconds": max(0,min(int(300 if body.dca_cooldown_seconds is None else body.dca_cooldown_seconds),3600)), "scalp_full_exit": bool(body.scalp_full_exit and str(existing_trade.get("trade_style") or body.trade_style or "day").lower() == "scalp"), "scalp_tp_pct": max(0.0,min(float(0.5 if body.scalp_tp_pct is None else body.scalp_tp_pct),20.0)), "scalp_sl_pct": max(0.0,min(float(1.0 if body.scalp_sl_pct is None else body.scalp_sl_pct),20.0)), "dca_lower_price": float(body.dca_lower_price or 0) or None, "dca_upper_price": float(body.dca_upper_price or 0) or None, "auto_dca_base_usd": round(notional,2), "sl_pct_setting": min(100.0,float(body.sl_pct or 0)), "tp1_pct_setting": min(99.0 if side == "SHORT" else 100.0,float(body.tp1_pct or 0)), "tp2_pct_setting": min(99.0 if side == "SHORT" else 200.0,float(body.tp2_pct or 0)), "profit_lock_enabled": bool(body.profit_lock_enabled), "profit_activation_pct": float(body.profit_activation_pct or 0.8), "profit_callback_pct": float(body.profit_callback_pct or 0.5), "smart_trailing_mode": (str(body.smart_trailing_mode or "off").lower() if str(body.smart_trailing_mode or "off").lower() in ("off","atr","supertrend","combined") else "off"), "smart_trailing_activation_pct": max(0.1,min(float(body.smart_trailing_activation_pct or 0.8),20.0)), "smart_trailing_atr_multiplier": max(0.5,min(float(body.smart_trailing_atr_multiplier or 2.0),6.0))})
            if existing_trade["profit_lock_enabled"]:
                existing_trade["callback_rate"] = existing_trade["profit_callback_pct"]
                existing_trade["trailing_pct"] = existing_trade["profit_callback_pct"]
                existing_trade["trailing_active"] = False
                existing_trade["peak_price"] = float(existing_trade.get("current_price") or existing_trade.get("entry") or 0)
                existing_trade["trough_price"] = existing_trade["peak_price"]
            avg = float(existing_trade["entry"]); side_avg = str(existing_trade.get("side") or side).upper()
            if existing_trade.get("scalp_full_exit"):
                tp_p = float(existing_trade.get("scalp_tp_pct") or 0) / 100.0
                sl_p = float(existing_trade.get("scalp_sl_pct") or 0) / 100.0
                if tp_p > 0:
                    existing_trade["tp1"] = round(avg * (1 + tp_p if side_avg == "LONG" else 1 - tp_p), 8)
                if sl_p > 0:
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
        _record_paper_trade_fee(existing_trade, notional, "taker", "merged-market-entry:" + str(tid))
        _update_trade_liquidation_fields(existing_trade)
        _calc_equity()
        db.save_trades_and_account([existing_trade], _account)
        return {"ok": True, "trade": existing_trade, "duplicate": True, "auto_dca": True, "account": _account}
    _record_paper_trade_fee(trade, notional, "taker", "market-entry:" + str(tid))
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


def _finish_exchange_dca(tid: str, add_notional: float, price: float, old_qty: float) -> None:
    """Submit a manual exchange DCA in the background and sync confirmed fills."""
    trade = _trades.get(tid)
    if not trade or trade.get("status") != "OPEN" or trade.get("exchange_action_in_progress") != "DCA":
        return
    try:
        execution_result = _execute_exchange_add(trade, add_notional, price)
    except Exception as exc:
        trade.pop("exchange_action_in_progress", None)
        trade["exchange_dca_error"] = str(exc)[:220]
        db.save_trade(trade)
        return
    trade.pop("exchange_action_in_progress", None)
    if not execution_result.get("ok"):
        trade["exchange_dca_error"] = str(execution_result.get("error") or "Exchange DCA failed")[:220]
        db.save_trade(trade)
        return
    actual_rows = [
        row for row in (trade.get("exchange_executions") or {}).values()
        if row.get("status") == "OPEN" and row.get("actual_position_amount") and row.get("actual_entry_price")
    ]
    actual_qty = sum(float(row.get("actual_position_amount") or 0) for row in actual_rows)
    actual_cost = sum(
        float(row.get("actual_position_amount") or 0) * float(row.get("actual_entry_price") or 0)
        for row in actual_rows
    )
    if actual_qty <= old_qty + 1e-12:
        trade["exchange_dca_pending"] = True
        trade["exchange_dca_pending_at"] = datetime.now(timezone.utc).isoformat()
        db.save_trade(trade)
        return
    add_qty = actual_qty - old_qty
    filled_orders = [
        row for row in (execution_result.get("results") or {}).values()
        if row.get("status") == "OPEN" and float(row.get("filled_amount") or 0) > 0
    ]
    fill_qty = sum(float(row.get("filled_amount") or 0) for row in filled_orders)
    fill_notional = sum(float(row.get("filled_notional") or 0) for row in filled_orders)
    if fill_notional > 0:
        rates = _binance_main_fee_rates(trade.get("symbol") or "")
        dca_fee_estimate = fill_notional * float(rates.get("taker") or 0.0005)
        trade["trading_fees_usdt"] = round(float(trade.get("trading_fees_usdt") or 0) + dca_fee_estimate, 8)
        trade["fee_rate_source"] = rates.get("source")
        trade["fee_rates_verified"] = bool(rates.get("verified"))
    fill_price = fill_notional / fill_qty if fill_qty > 0 and fill_notional > 0 else float(price)
    average_entry = actual_cost / actual_qty if actual_qty > 0 else float(price)
    trade["entry"] = round(average_entry, 12)
    trade["qty"] = round(actual_qty, 12)
    trade["notional"] = round(actual_cost, 8)
    trade["margin"] = round(trade["notional"] / max(1, float(trade.get("leverage") or 1)), 8)
    trade["dca_count"] = int(trade.get("dca_count") or 0) + 1
    trade["previous_dca_fill"] = round(float(fill_price), 12)
    trade["dca_last_filled_at"] = datetime.now(timezone.utc).isoformat()
    trade["dca_zone_rearmed"] = True
    trade["dca_next_step"] = max(1, int(trade.get("dca_next_step") or 1) + 1)
    trade.setdefault("dca_history", []).append({
        "price": round(float(fill_price), 12), "qty": round(add_qty, 8),
        "notional": round(float(fill_notional or fill_price * add_qty), 8),
        "margin": round(float(fill_notional or fill_price * add_qty) / max(1, float(trade.get("leverage") or 1)), 8),
        "created_at": datetime.now(timezone.utc).isoformat(), "manual": True, "exchange": True,
    })
    trade["current_price"] = float(trade.get("current_price") or price)
    trade.pop("exchange_dca_pending", None)
    trade.pop("exchange_dca_error", None)
    _sync_initial_entry_reference(trade, trade["entry"], actual_qty, actual_cost)
    _update_trade_liquidation_fields(trade)
    db.save_trade(trade)
    _calc_equity()


@app.post("/api/trades/{tid}/dca")
def dca_trade(tid: str, body: DcaBody):
    if tid not in _trades or _trades[tid].get("status") != "OPEN":
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    trade = _trades[tid]
    price = body.price or trade.get("current_price") or trade["entry"]
    leverage = trade.get("leverage") or 1
    if body.quantity and body.quantity > 0:
        add_qty = float(body.quantity)
    elif body.amount_usd and body.amount_usd > 0:
        add_qty = float(body.amount_usd) / price
    elif body.margin_usd and body.margin_usd > 0:
        add_qty = (float(body.margin_usd) * leverage) / price
    else:
        return JSONResponse({"ok": False, "error": "need amount/margin/qty"}, status_code=400)

    old_qty = float(trade.get("qty") or 0)
    fill_price = float(price)
    fill_notional = float(price) * float(add_qty)
    if trade.get("exchange_executions"):
        if trade.get("exchange_action_in_progress"):
            return JSONResponse({"ok": False, "error": "Another exchange action is already running for this trade"}, status_code=409)
        trade["exchange_action_in_progress"] = "DCA"
        trade["exchange_dca_requested_at"] = datetime.now(timezone.utc).isoformat()
        trade.pop("exchange_dca_error", None)
        add_notional = add_qty * float(price)
        db.save_trade(trade)
        worker = threading.Thread(
            target=_finish_exchange_dca, args=(tid, add_notional, price, old_qty),
            name=f"exchange-dca-{tid}", daemon=True,
        )
        try:
            worker.start()
        except Exception as exc:
            trade.pop("exchange_action_in_progress", None)
            trade["exchange_dca_error"] = str(exc)[:220]
            db.save_trade(trade)
            return JSONResponse({"ok": False, "error": "Could not queue exchange DCA"}, status_code=503)
        return {"ok": True, "pending": True, "exchange_placing": True,
                "message": "DCA submitted in background; waiting for exchange fill confirmation",
                "trade": trade, "account": _account}

    new_qty = old_qty + add_qty
    trade["entry"] = round(((trade["entry"] * old_qty) + (price * add_qty)) / new_qty, 6)
    trade["qty"] = round(new_qty, 6)
    trade["notional"] = round(new_qty * trade["entry"], 2)
    trade["margin"] = round(trade["notional"] / leverage, 2)
    trade["dca_count"] = (trade.get("dca_count") or 0) + 1
    trade["previous_dca_fill"] = round(float(fill_price), 12)
    trade["dca_last_filled_at"] = datetime.now(timezone.utc).isoformat()
    trade["dca_zone_rearmed"] = True
    trade["dca_next_step"] = max(1, int(trade.get("dca_next_step") or 1) + 1)
    trade.setdefault("dca_history", []).append({
        "price": round(float(fill_price), 12), "qty": round(add_qty, 8),
        "notional": round(float(fill_notional or fill_price * add_qty), 8),
        "margin": round(float(fill_notional or fill_price * add_qty) / leverage, 8),
        "created_at": datetime.now(timezone.utc).isoformat(), "manual": True,
        "exchange": False,
    })
    _record_paper_trade_fee(trade, fill_notional, "taker", "manual-dca:" + str(tid) + ":" + str(trade.get("dca_count") or 0))
    trade["current_price"] = float(trade.get("current_price") or price)
    _update_trade_liquidation_fields(trade)
    for position in _trades.values():
        if position.get("status") == "OPEN":
            _update_trade_liquidation_fields(position)
    _calc_equity()
    db.save_trades_and_account([trade], _account)
    return {"ok": True, "trade": trade, "account": _account}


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
                    execution.update(await asyncio.to_thread(
                        execution_manager.update_position_stop,
                        execution=execution, exchange_id=exchange_id,
                        mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                        side=side, stop_loss=new_sl))
            except Exception as exc:
                failures[exchange_id] = str(exc)[:200]
                execution["protection_update_error"] = failures[exchange_id]
        trailing_rate_input = body.callback_rate if body.callback_rate is not None else body.trailing_pct
        trailing_rate = max(0.0, min(float(trailing_rate_input), 5.0)) if trailing_rate_input is not None else float(t.get("callback_rate") or t.get("trailing_pct") or 0)
        requested_activation = (float(body.trailing_activation_price) if body.trailing_activation_price is not None
                                else float(t.get("trailing_activation_price") or entry or 0))
        requested_profit_lock = (bool(body.profit_lock_enabled) if body.profit_lock_enabled is not None
                                 else bool(t.get("profit_lock_enabled")))
        requested_profit_activation = (float(body.profit_activation_pct) if body.profit_activation_pct is not None
                                        else float(t.get("profit_activation_pct") or 0))
        if body.trailing_activation_price is None and requested_profit_lock and requested_profit_activation > 0 and not t.get("tp1_filled"):
            profit_fraction = max(0.1, min(requested_profit_activation, 50.0)) / 100.0
            requested_activation = entry * (1 + profit_fraction if side == "LONG" else 1 - profit_fraction)
        if 0 < trailing_rate < 0.1:
            return JSONResponse({"ok": False, "error": "Callback rate must be 0 or between 0.1% and 5%"}, status_code=400)
        if trailing_rate == 0 and any(row.get("native_trailing") for row in (t.get("exchange_executions") or {}).values()):
            return JSONResponse({"ok": False, "error": "Native trailing protection is active. Disable it directly in the exchange app, then reconcile before changing this setting."}, status_code=409)
        rate_was_supplied = trailing_rate_input is not None
        old_rate = float(t.get("callback_rate") or t.get("trailing_pct") or 0)
        old_activation = float(t.get("trailing_activation_price") or entry or 0)
        trailing_config_changed = ((rate_was_supplied and abs(trailing_rate - old_rate) > 1e-9)
                                   or (body.trailing_activation_price is not None and abs(requested_activation - old_activation) > 1e-9)
                                   or body.profit_lock_enabled is not None
                                   or body.profit_activation_pct is not None)
        if trailing_rate >= 0.1 and trailing_config_changed:
            for exchange_id, execution in (t.get("exchange_executions") or {}).items():
                if execution.get("status") != "OPEN":
                    continue
                try:
                    execution.update(await asyncio.to_thread(
                        execution_manager.update_position_trailing,
                        execution=execution, exchange_id=exchange_id,
                        mode=t.get("exchange_mode") or _get_exchange_ui_state()["mode"],
                        side=side, callback_rate=trailing_rate,
                        activation_price=requested_activation))
                    execution.pop("native_trailing_error", None)
                except Exception as exc:
                    # Preserve last confirmed order metadata; a failed replacement
                    # does not prove that the previous venue-side trailing is gone.
                    execution["native_trailing_error"] = str(exc)[:220]
                    failures[exchange_id] = execution["native_trailing_error"]
        t["exchange_protection_update_failures"] = failures
        t["exchange_execution_updated_at"] = datetime.now(timezone.utc).isoformat()
        if failures:
            # Persist the requested trailing configuration so exchanges that
            # failed this attempt are retried by the normal reconciliation loop.
            if trailing_rate_input is not None:
                t["callback_rate"] = trailing_rate or None
                t["trailing_pct"] = trailing_rate or None
                t["trailing_active"] = False
            if body.trailing_activation_price is not None:
                t["trailing_activation_price"] = requested_activation or None
            db.save_trade(t)
            return JSONResponse({"ok": False, "error": "Protection update did not succeed on every active exchange; failed venues will be retried",
                                 "exchange_failures": failures, "trade": t}, status_code=409)
    if body.stop_loss is not None:
        t["stop_loss"] = body.stop_loss
        if not t.get("trailing_active") and not t.get("smart_trailing_last_stop"):
            t["initial_stop_loss"] = body.stop_loss
    changed_tp_slots = set()
    if body.tp1 is not None and abs(float(body.tp1) - float(t.get("tp1") or 0)) > 1e-12:
        t["tp1"] = body.tp1
        t["tp1_filled"] = False
        changed_tp_slots.add("tp1")
    if "tp2" in body.model_fields_set and body.tp2 is not None and abs(float(body.tp2) - float(t.get("tp2") or 0)) > 1e-12:
        t["tp2"] = body.tp2
        t["tp2_filled"] = False
        changed_tp_slots.add("tp2")
    if changed_tp_slots and t.get("exchange_executions"):
        for row in (t.get("exchange_executions") or {}).values():
            for slot in changed_tp_slots:
                row.pop(slot + "_order_filled", None)
                row.pop(slot + "_order_status", None)
                row.pop(slot + "_protection_error", None)
        tp_sync = _sync_exchange_take_profits(t, only_slots=changed_tp_slots)
        if tp_sync.get("failures"):
            t["take_profit_protection_warning"] = tp_sync["failures"]
        else:
            t.pop("take_profit_protection_warning", None)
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


def _finish_exchange_trade_close(tid: str) -> None:
    """Run the venue close off the request thread and finalize only after confirmation."""
    trade = _trades.get(tid)
    if not trade or trade.get("status") != "OPEN" or trade.get("exchange_action_in_progress") != "CLOSE":
        return
    try:
        execution_result = _execute_exchange_reduce(trade, 1.0)
    except Exception as exc:
        trade.pop("exchange_action_in_progress", None)
        trade["exchange_close_error"] = str(exc)[:220]
        db.save_trade(trade)
        return
    trade.pop("exchange_action_in_progress", None)
    if not execution_result.get("ok"):
        trade["exchange_close_error"] = (
            execution_result.get("failures") or execution_result.get("error") or
            "Exchange close was not confirmed; position remains open"
        )
        db.save_trade(trade)
        return
    _freeze_trade_market_context(trade)
    close_rows = [x for x in (trade.get("exchange_executions") or {}).values() if x.get("status") == "CLOSED"]
    net_rows = [x.get("net_realized_pnl") for x in close_rows]
    close_prices = [
        (float(x.get("actual_closed_amount") or 0), float(x.get("actual_close_price") or 0))
        for x in close_rows
        if float(x.get("actual_closed_amount") or 0) > 0 and float(x.get("actual_close_price") or 0) > 0
    ]
    close_qty = sum(q for q, _ in close_prices)
    close_price = round(sum(q * p for q, p in close_prices) / close_qty, 12) if close_qty > 0 else None
    pnl_ready = bool(close_rows) and all(value is not None for value in net_rows)
    trade.update({
        "status": "CLOSED", "needs_alert": False,
        "closed_at": datetime.now(timezone.utc).isoformat(),
        "close_price": close_price,
        "hit": trade.get("hit") or "MANUAL",
        "close_reason": trade.get("close_reason") or trade.get("hit") or "MANUAL",
        "realized_pnl": round(sum(float(value) for value in net_rows), 8) if pnl_ready else trade.get("realized_pnl"),
        "pnl_sync_pending": not pnl_ready,
        "pnl_source": "exchange_fills_fees_funding" if pnl_ready else "exchange_close_history_pending",
        "unrealized_pnl": 0.0, "exchange_close_confirmed": True,
    })
    trade.pop("exchange_close_error", None)
    _apply_exchange_realized_accounting(trade)
    db.save_trade(trade)
    _calc_equity()
    try:
        social_publishing.enqueue_auto_event("closed", trade)
    except Exception as social_exc:
        print("[social-publishing] close post skipped:", str(social_exc)[:180])


@app.post("/api/trades/{tid}/close")
def close_trade(tid: str):
    if tid not in _trades:
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    trade = _trades[tid]
    if trade.get("status") != "OPEN":
        return {"ok": True, "trade": trade}
    if trade.get("exchange_executions"):
        if trade.get("exchange_action_in_progress"):
            return JSONResponse({"ok": False, "error": "Another exchange action is already running for this trade"}, status_code=409)
        # Acknowledge immediately; the actual market-close and protection cleanup
        # continue in a worker so the browser is not held open by venue latency.
        trade["exchange_action_in_progress"] = "CLOSE"
        trade["close_requested_at"] = datetime.now(timezone.utc).isoformat()
        trade.pop("exchange_close_error", None)
        db.save_trade(trade)
        worker = threading.Thread(
            target=_finish_exchange_trade_close, args=(tid,),
            name=f"exchange-close-{tid}", daemon=True,
        )
        worker.start()
        return {"ok": True, "closing": True, "trade": trade,
                "message": "Exchange close submitted; waiting for venue confirmation"}
    symbol_key = str(trade.get("symbol") or "").upper().replace("/", "").replace(":USDT", "")
    daily_snapshot = _daily_open_cache.get(symbol_key) or {}
    if daily_snapshot.get("change") is not None:
        trade["daily_change_pct"] = daily_snapshot["change"]
    pnl = trade.get("unrealized_pnl") or 0.0
    _record_paper_trade_fee(trade, float(trade.get("qty") or 0) * float(trade.get("current_price") or trade.get("entry") or 0), "taker", "manual-close:" + str(tid))
    _account["balance"] = round(_account["balance"] + pnl, 2)
    _account["realized_pnl"] = round(_account["realized_pnl"] + pnl, 2)
    total_realized = round(float(trade.get("realized_pnl") or 0) + pnl, 2)
    _freeze_trade_market_context(trade)
    trade.update({
        "status": "CLOSED", "needs_alert": False,
        "closed_at": datetime.now(timezone.utc).isoformat(),
        "close_price": float(trade.get("current_price") or trade.get("entry") or 0),
        "hit": trade.get("hit") or "MANUAL",
        "realized_pnl": total_realized, "unrealized_pnl": 0.0,
    })
    for position in _trades.values():
        if position.get("status") == "OPEN":
            _update_trade_liquidation_fields(position)
    _calc_equity()
    db.save_trades_and_account([trade], _account)
    try:
        social_publishing.enqueue_auto_event("closed", trade)
    except Exception as social_exc:
        print("[social-publishing] close post skipped:", str(social_exc)[:180])
    return {"ok": True, "trade": trade, "account": _account, "stats": _stats()}


@app.post("/api/trades/{tid}/reconcile-protection")
def reconcile_closed_trade_protection(tid: str):
    trade = _trades.get(tid)
    if not trade or trade.get("status") != "CLOSED" or not trade.get("exchange_executions"):
        return JSONResponse({"ok": False, "error": "Closed exchange trade not found"}, status_code=404)
    failures = {}
    mode = trade.get("exchange_mode") or _get_exchange_ui_state()["mode"]
    for exchange_id, row in (trade.get("exchange_executions") or {}).items():
        if not any((row.get("stop_order_id"), row.get("take_profit_order_id"),
                    row.get("native_trailing_order_id"), row.get("take_profit_order_ids"),
                    row.get("stale_protection_order_ids"))):
            continue
        try:
            row.update(execution_manager.cancel_protection_orders(
                execution={**row, "side": trade["side"]}, exchange_id=exchange_id, mode=mode))
            row["protection_reconcile_pending"] = bool(row.get("stale_protection_order_ids"))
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
    return {
        "status": "ok",
        "scanning": _cache["scanning"],
        "auto_scan": _cache["auto_scan"],
        "database": db.backend_name(),
        "scan_diagnostics": _cache.get("scan_diagnostics", {}),
    }

@app.get("/api/stocks/status")
def api_stocks_status():
    return us_stock_provider_status()


@app.get("/api/stocks/opportunities")
def api_stocks_opportunities(
    style: str = Query("day", pattern="^(scalp|day|swing)$"),
    limit: int = Query(20, ge=1, le=30),
):
    try:
        return scan_us_stocks(limit=limit, style=style)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc)[:240])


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
.bar input,.bar select{flex:1;min-width:100px;background:var(--card);border:1px solid var(--line);color:var(--text);border-radius:9px;padding:9px 10px}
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
.vals .trade-levels{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;flex:0 0 100%;min-width:0}.vals .trade-levels>div{min-width:0}.vals .trade-levels strong{white-space:nowrap;font-size:11px}.vals .trade-performance{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;flex:0 0 100%;min-width:0}.vals .trade-performance>div{min-width:0}.vals .trade-performance strong{white-space:nowrap;font-size:11px}@media(max-width:360px){.vals .trade-performance{gap:5px}.vals .trade-performance strong{font-size:10px}}@media(max-width:360px){.vals .trade-levels{gap:5px}.vals .trade-levels strong{font-size:10px}}
.vals div em{display:block;font-style:normal;font-size:9px;color:var(--mut);text-transform:uppercase}
.vals div strong{font-size:12px;font-weight:700}
 .vals{gap:6px 12px;margin-top:6px}
 .vals div em{font-size:8px}
 .vals div strong{font-size:11px}
 .history-trade .vals{margin-top:6px;column-gap:12px;row-gap:6px}
 .history-trade .vals .trade-time{min-width:0}
 .history-trade .vals .trade-time strong{font-size:11px}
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
.trade-details summary:before{content:'∩╝ï ';font-weight:900}
.trade-details[open] summary:before{content:'ΓêÆ '}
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
 .account-tools{margin-top:10px;border-top:1px solid var(--line);padding-top:9px}.account-tools summary,.broadcast-summary,.analytics-advanced summary,.analytics-advanced-results summary,.account-subtools summary{cursor:pointer;font-size:11px;font-weight:800;color:var(--text);padding:9px 2px}.account-tools .fund-tools{margin-top:6px}.account-subtools{border:1px solid var(--line);border-radius:8px;padding:0 9px;margin:7px 0}.broadcast-account-panel{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:10px}.broadcast-summary{display:flex;align-items:center;gap:9px;list-style:none}.broadcast-summary b{flex:1}.broadcast-controls{padding:8px 0}.broadcast-controls input:not([type=checkbox]){width:100%;margin:8px 0;padding:9px;background:#080e1a;border:1px solid var(--line);color:var(--text);border-radius:7px}.broadcast-switch{display:flex;align-items:center;gap:8px;font-weight:800;font-size:12px}.broadcast-profile-form{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:7px;margin:10px 0}.broadcast-profile-form input,.broadcast-profile-form select{min-width:0;width:100%;padding:9px;background:#080e1a;border:1px solid var(--line);color:var(--text);border-radius:7px}.broadcast-token-result{padding:10px;background:#101b27;border:1px solid #31445b;border-radius:9px;margin-top:9px}.broadcast-profiles{margin-top:10px}.broadcast-profile{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:9px 2px;border-top:1px solid var(--line)}.broadcast-profile small{display:block;color:var(--mut);font-size:10px;margin-top:3px}.broadcast-profile-actions{display:flex;gap:5px}.broadcast-profile-actions .btn{font-size:10px;padding:6px 8px}.analytics-summary{cursor:pointer;display:flex;align-items:center;gap:10px;list-style:none;font-weight:900;padding:10px 2px}.analytics-mark{width:34px;height:34px;display:grid;place-items:center;border-radius:10px;background:linear-gradient(135deg,#1d3a52,#182638);color:#8bd6ff;font-size:18px}.analytics-title{flex:1}.analytics-title small{display:block;color:var(--mut);font-size:10px;font-weight:500;margin-top:4px}.analytics-filter-primary,.analytics-filter-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px;margin-bottom:8px}.analytics-notional{display:flex;align-items:center;justify-content:center;gap:5px;padding:8px;background:#172332;border:1px solid #30465d;border-radius:8px;color:var(--mut);font-size:10px}.analytics-notional b{color:var(--yellow);font-size:11px}.analytics-tabs{display:flex;gap:6px;margin:10px 0;padding-bottom:9px;border-bottom:1px solid var(--line)}.analytics-tabs span{font-size:9px;font-weight:900;letter-spacing:.08em;padding:7px 9px;border-radius:6px;background:#172332;color:#b6c8da}.analytics-advanced-results{background:linear-gradient(140deg,#151f2b,#111820);border-color:#304052}.analytics-advanced-results[open]{box-shadow:0 8px 24px #0002}.analytics-roi-grid .metric{background:linear-gradient(145deg,#1a2531,#141b24);border:1px solid #2c3a49;border-radius:9px;padding:10px;min-height:64px}.analytics-diagnostic{color:var(--mut);font-size:11px;padding:8px 0}.analytics-filter-primary select,.analytics-filter-primary input,.analytics-filter-grid select,.analytics-filter-grid input{min-width:0;width:100%;padding:8px;background:var(--card);color:var(--text);border:1px solid var(--line);border-radius:7px;font-size:11px}.analytics-advanced,.analytics-advanced-results{border:1px solid var(--line);border-radius:8px;padding:7px;margin:8px 0}.analytics-advanced-results{margin-top:10px}.analytics-roi-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px;margin:7px 0}.analytics-roi-grid .metric small{display:block;color:var(--mut);font-size:10px;margin-top:4px}.analytics-subhead{font-size:11px;font-weight:800;color:var(--yellow);margin:12px 0 6px}@media(max-width:520px){.analytics-filter-primary,.analytics-filter-grid,.broadcast-profile-form{grid-template-columns:repeat(2,minmax(0,1fr))}.analytics-roi-grid{grid-template-columns:repeat(2,minmax(0,1fr))}.broadcast-profile{align-items:flex-start;flex-direction:column}}.hint{font-size:11px;color:var(--mut);margin-top:4px}.fund-tools{margin-top:14px;padding-top:12px;border-top:1px solid var(--line)}.fund-tools label{display:block;color:var(--mut);font-size:11px;margin-bottom:6px}.fund-tools input{width:100%;padding:11px;border-radius:9px;background:#080e1a;border:1px solid var(--line);color:var(--text);font-size:14px}.fund-tools .actions{margin-top:8px}.share-bg{display:none;position:fixed;inset:0;background:#000b;z-index:120;align-items:center;justify-content:center;padding:14px}.share-modal{width:min(100%,480px);max-height:94vh;overflow:auto;background:var(--card);border:1px solid var(--line);border-radius:16px;padding:14px}.share-modal h3{font-size:15px;margin-bottom:10px}.share-preview{background:#070b14;border-radius:12px;padding:8px;text-align:center}.share-preview canvas{display:block;width:100%;height:auto;border-radius:8px}.share-modal .actions{display:flex;gap:7px;margin-top:10px}.share-modal .btn{flex:1}.history-trade{padding:12px 0;border-bottom:1px solid var(--line)}.history-trade:last-child{border-bottom:0}.history-trade .vals{margin-top:8px;column-gap:10px;row-gap:8px}.history-trade .vals .trade-time{min-width:0}.history-trade .vals .trade-time strong{font-size:12px;letter-spacing:0}.history-trade .vals>div:last-child{min-width:0;padding:0;border:0;border-radius:0;background:transparent}.history-trade .vals>div:last-child strong{color:var(--text)}.order-preview{margin-top:10px;padding:13px 14px;background:linear-gradient(135deg,#101d31,#0b1424 70%);border:1px solid #263b58;border-radius:11px;color:#eaf2ff;font-size:11px;font-weight:800;line-height:1.65;letter-spacing:.025em;overflow-wrap:anywhere;box-shadow:inset 0 1px rgba(255,255,255,.035)}.liq-preview{margin-top:7px;padding:10px 12px;border:1px solid rgba(34,211,238,.18);border-radius:10px;background:linear-gradient(135deg,rgba(10,30,46,.85),rgba(8,14,26,.95));font-size:10px;line-height:1.5;color:#9db7cb}.scale-preview{margin-top:8px;border:1px solid var(--line);border-radius:9px;overflow:hidden}.scale-row{display:grid;grid-template-columns:30px repeat(4,minmax(0,1fr));gap:4px;padding:8px 6px;border-bottom:1px solid var(--line);font-size:9px;overflow-wrap:anywhere}.scale-row:last-child{border:0}.scale-head{color:var(--cyan);font-weight:800;background:#101827}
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
.social-publishing-panel{margin-top:18px;border:1px solid var(--line);border-radius:13px;background:var(--panel);overflow:hidden}.social-publishing-panel>summary{cursor:pointer;list-style:none;display:flex;flex-wrap:wrap;gap:12px;padding:15px;font-size:14px}.social-publishing-panel>summary::-webkit-details-marker{display:none}.social-publishing-panel>summary:after{content:'Γîä';margin-left:auto}.social-publishing-body{padding:0 14px 16px;display:grid;gap:12px}.social-platform{border:1px solid var(--line);border-radius:10px;padding:12px;display:grid;gap:9px}.social-platform-head{display:flex;justify-content:space-between;align-items:center}.social-platform .row2{margin:0}.social-publishing-body input[type=checkbox]{width:auto}.social-publishing-body .actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.exchange-wrap{padding:16px 0 30px}.exchange-head{display:flex;align-items:flex-end;justify-content:space-between;gap:14px;margin-bottom:14px}.exchange-head h2{font-size:18px;margin:0 0 5px}.exchange-head p{font-size:12px;color:var(--muted);margin:0}.exchange-mode{display:grid;gap:5px;min-width:120px}.exchange-mode label{font-size:11px;color:var(--muted)}.exchange-mode select{background:var(--panel);color:var(--text);border:1px solid var(--line);border-radius:9px;padding:9px}.exchange-warning{font-size:11px;color:var(--muted);padding:11px 13px;border:1px solid var(--line);border-radius:10px;margin:10px 0 14px;line-height:1.5}.exchange-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px}.exchange-card{background:var(--card);border:1px solid var(--line);border-radius:13px;padding:14px;min-width:0}.exchange-card-head{display:flex;justify-content:space-between;align-items:center;gap:8px}.exchange-card h3{font-size:15px;margin:0}.exchange-status{font-size:10px;font-weight:800;border-radius:20px;padding:5px 8px;background:rgba(148,163,184,.12);color:var(--muted)}.exchange-status.ok{background:rgba(34,197,94,.12);color:#4ade80}.exchange-status.bad{background:rgba(239,68,68,.12);color:#fb7185}.exchange-status.warn{background:rgba(245,158,11,.12);color:#fbbf24}.exchange-message{font-size:11px;color:var(--muted);min-height:32px;margin:10px 0;overflow-wrap:anywhere}.exchange-balance{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin:10px 0}.exchange-balance div{background:rgba(148,163,184,.07);border-radius:8px;padding:8px}.exchange-balance em{display:block;font-style:normal;font-size:9px;color:var(--muted)}.exchange-balance b{font-size:12px}.exchange-data{margin:11px 0 0;font-size:11px}.exchange-data>b{display:block;margin-bottom:5px;color:var(--text)}.exchange-blocked-panel{margin:10px 0;padding:9px;border:1px solid rgba(245,158,11,.3);border-radius:9px;background:rgba(245,158,11,.05)}.exchange-blocked-panel> b{font-size:10px;color:#fbbf24}.exchange-blocked-row{display:flex;align-items:center;justify-content:space-between;gap:8px;padding-top:8px;margin-top:7px;border-top:1px solid var(--line)}.exchange-blocked-row span{display:flex;flex-direction:column;gap:3px;min-width:0}.exchange-blocked-row span b{font-size:11px}.exchange-blocked-row small{font-size:9px;color:var(--muted)}.exchange-blocked-row .btn{font-size:9px;padding:6px 7px;white-space:nowrap}.exchange-position{padding:12px 13px;margin:8px 0;border:1px solid rgba(119,143,177,.2);border-radius:12px;background:linear-gradient(145deg,rgba(27,42,64,.52),rgba(10,18,31,.72));box-shadow:inset 0 1px 0 rgba(255,255,255,.025)}.exchange-position-top{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px}.exchange-position-identity{display:flex;align-items:center;gap:8px;min-width:0}.exchange-position-identity>b{font-size:13px;letter-spacing:.01em;overflow-wrap:anywhere}.exchange-position-identity small{font-size:9px;color:var(--muted);border-left:1px solid var(--line);padding-left:8px}.exchange-side-pill{font-size:10px;font-weight:900;letter-spacing:.07em;padding:4px 9px;border:1px solid transparent;border-radius:7px}.exchange-side-pill.long{color:#16c784;border-color:rgba(22,199,132,.35);background:rgba(22,199,132,.1)}.exchange-side-pill.short{color:#f6465d;border-color:rgba(246,70,93,.35);background:rgba(246,70,93,.1)}.exchange-position-value{display:flex;align-items:baseline;justify-content:space-between;gap:8px;padding:9px 10px;margin-bottom:9px;border-radius:8px;background:rgba(0,0,0,.16)}.exchange-position-value em,.exchange-position-metrics em,.exchange-position-pnl em{font-style:normal;color:var(--muted);font-size:9px;text-transform:uppercase;letter-spacing:.055em}.exchange-position-value b{font-size:15px;font-weight:850;font-variant-numeric:tabular-nums}.exchange-position-metrics{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}.exchange-position-metrics>span{display:flex;flex-direction:column;gap:3px;min-width:0}.exchange-position-metrics b{font-size:11px;font-weight:750;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.exchange-position-pnl{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-top:10px;padding-top:9px;border-top:1px solid rgba(119,143,177,.15)}.exchange-position-pnl>span{display:flex;flex-direction:column;gap:3px}.exchange-position-pnl b{font-size:12px;font-weight:850;font-variant-numeric:tabular-nums}.exchange-position-pnl small{font-size:9px;font-weight:850;letter-spacing:.08em}@media(max-width:520px){.exchange-position{padding:10px}.exchange-position-metrics{grid-template-columns:repeat(3,minmax(0,1fr));gap:5px}.exchange-position-metrics b{font-size:10px}.exchange-position-value b{font-size:13px}}.exchange-data-row{display:flex;justify-content:space-between;gap:8px;padding:5px 0;border-top:1px solid var(--line);font-size:10px}.exchange-data-row span{color:var(--muted);text-align:right}.exchange-actions{display:flex;gap:7px;flex-wrap:wrap;margin-top:10px}.exchange-actions .btn{font-size:11px;padding:8px 10px}.exchange-foot{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-top:12px}.exchange-toggle{display:flex;align-items:center;gap:7px;font-size:11px;color:var(--muted)}.exchange-toggle input{accent-color:#22c55e}@media(max-width:560px){.exchange-head{align-items:stretch;flex-direction:column}.exchange-mode{max-width:180px}}

/* Exchange account panels and linked trade details */
.exchange-fold{border:1px solid var(--line);border-radius:10px;background:rgba(148,163,184,.035);overflow:hidden;margin-top:8px}.exchange-fold>summary{display:flex;align-items:center;gap:7px;list-style:none;cursor:pointer;padding:10px 11px;font-size:11px;font-weight:750;color:var(--text)}.exchange-fold>summary::-webkit-details-marker{display:none}.exchange-fold>summary b{margin-left:auto;color:var(--muted);font-variant-numeric:tabular-nums}.exchange-fold>summary i{font-style:normal;color:var(--muted);transition:transform .18s}.exchange-fold[open]>summary i{transform:rotate(180deg)}.exchange-fold[open]>summary{border-bottom:1px solid var(--line);background:rgba(148,163,184,.045)}.exchange-fold-body{padding:3px 10px 8px}.exchange-fold-body .hint{padding:7px 0}.exchange-card{background:linear-gradient(155deg,rgba(21,34,55,.96),rgba(10,17,30,.98));border-color:#263852;box-shadow:0 12px 28px rgba(0,0,0,.16)}.exchange-card-head h3{font-size:16px;letter-spacing:.01em}.exchange-balance div{border:1px solid rgba(148,163,184,.09);background:rgba(4,10,20,.32)}.exchange-data-row{padding:8px 2px}.exchange-execution-card{margin:9px 0 12px;padding:12px 13px;border:1px solid rgba(59,130,246,.26);border-radius:12px;background:linear-gradient(125deg,rgba(15,35,61,.72),rgba(10,18,32,.86));box-shadow:inset 0 1px rgba(255,255,255,.025)}.exchange-execution-head{display:flex;align-items:center;gap:9px}.exchange-execution-mark{display:grid;place-items:center;width:30px;height:30px;border-radius:9px;background:rgba(59,130,246,.14);color:#7db5ff;font-size:17px}.exchange-execution-head>div{display:grid;gap:2px;min-width:0}.exchange-execution-head b{font-size:11px;letter-spacing:.02em}.exchange-execution-head small{font-size:9px;color:var(--muted)}.exchange-execution-live{margin-left:auto;padding:4px 7px;border-radius:20px;background:rgba(34,197,94,.1);color:#4ade80;font-size:8px;font-weight:850;letter-spacing:.08em}.exchange-execution-lines{margin-top:10px;font-size:10px;line-height:1.65;color:var(--text);overflow-wrap:anywhere}.exchange-execution-note{margin-top:8px;padding-top:8px;border-top:1px solid rgba(148,163,184,.12);font-size:9px;line-height:1.55;color:var(--muted)}.exchange-protection-venue{margin-top:9px;padding:9px;border:1px solid rgba(148,163,184,.13);border-radius:9px;background:rgba(0,0,0,.12)}.exchange-protection-venue>b{font-size:10px}.exchange-protection-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:7px;margin-top:8px}.exchange-protection-grid span{display:flex;flex-direction:column;gap:2px;min-width:0}.exchange-protection-grid small{font-size:8px;color:var(--mut);text-transform:uppercase}.exchange-protection-grid strong{font-size:10px;overflow-wrap:anywhere}.exchange-protection-grid .ok{color:var(--gn)}.exchange-protection-grid .warn{color:var(--gd)}

/* Social publishing studio ΓÇö final overrides keep the premium workspace styles active */
.social-publishing-panel{margin:18px 0;border:1px solid rgba(80,190,205,.28);border-radius:19px;background:radial-gradient(ellipse at 8% 0%,rgba(28,130,157,.17),transparent 45%),linear-gradient(145deg,#111d2e,#091321 78%);box-shadow:0 18px 42px rgba(0,0,0,.24);overflow:hidden}
.social-publishing-panel>summary{display:flex;align-items:center;gap:12px;min-height:78px;padding:15px 16px;list-style:none;cursor:pointer;background:linear-gradient(100deg,rgba(28,68,87,.62),rgba(13,26,43,.32));flex-wrap:nowrap}
.social-publishing-panel>summary::-webkit-details-marker{display:none}
.social-publishing-panel>summary:after{content:'Γîä';margin-left:0;color:#8ab5c8;font-size:21px;transition:transform .2s}
.social-publishing-panel[open]>summary{border-bottom:1px solid rgba(130,160,190,.14)}
.social-publishing-panel[open]>summary:after{transform:rotate(180deg)}
.social-summary-mark{display:grid;place-items:center;flex:0 0 43px;width:43px;height:43px;border:1px solid rgba(72,211,202,.3);border-radius:14px;background:linear-gradient(145deg,rgba(32,177,173,.23),rgba(40,102,155,.22));color:#70e5d5;font-size:23px;font-weight:900;box-shadow:0 5px 18px rgba(19,150,160,.12)}
.social-summary-copy{display:grid;gap:4px;min-width:0;flex:1}
.social-summary-copy b{font-size:15px;letter-spacing:.015em;color:#f2f7ff}
.social-summary-copy .hint{font-size:10px;color:#9bb0c6;line-height:1.4}
.social-summary-chip{padding:6px 8px;border:1px solid rgba(83,201,190,.2);border-radius:20px;background:rgba(23,118,115,.12);color:#71d9cd;font-size:8px;font-weight:850;letter-spacing:.08em;white-space:nowrap}
.social-publishing-body{padding:15px;display:grid;gap:13px}
.social-publishing-body>.exchange-warning{margin:0;padding:12px 14px;border:1px solid rgba(59,130,246,.2);border-radius:12px;background:rgba(30,64,104,.16);color:#b5c7dc;line-height:1.55}
.social-platform{position:relative;isolation:isolate;border:1px solid rgba(125,153,184,.2);border-radius:16px;padding:14px;display:grid;gap:11px;background:linear-gradient(145deg,rgba(24,39,60,.92),rgba(10,19,33,.97));box-shadow:inset 0 1px rgba(255,255,255,.03),0 9px 24px rgba(0,0,0,.14)}.social-platform>summary{display:flex;align-items:center;justify-content:space-between;gap:10px;list-style:none;cursor:pointer;padding:2px 0 8px;border-bottom:1px solid rgba(140,165,190,.14)}.social-platform>summary::-webkit-details-marker{display:none}.social-platform>summary:after{content:'Γîä';margin-left:auto;color:#91a8bf;font-size:18px}.social-platform[open]>summary:after{transform:rotate(180deg)}.social-platform-body{display:grid;gap:11px;padding-top:11px}.section-actions{display:flex;justify-content:flex-end;margin:-1px 0 8px;padding:0 2px}.exchange-order-card{border:1px solid rgba(148,163,184,.14);border-radius:11px;padding:11px;margin:8px 0;background:rgba(4,10,20,.30)}.exchange-order-head{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}.exchange-order-identity{display:flex;flex-wrap:wrap;align-items:center;gap:7px;min-width:0}.exchange-order-identity>b{font-size:12px;overflow-wrap:anywhere}.exchange-order-type{font-size:9px;color:var(--muted);border:1px solid var(--line);border-radius:20px;padding:3px 6px}.exchange-order-status{font-size:9px;font-weight:800;letter-spacing:.04em;padding:4px 7px;border-radius:20px;background:rgba(148,163,184,.10);color:#cbd5e1;white-space:nowrap}.exchange-order-status.open{color:#34d399;background:rgba(16,185,129,.10)}.exchange-order-status.closed{color:#93c5fd;background:rgba(59,130,246,.10)}.exchange-order-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:9px 8px;margin-top:11px}.exchange-order-grid span{display:grid;gap:3px;min-width:0}.exchange-order-grid em{font-style:normal;font-size:9px;color:var(--muted)}.exchange-order-grid b{font-size:10px;overflow-wrap:anywhere}.exchange-order-grid .positive{color:var(--gn)}.exchange-order-grid .negative{color:var(--rd)}.exchange-order-foot{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-top:9px;padding-top:8px;border-top:1px solid rgba(148,163,184,.10);font-size:9px;color:var(--muted)}@media(max-width:520px){.exchange-order-grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
.social-platform:before{content:'';position:absolute;z-index:-1;left:0;top:14px;bottom:14px;width:3px;border-radius:0 5px 5px 0;background:linear-gradient(#58d8c6,#3985c9)}
.social-platform-head{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:1px 0 10px 7px;border-bottom:1px solid rgba(140,165,190,.14)}
.social-platform-head>b{font-size:13px;letter-spacing:.02em;color:#eff6ff}
.social-platform-head>span,.social-platform-head>label{padding:5px 8px;border:1px solid rgba(148,163,184,.16);border-radius:20px;background:rgba(2,8,18,.3);font-size:9px;font-weight:750;color:#b8c8d9}
.social-publishing-body label{font-size:11px;color:#bdcadd}
.social-publishing-body input:not([type=checkbox]),.social-publishing-body select,.social-publishing-body textarea{width:100%;min-height:40px;margin-top:5px;padding:10px 11px;border:1px solid #30435a;border-radius:10px;background:#081321;color:#edf5ff;font-size:11px;box-sizing:border-box}
.social-publishing-body textarea{min-height:112px;resize:vertical;line-height:1.5}
.social-publishing-body input:focus,.social-publishing-body select:focus,.social-publishing-body textarea:focus{outline:none;border-color:#45c9c1;box-shadow:0 0 0 3px rgba(69,201,193,.1)}
.social-publishing-body input[type=checkbox]{width:15px;height:15px;margin:0;accent-color:#38c6b7;vertical-align:middle}
.social-platform .row2,.social-publishing-body>.row2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px;margin:0}
.social-platform .row2>label,.social-publishing-body>.row2>label{display:flex;align-items:center;gap:8px;padding:9px 10px;border:1px solid rgba(125,153,184,.14);border-radius:10px;background:rgba(2,8,18,.22)}
.social-platform .row2>div,.social-publishing-body>.row2>div{min-width:0}
.social-running{display:grid;gap:9px;padding:11px;border:1px solid rgba(56,189,173,.19);border-radius:12px;background:linear-gradient(130deg,rgba(15,89,86,.14),rgba(16,35,54,.22))}
.social-running>b{font-size:10px;color:#72dfd1;letter-spacing:.06em}
.social-running>label:first-of-type{display:flex;align-items:center;gap:8px}
.social-publishing-body .hint{font-size:10px;line-height:1.5;color:#91a8bf}
.social-publishing-body .actions{display:flex;align-items:center;gap:9px;flex-wrap:wrap;padding-top:3px}
.social-publishing-body .actions .btn{min-height:39px;padding:9px 14px;border-radius:11px;background:linear-gradient(120deg,#168f91,#2877b7);box-shadow:0 7px 18px rgba(19,128,151,.18);font-weight:800}
.social-credential-note{display:flex;gap:11px;align-items:flex-start;padding:13px;border:1px solid rgba(245,177,77,.22);border-radius:13px;background:linear-gradient(120deg,rgba(105,74,26,.16),rgba(33,36,46,.35))}
@media(max-width:520px){.social-publishing-body{padding:11px}.social-platform{padding:12px}.social-platform .row2,.social-publishing-body>.row2{grid-template-columns:1fr}.social-publishing-panel>summary{gap:9px;padding:13px 11px}.social-summary-mark{flex-basis:37px;width:37px;height:37px}.social-summary-chip{display:none}.social-summary-copy b{font-size:13px}}
</style>
</head>
<body>
<div id="alertBar" onclick="showTab('trades')"></div>
<header class="top">
  <h1>Daily Signal by Tuhinfay</h1>
  <div class="metrics">
    <div class="metric"><label>Balance</label><b id="sBal">ΓÇö</b></div>
    <div class="metric"><label>Equity</label><b id="sEq">ΓÇö</b></div>
    <div class="metric"><label>PnL</label><b id="sReal">ΓÇö</b></div>
    <div class="metric"><label>Open</label><b id="sOpen">0</b></div>
  </div>
</header>
<nav class="tabs">
  <button class="on" data-t="signals" onclick="showTab('signals')">Signals</button>
  <button data-t="trades" onclick="showTab('trades')">My Trades</button>
  <button data-t="movers" onclick="showTab('movers')">Movers</button>
  <button data-t="stocks" onclick="showTab('stocks')">Stocks</button>
  <button data-t="account" onclick="showTab('account')">Account</button>
  <button data-t="exchanges" onclick="showTab('exchanges')">Exchanges</button>
</nav>

<section id="tab-stocks" class="tab-panel" style="display:none">
  <div class="bar" style="align-items:center;gap:10px;flex-wrap:wrap">
    <div style="flex:1;min-width:180px"><b>US Stocks Scanner</b><div class="muted">NASDAQ / NYSE ? Alpaca market data ? Research only, no auto execution</div></div>
    <select id="stockStyle" aria-label="Stock signal style"><option value="scalp">Scalp</option><option value="day" selected>Day</option><option value="swing">Swing</option></select>
    <button class="btn" id="stockScanBtn" onclick="runStockScan()">Scan US Stocks</button>
  </div>
  <div class="card" style="margin-top:10px"><div id="stockProviderStatus" class="muted">Checking Alpaca configuration?</div><div id="stockStatus" class="muted" style="margin-top:6px">Run a scan to view qualified stock setups.</div><div id="stockResults" style="margin-top:10px"></div></div>
</section>
<section id="tab-signals">
  <div class="bar">
    <input id="symIn" placeholder="BTC / ETHUSDT" />
    <button class="btn" onclick="analyzeManual()">Analyze</button>
    <button class="btn dim" onclick="runScan()">Scan</button>
    <button class="btn dim" id="autoBtn" onclick="toggleAuto()">Auto ON</button>
    <button class="btn dim" id="soundBtn" onclick="toggleSound()">Voice ON</button>
  </div>
  <div class="market-switch" style="display:flex;gap:5px;margin:0 12px 9px;padding:3px;border:1px solid var(--bd,#263449);border-radius:10px;width:max-content;background:var(--panel,#0d1727)">
    <button type="button" id="signalMarketFutures" class="on" onclick="setSignalMarket('FUTURES')" style="border:0;border-radius:7px;padding:7px 15px;background:transparent;color:inherit;font-weight:700">Futures</button>
    <button type="button" id="signalMarketSpot" onclick="setSignalMarket('SPOT')" style="border:0;border-radius:7px;padding:7px 15px;background:transparent;color:inherit;font-weight:700">Spot</button>
  </div>
  <div class="filters">
    <button class="on" data-s="all" onclick="setStyle('all')">All</button>
    <button data-s="scalp" onclick="setStyle('scalp')">Scalp</button>
    <button data-s="day" onclick="setStyle('day')">Day</button>
    <button data-s="swing" onclick="setStyle('swing')">Swing</button>
  </div>
  <details class="bot-panel" id="botPanel">
    <summary class="bot-summary">
      <span class="bot-mark">Γ£ª</span>
      <span class="bot-summary-copy"><b>Auto Trade</b><small>Strategy & risk controls</small></span>
      <span id="botState" class="bot-status">OFF</span>
      <span class="bot-chevron">Γîä</span>
    </summary>
    <div class="bot-content">
      <div class="bot-enable-row">
        <div><b>Bot engine</b><small>Automatically enter qualified signals ┬╖ stays OFF until you enable it</small></div>
        <select id="botEnabled" aria-label="Bot status"><option value="false">OFF</option><option value="true">ON</option></select>
      </div>
      <div id="botExecutionInfo" class="hint" style="margin:8px 0 12px">Checking execution routeΓÇª</div>
      <div class="bot-section">
        <div class="bot-section-title"><span>01</span> Bot & Strategy</div>
        <div class="bot-style-grid">
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="scalp"><span><b>Scalping</b><small>Short moves ┬╖ 5mΓÇô15m</small></span></label>
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="day" checked><span><b>Day trade</b><small>Intraday ┬╖ 15mΓÇô4h</small></span></label>
          <label class="bot-style"><input type="radio" name="botStyleChoice" value="swing"><span><b>Swing</b><small>Multi-session ┬╖ 4hΓÇô1d</small></span></label>
        </div>
        <input type="hidden" id="botStyle" value="day">
        <div class="row2"><div><label>Trade direction</label><select id="botDirection"><option value="both">Long + Short</option><option value="long">Long only</option><option value="short">Short only</option></select></div><div><label>Minimum quality</label><select id="botQuality"><option>A+</option><option selected>A</option><option>B</option></select></div></div>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>02</span> Signal Filters</div>
        <div class="row2"><div><label>Minimum signal score</label><input id="botScore" type="number" min="60" max="100" value="75"></div><div><label>Minimum TP1 R:R</label><input id="botMinRR" type="number" min="1" max="10" step="0.1" value="1.5"></div></div>
        <div class="row2"><div><label>Coin universe</label><select id="botMoverUniverse"><option value="all" selected>All eligible coins (default)</option><option value="both">Current Top 20 Gainers + Top 20 Losers</option><option value="gainers">Current Top 20 Gainers only</option><option value="losers">Current Top 20 Losers only</option></select></div><div></div></div>
        <small class="bot-help">Movers-only modes use the latest Binance USDΓôê-M Futures rolling 24h Top Gainers/Losers list. If the list is stale or unavailable, new entries are paused; open trades keep running.</small>
        <label>Coin watchlist <small class="bot-help">Blank means all coins that pass the filters and selected universe</small></label><input id="botSymbols" placeholder="BTCUSDT, ETHUSDT, SOLUSDT">
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>03</span> Entry & Execution</div>
        <div class="row2"><div><label>Entry mode</label><select id="botEntryMode"><option value="market" selected>Market Entry ┬╖ fastest fill</option><option value="signal_limit">Signal Entry Limit ┬╖ exact signal entry</option><option value="offset_limit">Offset Limit ┬╖ custom price</option></select></div><div><label>Limit offset (%)</label><input id="botAdvOffset" type="number" min="0" max="20" step="0.1" value="0.2"></div></div>
        <small class="bot-help">LONG offset limit is below the signal price; SHORT offset limit is above it. Limit orders can remain pending if price never reaches them. There is no automatic market fallback in this version.</small>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>04</span> Position & Risk</div>
        <div class="row2"><div><label>Position value (USDT)</label><input id="botAmount" type="number" min="5" max="1000000" step="any" value="50"></div><div><label>Max open bot trades</label><input id="botMaxOpen" type="number" min="1" max="100" value="2"></div></div>
        <div class="row2"><div><label>Max trades / coin / day</label><input id="botMaxSymbolDay" type="number" min="1" max="30" value="2"></div><div><label>Coin cooldown (minutes)</label><input id="botCooldown" type="number" min="0" max="1440" value="60"></div></div>
        <div class="row2"><div><label>Daily loss limit (%)</label><input id="botDailyLoss" type="number" min="0" max="20" step="0.1" value="2"></div><div></div></div>
        <small class="bot-help">Position value is total USDT notional, not margin. The bot pauses new entries after reaching the daily loss limit.</small>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>05</span> Entry Schedule ┬╖ Bangladesh Time</div>
        <div class="row2"><div><label>Scheduled new entries</label><select id="botScheduleEnabled"><option value="false" selected>OFF ┬╖ no time restriction</option><option value="true">ON ┬╖ allow entries only in window</option></select></div><div><label>Timezone</label><input value="Asia/Dhaka (UTC+6)" disabled></div></div>
        <div class="row2"><div><label>Start date & time</label><input id="botScheduleStart" type="datetime-local"></div><div><label>End date & time</label><input id="botScheduleEnd" type="datetime-local"></div></div>
        <small class="bot-help">Schedule affects new Auto Trade entries only. Existing positions, SL/TP, trailing and DCA management continue outside the window. Leave OFF by default.</small>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>06</span> DCA & Scale</div>
        <div class="row2"><div><label>Auto DCA / Scale</label><select id="botDcaEnabled"><option value="false" selected>OFF ┬╖ recommended default</option><option value="true">ON</option></select></div><div><label>Entry gap (%)</label><input id="botDcaGap" type="number" min="0.1" max="20" step="0.1" value="1.5"></div></div>
        <div class="row2"><div><label>Maximum add orders</label><input id="botDcaMax" type="number" min="1" max="100" value="2"></div><div><label>Add-size multiplier</label><input id="botDcaMultiplier" type="number" min="1" max="5" step="0.1" value="1"></div></div>
        <div class="row2"><div><label>DCA mode</label><select id="botDcaMode"><option value="traditional">Traditional ┬╖ Fixed %</option><option value="hybrid">Hybrid Smart ┬╖ 1H + 4H</option></select></div><div><label>Zone timeframe</label><select id="botDcaZoneTF"><option value="1h+4h">1H + 4H</option></select></div></div>
        <div class="row2"><div><label>Smart Zone ATR multiplier</label><input id="botDcaATR" type="number" min="0.5" max="3" step="0.1" value="1"></div><div><label>Confirmation score</label><select id="botDcaConfirm"><option value="1">1 / 3</option><option value="2" selected>2 / 3</option><option value="3">3 / 3</option></select></div></div>
        <div class="row2"><div><label>Smart DCA cooldown (seconds)</label><input id="botDcaCooldown" type="number" min="0" max="3600" step="30" value="300"></div><div><small class="bot-help">Wait for a fresh zone retest before another add.</small></div></div>
        <label><input id="botDcaFallback" type="checkbox" checked> Fixed % fallback when zone data is unavailable</label>
        <div class="row2"><div><label>DCA reference</label><select id="botDcaReference"><option value="original" selected>Original first entry</option><option value="average">Current average entry</option><option value="last">Previous DCA fill</option></select></div><div><label>Smart catch-up</label><select id="botDcaSmart"><option value="true" selected>ON</option><option value="false">OFF</option></select></div></div>
        <div class="row2"><div><label>DCA range from (%)</label><input id="botDcaMinPct" type="number" min="0" max="50" step="0.1" value="0"></div><div><label>DCA range up to (%) ┬╖ 0 = no cap</label><input id="botDcaMaxPct" type="number" min="0" max="100" step="0.1" value="0"></div></div>
        <small class="bot-help">DCA is OFF by default. If enabled, adds are limited by the order cap and multiplier; use Demo first.</small>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>06</span> Exit & Protection</div>
        <div class="row2"><div><label>Standard trailing stop (%)</label><input id="botTrail" type="number" min="0" max="5" step="0.1" value="0"></div><div><label>Advanced SL / TP overrides</label><select id="botAdvanced"><option value="false" selected>OFF ┬╖ use signal levels</option><option value="true">ON</option></select></div></div>
        <div id="botAdvancedFields" style="display:none">
          <div class="row2"><div><label>SL % override ┬╖ 0 = signal</label><input id="botAdvSL" type="number" min="0" max="100" step="0.1" value="0"></div><div><label>TP1 % override ┬╖ 0 = signal</label><input id="botAdvTP1" type="number" min="0" max="100" step="0.1" value="0"></div></div>
          <div class="row2"><div><label>TP2 % override ┬╖ 0 = signal</label><input id="botAdvTP2" type="number" min="0" max="200" step="0.1" value="0"></div><div></div></div>
        </div>
        <div class="row2"><div><label>Profit-lock activation (%)</label><input id="botAdvActivation" type="number" min="0.1" max="50" step="0.1" value="0.8"></div><div><label>Profit-lock callback (%)</label><input id="botAdvCallback" type="number" min="0.1" max="5" step="0.1" value="0.3"></div></div>
        <label><input id="botAdvProfitLock" type="checkbox"> Enable fee-aware profit-lock trailing</label>
        <div class="bot-section-title" style="margin-top:14px">Optional Smart Trailing ┬╖ ATR / Supertrend</div>
        <div class="row2"><div><label>Smart trailing mode</label><select id="botSmartTrailMode"><option value="off" selected>OFF ┬╖ standard trailing</option><option value="atr">ATR adaptive</option><option value="supertrend">Supertrend line</option><option value="combined">ATR + Supertrend</option></select></div><div><label>Activation profit (%)</label><input id="botSmartTrailActivation" type="number" min="0.1" max="20" step="0.1" value="0.8"></div></div>
        <div class="row2"><div><label>ATR multiplier</label><input id="botSmartTrailATR" type="number" min="0.5" max="6" step="0.1" value="2"></div><div><label>Indicator timeframe</label><select id="botSmartTrailTF"><option value="5m">5M</option><option value="15m" selected>15M</option><option value="1h">1H</option><option value="4h">4H</option></select></div></div>
        <small class="bot-help">Smart trailing uses the last completed candle and only tightens stops. VPS monitoring must remain online for new adaptive calculations.</small>
      </div>
      <div class="bot-section">
        <div class="bot-section-title"><span>07</span> Special & Advanced</div>
        <label><input id="botScalpFullExit" type="checkbox"> Scalping only ┬╖ close 100% at one TP</label>
        <div class="row2"><div><label>Scalp TP (%) override ┬╖ 0 = signal</label><input id="botScalpTP" type="number" min="0" max="20" step="0.05" value="0.5"></div><div><label>Scalp SL (%) override ┬╖ 0 = signal</label><input id="botScalpSL" type="number" min="0" max="20" step="0.05" value="1"></div></div>
        <small class="bot-help">Set 0 to use the Main Signal TP/SL. This one-TP 100% exit applies only when Trade Style is Scalp.</small>
        <label><input id="botHedgeOpposite" type="checkbox"> <b>Allow opposite-side hedge entries</b></label>
        <small class="bot-help">Requires exchange Hedge Mode. Keep OFF unless you intentionally use independent LONG and SHORT positions.</small>
        <label style="margin-top:10px"><input id="botOpposite" type="checkbox" checked> Exit if a strong opposite signal appears</label>
      </div>
      <div class="bot-footer"><button class="btn good" onclick="saveBotSettings()">Save bot settings</button></div>
    </div>
  </details>
  <div class="note" id="status">Loading signalsΓÇª</div>
  <div id="signalList"></div>
</section>

<section id="tab-trades" style="display:none">
  <div class="market-switch" style="display:flex;gap:5px;margin:0 12px 9px;padding:3px;border:1px solid var(--bd,#263449);border-radius:10px;width:max-content;background:var(--panel,#0d1727)">
    <button type="button" id="tradeMarketFutures" class="on" onclick="setTradeMarket('FUTURES')" style="border:0;border-radius:7px;padding:7px 15px;background:transparent;color:inherit;font-weight:700">Futures</button>
    <button type="button" id="tradeMarketSpot" onclick="setTradeMarket('SPOT')" style="border:0;border-radius:7px;padding:7px 15px;background:transparent;color:inherit;font-weight:700">Spot</button>
  </div>
  <div class="stats" id="tradeStats"></div>
  <div id="spotPaperWorkspace" style="display:none;margin:0 12px 12px">
    <div class="card" style="margin:0 0 10px">
      <div class="sec">Spot Paper Wallet</div>
      <div class="vals">
        <div><em>Available USDT</em><strong id="spotCash">1,000.00</strong></div>
        <div><em>Equity</em><strong id="spotEquity">1,000.00</strong></div>
        <div><em>Starting Balance</em><strong id="spotStart">1,000.00</strong></div>
        <div><em>Realized PnL</em><strong id="spotRealized">0.00</strong></div>
      </div>
      <div class="row2" style="margin-top:8px"><input id="spotFundsAmount" type="number" min="0.00000001" step="any" placeholder="USDT amount"><button class="btn good" type="button" onclick="adjustSpotFunds('add')">Add Funds</button><button class="btn bad" type="button" onclick="adjustSpotFunds('remove')">Remove Funds</button></div>
    </div>
    <div class="card" style="margin:0 0 10px">
      <div class="sec">Spot Paper Order</div>
      <div class="row2"><div><label>Symbol</label><input id="spotSymbol" placeholder="BTCUSDT"></div><div><label>Order Type</label><select id="spotOrderType" onchange="toggleSpotOrderType()"><option value="MARKET">Market</option><option value="LIMIT">Limit</option><option value="SCALED_FLAT">Scaled · Equal Split</option><option value="SCALED_ASCENDING">Scaled · Ascending</option></select></div></div>
      <div class="row2"><div><label>Position Value (USDT)</label><input id="spotNotional" type="number" min="5" step="any" value="50"></div><div><label id="spotEntryLabel">Market Price</label><input id="spotEntry" type="number" step="any" placeholder="Auto market price"></div></div>
      <div id="spotScaledFields" style="display:none"><div class="row2"><div><label>Number of Orders</label><input id="spotScaleOrders" type="number" min="2" max="100" value="5"></div><div><label>Lower Price</label><input id="spotScaleLow" type="number" step="any"></div><div><label>Upper Price</label><input id="spotScaleHigh" type="number" step="any"></div></div><div class="hint">BUY ladder from upper to lower price. Ascending allocates more value to deeper orders.</div></div>
      <div class="row2"><div><label>Stop Loss</label><input id="spotSL" type="number" step="any"></div><div><label>TP1</label><input id="spotTP1" type="number" step="any"></div><div><label>TP2 (Optional)</label><input id="spotTP2" type="number" step="any"></div></div>
      <details style="margin-top:8px"><summary>Smart DCA Settings</summary><div style="padding-top:8px"><label><input type="checkbox" id="spotDcaEnabled"> Enable DCA for this position</label><div class="row2"><div><label>Mode</label><select id="spotDcaMode"><option value="hybrid">Hybrid Smart · 1H + 4H</option><option value="traditional">Traditional Gap</option></select></div><div><label>Gap %</label><input id="spotDcaGap" type="number" min="0.1" max="20" step="0.1" value="1.5"></div></div><div class="row2"><div><label>Max Add Orders</label><input id="spotDcaMax" type="number" min="1" max="100" value="100"></div><div><label>Next Add Multiplier</label><input id="spotDcaMult" type="number" min="1" max="5" step="0.1" value="1"></div><div><label>Cooldown (sec)</label><input id="spotDcaCooldown" type="number" min="0" max="86400" value="300"></div></div><label><input type="checkbox" id="spotDcaFallback" checked> Allow fixed-gap fallback if 1H/4H data unavailable</label></div></details>
      <div class="actions"><button class="btn good" type="button" onclick="createSpotPaperOrder()">Place Spot Paper BUY</button></div><div class="hint" id="spotPaperStatus"></div>
    </div>
    <details class="card" id="spotAutoTradePanel" style="margin:0 0 10px">
      <summary>Spot Auto Trade · Paper Only</summary>
      <div style="padding-top:9px">
        <label><input type="checkbox" id="spotAutoEnabled"> Enable Spot Auto Trade</label>
        <div class="row2"><div><label>Position Value (USDT)</label><input id="spotAutoAmount" type="number" min="5" step="any" value="25"></div><div><label>Maximum Open Trades</label><input id="spotAutoMaxOpen" type="number" min="1" max="20" value="2"></div><div><label>Minimum Signal Score</label><input id="spotAutoMinScore" type="number" min="60" max="100" value="75"></div></div>
        <div class="row2"><div><label>Daily Loss Limit %</label><input id="spotAutoDailyLoss" type="number" min="0" max="20" step="0.1" value="2"></div><div><label>Strategy</label><select id="spotAutoStyle"><option value="all">All</option><option value="scalp">Scalp</option><option value="day">Day</option><option value="swing">Swing</option></select></div></div>
        <label><input type="checkbox" id="spotAutoDcaEnabled"> Enable Auto DCA for Spot Auto Trades</label>
        <div class="row2"><div><label>DCA Mode</label><select id="spotAutoDcaMode"><option value="hybrid">Hybrid Smart · 1H + 4H</option><option value="traditional">Traditional Gap</option></select></div><div><label>Gap %</label><input id="spotAutoDcaGap" type="number" min="0.1" max="20" step="0.1" value="1.5"></div><div><label>Max Add Orders</label><input id="spotAutoDcaMax" type="number" min="1" max="100" value="100"></div></div>
        <div class="row2"><div><label>Add Multiplier</label><input id="spotAutoDcaMult" type="number" min="1" max="5" step="0.1" value="1"></div><div><label>Cooldown (sec)</label><input id="spotAutoDcaCooldown" type="number" min="0" max="86400" value="300"></div><label><input type="checkbox" id="spotAutoDcaFallback" checked> Fixed-gap fallback</label></div>
        <div class="actions"><button class="btn good" type="button" onclick="saveSpotAutoTrade()">Save Spot Auto Trade</button></div><div class="hint" id="spotAutoStatus">Paper-only · no exchange orders</div>
      </div>
    </details>
  </div>
  <div id="tradeList"></div>
</section>

<section id="tab-movers" style="display:none">
  <div class="mv-head"><div class="mv-controls"><button type="button" id="moversAdvancedBtn" class="mv-advanced-toggle" onclick="toggleMoversAdvanced(false)" aria-label="Top 20 movers details" title="Top 20 movers details"><svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3v18h18"/><path d="m19 9-5 5-4-4-5 5"/></svg></button><button type="button" id="moversAdvancedAllBtn" class="mv-advanced-toggle" onclick="toggleMoversAdvanced(true)" aria-label="All coins advanced analysis" title="Analyze all coins" ><svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m4 7 8-4 8 4-8 4-8-4Z"/><path d="m4 12 8 4 8-4"/><path d="m4 17 8 4 8-4"/></svg></button> </div></div>
  <div class="sec">Top gainers</div><div class="mv" id="gainers"></div>
  <div class="sec">Top losers</div><div class="mv" id="losers"></div><div class="hint" id="moversAdvancedStatus" style="padding:0 12px 10px"></div><button type="button" id="moversLoadMoreBtn" class="mv-advanced-all" onclick="loadMoreMovers()" style="display:none;margin:0 12px 12px">Show 20 more coins</button>
</section>

<section id="tab-account" style="display:none">
  <div class="stats" id="accStats"></div>
  <div class="card">
    <div class="vals">
      <div><em>Wallet Balance</em><strong id="aBal">ΓÇö</strong></div>
      <div><em>Available Balance</em><strong id="aAvailable">ΓÇö</strong></div>
      <div><em>Used Margin</em><strong id="aUsedMargin">ΓÇö</strong></div>
      <div><em>Equity</em><strong id="aEq">ΓÇö</strong></div>
      <div><em>Unrealized PnL</em><strong id="aUnrealized">ΓÇö</strong></div>
      <div><em>Realized PnL</em><strong id="aReal">ΓÇö</strong></div>
    </div>
    <details class="account-tools">
      <summary>Account Management</summary>
      <div class="fund-tools">
        <details class="account-subtools"><summary>Balance & History</summary><div style="padding:10px 2px"><em>Starting Balance</em><strong id="aStart" style="margin-left:10px">ΓÇö</strong></div></details>
        <details class="account-subtools"><summary>Manage Funds</summary>
          <input id="fundAmount" type="number" min="0.01" step="any" placeholder="Enter USDT amount">
          <div class="actions"><button class="btn good" onclick="adjustFunds('add')">∩╝ï Add Funds</button><button class="btn bad" onclick="adjustFunds('remove')">ΓêÆ Remove Funds</button></div>
        </details>
        <button class="btn bad" style="margin-top:9px" onclick="clearAllAccountData()">Clear All Trade & Account Data</button>
      </div>
    </details>
  </div>
  <details class="card broadcast-account-panel" id="broadcastPanel" style="margin:10px">
    <summary class="broadcast-summary"><span>Γûú</span><b>Live Broadcast Studio</b><span id="broadcastState" class="tag">OFF</span><span class="muted">Γîä</span></summary>
    <div class="broadcast-controls">
      <label class="broadcast-switch"><input type="checkbox" id="broadcastEnabled" onchange="setBroadcastEnabled(this.checked)"> Enable Live Broadcast</label>
      <div class="hint">Default OFF. Read-only feed for Signals, Running Trades and Closed Trades. Video encoding stays on your OBS device, not the trading VPS.</div>
      <div class="broadcast-profile-form">
        <input id="broadcastProfileLabel" maxlength="48" placeholder="Destination name (e.g. OBS / YouTube)">
        <select id="broadcastProfilePlatform"><option>OBS / General</option><option>YouTube</option><option>Facebook</option><option>Twitch</option><option>TikTok</option><option>Other</option></select>
        <select id="broadcastProfileContent"><option value="all">Signals + Running + Closed</option><option value="signals_running">Signals + Running</option><option value="signals">Signals only</option><option value="running">Running only</option><option value="closed">Closed only</option><option value="running_closed">Running + Closed</option></select>
        <select id="broadcastProfileRotation"><option value="0">Rotation OFF</option><option value="5">5 sec</option><option value="10">10 sec</option><option value="15">15 sec</option><option value="20">20 sec</option><option value="30" selected>30 sec</option><option value="45">45 sec</option><option value="60">1 min</option><option value="90">1.5 min</option><option value="120">2 min</option><option value="180">3 min</option><option value="300">5 min</option></select>
      </div>
      <div class="actions"><button class="btn" onclick="createBroadcastProfile()">∩╝ï Create Destination Token</button><button class="btn dim" onclick="openBroadcastStudio()">Open Screen</button></div>
      <div id="broadcastTokenWrap" style="display:none" class="broadcast-token-result"><label>API Token</label><input id="broadcastTokenValue" readonly><div class="actions"><button class="btn dim" onclick="copyBroadcastToken()">Copy Token</button></div><label style="display:block;margin-top:9px">Broadcast URL</label><input id="broadcastUrlValue" readonly><div class="actions"><button class="btn dim" onclick="copyBroadcastUrl()">Copy URL</button></div></div>
      <div id="broadcastProfiles" class="broadcast-profiles"></div>
      <div class="hint" id="broadcastHelp">Each destination has its own read-only token and content scope. Tokens are stored as hashes; save the generated URL securely because it is shown only once.</div>
    </div>
  </details>
  <details class="card" id="signalAnalyticsPanel" style="margin:10px" ontoggle="if(this.open)loadSignalAnalytics()">
    <summary class="analytics-summary">
      <span class="analytics-mark">ΓûÑ</span>
      <span class="analytics-title">Signal Analytics <small>Signal performance ┬╖ independent of My Trades</small></span>
      <span id="signalAnalyticsStatus" class="tag">Loading</span>
      <span style="color:var(--mut)">Γîä</span>
    </summary>
    <div style="padding-top:12px">
      <div class="analytics-filter-primary">
        <select id="signalAnalyticsPeriod" onchange="loadSignalAnalytics()" aria-label="Period"><option value="today">Today</option><option value="yesterday">Yesterday</option><option value="7d">7 Days</option><option value="30d">30 Days</option><option value="90d">90 Days</option><option value="all">All Time</option></select>
        <select id="signalAnalyticsStyle" onchange="loadSignalAnalytics()" aria-label="Strategy"><option value="all">All Strategies</option><option value="scalp">Scalping</option><option value="day">Day</option><option value="swing">Swing</option></select>

      </div>
      <details class="analytics-advanced"><summary>Advanced Filters ┬╖ Direction, outcome, coin, timeframe, score & drawdown</summary>
        <div class="analytics-filter-grid">
          <select id="signalAnalyticsSide" onchange="loadSignalAnalytics()"><option value="all">LONG + SHORT</option><option value="LONG">LONG</option><option value="SHORT">SHORT</option></select>
          <select id="signalAnalyticsOutcome" onchange="loadSignalAnalytics()"><option value="all">All Results</option><option value="win">Win</option><option value="loss">Loss</option><option value="running">Running</option><option value="expired">Expired</option></select>
          <select id="signalAnalyticsTimeframe" onchange="loadSignalAnalytics()"><option value="all">All Entry TF</option><option value="5m">5M</option><option value="15m">15M</option><option value="1h">1H</option><option value="4h">4H</option><option value="1d">1D</option></select>
          <select id="signalAnalyticsDrawdown" onchange="loadSignalAnalytics()"><option value="all">All Drawdowns</option><option value="zero">0%</option><option value="0-0.5">0ΓÇô0.5%</option><option value="0.5-1">0.5ΓÇô1%</option><option value="1-2">1ΓÇô2%</option><option value="2-5">2ΓÇô5%</option><option value="5+">5%+</option></select>
          <input id="signalAnalyticsSymbol" placeholder="Coin / symbol (e.g. BTC)" onchange="loadSignalAnalytics()">
          <input id="signalAnalyticsMinScore" type="number" min="0" max="100" placeholder="Min score" onchange="loadSignalAnalytics()">
          <input id="signalAnalyticsMaxScore" type="number" min="0" max="100" placeholder="Max score" onchange="loadSignalAnalytics()">
          <select id="signalAnalyticsQuality" onchange="loadSignalAnalytics()"><option value="all">All Grades</option><option value="A+">A+ Grade</option><option value="A">A Grade</option><option value="B">B Grade</option><option value="C">C Grade</option><option value="UNKNOWN">Unrated</option></select>
          <select id="signalAnalyticsMilestone" onchange="loadSignalAnalytics()"><option value="all">Any Milestone</option><option value="tp1">TP1 Hit</option><option value="tp2">TP2 Hit</option><option value="tp3">TP3 Hit</option><option value="sl">SL Hit</option><option value="tp1_sl">TP1 ΓåÆ SL</option><option value="full">Full Profit</option></select>
        </div>
      </details>
      <div class="stats" id="signalAnalyticsStats"></div>
      <div id="signalAnalyticsBestHours"></div>
      <div id="signalAnalyticsAdvancedStats"></div>
      <div id="signalAnalyticsDiag" class="analytics-diagnostic">Waiting for scan diagnostics...</div>

      <div id="signalAnalyticsRecent"></div>
      <div class="actions">
        <button class="btn dim" id="signalAnalyticsToggle" onclick="toggleSignalAnalytics()">Disable Tracking</button>
        <button class="btn bad" onclick="clearSignalAnalytics()">Clear Analytics Data</button>
      </div>
    </div>
  </details>
</section>

<section id="tab-exchanges" style="display:none">
  <div class="exchange-wrap">
    <div class="exchange-head">
      <div class="exchange-mode"><label for="exchangeMode">Account mode</label><select id="exchangeMode" onchange="changeExchangeMode()"><option value="demo">Demo</option><option value="live">Main / Live</option></select></div>
    </div>
    <details class="social-publishing-panel" id="socialPublishingPanel" ontoggle="window._socialPublishingExpanded=this.open">
      <summary><span class="social-summary-mark">Γ£ª</span><span class="social-summary-copy"><b>Social &amp; Public Publishing</b><span class="hint">Your publishing studio ┬╖ Signals, live updates &amp; trade results</span></span><span class="social-summary-chip">PUBLISHING STUDIO</span></summary>
      <div class="social-publishing-body">
        <div class="exchange-warning">Set a separate profit/loss filter for each platform. Automatic posts run only after a platform is enabled and its credentials are connected.</div>
        <div class="social-credential-note"><span>≡ƒöÉ</span><div><b>Secure API Connections</b><small>Credentials are encrypted before being saved to the app database. Secret values are never returned to the browser. Keep the local .social_credentials.key file with your database backup; do not commit it to GitHub.</small></div></div>
        <details class="social-platform" id="socialAdvancedSignalSettings">
          <summary style="cursor:pointer;font-weight:800;color:#eaf4ff;padding:5px">ΓÜÖ∩╕Å Advanced ┬╖ Smart Signal Posting</summary>
          <div class="hint">Live-only posting. Signals found outside your selected hours are skipped, never queued.</div>
          <div class="social-platform" id="socialMoverPostingSettings">
            <b>Top Gainers / Losers Signal Posting</b>
            <span class="hint">Uses the same current Top-20 Gainers/Losers match as Main Signals and Auto Trade. When enabled, automatic signal posts are limited to your selected Movers group and Bangladesh-time schedule.</span>
            <label><input type="checkbox" id="social_mover_posting_enabled"> Enable Top Gainers / Losers social posting</label>
            <div class="row2"><div><label>Coin selection</label><select id="social_mover_posting_universe"><option value="both">Current Top 20 Gainers + Top 20 Losers</option><option value="gainers">Current Top 20 Gainers only</option><option value="losers">Current Top 20 Losers only</option></select></div><div><label>Posting mode</label><select id="social_mover_posting_mode"><option value="schedule">Custom time range (BDT)</option><option value="always">Always ON</option></select></div></div>
            <div class="row2"><div><label>Start time ┬╖ Bangladesh</label><input type="time" id="social_mover_posting_start" value="06:00"></div><div><label>End time ┬╖ Bangladesh</label><input type="time" id="social_mover_posting_end" value="00:00"></div></div>
            <span class="hint">Default schedule: 06:00ΓÇô00:00 Bangladesh time (UTC+6). Always ON ignores the time range. Manual posts are not restricted by this schedule.</span>
          </div>
          <label><input type="checkbox" id="social_signal_time_enabled"> Enable smart posting time filter</label>
          <label>Schedule type</label><select id="social_signal_time_mode" onchange="toggleSocialSignalTimeMode()"><option value="ranges">Custom time ranges</option><option value="hours">Select individual hours</option></select>
          <div id="socialSignalRangesBox"><label>Time ranges ┬╖ one range per row (Bangladesh time, UTC+6)</label><textarea id="social_signal_time_ranges" rows="3" placeholder="12:00-14:00&#10;19:00-22:00"></textarea><span class="hint">Example: 12:00-14:00 and 19:00-22:00. Overnight ranges are supported, e.g. 22:00-02:00.</span></div>
          <div id="socialSignalHoursBox" style="display:none"><label>Select allowed hours (Bangladesh time)</label><div id="social_signal_hours" class="row2" style="grid-template-columns:repeat(4,minmax(0,1fr));gap:7px"></div></div>
          <label>Maximum automatic signal posts per coin per Bangladesh day</label><input type="number" id="social_coin_daily_limit" min="1" max="100" value="1">
          <label>Repeat a coin signal</label><select id="social_coin_repost_mode"><option value="until_resolved">Block until its trade closes (no time expiry)</option><option value="daily_limit">Use daily coin limit only</option></select>
          <span class="hint">Only a verified closed-trade event clears this lock. If a close event is missing, the coin remains blocked until the trade is reconciled.</span>
          <span class="hint">Default is 1 per coin per day. Manual posts are not counted. Duplicate/retry events do not increase the count.</span>
        </details>
        <details class="social-platform" id="socialPostTemplates" open>
          <summary style="cursor:pointer;font-weight:800;color:#eaf4ff;padding:5px">Γ£ì∩╕Å Signal Post Templates ┬╖ 20 Formats</summary>
          <div class="hint">Classic stays unchanged as Default. There are 19 signal formats plus 1 verified closed-trade recap. Random rotates only signal formats you enable. Coin-chart Copy Signal uses this same setting; the existing Binance share-card design is unchanged.</div>
          <label>Automatic / chart-copy template mode</label>
          <select id="social_post_template_mode">
            <option value="default">Default ┬╖ Current format</option>
            <option value="selected">Use selected template</option>
            <option value="random">Random ┬╖ Enabled templates only</option>
          </select>
          <label>Selected template</label>
          <select id="social_post_template_id">
            <option value="classic">01 ┬╖ Classic Signal (current)</option>
            <option value="hook_market">02 ┬╖ Hook First ┬╖ Market Story</option>
            <option value="minimal_clean">03 ┬╖ Minimal Clean</option>
            <option value="analysis_brief">04 ┬╖ Analysis Summary</option>
            <option value="analysis_deep">05 ┬╖ Detailed Analysis</option>
            <option value="no_emoji_pro">06 ┬╖ No Emoji ┬╖ Professional</option>
            <option value="levels_first">07 ┬╖ Levels First</option>
            <option value="community_question">08 ┬╖ Community Question</option>
            <option value="trader_journal">09 ┬╖ Trader Journal</option>
            <option value="hashtag_discovery">10 ┬╖ Discovery Tags</option>
            <option value="premium_thesis">11 ┬╖ Premium Thesis</option>
            <option value="hook_plan">12 ┬╖ Hook + Plan</option>
            <option value="trade_card">13 ┬╖ Trade Card</option>
            <option value="discussion">14 ┬╖ Discussion</option>
            <option value="how_read">15 ┬╖ How I Read It</option>
            <option value="long_short_poll">16 ┬╖ Long vs Short Poll</option>
            <option value="if_then">17 ┬╖ If / Then Scenario</option>
            <option value="risk_lesson">18 ┬╖ Risk Lesson</option>
            <option value="pretrade_checklist">20 ┬╖ Pre-Trade Checklist</option>
          </select>
          <label>Random pool ┬╖ select which styles are allowed</label>
          <div id="social_template_checks" style="display:grid;grid-template-columns:1fr;gap:7px"></div>
          <div class="actions"><button type="button" class="btn dim" onclick="previewSocialTemplate()">Preview with sample BTC signal</button></div>
          <pre id="socialTemplatePreview" class="hint" style="white-space:pre-wrap;max-height:260px;overflow:auto">Choose a template and preview a sample post.</pre>
          <div class="row2">
            <div><label>Custom template ID</label><input id="social_custom_template_id" value="custom_primary" maxlength="40" placeholder="custom_primary"></div>
            <div><label>Custom template name</label><input id="social_custom_template_name" maxlength="48" placeholder="My Signal Format"></div>
          </div>
          <label>Custom template body ┬╖ Save with Publishing Preferences</label>
          <textarea id="social_custom_template_body" rows="7" maxlength="5000" placeholder="{{symbol}} ┬╖ {{direction}}&#10;Entry: {{entry}}&#10;SL: {{sl}}&#10;TP1: {{tp1}} ┬╖ TP2: {{tp2}}&#10;{{summary}}&#10;#{{coin}}"></textarea>
          <div class="hint">Placeholders: {{symbol}}, {{coin}}, {{side}}, {{direction}}, {{style}}, {{timeframe}}, {{entry}}, {{sl}}, {{tp1}}, {{tp2}}, {{rr}}, {{summary}}, {{details}}, {{trend}}, {{momentum}}, {{sl_pct}}, {{tp1_pct}}, {{tp2_pct}}. Unknown placeholders are removed.</div>
          <div class="row2">
            <div><label>Hashtag style</label><select id="social_hashtag_mode">
              <option value="template">Use each template's setting</option><option value="none">Coin ticker only</option>
              <option value="light">Light ┬╖ Coin only</option><option value="standard">Standard ┬╖ up to 2 relevant tags</option>
              <option value="extended">Extended ┬╖ up to 3 relevant tags</option>
            </select></div>
            <div><label>Follow CTA</label><select id="social_follow_mode">
              <option value="template">Use each template's setting</option><option value="always">Always show at end</option>
              <option value="never">Never show</option>
            </select></div>
          </div>
          <div class="hint">No template can guarantee viral reach. Extended hashtags are available for testing, but the recommended starting point is Template Hashtags + Template Follow.</div>
        </details>
        <details class="social-platform" id="socialEventPostTemplates" open>
          <summary style="cursor:pointer;font-weight:800;color:#eaf4ff;padding:5px">Event Post Templates ┬╖ Independent</summary>
          <div class="hint">Each event keeps its own saved template. Changing one category never changes another.</div>
          <div class="row2"><div><label>TP Hit Post</label><select id="social_event_tp_hit"><option value="tp_hit_classic">TP Hit ┬╖ Standard</option><option value="tp_hit_compact">TP Hit ┬╖ Compact</option></select></div><div><label>Daily Summary</label><select id="social_event_daily_summary"><option value="daily_summary_classic">Daily Summary ┬╖ Detailed</option><option value="daily_summary_compact">Daily Summary ┬╖ Compact</option></select></div></div>
          <div class="row2"><div><label>Profit Post</label><select id="social_event_profit"><option value="profit_classic">Profit ┬╖ Detailed</option><option value="profit_compact">Profit ┬╖ Compact</option></select></div><div><label>Closed Trade Post</label><select id="social_event_closed_trade"><option value="closed_trade_classic">Closed Trade ┬╖ Detailed</option><option value="closed_trade_compact">Closed Trade ┬╖ Compact</option></select></div></div>
          <div class="row2"><div><label>Preview category</label><select id="social_event_preview_category"><option value="tp_hit">TP Hit</option><option value="daily_summary">Daily Summary</option><option value="profit">Profit</option><option value="closed_trade">Closed Trade</option></select></div><div class="actions" style="align-items:end"><button type="button" class="btn dim" onclick="previewSocialEventTemplate()">Preview selected event</button></div></div>
          <pre id="socialEventTemplatePreview" class="hint" style="white-space:pre-wrap;max-height:240px;overflow:auto">Choose an event category and preview its selected template.</pre>
        </details>
        <div class="social-platform"><div class="social-platform-head"><b>Telegram API</b><span id="social_telegram_credential_status" class="hint">Not connected</span></div>
          <div class="row2"><div><label>Bot Token</label><input type="password" id="social_telegram_bot_token" autocomplete="new-password" placeholder="Paste Telegram bot token"></div><div><label>Chat ID / Channel @username</label><input id="social_telegram_chat_id" placeholder="@yourchannel or chat ID"></div></div>
          <div class="actions"><button class="btn dim" onclick="saveSocialCredentials('telegram')">Save Telegram API</button><button class="btn dim" onclick="testSocialCredentials('telegram')">Test Connection</button></div></div>
        <div class="social-platform"><div class="social-platform-head"><b>Facebook Page API</b><span id="social_facebook_credential_status" class="hint">Not connected</span></div>
          <div class="row2"><div><label>Facebook Page ID</label><input id="social_facebook_page_id" placeholder="Page ID"></div><div><label>Page Access Token</label><input type="password" id="social_facebook_page_access_token" autocomplete="new-password" placeholder="Paste Page Access Token"></div></div>
          <div class="actions"><button class="btn dim" onclick="saveSocialCredentials('facebook')">Save Facebook API</button><button class="btn dim" onclick="testSocialCredentials('facebook')">Test Connection</button></div>
          <span class="hint">Requires a Page token with Page publishing permissions, including pages_manage_posts.</span></div>
        <div class="social-platform"><div class="social-platform-head"><b>Binance Square API</b><span id="social_binance_square_credential_status" class="hint">Not connected</span></div>
          <label>Square OpenAPI Key</label><input type="password" id="social_binance_square_openapi_key" autocomplete="new-password" placeholder="Paste Binance Square OpenAPI Key">
          <div class="actions"><button class="btn dim" onclick="saveSocialCredentials('binance_square')">Save Square API</button><button class="btn dim" onclick="testSocialCredentials('binance_square')">Check Key Setup</button></div>
          <span class="hint">Square has no documented read-only key test endpoint. This checks saved-key status; a real post is the publishing test.</span></div>
        <div class="social-platform"><div class="social-platform-head"><b>Manual Public Post</b><span class="hint">Publishes immediately</span></div>
          <label>Platform</label><select id="social_manual_platform"><option value="telegram">Telegram</option><option value="facebook">Facebook Page</option><option value="binance_square">Binance Square</option></select>
          <label>Manual signal source ┬╖ optional</label><div class="row2"><select id="social_manual_mover_source"><option value="both">Latest Main Signal ┬╖ Top 20 Gainers + Losers</option><option value="gainers">Latest Main Signal ┬╖ Top 20 Gainers</option><option value="losers">Latest Main Signal ┬╖ Top 20 Losers</option></select><button type="button" class="btn dim" onclick="loadManualMoverSignal()">Load signal into post</button></div>
          <label>Post text</label><textarea id="social_manual_text" rows="5" maxlength="12000" placeholder="Write the post you want to publish..."></textarea>
          <label>Image attachment (optional ┬╖ JPG / PNG / WEBP / GIF ┬╖ max 8 MB)</label><input type="file" id="social_manual_attachment" accept="image/jpeg,image/png,image/webp,image/gif">
          <div class="actions"><button class="btn good" onclick="publishManualSocialPost()">Publish Now</button><span id="socialManualStatus" class="hint">Text-only or image + caption. This action publishes a real post.</span></div></div>
        <div class="social-platform"><div class="social-platform-head"><b>Telegram</b><label><input type="checkbox" id="social_telegram_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_telegram_signals"> Auto-post signals</label><label><input type="checkbox" id="social_telegram_results"> Auto-post closed trades</label><label><input type="checkbox" id="social_telegram_win"> Auto-post TP1 Win Post</label> <label><input type="checkbox" id="social_telegram_daily_summary"> Daily summary ┬╖ 23:55 BD</label></div>
        <label>Closed trade filter</label><select id="social_telegram_filter"><option value="all">All closed trades ┬╖ Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_telegram_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_telegram_running_filter"><option value="all">All running trades</option><option value="profit">Profit only ┬╖ PnL above 0</option><option value="loss">Loss only ┬╖ PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_telegram_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_telegram_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_telegram_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_telegram_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_telegram_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_telegram_daily_limit" min="1" max="500" value="20"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_telegram_gap" min="0" max="1440" value="5"></div></div></div><div class="social-platform"><div class="social-platform-head"><b>Facebook Page</b><label><input type="checkbox" id="social_facebook_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_facebook_signals"> Auto-post signals</label><label><input type="checkbox" id="social_facebook_results"> Auto-post closed trades</label><label><input type="checkbox" id="social_facebook_win"> Auto-post TP1 Win Post</label> <label><input type="checkbox" id="social_facebook_daily_summary"> Daily summary ┬╖ 23:55 BD</label></div>
        <label>Closed trade filter</label><select id="social_facebook_filter"><option value="all">All closed trades ┬╖ Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_facebook_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_facebook_running_filter"><option value="all">All running trades</option><option value="profit">Profit only ┬╖ PnL above 0</option><option value="loss">Loss only ┬╖ PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_facebook_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_facebook_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_facebook_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_facebook_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_facebook_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_facebook_daily_limit" min="1" max="500" value="20"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_facebook_gap" min="0" max="1440" value="5"></div></div></div><div class="social-platform"><div class="social-platform-head"><b>Binance Square</b><label><input type="checkbox" id="social_binance_square_enabled"> Enable</label></div>
        <div class="row2"><label><input type="checkbox" id="social_binance_square_signals"> Auto-post signals</label><label><input type="checkbox" id="social_binance_square_results"> Auto-post closed trades</label><label><input type="checkbox" id="social_binance_square_win"> Auto-post TP1 Win Post</label> <label><input type="checkbox" id="social_binance_square_daily_summary"> Daily summary ┬╖ 23:55 BD</label></div>
        <label>Closed trade filter</label><select id="social_binance_square_filter"><option value="all">All closed trades ┬╖ Profit + Loss</option><option value="profit">Profit only</option><option value="loss">Loss only</option></select>
        <div class="social-running"><b>Running Trade Auto-post</b>
        <label><input type="checkbox" id="social_binance_square_running_enabled"> Auto-post while trade is running</label>
        <label>Running trade filter</label><select id="social_binance_square_running_filter"><option value="all">All running trades</option><option value="profit">Profit only ┬╖ PnL above 0</option><option value="loss">Loss only ┬╖ PnL below 0</option></select>
        <div class="row2"><div><label>Minimum running profit (USDT)</label><input type="number" id="social_binance_square_running_min_profit" min="0" step="any" value="0"></div><div><label>Maximum running loss (USDT)</label><input type="number" id="social_binance_square_running_max_loss" min="0" step="any" value="0"></div></div>
        <label>Post behavior</label><select id="social_binance_square_running_post_mode"><option value="once">Post once when condition first matches</option><option value="update">Post updates when PnL changes</option></select>
        <span class="hint">Running posts must be labeled LIVE PnL, never shown as closed profit. Thresholds use current unrealized PnL.</span></div>
        <div class="row2"><div><label>Minimum profit (USDT)</label><input type="number" id="social_binance_square_min_profit" min="0" step="any" value="0"></div><div><label>Maximum loss (USDT)</label><input type="number" id="social_binance_square_max_loss" min="0" step="any" value="0"></div></div>
        <div class="row2"><div><label>Daily post limit</label><input type="number" id="social_binance_square_daily_limit" min="1" max="500" value="100"></div><div><label>Minimum gap (minutes)</label><input type="number" id="social_binance_square_gap" min="0" max="1440" value="15"></div></div></div>
        <div class="social-platform"><b>Bybit / ByX</b><span class="hint">Official public publishing API support is not yet verified.</span></div>
        <div class="row2"><div><label>Referral code (optional)</label><input id="social_referral_code" maxlength="80"></div><div><label>Final PnL verification delay (minutes)</label><input type="number" id="social_result_delay" min="0" max="60" value="2"></div></div>
        <span class="hint">Closed trades wait this long, then reload the saved trade and verify final realized PnL / exchange fees before posting. If exchange PnL is still syncing, the post stays queued and checks again every 30 seconds. This does not delay new signals.</span>
        <label><input type="checkbox" id="social_manual_approval" disabled> Manual approval disabled ┬╖ verified closed-trade posts auto-publish</label>
        <div class="actions"><button class="btn good" onclick="saveSocialPublishingSettings()">Save publishing settings</button><span id="socialPublishingStatus" class="hint"></span></div>
      </div>
    </details>
    <div class="exchange-grid" id="exchangeGrid"><div class="empty">Loading exchange statusΓÇª</div></div>



  </div>
</section>

<div id="toast"></div>
<div class="share-bg" id="shareBg" onclick="if(event.target===this)closeShare()"><div class="share-modal"><h3>Share Trade</h3><label class="hint" for="shareTemplate">Share card design</label><select id="shareTemplate" onchange="changeShareTemplate()"><option value="daily">Daily Signal</option><option value="binance">Binance Futures</option><option value="bybit">Bybit</option></select><div id="binanceDesignPicker" style="display:none"><label class="hint" for="shareBinanceDesign">Binance design ┬╖ 2 selected templates</label><select id="shareBinanceDesign" onchange="changeBinanceDesign()"><option value="binance_1">01 ┬╖ Classic Default</option><option value="binance_2">02 ┬╖ Second Uploaded Design</option></select></div><div class="share-preview"><canvas id="shareCanvas" width="900" height="1080"></canvas></div><div class="actions"><button class="btn dim" onclick="closeShare()">Close</button><button class="btn good" onclick="saveShareCard()">Save Image</button></div><p class="hint">Save the trade card image to your device.</p></div></div>
<div class="modal-bg" id="modalBg">
  <div class="modal">
    <h3 id="mTitle">Open Trade</h3>
    <input type="hidden" id="m_symbol">
    <div class="row2">
      <div><label>Side</label><select id="m_side"><option value="LONG">LONG</option><option value="SHORT">SHORT</option></select></div>
      <div><label>Margin mode</label><select id="m_mm"><option value="CROSS">Cross</option><option value="ISOLATED">Isolated</option></select></div>
    </div>
    <div class="row2">
      <div><label>Order Type</label><select id="m_order_type" onchange="toggleOrderType()"><option value="MARKET">Market</option><option value="LIMIT">Limit</option><option value="SCALED_FLAT">Scaled ┬╖ Equal Split</option><option value="SCALED_ASCENDING">Scaled ┬╖ Ascending</option></select></div>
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
    <div class="row2"><div><label>Number of Orders</label><input type="number" id="m_scale_n" min="2" max="100" placeholder="2ΓÇô100" oninput="updateOrderPreview()"></div><div></div></div>
    <div class="row2" id="scaleRangeFields" style="display:none">
      <div><label>Lower Range Price</label><input type="number" id="m_scale_low" min="0" step="any" placeholder="Range low" oninput="updateOrderPreview()"></div>
      <div><label>Upper Range Price</label><input type="number" id="m_scale_high" min="0" step="any" placeholder="Range high" oninput="updateOrderPreview()"></div>
    </div>
    </div>
    <details class="trade-details" id="addAdvanced"><summary>Advanced Option</summary>
      <label><input type="checkbox" id="m_adv_dca"> Enable DCA</label>
      <div class="row2"><div><label>DCA mode</label><select id="m_dca_mode"><option value="traditional" selected>Traditional ┬╖ Fixed %</option><option value="hybrid">Hybrid Smart ┬╖ 1H + 4H zones</option></select></div><div><label>Zone timeframe</label><select id="m_dca_zone_tf"><option value="1h+4h" selected>1H + 4H</option></select></div></div>
      <div class="row2"><div><label>DCA gap % / fallback</label><input type="number" id="m_dca_gap" min="0.1" max="20" step="0.1" value="1.5"></div><div><label>Maximum DCA orders</label><input type="number" id="m_dca_max" min="1" max="100" value="2"></div></div>
      <div class="row2"><div><label>Smart Zone ATR multiplier</label><input type="number" id="m_dca_atr_mult" min="0.5" max="3" step="0.1" value="1"></div><div><label>Confirmation score</label><select id="m_dca_confirm"><option value="1">1 / 3</option><option value="2" selected>2 / 3</option><option value="3">3 / 3</option></select></div></div>
      <div class="row2"><div><label>Smart DCA cooldown (seconds)</label><input type="number" id="m_dca_cooldown" min="0" max="3600" step="30" value="300"></div><div><small class="bot-help">Prevents repeated adds from the same 1H/4H retest.</small></div></div>
      <label><input type="checkbox" id="m_dca_fallback" checked> Allow Fixed % fallback when 1H/4H zone data is unavailable</label>
      <div class="row2"><div><label>DCA multiplier (Martingale)</label><input type="number" id="m_dca_mult" min="1" max="5" step="0.1" value="1.5"></div><div><label>Limit Entry Offset %</label><input type="number" id="m_limit_offset" min="0" max="20" step="0.1" placeholder="Optional"></div></div>
      <div class="row2"><div><label>DCA trigger reference</label><select id="m_dca_reference"><option value="original" selected>Original first entry</option><option value="average">Current average entry</option><option value="last">Previous DCA fill</option></select></div><div><label>Smart catch-up</label><select id="m_dca_smart"><option value="true" selected>ON ┬╖ one order after a large gap</option><option value="false">OFF</option></select></div></div>
      <div class="row2"><div><label>DCA lower price (optional)</label><input type="number" id="m_dca_low" min="0" step="any"></div><div><label>DCA upper price (optional)</label><input type="number" id="m_dca_high" min="0" step="any"></div></div>
      <div class="row2"><div><label>SL % override</label><input type="number" id="m_sl_pct" min="0" max="100" step="0.1" placeholder="Optional"></div><div><label>TP1 % override</label><input type="number" id="m_tp1_pct" min="0" max="100" step="0.1" placeholder="Optional"></div></div>
      <div class="row2"><div><label>TP2 % override</label><input type="number" id="m_tp2_pct" min="0" max="200" step="0.1" placeholder="Optional"></div><div><label>Profit-lock activation %</label><input type="number" id="m_profit_activation" min="0.1" max="50" step="0.1" value="0.8"></div></div>
      <label>Profit-lock callback %</label><input type="number" id="m_profit_callback" min="0.1" max="5" step="0.1" value="0.3">
      <label><input type="checkbox" id="m_profit_lock"> Enable profit-lock trailing</label>
      <div class="bot-section-title" style="margin-top:14px">Optional Smart Trailing ┬╖ ATR / Supertrend</div>
      <div class="row2"><div><label>Smart trailing mode</label><select id="m_smart_trail_mode"><option value="off">OFF ┬╖ standard trailing</option><option value="atr">ATR adaptive</option><option value="supertrend">Supertrend line</option><option value="combined">ATR + Supertrend</option></select></div><div><label>Activation profit (%)</label><input type="number" id="m_smart_trail_activation" min="0.1" max="20" step="0.1" value="0.8"></div></div>
      <div class="row2"><div><label>ATR multiplier</label><input type="number" id="m_smart_trail_atr" min="0.5" max="6" step="0.1" value="2"></div><div><label>Indicator timeframe</label><select id="m_smart_trail_tf"><option value="5m">5M</option><option value="15m" selected>15M</option><option value="1h">1H</option><option value="4h">4H</option></select></div></div>
      <p class="hint">Optional. Uses completed 15m candles. Stop only tightens. Exchange-linked positions require successful native SL updates.</p>
      <div class="bot-section-title" style="margin-top:14px">Optional Scalping ┬╖ Full Exit</div>
      <label><input type="checkbox" id="m_scalp_full_exit"> Close 100% position at one TP (no partial TP1 / TP2)</label>
      <div class="row2"><div><label>TP % from average entry</label><input type="number" id="m_scalp_tp" min="0" max="20" step="0.05" value="0.5"></div><div><label>SL % from average entry</label><input type="number" id="m_scalp_sl" min="0" max="20" step="0.05" value="1"></div></div><small class="bot-help">0 = use the selected Main Signal TP/SL. Applies only to Scalp style.</small>
      <p class="hint">When enabled, TP and SL are recalculated from the new average entry after every DCA. TP closes the entire remaining position.</p>
      <p class="hint">DCA adds exposure. Maximum orders and order size are capped; use conservative values.</p>
    </details>
    <div id="order_preview" class="order-preview">POSITION VALUE  0 USDT ┬╖ MARGIN 0 USDT ┬╖ QTY 0.000000</div><div id="liq_preview" class="liq-preview" aria-live="polite">LIQUIDATION ESTIMATE ┬╖ Enter position value and Stop Loss.</div><div id="scale_preview" class="scale-preview" style="display:none"></div>
    
    <div class="btns">
      <button class="btn dim" onclick="closeModal()">Cancel</button>
      <button class="btn good" onclick="submitTrade()">Open Trade</button>
    </div>
  </div>
</div>
<div class="modal-bg" id="manageBg"><div class="manage-modal"><h3 id="manageTitle">Manage Position</h3><input type="hidden" id="manageTradeId"><div id="manageTrailFields" style="display:none"><label>Activation Price (blank = from entry)</label><input type="number" id="manageTrailActivation" step="any" placeholder="Optional"><label>Callback Rate (%) ┬╖ 0.1ΓÇô5</label><input type="number" id="manageTrailRate" min="0" max="5" step="0.1" value="1"><p class="hint">Analysis suggestion: <b id="manageTrailSuggestion">ΓÇö</b>. Prefilled from trailing analysis / ATR; you can edit it manually. Paper trades: set 0 to disable. Exchange-linked native trailing must be disabled directly in the exchange app.</p></div><div id="manageLevelsFields" style="display:none"><label>Stop Loss Price</label><input type="number" id="manageSL" step="any" oninput="syncLevelPct('sl','price')"><label>SL PNL % (loss magnitude) <span id="manageSLUSDT" style="color:var(--rd);font-weight:800"></span></label><input type="number" id="manageSLPct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('sl','pct')"><label>Take Profit 1 Price</label><input type="number" id="manageTP1" step="any" oninput="syncLevelPct('tp','price')"><label>TP1 PNL % <span id="manageTP1USDT" style="color:var(--gn);font-weight:800"></span></label><input type="number" id="manageTP1Pct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('tp','pct')"><label>Take Profit 2 (optional)</label><input type="number" id="manageTP2" step="any" oninput="syncLevelPct('tp2','price')"><label>TP2 PNL % <span id="manageTP2USDT" style="color:var(--gn);font-weight:800"></span></label><input type="number" id="manageTP2Pct" step="any" min="0" placeholder="Optional" oninput="syncLevelPct('tp2','pct')"></div><div class="btns"><button class="btn dim" onclick="closeManage()">Cancel</button><button class="btn good" onclick="saveManage()">Confirm</button></div></div></div>

<script>
let soundOn=true, voiceOn=true, style='all', lastSig='', spokenAlerts=new Set(), pinManual=false, autoScan=true;
function updateBotExecutionInfo(d){
 const el=document.getElementById('botExecutionInfo');if(!el)return;
 const names=(d.enabled_exchanges||[]).map(x=>String(x).toUpperCase()).join(', ');
 let msg=d.execution_mode==='EXCHANGE'?('Exchange routing ON ┬╖ '+names+' ┬╖ '+String(d.mode||'demo').toUpperCase()):'Paper simulation only ┬╖ no exchange is currently enabled';
 const rt=d.runtime||{};
 if(rt.status){msg+=' ┬╖ Last bot cycle: '+rt.status+' ('+(rt.opened||0)+' opened / '+(rt.attempted||0)+' attempted)';}
 if(rt.last_error)msg+=' ┬╖ '+String(rt.last_error).slice(0,220);
 const rej=(rt.last_rejections||[]).slice(-2);
 const details=rej.map(x=>{const ex=Object.entries(x.exchange_results||{}).map(([k,v])=>k.toUpperCase()+': '+(v.reason||v.status||'unknown')).join('; ');return x.symbol+' '+x.side+': '+(ex||x.reason||'rejected');}).join(' | ');
 if(details)msg+=' ┬╖ Details: '+details;
 el.textContent=msg;
}
async function refreshAutoTradeExecutionInfo(){try{const r=await fetch('/api/auto-trade',{cache:'no-store'});if(r.ok)updateBotExecutionInfo(await r.json());}catch(e){}}
async function loadBotSettings(){try{const d=await(await fetch('/api/auto-trade')).json(),c=d.config||{};updateBotExecutionInfo(d);botEnabled.value=String(!!c.enabled);botScore.value=c.min_score??75;botQuality.value=c.min_quality||'A';botStyle.value=['scalp','day','swing'].includes(c.trade_style)?c.trade_style:'day';document.querySelectorAll('input[name="botStyleChoice"]').forEach(x=>x.checked=x.value===botStyle.value);botDirection.value=c.direction||'both';document.getElementById('botMoverUniverse').value=['both','gainers','losers','all'].includes(c.mover_universe)?c.mover_universe:'all';botAmount.value=c.amount_usd??50;botMaxOpen.value=c.max_open??2;botTrail.value=c.trailing_pct??0;document.getElementById('botScheduleEnabled').value=String(!!c.schedule_enabled);document.getElementById('botScheduleStart').value=(c.schedule_start||'').slice(0,16);document.getElementById('botScheduleEnd').value=(c.schedule_end||'').slice(0,16);botMinRR.value=c.min_rr??1.5;botCooldown.value=c.cooldown_minutes??60;botMaxSymbolDay.value=c.max_symbol_trades_day??2;botDailyLoss.value=c.max_daily_loss_pct??2;botSymbols.value=c.symbols||'';botDcaEnabled.value=String(!!c.dca_enabled);botDcaGap.value=c.dca_gap_pct??1.5;botDcaMax.value=c.dca_max_orders??2;botDcaMultiplier.value=c.dca_multiplier??1;botDcaMode.value=c.dca_mode||"traditional";botDcaZoneTF.value=c.dca_zone_timeframe||"1h+4h";botDcaATR.value=c.dca_atr_multiplier??1;botDcaConfirm.value=c.dca_confirmation_score??2;botDcaCooldown.value=c.dca_cooldown_seconds??300;botDcaFallback.checked=c.dca_fixed_fallback!==false;botDcaReference.value=c.dca_reference_mode||"original";botDcaSmart.value=String(c.dca_smart_catchup!==false);botScalpFullExit.checked=!!c.scalp_full_exit;botScalpTP.value=c.scalp_tp_pct??0.5;botScalpSL.value=c.scalp_sl_pct??1;botDcaMinPct.value=c.dca_range_min_pct??0;botDcaMaxPct.value=c.dca_range_max_pct??0;botAdvanced.value=String(!!c.advanced_enabled);botAdvancedFields.style.display=c.advanced_enabled?'block':'none';botAdvSL.value=c.advanced_sl_pct??0;botAdvTP1.value=c.advanced_tp1_pct??0;botAdvTP2.value=c.advanced_tp2_pct??0;botAdvOffset.value=c.entry_offset_pct??c.advanced_limit_offset_pct??0;document.getElementById('botEntryMode').value=c.entry_mode||((Number(c.advanced_limit_offset_pct||0)>0)?'offset_limit':'market');botAdvActivation.value=c.advanced_profit_activation_pct??0.8;botAdvCallback.value=c.advanced_profit_callback_pct??0.3;botAdvProfitLock.checked=c.advanced_profit_lock!==false;botSmartTrailMode.value=c.smart_trailing_mode||"off";botSmartTrailActivation.value=c.smart_trailing_activation_pct??0.8;botSmartTrailATR.value=c.smart_trailing_atr_multiplier??2;botSmartTrailTF.value=c.smart_trailing_timeframe||"15m";botOpposite.checked=c.exit_on_opposite!==false;botHedgeOpposite.checked=!!c.hedge_opposite_enabled;botState.textContent=c.enabled?'ON':'OFF';botState.style.color=c.enabled?'#53d5aa':'';}catch(e){}}
document.addEventListener('change',e=>{if(e.target.matches('input[name="botStyleChoice"]'))botStyle.value=e.target.value;});
document.getElementById('botAdvanced').addEventListener('change',()=>{botAdvancedFields.style.display=botAdvanced.value==='true'?'block':'none';});
async function saveBotSettings(){
 if(window._savingBotSettings)return;
 window._savingBotSettings=true;
 const saveBtn=document.querySelector('#botPanel .bot-footer .btn');
 const oldLabel=saveBtn?.textContent||'Save bot settings';
 if(saveBtn){saveBtn.disabled=true;saveBtn.textContent='SavingΓÇª';}
 const p={advanced_enabled:botAdvanced.value==='true',advanced_sl_pct:+botAdvSL.value,advanced_tp1_pct:+botAdvTP1.value,advanced_tp2_pct:+botAdvTP2.value,entry_mode:document.getElementById('botEntryMode').value,entry_offset_pct:+botAdvOffset.value,advanced_limit_offset_pct:+botAdvOffset.value,advanced_profit_lock:botAdvProfitLock.checked,advanced_profit_activation_pct:+botAdvActivation.value,advanced_profit_callback_pct:+botAdvCallback.value,smart_trailing_mode:botSmartTrailMode.value,smart_trailing_activation_pct:+botSmartTrailActivation.value,smart_trailing_atr_multiplier:+botSmartTrailATR.value,smart_trailing_timeframe:botSmartTrailTF.value,enabled:botEnabled.value==='true',min_score:+botScore.value,min_quality:botQuality.value,trade_style:botStyle.value,direction:botDirection.value,mover_universe:document.getElementById('botMoverUniverse').value,amount_usd:+botAmount.value,max_open:+botMaxOpen.value,trailing_pct:+botTrail.value,schedule_enabled:document.getElementById('botScheduleEnabled').value==='true',schedule_start:document.getElementById('botScheduleStart').value,schedule_end:document.getElementById('botScheduleEnd').value,min_rr:+botMinRR.value,cooldown_minutes:+botCooldown.value,max_symbol_trades_day:+botMaxSymbolDay.value,max_daily_loss_pct:+botDailyLoss.value,symbols:botSymbols.value,dca_enabled:botDcaEnabled.value==='true',dca_gap_pct:+botDcaGap.value,dca_max_orders:+botDcaMax.value,dca_multiplier:+botDcaMultiplier.value,dca_mode:botDcaMode.value,dca_zone_timeframe:botDcaZoneTF.value,dca_atr_multiplier:+botDcaATR.value,dca_confirmation_score:+botDcaConfirm.value,dca_fixed_fallback:botDcaFallback.checked,dca_cooldown_seconds:+botDcaCooldown.value,dca_reference_mode:botDcaReference.value,dca_smart_catchup:botDcaSmart.value==="true",scalp_full_exit:botScalpFullExit.checked,scalp_tp_pct:botScalpTP.value===''?0.5:Number(botScalpTP.value),scalp_sl_pct:botScalpSL.value===''?1:Number(botScalpSL.value),dca_range_min_pct:+botDcaMinPct.value||0,dca_range_max_pct:+botDcaMaxPct.value||0,exit_on_opposite:botOpposite.checked,hedge_opposite_enabled:botHedgeOpposite.checked};
 try{
  const r=await fetch('/api/auto-trade',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(p)});
  const d=await r.json();
  if(!r.ok||!d.ok){toast(d.error||'Bot settings failed');return;}
  botState.textContent=d.config.enabled?'ON':'OFF';botState.style.color=d.config.enabled?'#53d5aa':'';
  updateBotExecutionInfo(d);
  const route=d.execution_mode==='EXCHANGE'?((d.enabled_exchanges||[]).join(', ').toUpperCase()+' '+String(d.mode||'demo').toUpperCase()):'paper only ┬╖ no exchange enabled';
  toast(d.config.enabled?'Auto Trade saved ┬╖ '+route:'Auto Trade settings saved');
 }catch(e){toast('Could not save Auto Trade settings: '+(e.message||'network error'),5000);}
 finally{window._savingBotSettings=false;if(saveBtn){saveBtn.disabled=false;saveBtn.textContent=oldLabel;}}
}
if('Notification'in window && Notification.permission==='default') Notification.requestPermission();

function speak(text){if(!voiceOn||!('speechSynthesis'in window))return;try{speechSynthesis.cancel();const u=new SpeechSynthesisUtterance(text);u.rate=1;u.lang='en-US';speechSynthesis.speak(u);}catch(e){}}
function beep(n=2){if(!soundOn)return;try{const c=new(window.AudioContext||window.webkitAudioContext);for(let i=0;i<n;i++)setTimeout(()=>{const o=c.createOscillator(),g=c.createGain();o.connect(g);g.connect(c.destination);o.type='sine';o.frequency.value=i%2?640:880;g.gain.value=.12;o.start();g.gain.exponentialRampToValueAtTime(.001,c.currentTime+.2);o.stop(c.currentTime+.2);},i*220);}catch(e){}}
function toast(m,ms=2800){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';setTimeout(()=>t.style.display='none',ms);}
function toggleSound(){soundOn=!soundOn;voiceOn=soundOn;soundBtn.textContent=soundOn?'Voice ON':'Voice OFF';if(soundOn)speak('Voice on');}
async function toggleAuto(){autoScan=!autoScan;await fetch('/api/auto-scan?enabled='+(autoScan?'true':'false'),{method:'POST'});autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';toast(autoScan?'Auto-scan started':'Auto-scan stopped');if(autoScan)runScan();}
function showTab(n){['signals','trades','movers','stocks','account','exchanges'].forEach(x=>{const el=document.getElementById('tab-'+x);if(el)el.style.display=x===n?'block':'none';});document.querySelectorAll('.tabs button').forEach(b=>b.classList.toggle('on',b.dataset.t===n));if(n==='trades')loadTrades();if(n==='movers'){loadMovers();}if(n==='stocks'){loadStockStatus();}if(n==='account')loadAccount();if(n==='exchanges'){loadExchanges();loadSocialPublishingSettings();}}
async function loadStockStatus(){
  const el=document.getElementById('stockProviderStatus');
  if(!el)return;
  try{
    const response=await fetch('/api/stocks/status');
    const data=await response.json();
    el.textContent=data.configured ? `Alpaca ${String(data.feed||'IEX').toUpperCase()} configured ? ${data.note||'US equity data ready'}` : (data.note||'Alpaca API credentials are not configured. Add ALPACA_API_KEY and ALPACA_SECRET_KEY to .env.');
  }catch(error){el.textContent='Stock data status unavailable: '+error.message;}
}
async function runStockScan(){
  const button=document.getElementById('stockScanBtn'), status=document.getElementById('stockStatus'), results=document.getElementById('stockResults');
  const style=document.getElementById('stockStyle')?.value||'day';
  if(!button||!status||!results)return;
  button.disabled=true; status.textContent='Scanning liquid US equities?'; results.innerHTML='';
  const esc=value=>String(value??'').replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
  const price=value=>{const n=Number(value);return Number.isFinite(n)?n.toLocaleString(undefined,{maximumFractionDigits:4}):'?';};
  try{
    const response=await fetch(`/api/stocks/opportunities?limit=20&style=${encodeURIComponent(style)}`), data=await response.json();
    if(!response.ok)throw new Error(data.detail||data.error||'US stock scan failed');
    const rows=Array.isArray(data.opportunities)?data.opportunities:[];
    status.textContent=`${data.scanned||0}/${data.universe_size||0} stocks scanned ? ${rows.length} qualified ? ${data.cached?'cached':'live'}${data.stale?' ? stale cache':''}`;
    document.getElementById('stockProviderStatus').textContent=`${data.provider||'Alpaca'} ${data.feed||''} ? ${data.warning||data.data_note||'Research only; no execution.'}`;
    results.innerHTML=rows.length?rows.map(item=>`<div class="card" style="margin:8px 0;padding:12px"><div style="display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap"><b>${esc(item.symbol)}</b><span>${esc(item.side||item.direction||'')} ? Score ${esc(item.score??'?')} ? RR ${esc(item.rr??'?')}</span></div><div class="muted" style="margin-top:6px">Entry ${price(item.entry)} ? SL ${price(item.stop_loss)} ? TP1 ${price(item.tp1)} ? TP2 ${price(item.tp2)}</div><div class="muted" style="margin-top:4px">${esc(item.setup||item.summary||item.trade_style||'Qualified setup')}</div></div>`).join(''):'<div class="muted">No setup passed the configured quality filters in this scan.</div>';
  }catch(error){status.textContent='Scan failed: '+error.message;}
  finally{button.disabled=false;}
}
async function loadExchanges(force=false){
  if(!force&&(window._exchangeLoading||(window._exchangeLoadedAt&&Date.now()-window._exchangeLoadedAt<15000)))return;
  const grid=document.getElementById('exchangeGrid');if(!grid)return;
  window._exchangeLoading=true;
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
      const bal=x.balance?'<div class="exchange-balance"><div><em>Total USDT</em><b>'+fmt(x.balance.total)+'</b></div><div><em>Available</em><b>'+fmt(x.balance.free)+'</b></div><div><em>Used</em><b>'+fmt(x.balance.used)+'</b></div><small class="hint" style="grid-column:1/-1">Exchange-reported balance ┬╖ Trading fees already reflected by the exchange</small></div>':'';
      const positions=(x.positions||[]).map(p=>{
        const side=String(p.side||'').toUpperCase(),long=side==='LONG';
        const rawPnl=Number(p.unrealized_pnl),pnl=Number.isFinite(rawPnl)?rawPnl:0;
        const pnlColor=pnl>0?'#16c784':pnl<0?'#f6465d':'var(--muted)';
        const value=p.position_value_usdt!=null?'$'+fmt(p.position_value_usdt)+' USDT':'ΓÇö';
        const pnlLabel=(pnl>0?'+':'')+fmt(pnl)+' USDT';
        return '<div class="exchange-position"><div class="exchange-position-top"><div class="exchange-position-identity"><b>'+exchangeEscape(p.symbol)+'</b><small>Perpetual</small></div><span class="exchange-side-pill '+(long?'long':'short')+'">'+(long?'LONG':'SHORT')+'</span></div><div class="exchange-position-value"><em>Position Value</em><b>'+value+'</b></div><div class="exchange-position-metrics"><span><em>Entry</em><b>'+(p.entry_price!=null?fmt(p.entry_price):'ΓÇö')+'</b></span><span><em>Mark Price</em><b>'+(p.mark_price!=null?fmt(p.mark_price):'ΓÇö')+'</b></span><span><em>Qty</em><b>'+fmt(p.contracts)+'</b></span><span><em>Leverage</em><b>'+(p.leverage!=null?fmt(p.leverage)+'x':'ΓÇö')+'</b></span><span><em>Margin</em><b>'+(p.initial_margin!=null?fmt(p.initial_margin)+' USDT':'ΓÇö')+'</b></span><span><em>Margin Mode</em><b>'+(p.margin_mode||'ΓÇö')+'</b></span><span><em>Liq. Price</em><b>'+(p.liquidation_price!=null?fmt(p.liquidation_price):'ΓÇö')+'</b></span><span><em>Exchange SL</em><b>'+(p.stop_loss!=null?fmt(p.stop_loss):'ΓÇö')+'</b></span><span><em>Exchange TP</em><b>'+(p.take_profit!=null?fmt(p.take_profit):'ΓÇö')+'</b></span></div><div class="exchange-position-pnl"><span><em>Unrealized PnL</em><b style="color:'+pnlColor+'">'+pnlLabel+'</b></span><small style="color:'+pnlColor+'">'+(pnl>0?'PROFIT':pnl<0?'LOSS':'BREAKEVEN')+'</small></div></div>';
      }).join('')||(x.positions_error?'<div class="hint">Unavailable: '+exchangeEscape(x.positions_error)+'</div>':'<div class="hint">No open positions reported</div>');
      const orderTime=o=>o.datetime||(o.timestamp?new Date(Number(o.timestamp)).toLocaleString():'ΓÇö');
      const orderPrice=o=>o.average!=null?Number(o.average):(o.price!=null?Number(o.price):(o.trigger_price!=null?Number(o.trigger_price):0));
      const orders=(x.open_orders||[]).map(o=>{
        const amount=Number(o.amount)||0,filled=Number(o.filled)||0,remaining=Number(o.remaining!=null?o.remaining:Math.max(0,amount-filled));
        const price=orderPrice(o),value=Number(o.cost)||amount*price,remainingValue=remaining*price;
        return '<article class="exchange-order-card"><div class="exchange-order-head"><div class="exchange-order-identity"><b>'+exchangeEscape(o.symbol)+'</b><span class="exchange-order-type">'+exchangeEscape(o.side)+' ┬╖ '+exchangeEscape(o.type)+'</span></div><span class="exchange-order-status open">'+exchangeEscape(o.status||'OPEN')+'</span></div><div class="exchange-order-grid"><span><em>Limit / Trigger Price</em><b>'+(price>0?fmt(price):'Market')+'</b></span><span><em>Order Value</em><b>'+fmt(value)+' USDT</b></span><span><em>Quantity</em><b>'+fmt(amount)+'</b></span><span><em>Filled</em><b>'+fmt(filled)+' ('+(amount>0?(filled/amount*100).toFixed(1):'0.0')+'%)</b></span><span><em>Remaining</em><b>'+fmt(remaining)+(remainingValue>0?' ┬╖ '+fmt(remainingValue)+' USDT':'')+'</b></span><span><em>Reduce Only</em><b>'+(o.reduce_only?'Yes':'No')+'</b></span></div><div class="exchange-order-foot"><span>'+(o.order_id?'Order ID: '+exchangeEscape(o.order_id):'')+'</span><span>'+orderTime(o)+'</span></div></article>';
      }).join('')||(x.orders_error?'<div class="hint">Unavailable: '+exchangeEscape(x.orders_error)+'</div>':'<div class="hint">No open orders reported</div>');
      const history=(x.recent_orders||[]).slice(0,10).map(o=>{
        const filled=Number(o.filled)||0,amount=Number(o.amount)||0,avg=Number(o.average)||0,price=Number(o.price)||0,value=Number(o.cost)||filled*(avg||price);
        const pnl=o.realized_pnl==null?null:Number(o.realized_pnl);
        return '<article class="exchange-order-card"><div class="exchange-order-head"><div class="exchange-order-identity"><b>'+exchangeEscape(o.symbol)+'</b><span class="exchange-order-type">'+exchangeEscape(o.side)+' ┬╖ '+exchangeEscape(o.type)+'</span></div><span class="exchange-order-status">'+exchangeEscape(o.status||'ΓÇö')+'</span></div><div class="exchange-order-grid"><span><em>Order Price</em><b>'+(price?fmt(price):'Market')+'</b></span><span><em>Average Fill</em><b>'+(avg?fmt(avg):'ΓÇö')+'</b></span><span><em>Filled Value</em><b>'+fmt(value)+' USDT</b></span><span><em>Filled Quantity</em><b>'+fmt(filled)+' / '+fmt(amount)+'</b></span><span><em>Fee</em><b>'+(o.fee_cost!=null?fmt(o.fee_cost)+' USDT':'ΓÇö')+'</b></span><span><em>Realized PnL</em><b class="'+(pnl==null?'':pnl>=0?'positive':'negative')+'">'+(pnl==null?'ΓÇö':(pnl>=0?'+':'')+fmt(pnl)+' USDT')+'</b></span></div><div class="exchange-order-foot"><span>'+(o.order_id?'Order ID: '+exchangeEscape(o.order_id):'')+(o.reduce_only?' ┬╖ Reduce Only':'')+'</span><span>'+orderTime(o)+'</span></div></article>';
      }).join('')||(x.recent_orders_error?'<div class="hint">History unavailable: '+exchangeEscape(x.recent_orders_error)+'</div>':'<div class="hint">No recent orders returned</div>');
      const closeHistory=(x.recent_closes||[]).slice(0,10).map(o=>{
        const filled=Number(o.filled)||0,avg=Number(o.average)||0,value=Number(o.cost)||filled*avg,pnl=o.realized_pnl==null?null:Number(o.realized_pnl);
        return '<article class="exchange-order-card"><div class="exchange-order-head"><div class="exchange-order-identity"><b>'+exchangeEscape(o.symbol)+'</b><span class="exchange-order-type">'+exchangeEscape(o.side)+' ┬╖ CLOSE</span></div><span class="exchange-order-status closed">'+exchangeEscape(o.status||'CLOSED')+'</span></div><div class="exchange-order-grid"><span><em>Close Average</em><b>'+(avg?fmt(avg):'ΓÇö')+'</b></span><span><em>Closed Value</em><b>'+fmt(value)+' USDT</b></span><span><em>Closed Quantity</em><b>'+fmt(filled)+'</b></span><span><em>Fee</em><b>'+(o.fee_cost!=null?fmt(o.fee_cost)+' USDT':'ΓÇö')+'</b></span><span><em>Realized PnL</em><b class="'+(pnl==null?'':pnl>=0?'positive':'negative')+'">'+(pnl==null?'ΓÇö':(pnl>=0?'+':'')+fmt(pnl)+' USDT')+'</b></span><span><em>Order Status</em><b>'+exchangeEscape(o.status||'CLOSED')+'</b></span></div><div class="exchange-order-foot"><span>'+(o.order_id?'Order ID: '+exchangeEscape(o.order_id):'')+'</span><span>'+orderTime(o)+'</span></div></article>';
      }).join('')||(x.recent_closes_error?'<div class="hint">Close history unavailable: '+exchangeEscape(x.recent_closes_error)+'</div>':'<div class="hint">No closed reduce orders returned</div>');
      const blockedRows=(x.agreement_blocked_symbols||[]).map(item=>'<div class="exchange-blocked-row"><span><b>'+exchangeEscape(item.symbol)+'</b><small>Trading Terms required ┬╖ new entries paused</small></span><button class="btn dim" onclick="clearAgreementBlock(\''+id+'\',\''+exchangeEscape(item.symbol)+'\')">Clear block</button></div>').join('');
      const blockedPanel=blockedRows?'<details class="exchange-data exchange-fold exchange-block-fold" data-fold-key="'+id+':agreement"><summary><span>Symbol agreement blocks</span><b>('+x.agreement_blocked_symbols.length+')</b><i>Γîä</i></summary><div class="exchange-fold-body">'+blockedRows+'</div></details>':'';
      const active=x.enabled?'<span style="color:#4ade80;font-weight:800">ON</span>':'<span style="color:var(--muted)">OFF</span>';
      const fold=(section,title,count,content)=>'<details class="exchange-data exchange-fold" data-fold-key="'+id+':'+section+'"'+exchangeFoldOpen(id,section)+'><summary><span>'+title+'</span><b>('+count+')</b><i>Γîä</i></summary><div class="exchange-fold-body">'+content+'</div></details>';
      const recent=history||'<div class="hint">No recent orders returned</div>';
      return '<div class="exchange-card"><div class="exchange-card-head"><h3>'+exchangeEscape(x.label||id)+'</h3><span class="exchange-status '+exchangeStatusClass(x.status)+'">'+exchangeStatusLabel(x.status)+'</span></div><div class="exchange-message">'+exchangeEscape(x.message||'')+'</div>'+blockedPanel+bal+fold('positions','Open Positions',(x.positions||[]).length,positions)+fold('orders','Open Orders',(x.open_orders||[]).length,orders)+fold('recent','Recent Orders',(x.recent_orders||[]).length,recent)+fold('closes','Recently Closed',(x.recent_closes||[]).length,closeHistory)+'<div class="exchange-toggle"><span>API connection</span>'+active+'</div><div class="exchange-actions"><button class="btn dim" onclick="testExchange(\''+id+'\')">Test API</button><button class="btn '+(x.enabled?'bad':'good')+'" onclick="toggleExchange(\''+id+'\','+(!x.enabled)+')">'+(x.enabled?'Turn OFF':'Turn ON')+'</button></div><div class="hint" style="margin-top:8px">Products: '+exchangeEscape((x.products||[]).join(' ┬╖ '))+'</div></div>';
    }).join('')||'<div class="empty">No exchanges available</div>';
    grid.querySelectorAll('details[data-fold-key]').forEach(details=>details.addEventListener('toggle',()=>{try{localStorage.setItem('daily-signal-exchange-fold:'+details.dataset.foldKey,details.open?'1':'0');}catch(e){}}));
    const stamp=document.getElementById('exchangeUpdated');if(stamp)stamp.textContent='Updated '+new Date().toLocaleTimeString();window._exchangeLoadedAt=Date.now();window._exchangeLoading=false;
  }catch(e){window._exchangeLoading=false;grid.innerHTML='<div class="empty">Exchange status error: '+exchangeEscape(e.message)+'</div>';}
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
  try{const r=await fetch('/api/exchanges/'+id+'/test',{method:'POST'}),d=await r.json();toast(id.toUpperCase()+': '+(d.status||d.error||'Test complete')+(d.message?' ΓÇö '+d.message:''));loadExchanges(true);}catch(e){toast('API test failed: '+e.message);}
}
function fmt(n){return Number(n).toLocaleString(undefined,{maximumFractionDigits:2});}
function fmtPrice(n,precision){const v=Number(n);if(!Number.isFinite(v))return 'ΓÇö';const hasPrecision=precision!=null&&Number.isInteger(Number(precision));const p=hasPrecision?Math.max(0,Math.min(Number(precision),12)):8;const raw=v.toFixed(p);return hasPrecision?raw:(p===0?raw:raw.replace(/0+$/,'').replace(/\.$/,''));}
function fmtSymbolPrice(symbol,n,precision){return fmtPrice(n,precision);}
function fmtQty(n,step){const v=Number(n);if(!Number.isFinite(v))return "ΓÇö";const size=Number(step);if(size>0){const raw=String(size).toLowerCase(),p=raw.includes("e-")?Number(raw.split("e-")[1]):(raw.split(".")[1]||"").length;return v.toFixed(Math.max(0,Math.min(12,p)));}return v.toLocaleString("en-US",{useGrouping:false,maximumFractionDigits:8});}
function fundingInlineHTML(f){
 if(!f||!f.sign)return '';
 const sign=f.sign,signColor=sign==='+'?'var(--gn)':sign==='-'?'var(--rd)':'var(--mut)';
 const seconds=Number(f.countdown_seconds),countdown=Number.isFinite(seconds)?String(Math.floor(seconds/3600)).padStart(2,'0')+':'+String(Math.floor((seconds%3600)/60)).padStart(2,'0'):'--:--';
 const previous=(f.previous_signs||[]).slice(0,3).map(v=>'<b style="color:'+(v==='+'?'var(--gn)':v==='-'?'var(--rd)':'var(--mut)')+'">'+(v==='-'?'ΓêÆ':v||'ΓÇö')+'</b>').join(' ');
 return ' ┬╖ F <b style="color:'+signColor+'">'+(sign==='-'?'ΓêÆ':sign)+'</b> '+countdown+' ┬╖ Prev: '+(previous||'ΓÇö');
}
function trendBadge(value){
 const v=String(value||'N/A').toUpperCase(),map={UP:['Γåæ UP','var(--gn)'],DOWN:['Γåô DOWN','var(--rd)'],SIDE:['ΓåÆ SIDE','var(--gd)']};
 const item=map[v]||['ΓÇö N/A','var(--mut)'];
 return '<b style="color:'+item[1]+'">'+item[0]+'</b>';
}
function tradeFeeSummary(t){
 const rows=Object.values(t.exchange_executions||{});
 const exchangeFees=rows.reduce((sum,row)=>sum+(Number(row.trading_fees)||0),0);
 const hasConfirmedExchangeFees=rows.some(row=>row.trading_fees!=null);
 const raw=hasConfirmedExchangeFees?exchangeFees:(t.trading_fees_usdt!=null?Number(t.trading_fees_usdt):exchangeFees);
 const fee=Number.isFinite(raw)?Math.max(0,raw):0;
 const historyNotional=Array.isArray(t.dca_history)?t.dca_history.reduce((sum,row)=>sum+(Number(row.notional)||0),0):0;
 const notional=historyNotional>0?historyNotional:(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
 return {fee,pct:notional>0?fee/notional*100:0};
}
function tradeIndicatorHTML(t){
 const snap=t.closed_indicator_snapshot||t, trends=snap.timeframe_trends||t.timeframe_trends||{};
 const adx=Number(snap.signal_adx??t.signal_adx),diPlus=Number(snap.signal_di_plus??t.signal_di_plus),diMinus=Number(snap.signal_di_minus??t.signal_di_minus),rsi=Number(snap.signal_rsi??t.signal_rsi),atr=Number(snap.signal_atr??t.signal_atr),vwap=Number(snap.signal_vwap??t.signal_vwap);
 const direction=v=>({UP:"Γåæ",DOWN:"Γåô",FLAT:"ΓåÆ"})[String(v||"FLAT").toUpperCase()]||"ΓåÆ";
 const directionColor=v=>String(v||"FLAT").toUpperCase()==="UP"?"var(--gn)":String(v||"FLAT").toUpperCase()==="DOWN"?"var(--rd)":"var(--gd)";
 const adxDir=snap.signal_adx_direction||t.signal_adx_direction||"FLAT",rsiDir=snap.signal_rsi_direction||t.signal_rsi_direction||"FLAT";
 const adxColor=Number.isFinite(adx)?(adx>=25?'var(--gn)':adx>=20?'var(--gd)':'var(--rd)'):'var(--mut)';
 const rsiColor=Number.isFinite(rsi)?((rsi>=70||rsi<=30)?'var(--rd)':((rsi>=45&&rsi<=55)?'var(--gd)':'var(--gn)')):'var(--mut)';
 const entryTf=t.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(t.trade_style||'day').toLowerCase()]||'15m');

  const funding=snap.funding_snapshot||(t.market_structure&&t.market_structure.order_flow&&t.market_structure.order_flow.funding)||null;
  const marketPrice=Number(t.status==='CLOSED'?(t.close_price||t.current_price):(t.current_price||t.market_price));
  const vwapPct=Number.isFinite(vwap)&&vwap>0&&marketPrice>0?(marketPrice-vwap)/vwap*100:null;
  const vwapNeutral=vwapPct!==null&&Math.abs(vwapPct)<=0.05;
  const vwapColor=vwapPct===null?'var(--mut)':vwapNeutral?'var(--gd)':vwapPct>0?'var(--gn)':'var(--rd)';
  const vwapHTML=Number.isFinite(vwap)&&vwap>0?' ┬╖ <span>VWAP <b style="color:'+vwapColor+'">'+fmtSymbolPrice(t.symbol,vwap,t.price_precision)+'</b> <b style="color:'+vwapColor+'">'+(vwapNeutral?'ΓåÆ':vwapPct>0?'Γåæ':'Γåô')+' '+(vwapPct>0?'+':'')+vwapPct.toFixed(2)+'%</b></span>':'';
  const summary='<div class="sub"><b>Entry '+String(entryTf).toUpperCase()+'</b> ┬╖ ADX(14) <b style="color:'+adxColor+'">'+(Number.isFinite(adx)?adx.toFixed(1):'ΓÇö')+'</b> <b title="ADX slope" style="color:'+directionColor(adxDir)+'">'+direction(adxDir)+'</b> ┬╖ +DI <b style="color:var(--gn)">'+(Number.isFinite(diPlus)?diPlus.toFixed(1):'ΓÇö')+'</b> ┬╖ -DI <b style="color:var(--rd)">'+(Number.isFinite(diMinus)?diMinus.toFixed(1):'ΓÇö')+'</b> ┬╖ RSI(14) <b style="color:'+rsiColor+'">'+(Number.isFinite(rsi)?rsi.toFixed(1):'ΓÇö')+'</b> <b title="RSI slope" style="color:'+directionColor(rsiDir)+'">'+direction(rsiDir)+'</b> ┬╖ ATR(14) <b style="color:#fff">'+(Number.isFinite(atr)?fmtSymbolPrice(t.symbol,atr,t.price_precision):'ΓÇö')+'</b> <b style="color:#fff">'+(Number.isFinite(atr)&&marketPrice>0?(atr/marketPrice*100).toFixed(2)+'%':'ΓÇö')+'</b>'+fundingInlineHTML(funding)+vwapHTML+'</div>';
 return summary+timeframeHTML({timeframe_trends:trends,bias_1d:snap.bias_1d||t.bias_1d,bias_4h:snap.bias_4h||t.bias_4h,entry_timeframe:entryTf});
}

function dcaReferenceHTML(t){
  const history=Array.isArray(t.dca_history)?t.dca_history:[];
  if(!t.advanced_dca_enabled&&!Number(t.dca_count||0))return '';
  const first=Number(t.original_entry||t.dca_reference_entry||(history[0]&&history[0].price)||0);
  const average=Number(t.entry||0);
  const previous=Number(t.dca_count||0)>0?Number(t.previous_dca_fill||(history[history.length-1]&&history[history.length-1].price)||0):0;
  const mode=String(t.dca_mode||'traditional').toLowerCase()==='hybrid'?'Smart Hybrid':'Traditional';
  return '<div class="vals dca-reference-values"><div><em>First Entry</em><strong>'+fmtSymbolPrice(t.symbol,first,t.price_precision)+'</strong></div><div><em>Avg Entry</em><strong>'+fmtSymbolPrice(t.symbol,average,t.price_precision)+'</strong></div><div><em>Prev. DCA</em><strong>'+(previous>0?fmtSymbolPrice(t.symbol,previous,t.price_precision):'ΓÇö')+'</strong></div><div><em>DCA Type</em><strong>'+mode+'</strong></div></div>';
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
 const price=v=>v==null||!Number.isFinite(Number(v))||Number(v)===0?'ΓÇö':fmtSymbolPrice(t.symbol,v,t.price_precision);
 const items=entries.map(([name,x])=>{
  const entry=x.actual_entry_price||x.average_price||t.entry;
  const sl=x.actual_stop_loss;
  const slOK=!!(x.protection_verified&&Number(sl)>0);
  const trail=x.native_trailing?'SET Γ£ô':(x.native_trailing_error?'FAILED':'NOT SET');
  const trailColor=x.native_trailing?'var(--gn)':(x.native_trailing_error?'var(--rd)':'var(--gd)');
  return '<div class="exchange-protection-venue"><b>'+name.toUpperCase()+' ┬╖ '+String(x.status||'UNKNOWN')+'</b><div class="exchange-protection-grid">'+
   '<span><small>Entry</small><strong>'+price(entry)+'</strong></span>'+
   '<span><small>Stop Loss '+(slOK?'Γ£ô':'┬╖')+'</small><strong class="'+(slOK?'ok':'warn')+'">'+price(sl||t.stop_loss)+'</strong></span>'+
   '<span><small>TP1 ┬╖ VPS</small><strong class="warn">'+price(t.tp1)+' ┬╖ APP</strong></span>'+
   '<span><small>TP2 ┬╖ VPS</small><strong class="warn">'+price(t.tp2)+' ┬╖ APP</strong></span>'+
   '<span><small>Trailing Stop</small><strong style="color:'+trailColor+'">'+trail+'</strong></span>'+
   '<span><small>Leverage</small><strong>'+(x.actual_leverage||x.leverage||'ΓÇö')+'x '+(x.leverage_verified?'Γ£ô':'')+'</strong></span>'+
   '<span><small>Value USDT</small><strong>'+fmt(x.actual_notional||x.filled_notional||0)+'</strong></span>'+
   '<span><small>Liq Price</small><strong>'+price(x.actual_liquidation_price)+'</strong></span>'+
   '<span><small>uPNL</small><strong class="'+(Number(x.actual_unrealized_pnl)>=0?'ok':'warn')+'">'+(x.actual_unrealized_pnl==null?'ΓÇö':fmt(x.actual_unrealized_pnl)+' USDT')+'</strong></span>'+
   '</div>'+
   (x.reason?'<div class="exchange-execution-note">'+String(x.reason).slice(0,180)+'</div>':'')+
   (x.dca_protection_error?'<div class="exchange-execution-note" style="color:var(--rd)">DCA Stop Loss update needs attention: '+String(x.dca_protection_error).slice(0,180)+'</div>':'')+
   (x.dca_trailing_error?'<div class="exchange-execution-note" style="color:var(--rd)">DCA trailing update needs attention: '+String(x.dca_trailing_error).slice(0,180)+'</div>':'')+'</div>';
 }).join('');
 const stale=entries.some(([name,x])=>x.stale_protection_order_ids&&x.stale_protection_order_ids.length);
 return '<section class="exchange-execution-card"><div class="exchange-execution-head"><span class="exchange-execution-mark">Γåù</span><div><b>'+String(t.exchange_mode||'').toUpperCase()+' ┬╖ Exchange-linked position</b></div><span class="exchange-execution-live">LINKED</span></div>'+items+(stale&&t.status==='CLOSED'?'<button class="btn dim" style="margin-top:8px" onclick="reconcileProtection(\''+t.id+'\')">Reconcile Protection Orders</button>':'')+'</section>';
}

function durationShort(start,end,seconds){let s=Number.isFinite(Number(seconds))&&seconds!=null?Math.max(0,Math.floor(Number(seconds))):null;if(s===null){const a=Date.parse(start||''),b=Date.parse(end||'');if(!Number.isFinite(a)||!Number.isFinite(b)||b<a)return 'ΓÇö';s=Math.floor((b-a)/1000);}const d=Math.floor(s/86400);s%=86400;const h=Math.floor(s/3600);s%=3600;const m=Math.floor(s/60);s%=60;return [[d,'D'],[h,'H'],[m,'M'],[s,'S']].filter(x=>x[0]>0).map(x=>x[0]+x[1]).join(' ')||'0S';}
function marketStructureHTML(m,p){
 if(!m)return '';
 const pressure=m.market_pressure||{},tfs=pressure.timeframes||{},multi=pressure.multi_exchange||{};
 const localLiq=(m.liquidations||{}).timeframes||{},ml=multi.marketlight||{},remoteLiq=ml.liquidations||{};
  const oiUsd=multi.open_interest_usd??ml.open_interest_usd??m.open_interest_usd;
  const oi1h=multi.oi_change_1h_pct??m.oi_change_1h_pct??m.oi_change_pct,oi4h=multi.oi_change_4h_pct??m.oi_change_4h_pct,oi24h=multi.oi_change_24h_pct??m.oi_change_24h_pct??ml.oi_change_24h_pct;
  const oiVenueCount=Number(multi.oi_venue_count??m.oi_coverage??0);
 const labels=['5m','15m','1h','4h','1d'];
 const fmt=(v,d=1)=>v==null||!Number.isFinite(Number(v))?'ΓÇö':Number(v).toFixed(d);
 const compact=v=>{if(v==null||!Number.isFinite(Number(v)))return 'ΓÇö';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(1)+'B':a>=1e6?(n/1e6).toFixed(1)+'M':a>=1e3?(n/1e3).toFixed(1)+'K':n.toFixed(0);};
 const cell=tf=>{const x=tfs[tf]||{},buy=Number(x.buy_usdt),sell=Number(x.sell_usdt),long=x.long_pct,short=x.short_pct;const bc=Number.isFinite(buy)&&Number.isFinite(sell)?(buy>=sell?'var(--gn)':'var(--rd)'):'var(--text)',sc=Number.isFinite(buy)&&Number.isFinite(sell)?(sell>=buy?'var(--rd)':'var(--gn)'):'var(--text)';const flow=(v,pct)=>v==null||!Number.isFinite(Number(v))?'ΓÇö':compact(v)+(pct!=null?' '+fmt(pct)+'%':'');return '<tr><td title="'+(tf==='1d'?'UTC daily candle; resets at 06:00 Bangladesh':'')+'" style="font-weight:800;text-align:left;padding:2px 1px">'+(tf==='1d'?'1D':tf)+'</td><td style="text-align:left;color:var(--gn);font-weight:800;padding:2px 0">'+(long==null?'ΓÇö':fmt(long)+'%')+'</td><td style="text-align:left;color:var(--rd);font-weight:800;padding:2px 0">'+(short==null?'ΓÇö':fmt(short)+'%')+'</td><td style="padding:2px 0;white-space:nowrap;font-size:9px"><div style="display:grid;grid-template-columns:1fr auto 1fr;text-align:center;gap:2px"><span style="color:'+bc+';font-weight:700">'+flow(x.buy_usdt,x.buy_pct)+'</span><span style="opacity:.5">/</span><span style="color:'+sc+';font-weight:700">'+flow(x.sell_usdt,x.sell_pct)+'</span></div></td><td style="text-align:right;font-weight:800;color:'+bc+';padding:2px 1px">'+compact(x.total_volume_usdt)+'</td></tr>';};
 const hasRows=labels.some(tf=>tfs[tf]&&Object.values(tfs[tf]).some(v=>v!=null));
   const liqRow=tf=>{const remote=remoteLiq[tf]||{},local=localLiq[tf]||{},hasRemote=remote.long_usdt!=null||remote.short_usdt!=null,localReady=!!(m.liquidations&&m.liquidations.collected_since),hasLocal=localReady&&(local.long_usdt!=null||local.short_usdt!=null),chosen=hasLocal?local:(hasRemote?remote:null);const values=chosen?("<span style=\"white-space:nowrap\"><span style=\"color:var(--gn)\">L "+compact(chosen.long_usdt)+"</span> / <span style=\"color:var(--rd)\">S "+compact(chosen.short_usdt)+"</span></span>"):"<small style=\"opacity:.65\">No feed</small>";return "<span style=\"white-space:normal\"><b>"+tf.toUpperCase()+"</b> "+values+"</span>";};
 const box='margin-top:4px;padding:4px 4px;border:1px solid var(--bd,#263449);border-radius:7px;font-size:9px;line-height:1.25;min-width:0;width:100%;max-width:100%;box-sizing:border-box;overflow:hidden';
 const oiColor='var(--cyan)';
 const book=multi.book_imbalance_pct,bookColor=book==null?'var(--mut)':Number(book)>0?'var(--gn)':Number(book)<0?'var(--rd)':'var(--mut)';
  const cvd=(m.order_flow&&m.order_flow.cvd&&m.order_flow.cvd.values_usdt)||{};
  const cvdText=['5m','15m','1h','4h','24h'].map(tf=>{const v=cvd[tf];if(v==null)return tf.toUpperCase()+' ΓÇö';const n=Number(v),color=n>0?'var(--gn)':n<0?'var(--rd)':'var(--mut)';return tf.toUpperCase()+' <b style="color:'+color+'">'+(n>0?'+':n<0?'ΓêÆ':'')+compact(Math.abs(n))+'</b>';}).join(' ┬╖ ');
 return '<div class="market-pressure" style="'+box+'"><b style="font-size:10px;letter-spacing:.04em">MARKET STRUCTURE</b>'+
 '<div style="width:100%;min-width:0;overflow:hidden"><table style="width:100%;min-width:0;table-layout:fixed;border-collapse:collapse;margin-top:2px;font-size:10px"><colgroup><col style="width:9%"><col style="width:15%"><col style="width:16%"><col style="width:40%"><col style="width:20%"></colgroup><thead><tr style="color:var(--mut);white-space:nowrap"><th style="text-align:left;padding:2px 1px;white-space:nowrap">TF</th><th style="text-align:left;padding:2px 0;white-space:nowrap">LONG %</th><th style="text-align:left;padding:2px 0;white-space:nowrap">SHORT %</th><th style="padding:2px 0;white-space:nowrap"><div style="display:grid;grid-template-columns:1fr auto 1fr;text-align:center;gap:2px"><b style="color:var(--gn)">BUY</b><span></span><b style="color:var(--rd)">SELL</b></div></th><th style="text-align:right;padding:2px 1px;white-space:nowrap">VOL</th></tr></thead><tbody>'+labels.map(cell).join('')+'</tbody></table></div>'+

 '<div style="display:flex;align-items:center;gap:6px 12px;flex-wrap:wrap;margin-top:7px;padding-top:6px;border-top:1px solid var(--bd,#263449)"><b>LIQ</b>'+['1h','4h','1d'].map(liqRow).join('')+'</div>'+
  '<div style="display:flex;align-items:center;gap:5px 12px;flex-wrap:wrap;margin-top:6px;padding-top:5px;border-top:1px solid var(--bd,#263449);font-size:10px"><span>OI <b style="color:var(--text)">'+compact(oiUsd)+'</b></span><span>1H <b style="color:'+oiColor+'">'+(oi1h==null?'ΓÇö':(Number(oi1h)>0?'+':'')+fmt(oi1h)+'%')+'</b></span><span>4H <b style="color:'+oiColor+'">'+(oi4h==null?'ΓÇö':(Number(oi4h)>0?'+':'')+fmt(oi4h)+'%')+'</b></span><span>24H <b style="color:'+oiColor+'">'+(oi24h==null?'ΓÇö':(Number(oi24h)>0?'+':'')+fmt(oi24h)+'%')+'</b></span><span>Venues <b style="color:var(--text)">'+(oiVenueCount||'ΓÇö')+'</b></span><span>Book <b style="color:'+bookColor+'">'+(book==null?'ΓÇö':(Number(book)>0?'+':'')+fmt(book)+'%')+'</b></span><span style="overflow-wrap:anywhere">CVD '+cvdText+'</span></div>'+
 (hasRows?'':'<div style="opacity:.7;margin-top:4px">No market data yet</div>')+
 '</div>';
}
function timeframeHTML(s){
 const trends=s.timeframe_trends||{},items=['5m','15m','1h','4h','1d'].filter(tf=>trends[tf]).map(tf=>({label:tf.toUpperCase(),trend:trends[tf]}));
 const bias=v=>{const x=String(v||'').toLowerCase();return x==='bull'?'Bull':x==='bear'?'Bear':x?x[0].toUpperCase()+x.slice(1):'ΓÇö';};
 const cls=v=>String(v||'').toLowerCase()==='bull'?'up':String(v||'').toLowerCase()==='bear'?'dn':'side';
 const htf='<span class="tf-chip '+(String(s.bias_1d).toLowerCase()==='bear'?'dn':String(s.bias_1d).toLowerCase()==='bull'?'up':'side')+'">HTF '+bias(s.bias_1d)+'/'+bias(s.bias_4h)+'</span>';
 const entry=s.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h','hybrid':'15m'}[String((s.styles||[s.style||'day'])[0]).toLowerCase()]||'15m');
 return '<div class="tf-strip">'+(items.map(x=>'<span class="tf-chip '+(x.trend==='UP'?'up':x.trend==='DOWN'?'dn':'side')+'">'+x.label+' '+x.trend+'</span>').join('')||'<span class="tf-chip side">TF ΓÇö</span>')+htf+'</div>';
}
function marketSummaryHTML(t){
 const m=t.market_structure||t,price=(v)=>v==null?'ΓÇö':fmtSymbolPrice(t.symbol,v,t.price_precision);
 const pct=(v)=>'<span class="'+(Number(v)>=0?'up':'dn')+'">'+(v==null?'ΓÇö':(Number(v)>0?'+':'')+fmt(v)+'%')+'</span>';
 const dayOpen=Number(t.daily_open)||0,livePrice=Number(t.status==='CLOSED'?(t.close_price||t.current_price):(t.current_price||t.market_price||t.price))||0;
 const dayPct=dayOpen>0&&livePrice>0?((livePrice/dayOpen-1)*100):t.change_1d_pct;
 return '<div class="market-summary"><span class="ms-label">24H</span><span>O: <b class="open">'+price(t.rolling_24h_open??m.rolling_24h_open??t.daily_open)+'</b></span><span>H: <b class="high">'+price(t.rolling_24h_high??m.rolling_24h_high??t.daily_high)+'</b></span><span>L: <b class="low">'+price(t.rolling_24h_low??m.rolling_24h_low??t.daily_low)+'</b></span><span>1D '+pct(dayPct)+'</span><span>2D '+pct(t.change_2d_pct)+'</span><span>7D '+pct(t.change_7d_pct)+'</span><span>30D '+pct(t.change_30d_pct)+'</span><span>1Y '+pct(t.change_1y_pct)+'</span><span>S: <b class="support">'+price(m.support)+'</b></span><span>R: <b class="resistance">'+price(m.resistance)+'</b></span></div>';
}
function setAcc(a){if(!a)return;sBal.textContent='$'+fmt(a.balance);sEq.textContent='$'+fmt(a.equity);sReal.textContent=(a.realized_pnl>=0?'+':'')+'$'+fmt(a.realized_pnl);sReal.className=a.realized_pnl>=0?'up':'dn';if(window.aBal){if(window.aStart)aStart.textContent='$'+fmt(a.start_balance);aBal.textContent='$'+fmt(a.balance);aAvailable.textContent='$'+fmt(a.available_balance??a.balance);aUsedMargin.textContent='$'+fmt(a.used_margin??0);aEq.textContent='$'+fmt(a.equity);const unrealized=Number(a.unrealized_pnl??(Number(a.equity||0)-Number(a.balance||0)));aUnrealized.textContent=(unrealized>=0?'+':'-')+'$'+fmt(Math.abs(unrealized));aUnrealized.className=unrealized>=0?'up':'dn';aReal.textContent=(Number(a.realized_pnl||0)>=0?'+':'-')+'$'+fmt(Math.abs(Number(a.realized_pnl||0)));aReal.className=Number(a.realized_pnl||0)>=0?'up':'dn';}}
function renderStats(st,el){if(!st||!el)return;el.innerHTML=`
  <div class="metric"><label>Trades</label><b>${st.total_trades||0}</b></div>
  <div class="metric"><label>Win / Loss</label><b class="up">${st.wins||0}</b> / <b class="dn">${st.losses||0}</b>${st.breakeven?` <small class="muted" title="Breakeven: closed trade with zero net profit or loss">┬╖ ${st.breakeven} Breakeven</small>`:""}</div>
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
  const precisionMeta=window._selectedSignal||{},pricePrecision=precisionMeta.price_precision,qtyStep=Number(precisionMeta.qty_step)||0,qtyText=fmtQty(qty,qtyStep||0.000001);
 order_preview.textContent=useMax?('POSITION VALUE  '+fmt(notional)+' USDT   ┬╖   MARGIN / VENUE TIER   ┬╖   QTY '+qtyText):('POSITION VALUE  '+fmt(notional)+' USDT   ┬╖   MARGIN '+fmt(margin)+' USDT   ┬╖   QTY '+qtyText);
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
       const childQty=qtyStep>0?Math.floor((amount/price)/qtyStep)*qtyStep:Math.round((amount/price)*1e6)/1e6;
       totalQty+=childQty;cumulativeQty+=childQty;cumulativeCost+=price*childQty;
       const avgAfter=cumulativeQty>0?cumulativeCost/cumulativeQty:0;
       rows.push('<div class="scale-row"><b>#'+(i+1)+endB+'<span>'+fmtPrice(price,pricePrecision)+endSpan+'<span>$'+fmt(amount)+endSpan+'<span>'+fmtQty(childQty,qtyStep||0.000001)+endSpan+'<b>'+fmtPrice(avgAfter,pricePrecision)+endB+endDiv);
     }
     const finalAverage=totalQty>0?cumulativeCost/totalQty:0;
     sp.style.display='block';
     sp.innerHTML='<div class="scale-row scale-head"><b>Step'+endB+'<span>Order Price'+endSpan+'<span>Amount'+endSpan+'<span>Qty'+endSpan+'<span>Avg Entry After Fill'+endSpan+endDiv+rows.join('')+'<div class="scale-row"><b>Total'+endB+'<span>ΓÇö'+endSpan+'<b>$'+fmt(notional)+endB+'<b>'+fmtQty(totalQty,qtyStep||0.000001)+endB+'<b>'+fmtPrice(finalAverage,pricePrecision)+endB+endDiv+'<div class="hint">Final average entry assumes every limit order fills at its preview price.</div>';
   }
 }else{sp.style.display='none';sp.innerHTML='';}
 clearTimeout(window._liqPreviewTimer);
 window._liqPreviewTimer=setTimeout(async()=>{
   try{
     if(!(notional>0&&px>0&&+m_sl.value>0)){liq_preview.textContent='LIQUIDATION ESTIMATE ┬╖ Enter position value and Stop Loss.';return;}

     const pb={symbol:m_symbol.value,side:m_side.value,order_type:actualOrderType(),entry:px,limit_price:actualOrderType()==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value||0,leverage:lev,margin_mode:m_mm.value};
     if(mode==='amount')pb.amount_usd=+m_amount.value||0;
     else if(mode==='margin')pb.margin_usd=+m_margin.value||0;
     else if(mode==='qty')pb.quantity=+m_qty.value||0;
     else pb.risk_pct=+m_risk.value||1;
     const res=await fetch('/api/trade-preview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(pb)});
     const data=await res.json();
     liq_preview.textContent=data.ok?(data.liquidation_price?'UI balance Liq. est. '+fmt(data.liquidation_price)+' ┬╖ '+data.liquidation_risk+' ┬╖ '+(data.liquidation_distance_pct==null?'ΓÇö':data.liquidation_distance_pct+'%')+' away ┬╖ venue price after sync':(data.no_liquidation_price?'No liq. price at current cross equity ┬╖ SAFE':'Liq. estimate unavailable ┬╖ check size')):(data.error||'Liquidation preview unavailable');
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
  if(sig)copyPublicSignal(sig);else toast('Signal data unavailable ΓÇö refresh signals');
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
   for(const [key,value] of Object.entries({enabled:p.enabled,signals:p.signals_enabled,results:p.results_enabled,win:p.win_enabled,daily_summary:p.daily_summary_enabled,filter:p.result_filter,min_profit:p.min_profit_usdt,max_loss:p.max_loss_usdt,running_enabled:p.running_enabled,running_filter:p.running_filter,running_min_profit:p.running_min_profit_usdt,running_max_loss:p.running_max_loss_usdt,running_post_mode:p.running_post_mode,daily_limit:p.daily_limit,gap:p.min_gap_minutes})){
    const el=socialField('social_'+name+'_'+key);if(el)el.type==='checkbox'?el.checked=!!value:el.value=value??'';
   }}
  socialField('social_referral_code').value=c.referral_code||'';socialField('social_result_delay').value=c.result_delay_minutes??2;
  socialField('social_manual_approval').checked=false;
  socialField('social_post_template_mode').value=c.post_template_mode||'default';
  socialField('social_post_template_id').value=c.post_template_id||'classic';
  socialField('social_hashtag_mode').value=c.hashtag_mode||'template';
  socialField('social_follow_mode').value=c.follow_mode||'template';
  const eventTemplates=c.event_post_templates||{};
  for(const category of ['tp_hit','daily_summary','profit','closed_trade']){
   const el=socialField('social_event_'+category);
   if(el)el.value=eventTemplates[category]?.template_id||el.options[0].value;
  }
  const templateRows=[
   ['classic','01 ┬╖ Classic Signal','Current approved format ┬╖ unchanged'],['hook_market','02 ┬╖ Hook First','Market hook + context'],
   ['minimal_clean','03 ┬╖ Minimal Clean','Short, low clutter'],['analysis_brief','04 ┬╖ Analysis Summary','Reason before levels'],
   ['analysis_deep','05 ┬╖ Detailed Analysis','Expanded available evidence'],['no_emoji_pro','06 ┬╖ No Emoji','Professional plain text'],
   ['levels_first','07 ┬╖ Levels First','Entry and risk first'],['community_question','08 ┬╖ Community Question','Discussion-led opening'],
   ['trader_journal','09 ┬╖ Trader Journal','Setup and invalidation'],['hashtag_discovery','10 ┬╖ Discovery Tags','Controlled coin/topic tags'],
   ['premium_thesis','11 ┬╖ Premium Thesis','Thesis-led format'],['hook_plan','12 ┬╖ Hook + Plan','Verified analysis + level percentages'],
   ['trade_card','13 ┬╖ Trade Card','Compact levels and percentages'],['discussion','14 ┬╖ Discussion','Evidence-led community question'],
   ['how_read','15 ┬╖ How I Read It','Available analysis context'],['long_short_poll','16 ┬╖ Long vs Short Poll','Directional community poll'],
   ['if_then','17 ┬╖ If / Then Scenario','Entry confirmation and SL invalidation'],['risk_lesson','18 ┬╖ Risk Lesson','Risk-first trade framing'],
   ['pretrade_checklist','20 ┬╖ Pre-Trade Checklist','Entry, stop and target checklist']];
  const customRows=Array.isArray(c.custom_post_templates)?c.custom_post_templates:[];
  const custom=customRows[0]||{};
  if(socialField('social_custom_template_id'))socialField('social_custom_template_id').value=custom.id||'custom_primary';
  if(socialField('social_custom_template_name'))socialField('social_custom_template_name').value=custom.name||'';
  if(socialField('social_custom_template_body'))socialField('social_custom_template_body').value=custom.body||'';
  for(const row of customRows){templateRows.push([row.id,row.name||row.id,'User-created template']);}
  const templateSelect=socialField('social_post_template_id');
  for(const row of customRows){if(templateSelect&&!Array.from(templateSelect.options).some(o=>o.value===row.id)){const option=document.createElement('option');option.value=row.id;option.textContent='Custom ┬╖ '+(row.name||row.id);templateSelect.appendChild(option);}}
  if(templateSelect&&c.post_template_id)templateSelect.value=c.post_template_id;
  const checks=socialField('social_template_checks');
  if(checks)checks.innerHTML=templateRows.map(([id,name,desc])=>'<label style="display:flex;align-items:flex-start;gap:8px;padding:7px;border:1px solid rgba(125,153,184,.14);border-radius:8px"><input type="checkbox" value="'+id+'" '+((c.enabled_post_templates||['classic']).includes(id)?'checked':'')+' style="margin-top:2px"><span><b>'+name+'</b><small style="display:block;color:#8fa5bb">'+desc+'</small></span></label>').join('');
  socialField('social_mover_posting_enabled').checked=!!c.mover_posting_enabled;
  socialField('social_mover_posting_universe').value=c.mover_posting_universe||'both';
   socialField('social_manual_mover_source').value=c.mover_posting_universe||'both';
  socialField('social_mover_posting_mode').value=c.mover_posting_mode||'schedule';
  socialField('social_mover_posting_start').value=c.mover_posting_start||'06:00';
  socialField('social_mover_posting_end').value=c.mover_posting_end||'00:00';
  socialField('social_signal_time_enabled').checked=!!c.signal_time_filter_enabled;
  socialField('social_signal_time_mode').value=c.signal_time_mode||'ranges';
  socialField('social_signal_time_ranges').value=(c.signal_time_ranges||[]).map(x=>x.from+'-'+x.to).join('\n');
  socialField('social_coin_daily_limit').value=c.coin_daily_limit??1;
  if(socialField('social_coin_repost_mode'))socialField('social_coin_repost_mode').value=c.coin_repost_mode||'until_resolved';
  const hourBox=socialField('social_signal_hours');if(hourBox){hourBox.innerHTML=Array.from({length:24},(_,h)=>'<label style="display:flex;align-items:center;gap:5px"><input type="checkbox" value="'+h+'" '+((c.signal_time_hours||[]).includes(h)?'checked':'')+'> '+String(h).padStart(2,'0')+':00</label>').join('');}
  toggleSocialSignalTimeMode();
  for(const [name,row] of Object.entries(d.credentials||{})){const el=socialField('social_'+name+'_credential_status');if(el)el.textContent=row.configured?'Credentials saved ┬╖ encrypted':(row.legacy_credentials_unreadable?'Previous encrypted credentials need re-entry':'Not configured');}
 }catch(e){}
}
async function saveSocialCredentials(platform){
 const fields={telegram:['bot_token','chat_id'],facebook:['page_id','page_access_token'],binance_square:['openapi_key']},body={platform};
 for(const key of fields[platform]||[]){const el=socialField('social_'+platform+'_'+key);if(el&&el.value.trim())body[key]=el.value.trim();}
 const status=socialField('social_'+platform+'_credential_status');status.textContent='Saving securelyΓÇª';
 try{const r=await fetch('/api/social-publishing/credentials',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Credential save failed');
  for(const key of fields[platform]||[]){const el=socialField('social_'+platform+'_'+key);if(el)el.value='';}
  status.textContent='Credentials saved ┬╖ encrypted';toast('API credentials saved securely');
 }catch(e){status.textContent=e.message||'Save failed';}
}
async function testSocialCredentials(platform){
 const status=socialField('social_'+platform+'_credential_status');status.textContent='TestingΓÇª';
 try{const r=await fetch('/api/social-publishing/test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({platform})}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Connection test failed');
  status.textContent=d.verification==='manual_post_required'?'Key saved ┬╖ actual post required':'Connected ┬╖ '+(d.account||'Verified');toast(status.textContent);
 }catch(e){status.textContent=e.message||'Connection failed';}
}
async function loadManualMoverSignal(){
 const status=socialField('socialManualStatus');status.textContent='Finding latest qualified Top Movers signalΓÇª';
 try{
  const r=await fetch('/api/social-publishing/manual-mover-preview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({universe:socialField('social_manual_mover_source').value,template_id:socialField('social_post_template_id').value})});
  const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'No matching mover signal');
  socialField('social_manual_text').value=d.text||'';
  status.textContent='Loaded '+d.symbol+' ┬╖ '+d.mover_group+' ┬╖ '+(Number(d.mover_change_pct)>=0?'+':'')+d.mover_change_pct+'% ┬╖ Score '+d.score+'. Review and publish manually.';
 }catch(e){status.textContent=e.message||'Could not load mover signal';}
}
async function publishManualSocialPost(){
 const platform=socialField('social_manual_platform').value,text=socialField('social_manual_text').value.trim(),status=socialField('socialManualStatus'),file=socialField('social_manual_attachment')?.files?.[0];
 if(!text){status.textContent='Write post text first';return;}
 if(file&&file.size>8*1024*1024){status.textContent='Image must be 8 MB or smaller';return;}
 if(!confirm('Publish this '+(file?'image + text':'text')+' post now to '+platform.replace('_',' ')+'? This will create a real post.'))return;
 status.textContent='Uploading image and publishingΓÇª';
 try{const form=new FormData();form.append('platform',platform);form.append('text',text);if(file)form.append('attachment',file,file.name);
  const r=await fetch('/api/social-publishing/publish',{method:'POST',body:form}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Publishing failed');
  status.textContent='Published ┬╖ '+(d.post_id||'post ID unavailable')+(d.url?' ┬╖ '+d.url:'');toast('Post published successfully');
 }catch(e){status.textContent=e.message||'Publishing failed';}
}
function toggleSocialSignalTimeMode(){
 const mode=socialField('social_signal_time_mode')?.value||'ranges';
 const ranges=socialField('socialSignalRangesBox'),hours=socialField('socialSignalHoursBox');
 if(ranges)ranges.style.display=mode==='ranges'?'grid':'none';
 if(hours)hours.style.display=mode==='hours'?'grid':'none';
}
async function saveSocialPublishingSettings(){
 const status=socialField('socialPublishingStatus');status.textContent='SavingΓÇª';
 const platforms={};for(const name of ['telegram','facebook','binance_square']){
  const get=k=>socialField('social_'+name+'_'+k);
  platforms[name]={enabled:get('enabled').checked,signals_enabled:get('signals').checked,results_enabled:get('results').checked,win_enabled:get('win').checked,daily_summary_enabled:get('daily_summary').checked,result_filter:get('filter').value,
   min_profit_usdt:Number(get('min_profit').value||0),max_loss_usdt:Number(get('max_loss').value||0),running_enabled:get('running_enabled').checked,
   running_filter:get('running_filter').value,running_min_profit_usdt:Number(get('running_min_profit').value||0),running_max_loss_usdt:Number(get('running_max_loss').value||0),
   running_post_mode:get('running_post_mode').value,daily_limit:Number(get('daily_limit').value||20),min_gap_minutes:Number(get('gap').value||5)};
 }
 const rangeText=socialField('social_signal_time_ranges').value;
 const rangeLines=rangeText.split(/\r?\n/).map(x=>x.trim()).filter(Boolean);
 const ranges=rangeLines.map(line=>{const m=line.match(/^([01]\d|2[0-3]):[0-5]\d\s*-\s*([01]\d|2[0-3]):[0-5]\d$/);return m?{from:line.slice(0,5),to:line.slice(-5)}:null;});
 if(ranges.some(x=>!x)){status.textContent='Invalid time range. Use HH:MM-HH:MM.';return;}
 const body={platforms,referral_code:socialField('social_referral_code').value,result_delay_minutes:Number(socialField('social_result_delay').value||2),manual_approval:false,
  signal_time_filter_enabled:socialField('social_signal_time_enabled').checked,signal_time_mode:socialField('social_signal_time_mode').value,
  signal_time_ranges:ranges,signal_time_hours:[...socialField('social_signal_hours').querySelectorAll('input:checked')].map(x=>Number(x.value)),
  mover_posting_enabled:socialField('social_mover_posting_enabled').checked,
  mover_posting_universe:socialField('social_mover_posting_universe').value,
  mover_posting_mode:socialField('social_mover_posting_mode').value,
  mover_posting_start:socialField('social_mover_posting_start').value||'06:00',
  mover_posting_end:socialField('social_mover_posting_end').value||'00:00',
  coin_daily_limit:Number(socialField('social_coin_daily_limit').value||1),
  coin_repost_mode:socialField('social_coin_repost_mode').value,
  post_template_mode:socialField('social_post_template_mode').value,post_template_id:socialField('social_post_template_id').value,
  custom_post_templates:(socialField('social_custom_template_body').value.trim()?[{id:socialField('social_custom_template_id').value.trim(),name:socialField('social_custom_template_name').value.trim(),body:socialField('social_custom_template_body').value}]:[]),
  enabled_post_templates:[...socialField('social_template_checks').querySelectorAll('input:checked')].map(x=>x.value),
  hashtag_mode:socialField('social_hashtag_mode').value,follow_mode:socialField('social_follow_mode').value,
  event_post_templates:Object.fromEntries(['tp_hit','daily_summary','profit','closed_trade'].map(category=>[category,{template_id:socialField('social_event_'+category).value}]))};
 try{const r=await fetch('/api/social-publishing/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();
  if(!r.ok||!d.ok)throw new Error(d.error||'Save failed');socialField('social_manual_mover_source').value=body.mover_posting_universe;status.textContent='Publishing preferences saved';toast('Publishing preferences saved');
 }catch(e){status.textContent=e.message||'Save failed';}
}
async function previewSocialEventTemplate(){
 const category=socialField('social_event_preview_category').value,template_id=socialField('social_event_'+category).value;
 const box=socialField('socialEventTemplatePreview');box.textContent='Generating '+category.replaceAll('_',' ')+' previewΓÇª';
 try{
  const response=await fetch('/api/social-publishing/preview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({category,template_id})});
  const data=await response.json();if(!response.ok||!data.ok)throw new Error(data.error||'Preview unavailable');
  box.textContent='Template: '+String(data.template_id||'').replaceAll('_',' ')+'\\n\\n'+String(data.text||'');
 }catch(error){box.textContent='Preview failed: '+(error.message||'unknown error');}
}
async function previewSocialTemplate(){
 const box=socialField('socialTemplatePreview');if(!box)return;
 box.textContent='Generating sample previewΓÇª';
 const signal={symbol:'BTCUSDT',side:'LONG',trade_style:'day',entry_timeframe:'15m',
  entry:87500,stop_loss:86800,tp1:88900,tp2:90200,rr:2.0,rr2:3.4,
  analysis_summary:'4H structure support with improving momentum',
  analysis_details:'ADX 26 ┬╖ RSI 58 ┬╖ VWAP support'};
 try{
  const response=await fetch('/api/social-publishing/preview',{method:'POST',
   headers:{'Content-Type':'application/json'},body:JSON.stringify({signal,template_id:socialField('social_post_template_id').value})});
  const data=await response.json();
  if(!response.ok||!data.ok)throw new Error(data.error||'Preview unavailable');
  box.textContent='Template: '+String(data.template_id||'classic').replaceAll('_',' ')+'\n\n'+String(data.text||'');
 }catch(error){box.textContent='Preview failed: '+(error.message||'unknown error');}
}
async function copyPublicSignal(s){
 try{
  const response=await fetch('/api/social-publishing/preview',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({signal:s})});
  const data=await response.json();
  if(!response.ok||!data.ok)throw new Error(data.error||'Template preview unavailable');
  const out=String(data.text||'').trim();if(!out)throw new Error('Template generated an empty post');
  let copied=false;
  if(navigator.clipboard&&navigator.clipboard.writeText){try{await navigator.clipboard.writeText(out);copied=true;}catch(e){}}
  if(!copied){const ta=document.createElement('textarea');ta.value=out;ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();copied=document.execCommand('copy');ta.remove();}
  if(!copied)throw new Error('Clipboard unavailable');
  toast('Public post copied ┬╖ '+String(data.template_id||'classic').replaceAll('_',' '));
 }catch(e){toast('Copy failed ΓÇö '+(e.message||'allow clipboard access and try again'));}
}
function cardHTML(s){
  const L=s.side==='LONG';const sideLabel=s.market_type==='SPOT'?'BUY':s.side;const mp=s.market_price??s.entry;const lev=s.market_type==='SPOT'?null:s.max_leverage;const signalStyle=String(s.trade_style||s.style||(s.styles||['day'])[0]||'day').toLowerCase();const cid='ch_'+s.symbol+'_'+signalStyle;
  // Keep signal payload out of inline HTML/JS: reasons or setup text may contain apostrophes.
  window._signalCache=window._signalCache||Object.create(null);
  window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
  const btn=s.market_type==='SPOT'?`<button class="btn good" onclick="openSpotPaperFromSignal('${String(s.symbol)}')">Spot Paper BUY</button>`:`<button class="btn good" onclick="openSignalTrade('${String(s.symbol)}','${String(s.side)}')">Add Trade</button>`;
  const v5Details=s.v5_score_breakdown?'<div class="sub">V5 Score ┬╖ '+Object.entries(s.v5_score_breakdown).map(([k,v])=>k.replaceAll('_',' ')+' '+v.points+'/'+v.weight).join(' ┬╖ ')+'</div>':'';
  const v5Structure=s.v5_structure?`<div class="sub">Structure ┬╖ ${s.v5_structure.bias||'neutral'} ┬╖ BOS ${s.v5_structure.bullish_bos?'Γåæ':s.v5_structure.bearish_bos?'Γåô':'ΓÇö'} ┬╖ Sweep ${s.v5_structure.bullish_sweep?'bullish':s.v5_structure.bearish_sweep?'bearish':'ΓÇö'} ┬╖ Swing ${s.v5_structure.higher_highs&&s.v5_structure.higher_lows?'HH/HL':s.v5_structure.lower_highs&&s.v5_structure.lower_lows?'LH/LL':'mixed'}</div>`:'';
  return `<article class="card ${L?'L':'S'}">
    <div class="head"><div><span class="side ${L?'L':'S'}">${sideLabel}</span><span class="sym">${s.symbol}</span>
      <span class="tag q">${s.quality||'B'}</span><span class="tag">${s.market_type==='SPOT'?'Spot ┬╖ No leverage':lev?lev+'x max':'20x max'}</span><span class="tag ${(Number(s.daily_change_pct)||0)>=0?'up':'dn'}">${s.daily_change_pct==null?'ΓÇö':(Number(s.daily_change_pct)>=0?'+':'')+Number(s.daily_change_pct).toFixed(2)+'% 24H'}</span></div>
      <div class="score" title="Confluence score capped at 100; it is not a win probability">${s.score}</div></div>
      <div class="sub">${s.setup||''} ┬╖ ${(s.styles||[]).map(x=>({scalp:'Scalp',day:'Day',swing:'Swing',hybrid:'Hybrid'}[String(x).toLowerCase()]||String(x))).join('/')}</div>
      <div class="sub" id="ind_${s.symbol}_${signalStyle}">${signalIndicatorHTML(s)}</div>
      ${timeframeHTML(s)}
      ${marketSummaryHTML(s)}
    <div class="vals">
      <div><em>Entry</em><strong>${fmtSymbolPrice(s.symbol,s.entry,s.price_precision)}</strong></div>
      <div><em>Market</em><strong>${fmtSymbolPrice(s.symbol,mp,s.price_precision)}</strong></div>
      <div><em>SL</em><strong>${fmtSymbolPrice(s.symbol,s.stop_loss,s.price_precision)}</strong></div>
      <div><em>TP1</em><strong>${fmtSymbolPrice(s.symbol,s.tp1,s.price_precision)}</strong></div>
      <div><em>TP2</em><strong>${fmtSymbolPrice(s.symbol,s.tp2,s.price_precision)}</strong></div>
      <div><em>TP1 RR</em><strong>1:${s.rr}</strong></div>
      <div><em>TP2 RR</em><strong>1:${(s.rr_tp2??'ΓÇö')}</strong></div>
      <div><em>SL</em><strong>${s.risk_pct==null?'ΓÇö':fmt(s.risk_pct)+'%'}</strong></div>
      <div><em>TP1</em><strong>${s.tp1_pct==null?'ΓÇö':fmt(s.tp1_pct)+'%'}</strong></div>
      <div><em>TP2</em><strong>${s.tp2_pct==null?'ΓÇö':fmt(s.tp2_pct)+'%'}</strong></div>
    </div>
    ${v5Details}
    ${v5Structure}
    <div id="ms_${cid}">${marketStructureHTML(s.market_structure,s.price_precision)}</div>
    <div class="sub">${(s.reasons||[]).slice(0,4).join(' ┬╖ ')}</div>
    <div class="actions">${btn}<button type="button" class="btn dim" onpointerdown="startSignalCopy(event,'${s.symbol}','${s.side}')" onpointerup="finishSignalCopy(event)" onpointercancel="cancelSignalCopy()" onpointerleave="cancelSignalCopy()" onclick="openSignalChart(event,'${s.symbol}')">Chart</button></div>
    <div class="chartbox" id="${cid}"></div></article>`;
}
function signalIndicatorHTML(s){
  const adx=s.adx==null?NaN:Number(s.adx),rsi=s.rsi==null?NaN:Number(s.rsi);
  const adxColor=Number.isFinite(adx)?(adx>=25?'var(--gn)':adx>=20?'var(--gd)':'var(--rd)'):'var(--mut)';
  const rsiColor=Number.isFinite(rsi)?(rsi>=55&&rsi<70?'var(--gn)':((rsi<=45&&rsi>30)||rsi>=70||rsi<=30)?'var(--rd)':'var(--gd)'):'var(--mut)';
  const direction=v=>v==='UP'?'Γåæ':v==='DOWN'?'Γåô':'ΓåÆ';
  const directionColor=v=>v==='UP'?'var(--gn)':v==='DOWN'?'var(--rd)':'var(--gd)';
  const style=String(s.trade_style||s.style||(s.styles||['day'])[0]||'day').toLowerCase();
  const entryTf=s.entry_timeframe||({scalp:'5m',day:'15m',swing:'1h',hybrid:'15m'}[style]||'15m');
  const vwap=Number(s.vwap),marketPrice=Number(s.market_price||s.entry||0),vwapPct=Number.isFinite(vwap)&&vwap>0&&marketPrice>0?(marketPrice-vwap)/vwap*100:null;
  const vwapNeutral=vwapPct!==null&&Math.abs(vwapPct)<=0.05,vwapColor=vwapPct===null?'var(--mut)':vwapNeutral?'var(--gd)':vwapPct>0?'var(--gn)':'var(--rd)';
  const vwapHTML=Number.isFinite(vwap)&&vwap>0?' ┬╖ VWAP <b style="color:'+vwapColor+'">'+fmtSymbolPrice(s.symbol,vwap,s.price_precision)+'</b> <b style="color:'+vwapColor+'">'+(vwapNeutral?'ΓåÆ':vwapPct>0?'Γåæ':'Γåô')+' '+(vwapPct>0?'+':'')+vwapPct.toFixed(2)+'%</b>':'';
  return 'Entry '+entryTf.toUpperCase()+' ┬╖ ADX(14) <b style="color:'+adxColor+'">'+(Number.isFinite(adx)?adx.toFixed(1):'ΓÇö')+'</b> <b title="ADX strength slope" style="color:'+directionColor(s.adx_direction)+'">'+direction(s.adx_direction)+'</b> ┬╖ +DI <b style="color:var(--gn)">'+(s.di_plus==null?'ΓÇö':Number(s.di_plus).toFixed(1))+'</b> ┬╖ -DI <b style="color:var(--rd)">'+(s.di_minus==null?'ΓÇö':Number(s.di_minus).toFixed(1))+'</b> ┬╖ RSI(14) <b style="color:'+rsiColor+'">'+(Number.isFinite(rsi)?rsi.toFixed(1):'ΓÇö')+'</b> <b title="RSI momentum slope" style="color:'+directionColor(s.rsi_direction)+'">'+direction(s.rsi_direction)+'</b> ┬╖ ATR(14) <b style="color:#fff">'+(s.atr==null?'ΓÇö':fmtSymbolPrice(s.symbol,s.atr,s.price_precision))+'</b> <b style="color:#fff">'+(s.atr!=null&&Number.isFinite(Number(s.atr))&&marketPrice>0?(Number(s.atr)/marketPrice*100).toFixed(2)+'%':'ΓÇö')+'</b>'+fundingInlineHTML(s.funding)+vwapHTML;
}
async function refreshLiveSignalIndicators(){
  if(signalMarket==='SPOT')return;
  if(window._signalIndicatorsLoading||document.hidden||document.getElementById('tab-signals')?.style.display==='none')return;
  window._signalIndicatorsLoading=true;
  try{
    const response=await fetch('/api/signals/indicators',{cache:'no-store'});
    if(!response.ok)return;
    const data=await response.json();
    for(const signal of (data.signals||[])){
      const style=String(signal.trade_style||'day').toLowerCase();
      const host=document.getElementById('ind_'+signal.symbol+'_'+style);
      if(host)host.innerHTML=signalIndicatorHTML(signal);
      const marketHost=document.getElementById('ms_ch_'+signal.symbol+'_'+style);
      if(marketHost&&signal.market_structure)marketHost.innerHTML=marketStructureHTML(signal.market_structure);
    }
  }catch(e){}finally{window._signalIndicatorsLoading=false;}
}
function renderScanStatus(){
  const state=window._scanStatus;if(!state)return;
  if(state.scanning){
    let suffix='EstimatingΓÇª';
    if(Number.isFinite(Number(state.startedAt))&&Number.isFinite(Number(state.estimateSeconds))&&Number(state.estimateSeconds)>0){
      const elapsed=Math.max(0,Date.now()/1000-Number(state.startedAt));
      const remaining=Math.max(0,Math.ceil(Number(state.estimateSeconds)-elapsed));
      suffix=remaining>0?'~'+remaining+'s remaining':'Taking longer than usualΓÇª';
    }
    status.textContent='ScanningΓÇª '+suffix;
  }else{
    status.textContent=state.error?'ΓÜá∩╕Å '+state.error:`${state.count||0} signals ┬╖ ${state.scannedCount||0} pairs ┬╖ ${state.lastUpdated||''}${state.autoScan?' ┬╖ auto':''}`;
  }
}
let signalMarket = (localStorage.getItem('dailySignalMarket')||'FUTURES').toUpperCase()==='SPOT'?'SPOT':'FUTURES';
function setSignalMarket(market){
  signalMarket=String(market||'FUTURES').toUpperCase()==='SPOT'?'SPOT':'FUTURES';
  try{localStorage.setItem('dailySignalMarket',signalMarket);}catch(e){}
  const f=document.getElementById('signalMarketFutures'),s=document.getElementById('signalMarketSpot');
  if(f){f.classList.toggle('on',signalMarket==='FUTURES');f.style.background=signalMarket==='FUTURES'?'var(--accent,#1769aa)':'transparent';}
  if(s){s.classList.toggle('on',signalMarket==='SPOT');s.style.background=signalMarket==='SPOT'?'var(--accent,#1769aa)':'transparent';}
  pinManual=false;window._lastSignalRenderKey='';loadSignals();
}
function syncSignalMarketSelector(){
  const f=document.getElementById('signalMarketFutures'),s=document.getElementById('signalMarketSpot');
  if(f){f.classList.toggle('on',signalMarket==='FUTURES');f.style.background=signalMarket==='FUTURES'?'var(--accent,#1769aa)':'transparent';}
  if(s){s.classList.toggle('on',signalMarket==='SPOT');s.style.background=signalMarket==='SPOT'?'var(--accent,#1769aa)':'transparent';}
  const bot=document.getElementById('botPanel'),auto=document.getElementById('autoBtn');
  if(bot)bot.style.display=signalMarket==='SPOT'?'none':'';
  if(auto)auto.style.display=signalMarket==='SPOT'?'none':'';
}
function refreshSignalCvdFromPayload(signals){
  if(signalMarket==='SPOT')return;
  for(const s of (signals||[]).slice(0,3)){
    const strategy=String(s.trade_style||s.style||(s.styles||['day'])[0]||'day').toLowerCase();
    const cid='ch_'+s.symbol+'_'+strategy;
    const target=document.getElementById('ms_'+cid);
    const cvd=s.market_structure&&s.market_structure.order_flow&&s.market_structure.order_flow.cvd;
    if(!target||!cvd)return;
    const stamp=String(cvd.updated_at_ms||0);
    if(stamp!=='0'&&target.dataset.cvdUpdated!==stamp){
      target.innerHTML=marketStructureHTML(s.market_structure,s.price_precision);
      target.dataset.cvdUpdated=stamp;
    }
  }
}
async function loadSignals(){
  syncSignalMarketSelector();
  if(window._loadingSignals)return;
  window._loadingSignals=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),10000);
  try{
    const endpoint=signalMarket==='SPOT'?'/api/spot/signals':'/api/signals';
    const response=await fetch(endpoint+'?style='+style,{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Signal list HTTP '+response.status);
    const d=await response.json();
    setAcc(d.account); renderStats(d.stats, tradeStats); renderStats(d.stats, accStats);
    refreshSignalCvdFromPayload(d.signals);
    sOpen.textContent=(d.stats&&d.stats.open)||0;
    autoScan=!!d.auto_scan; autoBtn.textContent=autoScan?'Auto ON':'Auto OFF';
    window._scanStatus={scanning:!!d.scanning,startedAt:d.scan_started_at,estimateSeconds:d.scan_estimate_seconds,error:d.error,count:d.count,scannedCount:d.scanned_count,lastUpdated:d.last_updated,autoScan};
    renderScanStatus();
    window._movers={gainers:d.gainers||[],losers:d.losers||[]};
    if(document.getElementById('tab-movers')?.style.display!=='none')loadMovers();
    if(pinManual)return;
    const list=document.getElementById('signalList');
    if(!d.signals||!d.signals.length){
      if(d.scanning&&list.querySelector(".card"))return;
      if(d.scanning){list.innerHTML='';return;}
      list.innerHTML='<div class="empty">'+(d.error?('Signal scanner paused: '+d.error):('No matching signals in '+(d.scanned_count||0)+' scanned pairs. Wait for the next scan or tap Scan.'))+'</div>';
      window._lastSignalRenderKey='';
      return;
    }
    const h=d.signals.map(s=>s.symbol+s.side+s.score).join('|');
    if(lastSig&&h!==lastSig){
      beep(2);
      const neu=d.signals.filter(s=>!lastSig.includes(s.symbol+s.side));
      if(neu.length)speak(neu.slice(0,3).map(s=>`${s.side} ${s.symbol.replace('USDT','')}`).join(', '));
    }
    lastSig=h;
    window._signalCache=window._signalCache||Object.create(null);
    for(const s of d.signals)window._signalCache[String(s.symbol)+'|'+String(s.side)]=s;
    const renderKey=d.signals.map(s=>[s.symbol,s.side,s.score,s.entry,s.stop_loss,s.tp1,s.tp2,s.styles?.join(',')||''].join(':')).join('|');
    if(window._lastSignalRenderKey!==renderKey){
      list.innerHTML=d.signals.map(cardHTML).join('');
      window._lastSignalRenderKey=renderKey;
      refreshSignalMarketStructures(d.signals);
    }
  }catch(e){status.textContent=e.name==='AbortError'?'Signal request timed out':'Load failed';}
  finally{clearTimeout(timeout);window._loadingSignals=false;}
}
function runScan(){pinManual=false;toast(signalMarket==='SPOT'?'Spot scan started':'Scan started');const request=signalMarket==='SPOT'?fetch('/api/spot/scan',{method:'POST'}):fetch('/scan?top=26');request.then(()=>setTimeout(loadSignals,1200));}
async function analyzeManual(){
  if(signalMarket==='SPOT'){toast('Manual Spot analysis is not enabled yet');return;}
  let s=(symIn.value||'').trim().toUpperCase().replace('/','').replace('-','');
  if(!s){toast('Enter symbol');return;} if(!s.endsWith('USDT'))s+='USDT';
  toast('Analyzing '+s); pinManual=true;
  const d=await(await fetch('/api/analyze/'+s+'?style='+(style==='all'?'day':style))).json();
  const list=document.getElementById('signalList');
  if(!d.ok){list.innerHTML=`<div class="empty">${d.error||'Failed'}</div>`;return;}
  if(!d.signal){const tr=d.timeframe_trends||{},ind=d.indicators||{};list.innerHTML=`<div class="card"><div class="sym">${d.symbol}</div><div class="sub">Market ${d.market_price??'ΓÇö'} ┬╖ max ${d.max_leverage||'ΓÇö'}x</div><div class="sub">ADX ${ind.adx??'ΓÇö'} ┬╖ RSI ${ind.rsi??'ΓÇö'}</div><div class="sub">15M ${tr['15m']||'ΓÇö'} ┬╖ 1H ${tr['1h']||'ΓÇö'} ┬╖ 4H ${tr['4h']||'ΓÇö'} ┬╖ 1D ${tr['1d']||'ΓÇö'} ┬╖ HTF ${d.bias_1d||'ΓÇö'}/${d.bias_4h||'ΓÇö'}</div><div class="empty">${d.message||'NO TRADE ΓÇö wait for confirmation'}</div>
    <div class="actions"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button><button class="btn dim" onclick="toggleChart('chm','${d.symbol}')">Chart</button></div><div class="chartbox" id="chm"></div></div>`;return;}
  list.innerHTML=cardHTML(d.signal)+`<div class="actions" style="padding:0 10px"><button class="btn dim" onclick="pinManual=false;loadSignals()">Back to list</button></div>`;
  speak(`${d.signal.side} ${d.signal.symbol.replace('USDT','')}`);
}
async function refreshSignalMarketStructures(signals){
  if(signalMarket==='SPOT')return;
  const jobs=(signals||[]).slice(0,3).map(async s=>{
    const strategy=String(s.trade_style||s.style||(s.styles||['day'])[0]||'day').toLowerCase();
    const cid='ch_'+s.symbol+'_'+strategy;
    const target=document.getElementById('ms_'+cid);
    if(!target)return;
    try{
      const response=await fetch('/api/market-structure/'+encodeURIComponent(s.symbol));
      if(!response.ok)return;
      const data=await response.json();
      if(data.ok&&data.market_structure&&target.isConnected)target.innerHTML=marketStructureHTML(data.market_structure,s.price_precision);
    }catch(e){}
  });
  await Promise.all(jobs);
}
function openSpotPaperFromSignal(symbol){
  const signal=window._signalCache&&window._signalCache[String(symbol)+'|LONG'];
  if(!signal){toast('Spot signal expired. Refresh Spot signals and try again.',5000);return;}
  setTradeMarket('SPOT');showTab('trades');
  document.getElementById('spotSymbol').value=signal.symbol||symbol;
  document.getElementById('spotEntry').value=signal.market_price||signal.entry||'';
  document.getElementById('spotSL').value=signal.stop_loss||'';
  document.getElementById('spotTP1').value=signal.tp1||'';
  document.getElementById('spotTP2').value=signal.tp2||'';
  document.getElementById('spotPaperStatus').textContent='Signal loaded. Review Position Value and levels before opening.';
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
  m_scale_low.value='';m_scale_high.value='';document.getElementById('scaleRangeFields').style.display='none';document.getElementById('addAdvanced').open=false;['m_adv_dca','m_profit_lock'].forEach(id=>document.getElementById(id).checked=false);['m_dca_gap','m_dca_max','m_dca_mult','m_limit_offset','m_dca_low','m_dca_high','m_sl_pct','m_tp1_pct','m_tp2_pct'].forEach(id=>document.getElementById(id).value='');m_dca_mode.value='traditional';m_dca_zone_tf.value='1h+4h';m_dca_atr_mult.value='1';m_dca_confirm.value='2';m_dca_cooldown.value='300';m_dca_fallback.checked=true;m_profit_activation.value='0.8';m_profit_callback.value='0.5';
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
  const body={symbol:m_symbol.value,side:m_side.value,trade_style:window._selectedTradeStrategy||'day',entry_timeframe:signalMeta.entry_timeframe||({'scalp':'5m','day':'15m','swing':'1h'}[String(window._selectedTradeStrategy||'day').toLowerCase()]||'15m'),signal_adx:signalMeta.adx??null,signal_rsi:signalMeta.rsi??null,signal_di_plus:signalMeta.di_plus??null,signal_di_minus:signalMeta.di_minus??null,signal_atr:signalMeta.atr??null,signal_vwap:signalMeta.vwap??null,signal_adx_direction:signalMeta.adx_direction||"FLAT",signal_rsi_direction:signalMeta.rsi_direction||"FLAT",timeframe_trends:signalMeta.timeframe_trends||{},bias_1d:signalMeta.bias_1d||null,bias_4h:signalMeta.bias_4h||null,order_type:typ,entry:px,limit_price:typ==='LIMIT'?px:null,stop_loss:+m_sl.value,tp1:+m_tp1.value,tp2:+m_tp2.value||null,leverage:+m_lev.value||20,use_max_leverage:!!m_use_max_leverage.checked,margin_mode:m_mm.value,scale_mode:m_scale.value||null,scale_orders:+m_scale_n.value||0,scale_lower_price:rangeLow||null,scale_upper_price:rangeHigh||null,advanced_enabled:adv,dca_enabled:adv&&m_adv_dca.checked,dca_gap_pct:+m_dca_gap.value||1.5,dca_max_orders:+m_dca_max.value||2,dca_multiplier:+m_dca_mult.value||1.5,dca_reference_mode:m_dca_reference.value,dca_smart_catchup:m_dca_smart.value==="true",dca_mode:m_dca_mode.value,dca_zone_timeframe:m_dca_zone_tf.value,dca_atr_multiplier:+m_dca_atr_mult.value||1,dca_confirmation_score:+m_dca_confirm.value||2,dca_fixed_fallback:m_dca_fallback.checked,dca_cooldown_seconds:m_dca_cooldown.value===''?300:Number(m_dca_cooldown.value),scalp_full_exit:m_scalp_full_exit.checked,scalp_tp_pct:m_scalp_tp.value===''?0.5:Number(m_scalp_tp.value),scalp_sl_pct:m_scalp_sl.value===''?1:Number(m_scalp_sl.value),dca_lower_price:+m_dca_low.value||null,dca_upper_price:+m_dca_high.value||null,limit_offset_pct:offset,sl_pct:adv?(+m_sl_pct.value||null):null,tp1_pct:adv?(+m_tp1_pct.value||null):null,tp2_pct:adv?(+m_tp2_pct.value||null):null,profit_lock_enabled:adv&&m_profit_lock.checked,profit_activation_pct:+m_profit_activation.value||0.8,profit_callback_pct:+m_profit_callback.value||0.5,smart_trailing_mode:m_smart_trail_mode.value,smart_trailing_activation_pct:+m_smart_trail_activation.value||0.8,smart_trailing_atr_multiplier:+m_smart_trail_atr.value||2,smart_trailing_timeframe:m_smart_trail_tf.value};
  if(mode==='amount')body.amount_usd=+m_amount.value;
  if(mode==='margin')body.margin_usd=+m_margin.value;
  if(mode==='risk')body.risk_pct=+m_risk.value||1;
  if(mode==='qty')body.quantity=+m_qty.value;
  if(body.scale_mode&&typ!=='LIMIT'){toast('Scaled orders require Limit order type');return;}
  if(body.scale_mode&&(!Number.isInteger(body.scale_orders)||body.scale_orders<2||body.scale_orders>100)){toast('Set number of scaled orders (2ΓÇô100)');return;}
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
  submitBtn.disabled=true;submitBtn.textContent='PlacingΓÇª';
  try{
    const requestUrl=dcaParent?('/api/trades/'+encodeURIComponent(dcaParent)+'/dca'):'/api/trades';
    const response=await fetch(requestUrl,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(requestBody)});
    const d=await response.json();
    if(response.ok&&d.ok){closeModal();toast(d.exchange_placing?'Exchange order queued ┬╖ syncing':(d.pending?(dcaParent?'DCA submitted ┬╖ waiting for exchange fill':'Limit order placed'):(dcaParent?'DCA added':(d.auto_dca?'Auto DCA added':(d.duplicate?'Position updated':'Trade opened')))));speak(m_symbol.value.replace('USDT','')+(dcaParent?(d.pending?' DCA submitted':' DCA added'):' opened'));if(d.account)setAcc(d.account);pinManual=false;showTab('trades');}
    else{const detail=Array.isArray(d.detail)?d.detail.map(x=>x.msg||x.loc?.join('.')).join(', '):d.detail;const venueErrors=Object.entries(d.exchange_results||{}).map(([name,row])=>name.toUpperCase()+': '+(row.reason||row.status||'REJECTED'));const message=[d.error||detail||('Order failed ┬╖ HTTP '+response.status),...venueErrors.filter(x=>!(d.error||'').includes(x))].join(' ΓÇö ');toast(message,8000);}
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
function rememberTradeSectionFolds(){
  if(window._tradeFoldListener||!tradeList)return;
  tradeList.addEventListener('toggle',event=>{
    const section=event.target;
    if(!(section instanceof HTMLDetailsElement)||!section.classList.contains('trade-section')||!section.id)return;
    try{localStorage.setItem('dailySignalTradeFold:'+section.id,section.open?'1':'0');}catch(e){}
  },true);
  window._tradeFoldListener=true;
}
let tradeMarket = (localStorage.getItem('dailySignalTradeMarket')||'FUTURES').toUpperCase()==='SPOT'?'SPOT':'FUTURES';


async function loadSpotAutoTrade(){
 try{const r=await fetch('/api/spot/auto-trade',{cache:'no-store'}),d=await r.json();if(!r.ok||!d.ok)return;const c=d.config||{};const set=(id,v)=>{const e=document.getElementById(id);if(e&&v!==undefined)e.type==='checkbox'?e.checked=!!v:e.value=v;};
 set('spotAutoEnabled',c.enabled);set('spotAutoAmount',c.amount_usd);set('spotAutoMaxOpen',c.max_open);set('spotAutoMinScore',c.min_score);set('spotAutoDailyLoss',c.max_daily_loss_pct);set('spotAutoStyle',c.trade_style);
 set('spotAutoDcaEnabled',c.dca_enabled);set('spotAutoDcaMode',c.dca_mode);set('spotAutoDcaGap',c.dca_gap_pct);set('spotAutoDcaMax',c.dca_max_orders);set('spotAutoDcaMult',c.dca_multiplier);set('spotAutoDcaCooldown',c.dca_cooldown_seconds);set('spotAutoDcaFallback',c.dca_fixed_fallback);
 }catch(e){}
}
async function saveSpotAutoTrade(){
 const v=id=>document.getElementById(id).value, c=id=>document.getElementById(id).checked;
 const body={enabled:c('spotAutoEnabled'),amount_usd:Number(v('spotAutoAmount')),max_open:Number(v('spotAutoMaxOpen')),min_score:Number(v('spotAutoMinScore')),max_daily_loss_pct:Number(v('spotAutoDailyLoss')),trade_style:v('spotAutoStyle'),
 dca_enabled:c('spotAutoDcaEnabled'),dca_mode:v('spotAutoDcaMode'),dca_gap_pct:Number(v('spotAutoDcaGap')),dca_max_orders:Number(v('spotAutoDcaMax')),dca_multiplier:Number(v('spotAutoDcaMult')),dca_cooldown_seconds:Number(v('spotAutoDcaCooldown')),dca_fixed_fallback:c('spotAutoDcaFallback')};
 try{const r=await fetch('/api/spot/auto-trade',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Settings save failed');document.getElementById('spotAutoStatus').textContent='Saved · Paper-only · '+(d.config.enabled?'Enabled':'Disabled');toast('Spot Auto Trade settings saved');}catch(e){toast(e.message,5000);}
}

async function loadSpotPaperWallet(){
 try{const r=await fetch('/api/spot/paper',{cache:'no-store'}),d=await r.json();if(!r.ok||!d.ok)return;const a=d.account||{};[['spotCash',a.cash_usdt],['spotEquity',a.equity_usdt],['spotRealized',a.realized_pnl_usdt],['spotStart',a.start_balance_usdt]].forEach(([id,v])=>{const e=document.getElementById(id);if(e)e.textContent=fmt(v||0);});}catch(e){}
}
async function adjustSpotFunds(action){
 const input=document.getElementById('spotFundsAmount'),amount=Number(input&&input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}
 if(action==='remove'&&!confirm('Remove '+fmt(amount)+' USDT from Spot paper wallet?'))return;
 try{const r=await fetch('/api/spot/paper/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Wallet adjustment failed');const a=d.account||{};[['spotCash',a.cash_usdt],['spotEquity',a.equity_usdt],['spotRealized',a.realized_pnl_usdt],['spotStart',a.start_balance_usdt]].forEach(([id,v])=>{const e=document.getElementById(id);if(e)e.textContent=fmt(v||0);});input.value='';toast(action==='add'?'Spot funds added':'Spot funds removed');}catch(e){toast(e.message,5000);}
}
function toggleSpotOrderType(){const v=document.getElementById('spotOrderType').value,scaled=v.startsWith('SCALED_'),limit=v==='LIMIT';document.getElementById('spotScaledFields').style.display=scaled?'block':'none';document.getElementById('spotEntryLabel').textContent=limit?'Limit Price':'Market Price';document.getElementById('spotEntry').disabled=!limit;}
async function createSpotPaperOrder(){
 const val=id=>document.getElementById(id).value,type=val('spotOrderType');
 const body={symbol:val('spotSymbol'),entry:Number(val('spotEntry'))||0,notional:Number(val('spotNotional')),stop_loss:Number(val('spotSL')),tp1:Number(val('spotTP1')),tp2:Number(val('spotTP2'))||null,order_type:type,limit_price:type==='LIMIT'?Number(val('spotEntry')):null,
 scale_orders:Number(val('spotScaleOrders'))||null,scale_lower_price:Number(val('spotScaleLow'))||null,scale_upper_price:Number(val('spotScaleHigh'))||null,
 dca_enabled:document.getElementById('spotDcaEnabled').checked,dca_mode:val('spotDcaMode'),dca_gap_pct:Number(val('spotDcaGap')),dca_max_orders:Number(val('spotDcaMax')),dca_multiplier:Number(val('spotDcaMult')),dca_cooldown_seconds:Number(val('spotDcaCooldown')),dca_fixed_fallback:document.getElementById('spotDcaFallback').checked};
 try{const r=await fetch('/api/spot/paper/trades',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Spot order failed');document.getElementById('spotPaperStatus').textContent=d.scaled?'Created '+d.trades.length+' pending scaled BUY orders.':'Spot paper order '+(d.trade.status||'created')+'.';loadSpotPaperWallet();loadTrades();}catch(e){document.getElementById('spotPaperStatus').textContent=e.message;toast(e.message,6000);}
}
async function addSpotDca(id){
 const t=(window._tradeCache||{})[String(id)];if(!t)return;const amount=prompt('Additional Spot Position Value (USDT)',String(Math.max(5,Number(t.notional)||25)));if(amount===null)return;const n=Number(amount);if(!(n>0&&Number.isFinite(n))){toast('Enter a valid DCA amount');return;}
 try{const r=await fetch('/api/spot/paper/trades/'+encodeURIComponent(id)+'/dca',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({notional:n})}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Spot DCA failed');toast('Spot DCA added');loadSpotPaperWallet();loadTrades();}catch(e){toast(e.message,6000);}
}

function setTradeMarket(market){
  tradeMarket=String(market||'FUTURES').toUpperCase()==='SPOT'?'SPOT':'FUTURES';
  try{localStorage.setItem('dailySignalTradeMarket',tradeMarket);}catch(e){}
  syncTradeMarketSelector();
  if(tradeMarket==='SPOT'){window._spotAutoLoaded=true;loadSpotPaperWallet();loadSpotAutoTrade();}
  loadTrades();
}
function syncTradeMarketSelector(){
  const f=document.getElementById('tradeMarketFutures'),s=document.getElementById('tradeMarketSpot');
  if(f){f.classList.toggle('on',tradeMarket==='FUTURES');f.style.background=tradeMarket==='FUTURES'?'var(--accent,#1769aa)':'transparent';}
  if(s){s.classList.toggle('on',tradeMarket==='SPOT');s.style.background=tradeMarket==='SPOT'?'var(--accent,#1769aa)':'transparent';}
}
async function loadTrades(){
  syncTradeMarketSelector();
  const spotWorkspace=document.getElementById('spotPaperWorkspace');if(spotWorkspace)spotWorkspace.style.display=tradeMarket==='SPOT'?'block':'none';
  if(tradeMarket==='SPOT'&&!window._spotAutoLoaded){window._spotAutoLoaded=true;loadSpotPaperWallet();loadSpotAutoTrade();}
  if(window._loadingTrades)return;
  window._loadingTrades=true;
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),8000);
  try{
    const scrollY=window.scrollY;
    const openCharts=[...document.querySelectorAll('#tradeList .chartbox[style*="display: block"]')];
    rememberTradeSectionFolds();
    const response=await fetch('/api/trades?market_type='+tradeMarket,{cache:'no-store',signal:controller.signal});
    if(!response.ok)throw new Error('Trade list HTTP '+response.status);
    const d=await response.json();
    if(tradeMarket==='FUTURES'&&d.account)setAcc(d.account);
    if(tradeMarket==='SPOT'&&d.account){const a=d.account;[['spotCash',a.cash_usdt],['spotEquity',a.equity_usdt],['spotRealized',a.realized_pnl_usdt],['spotStart',a.start_balance_usdt]].forEach(([id,v])=>{const el=document.getElementById(id);if(el)el.textContent=fmt(v||0);});}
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
  const foldState=(id, fallback)=>{try{const saved=localStorage.getItem('dailySignalTradeFold:'+id);if(saved!==null)return saved==='1';}catch(e){}return document.getElementById(id)?.open??fallback;};
  const pendingExpanded=foldState('pendingOrdersDetails',false);
  const openExpanded=foldState('openTradesDetails',true);
  const rejectedExpanded=foldState('rejectedTradesDetails',false);
  const closedExpanded=foldState('closedTradesDetails',false);
  let h='';
  if(pending.length){h+='<details id="pendingOrdersDetails" class="trade-section" '+(pendingExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Pending Orders ('+pending.length+')</summary><div class="section-actions">'+(tradeMarket==='FUTURES'?'<button class="btn bad" onclick="cancelAllPending(event)">Cancel All</button>':'')+'</div>';h+=pending.map(t=>`<div class="list-row"><div><span><b class="side ${t.side==='LONG'?'L':'S'}">${t.side}</b> ${t.symbol} ┬╖ ${t.exchange_placing?'EXCHANGE SUBMITTING':String(t.order_type||'LIMIT')} ┬╖ ${t.order_type==='LIMIT'?fmtSymbolPrice(t.symbol,t.limit_price,t.price_precision):'Market'} ┬╖ Value $ ${fmt(t.notional)} ┬╖ Qty ${t.qty} ┬╖ ${t.market_type==='SPOT'?'SPOT · NO LEVERAGE':(t.exchange_executions&&t.use_max_leverage?'MAX / venue':(t.leverage||'—')+'x')}</span>${exchangeExecutionHTML(t)}</div>${t.exchange_placing?'<button class="btn dim" disabled>PlacingΓÇª</button>':pendingCancelButton(t)}</div>`).join('');h+='</details>';}
  if(rejected.length){h+='<details id="rejectedTradesDetails" class="trade-section" '+(rejectedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Exchange Rejected ('+rejected.length+')</summary><div class="section-actions"><button class="btn bad" onclick="clearRejectedTrades(event)">Clear Rejected</button></div>';h+=rejected.map(t=>'<div class="list-row"><div><b class="side '+(t.side==='LONG'?'L':'S')+'">'+t.side+'</b> '+t.symbol+' ┬╖ REJECTED ┬╖ '+String(t.exchange_execution_error||'Exchange did not accept the order').slice(0,160)+exchangeExecutionHTML(t)+'</div></div>').join('');h+='</details>';}
  window._tradeCache=Object.fromEntries((d.trades||[]).map(t=>[String(t.id),t]));
  if(open.length){h+='<details id="openTradesDetails" class="trade-section" '+(openExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Running Trades ('+open.length+')</summary>';h+=open.map(t=>{
    const L=t.side==='LONG';const up=(t.unrealized_pnl||0)>=0;
    const trail=t.callback_rate?(t.callback_rate+'%'):((t.trailing_pct||0)?(t.trailing_pct+'%'):'ΓÇö');
    return `<article data-trade-id="${t.id}" class="card ${L?'L':'S'}${t.hit?' hit':''}">
      <div class="head"><div><span class="side ${L?'L':'S'}">${t.side}</span><span class="sym">${t.symbol}</span>
        ${t.market_type==='SPOT'?'<span class="tag">SPOT · NO LEVERAGE</span>':`<span class="tag">${t.exchange_executions&&t.use_max_leverage?'MAX / venue':t.leverage+'x'}</span><span class="tag">${t.margin_mode||'CROSS'}</span>`}<span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span>
        ${tradePriceChangeTags(t,false)}
        <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'ΓÇö':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'% 24H'}</span>
        ${t.auto_trade?'<span class="tag" style="background:#164e3b;color:#6ee7b7">BOT</span>':''}
        ${t.hit?`<span class="tag" style="background:#fbbf24;color:#111">${t.hit}</span>`:''}
        ${(t.dca_count||0)?`<span class="tag">DCA ${t.dca_count}</span>`:''}</div>
        <div class="score" style="color:${up?'var(--gn)':'var(--rd)'}">${up?'+':''}$${fmt(t.unrealized_pnl||0)}</div></div>
${t.analysis_alert?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">ΓÜá '+t.analysis_alert+'</div>':''}
      ${t.last_dca_rejection?'<div class="hint" style="border:1px solid #d9a441;padding:8px;margin:8px 0;border-radius:8px">DCA not placed: '+String(t.last_dca_rejection).slice(0,200)+'</div>':''}
      ${t.auto_dca_pending?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">DCA submitted ┬╖ waiting for exchange fill confirmation</div>':''}
      ${t.trailing_recommendation&&!t.exchange_executions?'<div class="hint" style="border:1px solid #22d3ee;padding:8px;margin:8px 0;border-radius:8px">Suggested trailing: activate at +'+t.trailing_recommendation.activation_profit_pct+'% profit ┬╖ callback '+t.trailing_recommendation.callback_pct+'% <button class="btn dim" onclick="applySuggestedTrail(\''+t.id+'\','+t.trailing_recommendation.activation_profit_pct+','+t.trailing_recommendation.callback_pct+')">Apply</button></div>':''}
      ${marketSummaryHTML(t)}
      ${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}
      ${t.exchange_close_error?'<div class="hint" style="color:var(--rd)">Close failed: '+String(t.exchange_close_error).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))+'</div>':''}
      ${t.exchange_dca_error?'<div class="hint" style="color:var(--rd)">DCA failed: '+String(t.exchange_dca_error).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))+'</div>':''}
      <div class="vals">
        <div><em>Average Entry</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div>
        <div><em>Mark Price</em><strong>${t.current_price==null?'ΓÇö':fmtSymbolPrice(t.symbol,t.current_price,t.price_precision)}</strong></div>
        <div><em>Position Value</em><strong>${fmt((Number(t.current_price||t.entry)||0)*Math.abs(Number(t.qty)||0))}</strong></div>
        ${t.market_type==='SPOT'?'':`<div><em>${t.exchange_executions?'Venue Liq.':'Liquidation Price'}</em><strong>${tradeLiquidationValue(t)?fmtSymbolPrice(t.symbol,tradeLiquidationValue(t),t.price_precision):"ΓÇö"}</strong></div>`}
        <div class="trade-levels">
          <div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} ┬╖ ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'ΓÇö'}%</strong></div>
          <div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} ┬╖ ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'ΓÇö'}%</strong></div>
          <div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' ┬╖ '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'ΓÇö')+'%':'ΓÇö'}</strong></div>
          ${t.tp3?'<div><em>TP3 %</em><strong>'+fmtSymbolPrice(t.symbol,t.tp3,t.price_precision)+' ┬╖ '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp3)-Number(t.entry)):(Number(t.entry)-Number(t.tp3)))/Number(t.entry)*100).toFixed(2):'ΓÇö')+'%</strong></div>':''}
        </div>
        ${t.market_type==='SPOT'?'':`<div><em>${t.exchange_executions?'Reference Margin':'Margin'}</em><strong>${fmt(t.margin)}</strong></div>`}
        <div><em>${t.exchange_executions?'Reference Qty':'Qty'}</em><strong>${fmtQty(t.qty,t.qty_step)}</strong></div>
        <div><em>Trade Amount</em><strong>${fmt(t.notional||((Number(t.entry)||0)*Math.abs(Number(t.qty)||0)))}</strong></div>${t.exchange_executions?'<div><em>Reference Risk</em><strong>'+fmt(t.risk_usd)+'</strong></div>':''}
        <div><em>${t.exchange_executions?'Reference PnL%':'PnL%'}</em><strong class="${up?'up':'dn'}">${(Number(t.margin)>0?((Number(t.unrealized_pnl)||0)/Number(t.margin))*100:(Number(t.pnl_pct)||0)).toFixed(2)}%</strong></div>
        ${t.realized_pnl!=null?'<div><em>Realized PnL</em><strong class="'+(Number(t.realized_pnl)>=0?'up':'dn')+'">'+(Number(t.realized_pnl)>=0?'+':'')+fmt(t.realized_pnl)+'</strong></div>':''}
        <div><em>Fee</em><strong class="dn">-${tradeFeeSummary(t).fee.toFixed(2)} ${tradeFeeSummary(t).pct.toFixed(2)}%</strong></div>
        <div><em>Net PnL</em><strong class="${(Number(t.unrealized_pnl||0)+Number(t.realized_pnl||0))>=0?'up':'dn'}">${(Number(t.unrealized_pnl||0)+Number(t.realized_pnl||0)>=0?'+':'-')}${fmt(Math.abs(Number(t.unrealized_pnl||0)+Number(t.realized_pnl||0)))}</strong></div>
        <div><em>Liq. Distance</em><strong>${t.liquidation_distance_pct==null?"ΓÇö":fmt(t.liquidation_distance_pct)+"%"}</strong></div>
        <div><em>Max Drawdown</em><strong class="dn">${t.max_drawdown_pct==null?'ΓÇö':fmt(t.max_drawdown_pct)+'%'}</strong></div>
        ${t.market_type==='SPOT'?'':`<div><em>Trail</em><strong>${trail}${t.trailing_active?" ┬╖ ACTIVE":""}</strong></div>`}
        <div class="trade-time"><em>Opened</em><strong>${(t.opened_at||t.filled_at||t.created_at)?new Date(t.opened_at||t.filled_at||t.created_at).toLocaleString():'ΓÇö'}</strong></div>
        <div class="trade-time"><em>Time</em><strong>${durationShort(t.opened_at||t.filled_at||t.created_at,new Date().toISOString(),null)}</strong></div>
      </div>
      ${marketStructureHTML(t.market_structure,t.price_precision)}
      ${dcaReferenceHTML(t)}
      <div class="actions">
        ${t.market_type==='SPOT'?`<button class="btn bad" onclick="closeSpotPaperTrade('${t.id}')">Close Spot</button><button class="btn good" onclick="addSpotDca(this.closest('[data-trade-id]').dataset.tradeId)">Add DCA</button><button class="btn dim" onclick="editSpotPaperLevels('${t.id}')">SL/TP</button>`:`<button class="btn good" ${t.exchange_action_in_progress==='DCA'?'disabled':''} onclick="addDcaTrade('${t.id}')">${t.exchange_action_in_progress==='DCA'?'Adding':'Add Trade / DCA'}</button><button class="btn bad" ${t.exchange_action_in_progress==='CLOSE'?'disabled':''} onclick="closeTrade('${t.id}')">${t.exchange_action_in_progress==='CLOSE'?'Closing':'Close'}</button>${exchangeHasPendingOrders(t)?`<button class="btn dim" onclick="cancelPending('${t.id}')">Cancel Pending Remainder</button>`:''}<button class="btn dim" onclick="trailPrompt('${t.id}',${t.callback_rate||t.trailing_pct||0},${t.trailing_activation_price||0})">Trailing Stop</button><button class="btn dim" onclick="editLevels('${t.id}',${t.stop_loss},${t.tp1},${t.tp2||0})">SL/TP</button>`}
        <button class="btn dim" onclick="shareTrade('${t.id}')">Share</button>
        ${t.market_type==='SPOT'?'':`<button class="btn dim" onclick="toggleChart('ct_${t.id}','${t.symbol}')">Chart</button>`}
      </div>
      <div class="chartbox" id="ct_${t.id}"></div></article>`;}).join('');h+='</details>';}
  if(closed.length){h+='<details id="closedTradesDetails" class="trade-section" '+(closedExpanded?'open':'')+'><summary class="sec" style="cursor:pointer">Closed Trade History ('+closed.length+')</summary>';h+=closed.slice().sort((a,b)=>String(b.closed_at||'').localeCompare(String(a.closed_at||''))).slice(0,50).map(t=>{
    const pnlValue=t.realized_pnl!=null?t.realized_pnl:(t.estimated_exchange_realized_pnl!=null?t.estimated_exchange_realized_pnl:((String(t.side).toUpperCase()==="LONG"?1:-1)*((Number(t.close_price)||Number(t.current_price)||0)-(Number(t.entry)||0))*(Number(t.qty)||0)));
    const pnl=Number(pnlValue)||0,exit=Number(t.average_close_price)||Number(t.close_price)||Number(t.actual_close_price)||0;
    const feeSummary=tradeFeeSummary(t),marginValue=Number(t.margin)||0;
    const roiNetPnl=['exchange_fills_fees_funding','spot_paper_net_fees'].includes(t.pnl_source||'')?pnl:(pnl-feeSummary.fee);
    const roiPct=t.pnl_sync_pending||!(marginValue>0)?null:(roiNetPnl/marginValue*100);
    const pnlLabel=t.exchange_executions&&t.pnl_sync_pending?'Sync Pending':((pnl>=0?'+':'')+fmt(pnl));
    const openedStamp=t.opened_at||t.filled_at||t.created_at;const openedAt=openedStamp?new Date(openedStamp).toLocaleString():'ΓÇö';
    const closedAt=t.closed_at?new Date(t.closed_at).toLocaleString():'ΓÇö';
    const tradeAmount=Array.isArray(t.dca_history)&&t.dca_history.length?t.dca_history.reduce((sum,x)=>sum+(Number(x.notional)||0),0):(Number(t.notional)||((Number(t.entry)||0)*(Number(t.qty)||0)));
    return `<div class="history-trade" data-trade-id="${t.id}"><div class="head"><span><b class="side ${t.side==="LONG"?"L":"S"}">${t.side}</b> <b>${t.symbol}</b> ${t.market_type==='SPOT'?'<span class="tag">SPOT · NO LEVERAGE</span>':`<span class="tag">${t.leverage||'—'}x</span> <span class="tag">${t.margin_mode||'CROSS'}</span>`} <span class="tag ${t.daily_change_pct==null?'':(Number(t.daily_change_pct)>=0?'up':'dn')}">${t.daily_change_pct==null?'ΓÇö':(Number(t.daily_change_pct)>=0?'+':'')+Number(t.daily_change_pct).toFixed(2)+'%'} 24H</span> <span class="tag">${({scalp:'Scalp',day:'Day',swing:'Swing'}[String(t.trade_style||'day').toLowerCase()]||'Day')}</span> ${tradePriceChangeTags(t,true)} ${t.auto_trade?'<span class="tag">BOT</span>':''} ${Math.max(Number(t.dca_count||0),Array.isArray(t.dca_history)?Math.max(0,t.dca_history.length-1):0)>0?'<span class="tag">DCA '+Math.max(Number(t.dca_count||0),Array.isArray(t.dca_history)?Math.max(0,t.dca_history.length-1):0)+'</span>':''} ┬╖ ${(()=>{const hit=String(t.hit||'').toUpperCase();const r=String(hit&&hit!=='EXCHANGE_POSITION_CLOSED'?hit:(t.close_reason||hit||'')).toUpperCase();const label=({SL_TRAILING:'Trailing SL',TP_TRAILING:'Profit-lock ┬╖ Trail SL',TP1_TRAILING:'TP1 hit ┬╖ Trail SL',TP2_TRAILING:'TP2 hit ┬╖ Trail SL',TP3_TRAILING:'TP3 hit ┬╖ Trail SL',SCALP_TP_TRAILING:'Scalp ┬╖ Trail SL',STOP_LOSS:'SL ┬╖ Direct',SL:'SL ┬╖ Direct',TP1:'TP1 hit',TP2:'TP2 hit',TP3:'TP3 hit',TAKE_PROFIT:'TP hit',AUTO_SIGNAL_EXIT:'Opposite signal exit',OPPOSITE_SIGNAL_EXIT:'Opposite signal exit',MANUAL_EXIT:'Manual exit',LIQUIDATION:'Liquidation'}[r]||(r==='EXCHANGE_POSITION_CLOSED'?(Object.values(t.exchange_executions||{}).some(x=>x.close_history_pending)?'Exchange close ┬╖ syncing':'Exchange close ┬╖ source unknown'):(r||'Closed').replace(/_/g,' ')));return r==='OPPOSITE_SIGNAL_EXIT'&&t.exit_reason_detail?label+' ┬╖ '+t.exit_reason_detail:label;})()}</span><b style="color:${pnl>=0?'var(--gn)':'var(--rd)'}">${pnlLabel}</b></div>${tradeIndicatorHTML(t)}${exchangeExecutionHTML(t)}<div class="vals"><div><em>Entry Price</em><strong>${fmtSymbolPrice(t.symbol,t.entry,t.price_precision)}</strong></div><div><em>Average Close Price</em><strong>${exit?fmtSymbolPrice(t.symbol,exit,t.price_precision):'ΓÇö'}</strong></div><div><em>Quantity</em><strong>${fmtQty(t.qty,t.qty_step)}</strong></div><div><em>Position Value</em><strong>${fmt(exit*Math.abs(Number(t.qty)||0))} USDT</strong></div><div><em>Trade Amount</em><strong>${fmt(tradeAmount)} USDT</strong></div><div class="trade-performance"><div><em>PNL %</em><strong class="${marginValue>0?(pnl/marginValue>=0?'up':'dn'):(pnl>=0?'up':'dn')}">${marginValue>0?(pnl/marginValue*100).toFixed(2)+'%':'ΓÇö'}</strong></div><div><em>Fee</em><strong class="dn">-${feeSummary.fee.toFixed(2)} ${feeSummary.pct.toFixed(2)}%</strong></div><div><em>ROI %</em><strong class="${roiPct===null?'':(roiPct>=0?'up':'dn')}">${roiPct===null?'ΓÇö':roiPct.toFixed(2)+'%'}</strong></div><div><em>Max Drawdown</em><strong class="dn">${t.max_drawdown_pct==null?'ΓÇö':fmt(t.max_drawdown_pct)+'%'}</strong></div></div><div class="trade-levels"><div><em>SL %</em><strong>${fmtSymbolPrice(t.symbol,t.stop_loss,t.price_precision)} ┬╖ ${Number(t.entry)>0?Math.abs((Number(t.stop_loss)-Number(t.entry))/Number(t.entry)*100).toFixed(2):'ΓÇö'}%</strong></div><div><em>TP1 %</em><strong>${fmtSymbolPrice(t.symbol,t.tp1,t.price_precision)} ┬╖ ${Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp1)-Number(t.entry)):(Number(t.entry)-Number(t.tp1)))/Number(t.entry)*100).toFixed(2):'ΓÇö'}%</strong></div><div><em>TP2 %</em><strong>${t.tp2?fmtSymbolPrice(t.symbol,t.tp2,t.price_precision)+' ┬╖ '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp2)-Number(t.entry)):(Number(t.entry)-Number(t.tp2)))/Number(t.entry)*100).toFixed(2):'ΓÇö')+'%':'ΓÇö'}</strong></div>${t.tp3?'<div><em>TP3 %</em><strong>'+fmtSymbolPrice(t.symbol,t.tp3,t.price_precision)+' ┬╖ '+(Number(t.entry)>0?((t.side==='LONG'?(Number(t.tp3)-Number(t.entry)):(Number(t.entry)-Number(t.tp3)))/Number(t.entry)*100).toFixed(2):'ΓÇö')+'%</strong></div>':''}</div><div class="trade-time"><em>Opened</em><strong>${openedAt}</strong></div><div class="trade-time"><em>Closed</em><strong>${closedAt}</strong></div><div class="trade-time"><em>Time</em><strong>${durationShort(openedStamp,t.closed_at,t.duration_seconds)}</strong></div></div>${marketSummaryHTML(t)}${marketStructureHTML(t.market_structure,t.price_precision)}${dcaReferenceHTML(t)}<div class="actions"><button class="btn dim" onclick="shareTrade('${t.id}')">Share</button></div></div>`;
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
  mTitle.textContent='Add Trade / DCA ┬╖ '+t.symbol;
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
const BINANCE_SHARE_DESIGNS={
 binance_1:{file:'1797007080626-6558c33f08584e62aff9f490acb2390c.png',label:'Classic Default',pnl:'both'},
 binance_2:{file:'1797007279525-b34e9b5c94a246e29e3a760a4b4fd7a0.png',label:'Second Uploaded Design',pnl:'both'}
};
function selectedBinanceDesign(){const id=localStorage.getItem('dailySignalBinanceDesign')||'binance_1';return BINANCE_SHARE_DESIGNS[id]?id:'binance_1';}
function syncBinanceDesignOptions(){
 const select=document.getElementById('shareBinanceDesign');if(!select)return;
 const selected=selectedBinanceDesign();
 select.replaceChildren(...Object.entries(BINANCE_SHARE_DESIGNS).map(([id,meta],index)=>{
  const option=document.createElement('option');option.value=id;
  option.textContent=(index+1).toString().padStart(2,'0')+' ┬╖ '+meta.label;
  return option;
 }));
 select.value=selected;
}
function shareTrade(id){const t=window._tradeCache&&window._tradeCache[String(id)];if(!t){toast('Trade details unavailable');return;}window._sharingTrade=t;shareTemplate.value='binance';syncBinanceDesignOptions();shareBinanceDesign.value=selectedBinanceDesign();shareBg.style.display='flex';changeShareTemplate();}
function changeBinanceDesign(){
 const id=shareBinanceDesign.value;
 if(!BINANCE_SHARE_DESIGNS[id]){shareBinanceDesign.value=selectedBinanceDesign();return;}
 localStorage.setItem('dailySignalBinanceDesign',id);
 if(window._sharingTrade)drawBinanceShareCard(window._sharingTrade);
}
function changeShareTemplate(){
 localStorage.setItem('dailySignalShareTemplate',shareTemplate.value);
 const picker=document.getElementById('binanceDesignPicker');
 if(picker)picker.style.display=shareTemplate.value==='binance'?'block':'none';
 if(shareTemplate.value==='binance'){
  const id=BINANCE_SHARE_DESIGNS[shareBinanceDesign.value]?shareBinanceDesign.value:selectedBinanceDesign();
  shareBinanceDesign.value=id;
  localStorage.setItem('dailySignalBinanceDesign',id);
 }
 if(window._sharingTrade)drawShareCard(window._sharingTrade);
}
function closeShare(){shareBg.style.display='none';}
function drawShareCard(t){
 if(shareTemplate.value==='binance'){drawBinanceShareCard(t);return;}
 if(shareTemplate.value==='bybit'){drawBybitShareCard(t);return;}
 const c=shareCanvas,ctx=c.getContext('2d');c.width=1800;c.height=2400;ctx.scale(2,2);const w=900,h=1200;
 const closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0));
 const exit=closed?(Number(t.average_close_price)||Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);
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
 txt(t.symbol||'ΓÇö',90,220,42,'#f5f7fb','800');rr(90,236,116,27,9,side==='LONG'?'#123b35':'#421c2b');txt(side,104,256,16,sideColor,'800');
 txt(closed?'CLOSED':'RUNNING',810,252,16,closed?'#b9c5d5':'#63c9e6','700','right');
 txt(t.exchange_executions?'EXCHANGE P&L':'TRADE P&L',90,337,16,'#91a2ba','700');
 txt((positive?'+':'-')+'$'+fmt(Math.abs(pnl)),90,420,70,positive?green:red,'800');
 rr(650,365,160,56,14,positive?'#10352f':'#3a2028');txt((pnlPct>=0?'+':'')+fmt(pnlPct)+'%',730,402,27,positive?green:red,'800','center');
 const rows=[['ENTRY PRICE',fmtSymbolPrice(t.symbol,t.entry,t.price_precision)],[closed?'CLOSE PRICE':'MARK PRICE',fmtSymbolPrice(t.symbol,exit,t.price_precision)],['POSITION VALUE','$'+fmt(notional)],['QUANTITY',fmt(qty)],['LEVERAGE',lev+'x'],['MARGIN','$'+fmt(margin)]];
 rr(64,470,772,286,18,'#0e1929','#26364d');
 rows.forEach((r,i)=>{const col=i%2,row=Math.floor(i/2),x=94+col*365,y=520+row*78;txt(r[0],x,y,14,'#8fa1b9','700');txt(r[1],x,y+34,25,'#edf3ff','700');});
 ctx.strokeStyle='#2b3b52';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(64,790);ctx.lineTo(836,790);ctx.stroke();
 txt((t.hit||(closed?'CLOSED':'RUNNING'))+' ┬╖ '+(t.margin_mode||'CROSS'),90,827,16,'#c5d0df','700');
 const stamp=t.created_at?shareCardTimestamp(t.created_at):'ΓÇö';txt('Opened '+stamp+(closed&&t.closed_at?' ┬╖ Closed '+shareCardTimestamp(t.closed_at):''),90,854,14,'#8799b2','500');
 rr(64,888,772,250,20,'#111d2d','#33445a');txt('JOIN OUR EXCHANGE COMMUNITY',450,922,16,'#f2f5fa','700','center');
 const bybitQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAHgAAAB4CAIAAAC2BqGFAAAEEUlEQVR42u2dUW/jMAyD28P9/7/cexgwDIVLkFR6i5vPb21TL9UoipJl5/54PG6M948/mABDY2gGhsbQGJqBoTE0A0OfdfzVH9/v93TGr1Tz+4tPL3+++f3+U3a6vFjfyXIGPa15/+kPB9HnRrTzv9J4caDxCu9LeE7QKnzuHb8dRBMML04d2keWzqU9PQpEjqfPi716fv+Hg+itEF0DZKL2ltc4kVP/lYmEhaMJhlDHm+Z98uhX5PD1Uvvyq6lSWf1/KAJEb4XoQkVpeefouQjgx0bgA+UjiD4Togt2M+XdEp66uOGUPopax6tbOorZQTTB8LPG/U0tYWYRcskDUSASXzHXCnSwBdGfhWiNOAEcHbscFWVWKsT9a3mn/WbpkaZeBNEEQ6gjimw+22h+cKSr9vRIXB/Fh1DHhrUOR0tFasyJKtpFli+LezDFX+3oIJpgeCnq8LWnjgxODIzcX5OPU1l99RVnlb3IHkH0ORBd1xk6cSai66RcqZ3Md6BJVQREEwwJhksfLxpcbnK5Wnt60T460drzCUH0KTNDX2CZAPEX6PQMTq2jC6eO18LRBMPrjWaFJfpKJL1rSbvkIrOhQF/s8xWIvkZm+ATSAgtzAadj49f7UXEGjv5QeecnLHpzXITHeUtu1ExStJyBaOQd1OHrpKj/atKONVklWM7gNJfO28ZA9DkSliWinVA2l2VRS1iEuHrruVmxAdEEQ6ijKD5EvuzXUuZ7tc1Cqx/SIwIB0bvVOsxUyil9TLo+RPWu2+9W7ygA0QRDMkO9LdCRz+YuPl9HF0c4TdYMfTuA6K0yQxEoovKFo7QmZcxI7UUNmN2VIJpgeM3MMKoBOXvYozpUtIbt536TNRQ2C20u7zR8Jqmgk4jqRcLlGvbTNcWxnfNUEETvI+9Snd+xW9Q4Gwm7Sf5SlF9ANPLustRRaJ2oDjAPyA45mGzjT0VmuKG88+sMZttrUZoo2r30DAee5OJ7LYgmGF6KOvyDJKNTk953HmtxfJJDL/PGMBB9pmDonKujs6bD8ejsGehW14YJLYgmGEIdEQ84HS1Rmjc5D9BZa4/oUf98ikr7IFpHP6d3OHKRoldRtHtFT8OaPOsLjiYYQh2OvzvnaHUbI4QXR8dUFPLfyRsnKQKIPlNmWFQbuk+djbTz3DLailvsyAPRBEOoo87uIk8szhuMyMdJJid7eMkMd0N0lLlp+NRLcGZ3s3NNcRiR1qwEw20RPcT+LVlGihr0nR0u5jnGRcICopF3UMevjKhbxX+OZNTi77S/dtEVRJ8Y0f66b9RRGD2vY6kXJ88kiQ7qo9ZBMGT41DF55uzSyxzHjx4Cq8+PrlPBgjNB9C+Pdz0KlQGiMTSGZmBoDM3A0BgaQzMw9C7jH237qCalKPU7AAAAAElFTkSuQmCC',binanceQr='data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAJwAAACcCAIAAAAF2lUaAAADXklEQVR42u3dwQ6jMAyE4WW17//K3WsvSFj2BEK//1hRoBnZUyfBHJ/P5w/exV9DQFQQFUQFUUFUooKoICqICqICqL+Ov+uHHQcx/iFz+acO9e6Mo99dv7q/XSulRg3kSr9gqjYw1OrOb3qMR3fql73+5xT93N2/vS4iVTpF0TF3p5azfVVLznzvERdeOVa359P1Z2JcROp0i+Iir09NcGUb1Xr0SvHJ2pokQqiEhU8dZL0fOwVH63eW3q+WqSCqETFb3nqSv/oXKtTsyZ+b3rcRKr0C6JiD09N7GXt7CG64n9Xzp/4PD1uIlX6BVGxn6c+YT6zusaZOL46PneNm0iVfkFUPNdTq2uQnfNcWaesrmueHT/lhZ09TYn9UCJV+gVR8VxP7XhJ1RsS66adZ2Om9jp1xk2kgqhExfs9tVOTfR9zZQ42/Xzq1O+qfndq/lmkSr8gKm7nWNljr+MfVd9dec+J63a8X6RKvyAqnlunTu1x7XjSVH+GqbXhld+t3rNIlX5BVDy3Tu3k/U5/wU5/3WrNnX4GZmo+gKdKvyAq3umpiXe8pD2v4+udWjkxHyBSpV8QFY9i7F1vU+uOiZ77K/stTI1Jx19FqvQLouK5njpVI1Y9b6rerV7rrl4NU9cVqdIviIq969SVdVu1Bq0+qzpV+071uBCpICpR8f46dcpHr3jMVO/AznkS+5ZFKohKVPyWp1b9ZmoOdmp9NL33uPpfRB8lEBVEfSXH1D7YqpdM7XGd6ruUrh1XvudcpEq/ICr2rlMTvXw773RL++hKjxSpICpR8Vuemu7Jl9jL06mhp/YcJdZfRar0C6JiP09N+MrU2mdiTrjz7vTOuIlUEJWo2IJWD/1Ev730muvKPUor/5eIVOkXRMUedWq6X3zHR9N9BKt+3PmfoU4FUYmK93tqeq00XadO1YjlSYCb3oEjUqVfEBXP9dSpmvVpe2XT9zM1N67fL4hKVLzTU3fxyJU17tkeq6lzqlNBVKLi/Z56V+04VS8m+iVN9Y1Sp4KoRAVPvdN3O+uy1edQO55Xra1FKohKVLzfU1fO607Vc9V+TJ0at/NfwXtpQFSi4v2empibTXhYZ2013a84XfuKVOkXRMUtHHf1pIVIBVGJCqKCqCAqiAqiEhVEBVER4z9+nLlnh7jOBAAAAElFTkSuQmCC';
 function addQr(data,cx,label,ref,color){return new Promise(resolve=>{const img=new Image();img.onload=()=>{rr(cx-65,940,130,130,9,'#fff');ctx.drawImage(img,cx-58,947,116,116);txt(label,cx,1090,14,color,'800','center');txt('Referral: '+ref,cx,1117,13,'#e8edf5','600','center');resolve();};img.onerror=resolve;img.src=data;});}
 // The embedded Binance QR data URI in older builds is truncated/invalid.
 // Reuse the verified QR printed in the original Binance template instead.
 function addBinanceQrFromTemplate(){
  return new Promise(resolve=>{
   const source=new Image();
   source.onload=()=>{
    rr(575,940,130,130,9,'#fff');
    const sx=source.naturalWidth,sy=source.naturalHeight;ctx.drawImage(source,Math.round(sx*.774),Math.round(sy*.764),Math.round(sx*.182),Math.round(sy*.126),582,947,116,116);
    txt('BINANCE FUTURES',640,1090,14,'#f0b90b','800','center');
    txt('Referral: 1010539895',640,1117,13,'#e8edf5','600','center');
    resolve();
   };
   source.onerror=()=>resolve();
   source.src='/share_assets/1797007279525-b34e9b5c94a246e29e3a760a4b4fd7a0.png';
  });
 }
 window._shareCardReady=Promise.all([addQr(bybitQr,260,'BYBIT','AJR5EMO','#f5f7fb'),addBinanceQrFromTemplate()]);
}
function shareCardTimestamp(){
 const parts=new Intl.DateTimeFormat('en-GB',{
  timeZone:'Asia/Dhaka',year:'numeric',month:'2-digit',day:'2-digit',
  hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'
 }).formatToParts(new Date());
 const v=Object.fromEntries(parts.map(x=>[x.type,x.value]));
 return v.year+'-'+v.month+'-'+v.day+' '+v.hour+':'+v.minute+':'+v.second;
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
 const design=shareBinanceDesign.value||selectedBinanceDesign(),meta=BINANCE_SHARE_DESIGNS[design]||BINANCE_SHARE_DESIGNS.binance_1,filename=meta.file;
 const bg=new Image();
 window._shareCardReady=new Promise(resolve=>{
  bg.onload=()=>{
   const w=936,h=1280;c.width=w*2;c.height=h*2;ctx.setTransform(2,0,0,2,0,0);ctx.imageSmoothingEnabled=true;ctx.imageSmoothingQuality='high';ctx.drawImage(bg,0,0,w,h);
   // Keep the original header/profile artwork unchanged. Replace the two
   // compact baked-in price panels with background sampled from beside each panel.
   const tx=(v,x,y,z,col,weight='500',maxWidth=0)=>{ctx.fillStyle=col;ctx.font=weight+' '+z+'px Arial,sans-serif';if(maxWidth&&ctx.measureText(String(v)).width>maxWidth)ctx.font=weight+' '+Math.max(14,Math.floor(z*maxWidth/ctx.measureText(String(v)).width))+'px Arial,sans-serif';ctx.fillText(String(v),x,y);};
   const stamp=shareCardTimestamp();
   tx(stamp,180,250,27,'#e8e8e8','400',680);
   const sym=String(t.symbol||'ΓÇö').replace('/','').replace(':USDT','').replace(':USDC','').replace(':','');
   const quote=/USDC/i.test(String(t.symbol||''))?'USDC':'USDT';
   tx(sym+' Perpetual',60,455,48,'#fff','700',820);
   const side=String(t.side||'LONG').toUpperCase();
   tx(side==='LONG'?'Long':'Short',60,520,34,side==='LONG'?green:red,'500');
   tx('|',164,520,34,'#555','400');
   tx((lev?String(lev).replace(/\.0$/,''):'ΓÇö')+'x',190,520,34,'#ddd','500');
   const qty=Number(t.qty)||0,notional=Number(t.notional)||Number(t.entry||0)*qty,margin=Number(t.margin)||(lev>0?notional/lev:0),pct=margin>0?pnl/margin*100:0;
   if(meta.pnl==='amount'||meta.pnl==='both')tx((pnl>=0?'+':'-')+fmt(Math.abs(pnl))+' '+quote,60,655,72,positive?green:red,'700',820);
   if(meta.pnl==='percent')tx((pct>=0?'+':'')+fmt(pct)+'%',60,690,70,positive?green:red,'700',820);
   if(meta.pnl==='both')tx((pct>=0?'+':'')+fmt(pct)+'%',60,745,48,positive?green:red,'700',420);
   tx('Entry Price',60,835,32,'#8b8b8b','400',380);
   tx(closed?'Average Close Price':'Mark Price',490,835,32,'#8b8b8b','400',380);
   tx(fmtSymbolPrice(t.symbol,t.entry,t.price_precision),60,895,38,'#fff','500',380);
   tx(fmtSymbolPrice(t.symbol,exit,t.price_precision),490,895,38,'#fff','500',380);
   resolve();
  };
  bg.onerror=()=>{ctx.fillStyle='#000';ctx.fillRect(0,0,c.width,c.height);resolve();};
  bg.src='/share_assets/cleaned/'+design+'.jpg?v=3';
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
   const sym=String(t.symbol||'ΓÇö').replace('/','').replace(':USDT','').replace(':','');
   tx(sym,37,222,37,'#fff','700',550);
   const side=String(t.side||'LONG').toUpperCase();
   ctx.fillStyle='#303238';ctx.beginPath();ctx.roundRect(225,190,162,35,17);ctx.fill();
   tx((side==='LONG'?'Long':'Short')+' '+(lev||'ΓÇö')+'.0X',240,215,21,side==='LONG'?green:red,'600',140);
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
function shareFileName(){const t=window._sharingTrade||{};const design=shareTemplate.value==='binance'?'-'+(shareBinanceDesign.value||'binance_1'):'';return (t.symbol||'trade')+design+'-'+(t.status||'trade').toLowerCase()+'.png';}
function shareSummary(){const t=window._sharingTrade||{},closed=t.status==='CLOSED',pnl=closed?(Number(t.realized_pnl)||0):((Number(t.realized_pnl)||0)+(Number(t.unrealized_pnl)||0)),exit=closed?(Number(t.close_price)||Number(t.current_price)||0):(Number(t.current_price)||Number(t.entry)||0);return (t.symbol||'Trade')+' '+(t.side||'')+' ┬╖ '+(closed?'Closed':'Running')+' ┬╖ Entry '+fmtPrice(t.entry,t.price_precision)+' ┬╖ '+(closed?'Close ':'Mark ')+fmtPrice(exit,t.price_precision)+' ┬╖ PnL '+(pnl>=0?'+':'-')+'$'+fmt(Math.abs(pnl))+(t.exchange_executions?' ┬╖ Exchange estimate':' ┬╖ Paper trade');}
function shareCardBlob(){return new Promise(resolve=>shareCanvas.toBlob(resolve,'image/png'));}
async function saveShareCard(){await (window._shareCardReady||Promise.resolve());const blob=await shareCardBlob();if(!blob){toast('Could not create image');return;}const url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=shareFileName();a.click();setTimeout(()=>URL.revokeObjectURL(url),1500);}


function pendingCancelButton(t){const fn=t.market_type==='SPOT'?'cancelSpotPending':'cancelPending';return `<button class="btn dim" onclick="${fn}('${String(t.id)}')">Cancel</button>`;}
async function closeSpotPaperTrade(id){if(!confirm('Close this Spot paper position at the latest Spot price?'))return;try{const r=await fetch('/api/spot/paper/trades/'+encodeURIComponent(id)+'/close',{method:'POST'});const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Close failed');toast('Spot paper position closed');loadTrades();}catch(e){toast(e.message,6000);}}
async function cancelSpotPending(id){if(!confirm('Cancel this pending Spot paper limit order?'))return;try{const r=await fetch('/api/spot/paper/trades/'+encodeURIComponent(id),{method:'DELETE'});const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Cancel failed');toast('Spot pending order canceled');loadTrades();}catch(e){toast(e.message,5000);}}
async function editSpotPaperLevels(id){const t=(window._tradeCache||{})[String(id)];if(!t)return;const sl=prompt('New Spot Stop Loss price',t.stop_loss);if(sl===null)return;const tp1=prompt('New Spot TP1 price',t.tp1);if(tp1===null)return;const tp2=prompt('New Spot TP2 price (optional)',t.tp2||'');if(tp2===null)return;try{const r=await fetch('/api/spot/paper/trades/'+encodeURIComponent(id),{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({stop_loss:+sl,tp1:+tp1,tp2:+tp2||null})});const d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Update failed');toast('Spot SL/TP updated');loadTrades();}catch(e){toast(e.message,5000);}}
async function cancelPending(id){if(!confirm('Cancel pending limit order?'))return;const d=await(await fetch('/api/trades/'+id,{method:'DELETE'})).json();if(d.ok){toast('Limit order canceled');loadTrades();}else toast(d.error||'Cancel failed');}
async function reconcileProtection(id){if(!confirm('Reconcile/cancel tracked protection orders on the closed exchange position?'))return;const r=await fetch('/api/trades/'+id+'/reconcile-protection',{method:'POST'});const d=await r.json();toast(d.ok?'Protection orders reconciled':(d.error||'Reconciliation failed'));loadTrades();}
async function cancelAllPending(event){if(event){event.preventDefault();event.stopPropagation();}if(!confirm('Cancel ALL pending orders? Running positions will not be affected.'))return;try{const r=await fetch('/api/trades/pending',{method:'DELETE'}),d=await r.json();if(r.ok&&d.ok){toast(d.canceled+' pending orders canceled');loadTrades();}else toast(d.error||'Bulk cancel failed');}catch(e){toast('Bulk cancel failed: '+(e.message||'network error'));}}
async function closeTrade(id){const t=(window._tradeCache||{})[String(id)]||{},linked=Object.values(t.exchange_executions||{}).some(x=>{const rows=(Array.isArray(x.entry_orders)?x.entry_orders:[x]).concat(x.add_orders||[]);return rows.some(r=>r&&r.order_id&&['OPEN','PENDING'].includes(r.status));});const promptText=linked?'This trade is linked to an exchange order. Close will send a reduce-only close to the linked exchange position even if its API toggle is OFF. Paper trade history will close only after the venue confirms. Continue?':'Close this paper trade?';if(!confirm(promptText))return;try{const response=await fetch('/api/trades/'+id+'/close',{method:'POST'}),d=await response.json();if(d.ok){toast(d.closing?'Exchange close submitted ┬╖ syncing':'Closed');if(!d.closing)speak('Trade closed');if(d.account)setAcc(d.account);alertBar.style.display='none';loadTrades();loadSignals();}else toast(d.error||'Exchange close failed');}catch(e){toast('Close request failed: '+(e.message||'network error'),6000);}}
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
 if(hint)hint.textContent=rate.toFixed(2)+'%'+(Number(t.management_atr)>0?' ┬╖ ATR-based':' ┬╖ analysis/style fallback');
 manageBg.style.display='flex';
}
function closeManage(){manageBg.style.display='none';}
async function saveManage(){const id=manageTradeId.value;let body={};if(manageLevelsFields.style.display!=='none'){const sl=+manageSL.value,tp1=+manageTP1.value,tp2=manageTP2.value.trim()?+manageTP2.value:null,orig=window._manageOriginalLevels||{};if(!(sl>0&&tp1>0)){toast('Enter valid Stop Loss and Take Profit');return;}if(sl!==orig.sl)body.stop_loss=sl;if(tp1!==orig.tp1)body.tp1=tp1;if((tp2??0)!==(orig.tp2??0))body.tp2=tp2;if(!Object.keys(body).length){closeManage();toast('No protection changes');return;}}else{const rate=+manageTrailRate.value;if(!Number.isFinite(rate)||rate<0||rate>5||(rate>0&&rate<0.1)){toast('Callback must be 0 or 0.1ΓÇô5%');return;}body={callback_rate:rate};if(manageTrailActivation.value.trim()){const p=+manageTrailActivation.value;if(!Number.isFinite(p)||p<=0){toast('Invalid activation price');return;}body.trailing_activation_price=p;}else{body.trailing_activation_price=0;}}try{const response=await fetch('/api/trades/'+id,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await response.json();if(response.ok&&d.ok){closeManage();toast('Position protection updated');loadTrades();}else toast(d.error||'Update failed');}catch(e){toast('Could not save protection: '+(e.message||'network error'),5000);}}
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
  el.textContent=pnl===null?'ΓÇö':(pnl>=0?'+':'ΓêÆ')+'$'+fmt(Math.abs(pnl))+' USDT';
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
async function clearRejectedTrades(event){if(event){event.preventDefault();event.stopPropagation();}const count=Object.values(window._tradeCache||{}).filter(t=>t.status==='REJECTED').length;if(!count){toast('No rejected trades to clear');return;}if(!confirm('Clear all '+count+' rejected trade records? Open and pending trades will not be affected.'))return;try{const r=await fetch('/api/trades/rejected',{method:'DELETE'}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Could not clear rejected trades');return;}toast(d.deleted+' rejected records cleared');loadTrades();}catch(e){toast('Could not clear rejected trades: '+(e.message||'network error'));}}
async function clearTradeHistory(){if(!confirm('Delete closed/canceled trade history? Open positions will remain.'))return;const d=await(await fetch('/api/trades/history',{method:'DELETE'})).json();if(d.ok){toast(d.deleted+' history records cleared');loadTrades();}}
async function requestMoversAdvanced(){
 if(!window._moversAdvancedRunning)return;
 const all=!!window._moversAdvancedAll,side=window._moversAdvancedSide||'both',limit=all?1000:20,offset=0;
 const status=document.getElementById('moversAdvancedStatus');
 try{
  const r=await fetch('/api/movers/advanced?limit='+limit+'&offset='+offset+'&side='+encodeURIComponent(side),{cache:'no-store'}),d=await r.json();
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
   if(d.rate_limited)status.textContent='Binance rate limit ┬╖ retrying in '+(d.retry_after_seconds||60)+'s';
   else status.textContent=(all?'All Movers':side==='gainers'?'Top 20 Gainers':side==='losers'?'Top 20 Losers':'Top 20 Gainers + Top 20 Losers')+' ┬╖ '+(d.ready||0)+' / '+(d.requested||0)+' ready ┬╖ '+(d.coverage||0)+' cached'+(d.loading?' ┬╖ processing in small batches':' ┬╖ complete');
  }
  if(advancedDataChanged)loadMovers();
  if(d.loading)setTimeout(pollMoversAdvanced,2000);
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
 window._moversAdvancedSide='both';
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
function startMoversAdvancedSide(side){
 window._moversAdvancedSide=side==='gainers'||side==='losers'?side:'both';
 startMoversAdvanced(false);
}
async function startMoversAdvanced(all){
 window._moversAdvancedSide=window._moversAdvancedSide||'both';
 window._moversAdvanced=true;
 window._moversAdvancedAll=!!all;
 window._moversAdvancedRunning=true;
 window._moversAdvancedData={};
 const status=document.getElementById('moversAdvancedStatus');
 const top=document.getElementById('moversAdvancedBtn'),every=document.getElementById('moversAdvancedAllBtn');
 if(top)top.setAttribute('aria-pressed',String(!all));
 if(every)every.setAttribute('aria-pressed',String(!!all));
 if(status)status.textContent=all?'Loading all Movers in small batchesΓÇª':window._moversAdvancedSide==='gainers'?'Loading Top 20 GainersΓÇª':window._moversAdvancedSide==='losers'?'Loading Top 20 LosersΓÇª':'Loading Top 20 Gainers + Top 20 LosersΓÇª';
 loadMovers();
 await requestMoversAdvanced();
}

function mvFmt(v,suffix=''){return v===null||v===undefined||!Number.isFinite(Number(v))?'ΓÇö':Number(v).toLocaleString('en-US',{maximumFractionDigits:2})+suffix;}
function mvCompact(v){if(v===null||v===undefined||!Number.isFinite(Number(v)))return 'ΓÇö';const n=Number(v),a=Math.abs(n);return a>=1e9?(n/1e9).toFixed(2).replace(/\.?0+$/,'')+'B':a>=1e6?(n/1e6).toFixed(2).replace(/\.?0+$/,'')+'M':a>=1e3?(n/1e3).toFixed(2).replace(/\.?0+$/,'')+'K':n.toFixed(0);}
function mvPrice(x){const n=Number(x.price);if(!Number.isFinite(n)||n<=0)return 'ΓÇö';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvWords(value){return value||'No data';}
function mvPriceValue(v){const n=Number(v);if(v===null||v===undefined||!Number.isFinite(n)||n<=0)return 'ΓÇö';return n.toLocaleString('en-US',{maximumFractionDigits:5});}
function mvPlan(a){const side=a.plan_side||'WAIT';if(side==='WAIT')return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong>WAIT</strong><small>'+mvWords(a.plan_reason||'Wait for confirmation')+'</small></div>';return '<div class="mv-plan"><b>7-Day Trade Plan</b><strong class="'+(side==='LONG'?'up':'dn')+'">'+side+'</strong><small>Entry zone: '+mvPriceValue(a.plan_entry_low)+' ΓÇô '+mvPriceValue(a.plan_entry_high)+'</small><small>Stop: '+mvPriceValue(a.plan_stop)+' ┬╖ Target 1: '+mvPriceValue(a.plan_target_1)+' ┬╖ Target 2: '+mvPriceValue(a.plan_target_2)+'</small><small>'+mvWords(a.plan_reason)+'</small></div>'; }

function loadMoreMovers(){loadMovers();}
function loadMovers(){
 const tab=document.getElementById('tab-movers');if(tab&&tab.style.display==='none')return;
 const m=window._movers||{gainers:[],losers:[]},advanced=!!window._moversAdvanced,data=window._moversAdvancedData||{};
 const gainScroll=gainers.scrollLeft,lossScroll=losers.scrollLeft;
 const mk=(arr,up)=>arr.map(x=>{
  const a=data[x.symbol]||{},hasAnalysis=advanced&&Object.prototype.hasOwnProperty.call(data,x.symbol);
  const cell=(label,value)=>'<span class="mv-cell"><small>'+label+'</small><b>'+value+'</b></span>';
  return `<div class="i" onclick="symIn.value='${x.symbol}';showTab('signals');analyzeManual()"><b>${x.symbol.replace(/(USDT|USDC)$/,'')}</b><span class="${up?'up':'dn'}">${x.change>=0?'+':''}${Number(x.change).toFixed(2)}%</span>${hasAnalysis?`<div class="mv-advanced">${cell('Price',mvPrice(x))}${cell('24H Volume',mvCompact(x.volume))}<div class="mv-horizons">${['1','2','3','4','7'].map(n=>cell(n+'D',mvFmt(a[n+'d_pct'],'%'))).join('')}</div>${cell('7D High / Low',mvFmt(a.high_7d)+' / '+mvFmt(a.low_7d))}${cell('20D Range / Position',mvFmt(a.range_20d_pct,'%')+' ┬╖ '+mvFmt(a.range_position_pct,'%'))}${cell('ATR / RSI',mvFmt(a.atr14_pct,'%')+' / '+mvFmt(a.rsi14))}${cell('ADX / +DI / -DI',mvFmt(a.adx14)+' / '+mvFmt(a.di_plus14)+' / '+mvFmt(a.di_minus14))}${cell('Momentum',mvWords(a.momentum))}${cell('Reversal Clue',mvWords(a.reversal))}${cell('7D Range Status',mvWords(a.range_status||'Waiting for data'))}${mvPlan(a)}</div>`:''}</div>`;
 }).join('')||'<div class="empty">Waiting for scanΓÇª</div>';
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
let signalAnalyticsEnabled=true;
function analyticsEsc(v){return String(v??'').replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
async function loadSignalAnalytics(){
 const keys=['period','style','side','outcome','drawdown','symbol','timeframe','min_score','max_score','quality','milestone'];
 const ids=['Period','Style','Side','Outcome','Drawdown','Symbol','Timeframe','MinScore','MaxScore','Quality','Milestone'],params=new URLSearchParams();
 ids.forEach((id,i)=>{const el=document.getElementById('signalAnalytics'+id);if(el&&String(el.value).trim()!=='')params.set(keys[i],el.value);});
 try{
  const response=await fetch('/api/signal-analytics?'+params.toString());if(!response.ok)throw new Error('Analytics request failed');
  const d=await response.json();signalAnalyticsEnabled=!!d.enabled;
  const status=document.getElementById('signalAnalyticsStatus'),toggle=document.getElementById('signalAnalyticsToggle');
  if(status){status.textContent=d.enabled?'TRACKING ON':'TRACKING OFF';status.className='tag '+(d.enabled?'up':'dn');}
  if(toggle)toggle.textContent=d.enabled?'Disable Tracking':'Enable Tracking';
  const money=v=>(Number(v||0)>=0?'+':'')+Number(v||0).toFixed(4)+' USDT';
  const ns=d.no_sl||{}, side=d.side_stats||{};
  const cells=[['Signals',d.total],['Win Rate',String(d.win_ratio||0)+'%'],['Wins',d.wins],['Losses',d.losses],
    ['TP1 Hit',d.tp1_hit],['TP2 Hit',d.tp2_hit],['TP3 Hit',d.tp3_hit],['SL Hit',d.sl_hit],
    ['TP1 ΓåÆ SL',d.tp1_then_sl],['SL ΓåÆ TP',d.sl_then_tp],['ROI',Number(d.roi_pct||0).toFixed(3)+'%'],
    ['Net PNL',money(d.net_pnl_usdt)],['LONG W / L',Number(side.LONG?.wins||0)+' / '+Number(side.LONG?.losses||0)],
    ['SHORT W / L',Number(side.SHORT?.wins||0)+' / '+Number(side.SHORT?.losses||0)],
    ['Avg / Max DD',Number(d.avg_drawdown||0).toFixed(3)+'% / '+Number(d.max_drawdown||0).toFixed(3)+'%'],
    ['Signal Profit Factor',d.profit_factor==null?'ΓÇö':Number(d.profit_factor).toFixed(3)],
    ['Expectancy / Signal',money(d.expectancy_usdt)],
    ['LONG PF',side.LONG?.profit_factor==null?'ΓÇö':Number(side.LONG.profit_factor).toFixed(3)],
    ['SHORT PF',side.SHORT?.profit_factor==null?'ΓÇö':Number(side.SHORT.profit_factor).toFixed(3)],
    ['Unique Coins',d.unique_coins],['Running',d.running],['Expired',d.expired]];
  const root=document.getElementById('signalAnalyticsStats');
  if(root)root.innerHTML=cells.map(([label,value])=>'<div class="metric"><label>'+label+'</label><b>'+analyticsEsc(value??0)+'</b></div>').join('');
  const bestHours=document.getElementById('signalAnalyticsBestHours');
  const hourRows=d.top_entry_hours_dhaka||[];
  if(bestHours)bestHours.innerHTML='<div class="analytics-subhead">Best Entry Hours ┬╖ Dhaka Time (BDT)</div>'+
    (hourRows.length?'<div class="analytics-roi-grid">'+hourRows.map((h,i)=>'<div class="metric"><label>#'+(i+1)+' ┬╖ '+String(h.hour).padStart(2,'0')+':00ΓÇô'+String(h.hour).padStart(2,'0')+':59</label><b>'+Number(h.win_rate||0).toFixed(1)+'% Win Rate</b><small>'+h.wins+' Wins / '+h.losses+' Losses ┬╖ '+h.signals+' Signals</small></div>').join('')+'</div>':'<div class="hint">Not enough resolved signals yet. Each hour needs at least 2 resolved signals to qualify.</div>');
  const adv=document.getElementById('signalAnalyticsAdvancedStats');
  const targetPnl=d.target_scenarios||{};
  if(adv)adv.innerHTML='<div class="analytics-subhead">No-SL Shadow Analysis</div>'+
    '<div class="analytics-roi-grid"><div class="metric"><label>TP1 PNL</label><b class="'+(Number(targetPnl.tp1?.pnl_usdt||0)>=0?'up':'dn')+'">'+money(targetPnl.tp1?.pnl_usdt)+'</b></div>'+
    '<div class="metric"><label>TP2 PNL</label><b class="'+(Number(targetPnl.tp2?.pnl_usdt||0)>=0?'up':'dn')+'">'+money(targetPnl.tp2?.pnl_usdt)+'</b></div>'+
    '<div class="metric"><label>TP3 PNL</label><b class="'+(Number(targetPnl.tp3?.pnl_usdt||0)>=0?'up':'dn')+'">'+money(targetPnl.tp3?.pnl_usdt)+'</b></div>'+
    '<div class="metric"><label>TP1 Wins / Rate</label><b>'+ns.tp1_wins+' / '+ns.win_rate+'%</b></div>'+
    '<div class="metric"><label>TP2 / TP3 Hits</label><b>'+ns.tp2_hits+' / '+ns.tp3_hits+'</b></div>'+
    '<div class="metric"><label>MFE Potential PNL</label><b class="'+(Number(ns.pnl_usdt||0)>=0?'up':'dn')+'">'+money(ns.pnl_usdt)+'</b></div>'+
    '<div class="metric"><label>MFE Potential ROI</label><b>'+Number(ns.roi_pct||0).toFixed(3)+'%</b></div>'+
    '<div class="metric"><label>Avg / Max DD</label><b>'+Number(ns.average_drawdown||0).toFixed(3)+'% / '+Number(ns.maximum_drawdown||0).toFixed(3)+'%</b></div>'+
    '<div class="metric"><label>Avg / Max Favorable Move</label><b>'+Number(ns.average_favorable_move||0).toFixed(3)+'% / '+Number(ns.maximum_favorable_move||0).toFixed(3)+'%</b></div></div>'+
    '<div class="hint">'+analyticsEsc(ns.warning||'MFE-based shadow estimate from scan snapshots; not an executable no-SL strategy result.')+'</div>';
  const diag=document.getElementById('signalAnalyticsDiag'),last=d.last_scan;
  if(diag)diag.textContent=last?('Last scan: '+Number(last.received||0)+' received ┬╖ '+Number(last.added||0)+' recorded ┬╖ '+Number(last.duplicates||0)+' duplicate ┬╖ '+Number(last.rejected||0)+' invalid'):'Waiting for a completed scan';
  const recent=document.getElementById('signalAnalyticsRecent');
  if(recent){const rows=d.recent||[];recent.innerHTML=rows.length?rows.slice(0,12).map(r=>'<div class="list-row"><span><b>'+analyticsEsc(r.symbol)+'</b> <small>'+analyticsEsc(r.side)+' ┬╖ '+analyticsEsc(r.style)+' ┬╖ DD '+Number(r.max_adverse_pct||0)+'%</small></span><b>'+analyticsEsc(r.result||r.final_status||'RUNNING')+'</b></div>').join(''):'<div class="empty">No tracked signals match these filters.</div>';}
 }catch(e){const root=document.getElementById('signalAnalyticsRecent');if(root)root.textContent='Analytics data temporarily unavailable.';}
}
async function toggleSignalAnalytics(){
 try{const r=await fetch('/api/signal-analytics/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:!signalAnalyticsEnabled})});if(!r.ok)throw new Error('Settings update failed');await loadSignalAnalytics();}
 catch(e){toast(e.message||'Could not update tracking');}
}
async function clearSignalAnalytics(){
 if(!confirm('Clear all experimental Signal Analytics history? This does not affect trades or Win Ratio.'))return;
 try{const r=await fetch('/api/signal-analytics',{method:'DELETE'});if(!r.ok)throw new Error('Clear failed');await loadSignalAnalytics();toast('Signal Analytics history cleared');}
 catch(e){toast(e.message||'Could not clear analytics');}
}
async function loadBroadcastSettings(){
 try{const d=await(await fetch('/api/broadcast/settings')).json();const box=document.getElementById('broadcastEnabled'),state=document.getElementById('broadcastState');if(box)box.checked=!!d.enabled;if(state){state.textContent=d.enabled?'ON':'OFF';state.className='tag '+(d.enabled?'up':'dn');}await loadBroadcastProfiles();}
 catch(e){}
}
async function setBroadcastEnabled(enabled){
 try{const r=await fetch('/api/broadcast/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled})});if(!r.ok)throw new Error('Could not change broadcast state');await loadBroadcastSettings();toast(enabled?'Broadcast enabled':'Broadcast disabled');}
 catch(e){const box=document.getElementById('broadcastEnabled');if(box)box.checked=!enabled;toast(e.message||'Broadcast setting failed');}
}
async function copyTextCompat(value,fallbackId){
 const textValue=String(value||'');if(!textValue)return false;
 try{if(navigator.clipboard&&window.isSecureContext){await navigator.clipboard.writeText(textValue);return true;}}catch(e){}
 const field=document.createElement('textarea');field.value=textValue;field.setAttribute('readonly','');field.style.position='fixed';field.style.opacity='0';field.style.left='-9999px';document.body.appendChild(field);field.focus();field.select();field.setSelectionRange(0,field.value.length);
 let ok=false;try{ok=document.execCommand('copy');}catch(e){}field.remove();
 if(!ok){const manual=document.getElementById(fallbackId||'broadcastTokenValue');if(manual){manual.value=textValue;manual.focus();manual.select();}return false;}return true;
}
async function createBroadcastProfile(){
 try{const body={label:document.getElementById('broadcastProfileLabel')?.value||'Broadcast',platform:document.getElementById('broadcastProfilePlatform')?.value||'General',content:document.getElementById('broadcastProfileContent')?.value||'all',rotation_seconds:Number(document.getElementById('broadcastProfileRotation')?.value??30)};
 const r=await fetch('/api/broadcast/profiles',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}),d=await r.json();if(!r.ok||!d.token)throw new Error(d.error||'Token creation failed');
 window._broadcastToken=d.token;const wrap=document.getElementById('broadcastTokenWrap'),field=document.getElementById('broadcastTokenValue');if(wrap)wrap.style.display='block';if(field)field.value=d.token;
 const url=broadcastUrl(),urlField=document.getElementById('broadcastUrlValue');if(urlField)urlField.value=url;const copied=await copyTextCompat(url,'broadcastUrlValue');toast(copied?'Destination URL created and copied':'URL created. Copy it from the URL field below.');await loadBroadcastProfiles();
 }catch(e){toast(e.message||'Token generation failed');}
}
async function copyBroadcastToken(){if(!window._broadcastToken){toast('Create or rotate a destination token first');return;}toast(await copyTextCompat(window._broadcastToken,'broadcastTokenValue')?'Token copied':'Select the token field and copy manually');}
function broadcastUrl(){const token=window._broadcastToken;return token?location.origin+'/broadcast?token='+encodeURIComponent(token):'';}
async function copyBroadcastUrl(){const url=broadcastUrl();if(!url){toast('Create a destination token first');return;}const field=document.getElementById('broadcastUrlValue');if(field)field.value=url;toast(await copyTextCompat(url,'broadcastUrlValue')?'Broadcast URL copied':'Select the URL field and copy manually');}
function openBroadcastStudio(){const url=broadcastUrl();if(!url){toast('Create a destination token first');return;}window.open(url,'dailySignalBroadcast','noopener,noreferrer');}
async function loadBroadcastProfiles(){
 try{const d=await(await fetch('/api/broadcast/profiles')).json(),root=document.getElementById('broadcastProfiles');if(!root)return;
 root.innerHTML=(d.profiles||[]).map(p=>'<div class="broadcast-profile"><span><b>'+analyticsEsc(p.label)+'</b><small>'+analyticsEsc(p.platform)+' ┬╖ '+analyticsEsc(p.content)+' ┬╖ '+Number(p.rotation_seconds??30)+'s</small></span><span class="broadcast-profile-actions"><button class="btn dim" onclick="rotateBroadcastProfile(\''+p.id+'\')">Rotate</button><button class="btn bad" onclick="revokeBroadcastProfile(\''+p.id+'\')">Remove</button></span></div>').join('')||'<div class="hint">No destination tokens yet.</div>';
 }catch(e){}
}
async function rotateBroadcastProfile(id){
 try{const r=await fetch('/api/broadcast/profiles/'+encodeURIComponent(id),{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({rotate:true})}),d=await r.json();if(!r.ok||!d.token)throw new Error(d.error||'Token rotation failed');window._broadcastToken=d.token;const wrap=document.getElementById('broadcastTokenWrap'),field=document.getElementById('broadcastTokenValue');if(wrap)wrap.style.display='block';if(field)field.value=d.token;const url=broadcastUrl(),urlField=document.getElementById('broadcastUrlValue');if(urlField)urlField.value=url;const copied=await copyTextCompat(url,'broadcastUrlValue');toast(copied?'New destination URL copied':'New token generated. Copy it below.');await loadBroadcastProfiles();}catch(e){toast(e.message||'Rotation failed');}
}
async function revokeBroadcastProfile(id){if(!confirm('Remove this broadcast destination? Its token will stop working immediately.'))return;try{const r=await fetch('/api/broadcast/profiles/'+encodeURIComponent(id),{method:'DELETE'});if(!r.ok)throw new Error('Could not remove destination');await loadBroadcastProfiles();toast('Destination removed');}catch(e){toast(e.message||'Remove failed');}}
async function loadAccount(){const a=await(await fetch('/api/account')).json();setAcc(a);renderStats(a.stats,accStats);sOpen.textContent=a.open_trades||0;const panel=document.getElementById('signalAnalyticsPanel');if(panel&&panel.open)loadSignalAnalytics();}
async function adjustFunds(action){const input=document.getElementById('fundAmount'),amount=Number(input.value);if(!(Number.isFinite(amount)&&amount>0)){toast('Enter a valid USDT amount');return;}const label=action==='add'?'Add':'Remove';if(!confirm(label+' $'+fmt(amount)+' USDT '+(action==='add'?'to':'from')+' paper account?'))return;try{const r=await fetch('/api/account/funds',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action,amount})}),d=await r.json();if(!r.ok||!d.ok){toast(d.error||'Balance adjustment failed');return;}setAcc(d.account);const account=await(await fetch('/api/account')).json();renderStats(account.stats,accStats);input.value='';toast(label+'ed $'+fmt(amount)+' USDT');loadTrades();}catch(e){toast('Balance adjustment failed: '+(e.message||'network error'));}}
async function checkAlerts(){try{const d=await(await fetch('/api/alerts')).json();if(d.count>0){const msg=d.alerts.map(t=>`${t.hit} ${t.symbol} ${t.pnl_pct||0}%`).join(' ┬╖ ');alertBar.textContent='ALERT ┬╖ '+msg;alertBar.style.display='block';d.alerts.forEach(t=>{const key=t.id+t.hit;if(!spokenAlerts.has(key)){spokenAlerts.add(key);speak(`${t.symbol.replace('USDT','')} ${t.hit} hit. PnL ${t.pnl_pct} percent`);beep(4);}});}else alertBar.style.display='none';}catch(e){}}
loadBotSettings();
loadBroadcastSettings();
collapseSocialAccountPanels();
setTimeout(()=>{loadExchanges();loadSocialPublishingSettings();},250);
// Movers Advanced runs only after an explicit Top 20 or All Coins button click.
setInterval(()=>{if(!document.hidden)refreshAutoTradeExecutionInfo();},20000);
loadSignals();
setInterval(()=>{if(!document.hidden&&!pinManual)loadSignals();},20000);
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-signals').style.display!=='none')refreshLiveSignalIndicators();},3000);
setInterval(()=>{if(!document.hidden)renderScanStatus();},1000);
setInterval(()=>{if(!document.hidden)checkAlerts();},10000);
setInterval(()=>{if(!document.hidden)refreshModalMarket();},1500);
// Refresh trade data in-place every 3 seconds; never reload the document.
window.addEventListener('scroll',()=>{window._lastTradeScrollAt=Date.now();},{passive:true});
setInterval(()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&document.getElementById('tab-trades').style.display!=='none')loadTrades();});
setInterval(async()=>{if(document.hidden)return;const a=await(await fetch('/api/account')).json();setAcc(a);sOpen.textContent=a.open_trades||0;},15000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("api:app", host="0.0.0.0", port=port, reload=False)
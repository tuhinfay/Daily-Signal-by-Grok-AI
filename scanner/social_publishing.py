"""Social publishing adapters for Telegram, Facebook Pages and Binance Square.

Credentials are encrypted at rest in the app database. A local Fernet key is
created with restrictive permissions on first use, or supplied via
SOCIAL_CREDENTIALS_KEY for portable deployments/backups.
"""
from __future__ import annotations

import json
import os
import queue
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import httpx
from cryptography.fernet import Fernet, InvalidToken

from . import db

_ROOT = Path(__file__).resolve().parent.parent
_KEY_FILE = _ROOT / ".social_credentials.key"
_LOCK = threading.RLock()
_ALLOWED = {"telegram", "facebook", "binance_square"}
_EVENT_QUEUE = queue.Queue()
_WORKER_STARTED = False


def _fernet() -> Fernet:
    raw = (os.getenv("SOCIAL_CREDENTIALS_KEY") or "").strip()
    if not raw:
        with _LOCK:
            if _KEY_FILE.exists():
                raw = _KEY_FILE.read_text(encoding="ascii").strip()
            else:
                raw = Fernet.generate_key().decode("ascii")
                fd = os.open(str(_KEY_FILE), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "w", encoding="ascii") as handle:
                    handle.write(raw + "\n")
    try:
        return Fernet(raw.encode("ascii"))
    except Exception as exc:
        raise RuntimeError("SOCIAL_CREDENTIALS_KEY must be a valid Fernet key") from exc


def _read_credentials() -> Dict[str, Dict[str, str]]:
    encrypted = db.get_meta("social_publishing_credentials_v1", "") or ""
    if not encrypted:
        return {}
    try:
        decoded = _fernet().decrypt(encrypted.encode("ascii"))
        value = json.loads(decoded.decode("utf-8"))
        return value if isinstance(value, dict) else {}
    except (InvalidToken, ValueError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("Saved social credentials cannot be decrypted. Restore the matching .social_credentials.key or SOCIAL_CREDENTIALS_KEY.") from exc


def save_credentials(platform: str, values: Dict[str, Any]) -> Dict[str, Any]:
    platform = str(platform or "").lower()
    if platform not in _ALLOWED:
        raise ValueError("Unsupported publishing platform")
    fields = {
        "telegram": ("bot_token", "chat_id"),
        "facebook": ("page_id", "page_access_token"),
        "binance_square": ("openapi_key",),
    }[platform]
    with _LOCK:
        all_values = _read_credentials()
        current = all_values.get(platform) if isinstance(all_values.get(platform), dict) else {}
        for field in fields:
            supplied = values.get(field)
            if supplied is not None and str(supplied).strip():
                current[field] = str(supplied).strip()
        missing = [field for field in fields if not current.get(field)]
        if missing:
            raise ValueError("Missing required credential field(s): " + ", ".join(missing))
        all_values[platform] = current
        encrypted = _fernet().encrypt(json.dumps(all_values, separators=(",", ":")).encode("utf-8")).decode("ascii")
        db.set_meta("social_publishing_credentials_v1", encrypted)
    return credential_status()


def credential_status() -> Dict[str, Any]:
    values = _read_credentials()
    result = {}
    for platform in sorted(_ALLOWED):
        item = values.get(platform) if isinstance(values.get(platform), dict) else {}
        required = {
            "telegram": ("bot_token", "chat_id"),
            "facebook": ("page_id", "page_access_token"),
            "binance_square": ("openapi_key",),
        }[platform]
        ready = all(bool(item.get(key)) for key in required)
        result[platform] = {"configured": ready}
        for key in required:
            value = str(item.get(key) or "")
            result[platform][key + "_masked"] = (value[:4] + "..." + value[-3:]) if len(value) > 9 else ("••••••" if value else "")
    return result


def _credentials(platform: str) -> Dict[str, str]:
    if platform not in _ALLOWED:
        raise ValueError("Unsupported publishing platform")
    return _read_credentials().get(platform) or {}


def test_connection(platform: str) -> Dict[str, Any]:
    item = _credentials(platform)
    timeout = httpx.Timeout(12.0, connect=6.0)
    if platform == "telegram":
        token, chat_id = item.get("bot_token", ""), item.get("chat_id", "")
        if not token or not chat_id:
            raise RuntimeError("Save Telegram Bot Token and Chat ID first")
        response = httpx.get(f"https://api.telegram.org/bot{token}/getMe", timeout=timeout)
        data = response.json()
        if not response.is_success or not data.get("ok"):
            raise RuntimeError(str((data.get("description") if isinstance(data, dict) else "") or f"Telegram returned HTTP {response.status_code}")[:220])
        return {"ok": True, "platform": platform, "account": (data.get("result") or {}).get("username") or "Bot verified"}
    if platform == "facebook":
        page_id, token = item.get("page_id", ""), item.get("page_access_token", "")
        if not page_id or not token:
            raise RuntimeError("Save Facebook Page ID and Page Access Token first")
        response = httpx.get(f"https://graph.facebook.com/v27.0/{page_id}", params={"fields": "id,name", "access_token": token}, timeout=timeout)
        data = response.json()
        if not response.is_success or data.get("error"):
            raise RuntimeError(str((data.get("error") or {}).get("message") or f"Facebook returned HTTP {response.status_code}")[:220])
        return {"ok": True, "platform": platform, "account": data.get("name") or page_id}
    if not item.get("openapi_key"):
        raise RuntimeError("Save Binance Square OpenAPI Key first")
    # Binance Square's published OpenAPI currently documents post creation,
    # not a read-only credential validation endpoint. Never publish a test post
    # as a side effect of a connection check.
    return {"ok": True, "platform": platform, "account": "Key saved · Square API has no documented read-only connection check", "verification": "manual_post_required"}


def publish_text(platform: str, text: str) -> Dict[str, Any]:
    platform = str(platform or "").lower()
    message = str(text or "").strip()
    if not message:
        raise ValueError("Post text cannot be empty")
    item = _credentials(platform)
    timeout = httpx.Timeout(30.0, connect=8.0)
    if platform == "telegram":
        token, chat_id = item.get("bot_token", ""), item.get("chat_id", "")
        if not token or not chat_id:
            raise RuntimeError("Telegram credentials are not configured")
        response = httpx.post(f"https://api.telegram.org/bot{token}/sendMessage", json={"chat_id": chat_id, "text": message, "disable_web_page_preview": False}, timeout=timeout)
        data = response.json()
        if not response.is_success or not data.get("ok"):
            raise RuntimeError(str(data.get("description") or f"Telegram returned HTTP {response.status_code}")[:220])
        result = data.get("result") or {}
        return {"ok": True, "platform": platform, "post_id": str(result.get("message_id") or ""), "url": None}
    if platform == "facebook":
        page_id, token = item.get("page_id", ""), item.get("page_access_token", "")
        if not page_id or not token:
            raise RuntimeError("Facebook Page credentials are not configured")
        response = httpx.post(f"https://graph.facebook.com/v27.0/{page_id}/feed", data={"message": message, "access_token": token}, timeout=timeout)
        data = response.json()
        if not response.is_success or data.get("error"):
            raise RuntimeError(str((data.get("error") or {}).get("message") or f"Facebook returned HTTP {response.status_code}")[:220])
        post_id = str(data.get("id") or "")
        return {"ok": True, "platform": platform, "post_id": post_id, "url": f"https://www.facebook.com/{post_id}" if post_id else None}
    if platform == "binance_square":
        key = item.get("openapi_key", "")
        if not key:
            raise RuntimeError("Binance Square OpenAPI Key is not configured")
        response = httpx.post(
            "https://www.binance.com/bapi/composite/v1/public/pgc/openApi/content/add",
            headers={"X-Square-OpenAPI-Key": key, "Content-Type": "application/json", "clienttype": "binanceSkill"},
            json={"contentType": 1, "bodyTextOnly": message},
            timeout=timeout,
        )
        if response.status_code == 504:
            return {"ok": True, "platform": platform, "post_id": None, "url": None, "note": "Square accepted the submission but returned 504; post ID is unavailable."}
        try:
            data = response.json()
        except ValueError as exc:
            raise RuntimeError(f"Binance Square returned non-JSON HTTP {response.status_code}") from exc
        if not response.is_success or data.get("code") != "000000":
            raise RuntimeError(str(data.get("message") or f"Binance Square returned HTTP {response.status_code} (code {data.get('code')})")[:220])
        result = data.get("data") or {}
        return {"ok": True, "platform": platform, "post_id": str(result.get("id") or "") or None, "url": result.get("shareLink")}
    raise ValueError("Unsupported publishing platform")


def publish_auto_event(event_type: str, payload: Dict[str, Any]) -> Dict[str, str]:
    """Best-effort auto publishing with per-platform dedupe, daily cap and gap."""
    event_type = str(event_type or "").lower()
    if event_type not in ("signal", "closed", "running"):
        return {}
    try:
        settings = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
        platforms = settings.get("platforms") or {}
        state = json.loads(db.get_meta("social_publishing_state_v1", "{}") or "{}")
    except Exception:
        return {}
    now = datetime.now(timezone.utc)
    today = now.strftime("%Y-%m-%d")
    results: Dict[str, str] = {}
    for platform in sorted(_ALLOWED):
        cfg = platforms.get(platform) or {}
        if not cfg.get("enabled"):
            continue
        if event_type == "signal" and not cfg.get("signals_enabled"):
            continue
        if event_type == "closed":
            if not cfg.get("results_enabled") or settings.get("manual_approval", True):
                continue
            pnl = float(payload.get("realized_pnl") or 0)
            mode = cfg.get("result_filter", "all")
            if (mode == "profit" and pnl <= 0) or (mode == "loss" and pnl >= 0):
                continue
            if pnl > 0 and pnl < float(cfg.get("min_profit_usdt") or 0):
                continue
            if pnl < 0 and float(cfg.get("max_loss_usdt") or 0) > 0 and abs(pnl) > float(cfg.get("max_loss_usdt") or 0):
                continue
        if event_type == "running":
            if not cfg.get("running_enabled"):
                continue
            pnl = float(payload.get("unrealized_pnl") or 0)
            mode = cfg.get("running_filter", "all")
            if (mode == "profit" and pnl <= 0) or (mode == "loss" and pnl >= 0):
                continue
            if pnl > 0 and pnl < float(cfg.get("running_min_profit_usdt") or 0):
                continue
            if pnl < 0 and float(cfg.get("running_max_loss_usdt") or 0) > 0 and abs(pnl) > float(cfg.get("running_max_loss_usdt") or 0):
                continue
        identity = str(payload.get("id") or (str(payload.get("symbol") or "unknown") + ":" + str(payload.get("side") or "")))
        event_key = f"{platform}:{event_type}:{identity}"
        if event_type == "signal":
            event_key += ":" + today
        if event_type == "running" and cfg.get("running_post_mode") == "update":
            event_key += ":" + str(int(float(payload.get("unrealized_pnl") or 0)))
        if state.get(event_key):
            continue
        rows = state.get("_daily") if isinstance(state.get("_daily"), dict) else {}
        daily = rows.get(platform) if isinstance(rows.get(platform), dict) else {}
        if daily.get("date") != today:
            daily = {"date": today, "count": 0, "last": ""}
        if int(daily.get("count") or 0) >= int(cfg.get("daily_limit") or 20):
            continue
        if daily.get("last"):
            try:
                elapsed = (now - datetime.fromisoformat(daily["last"])).total_seconds() / 60
                if elapsed < int(cfg.get("min_gap_minutes") or 0):
                    continue
            except Exception:
                pass
        try:
            side = str(payload.get("side") or "").upper()
            symbol = str(payload.get("symbol") or "Market")
            if event_type == "signal":
                text = f"{symbol} {side} SIGNAL\nEntry: {payload.get('entry', '—')}\nStop Loss: {payload.get('stop_loss', '—')}\nTP1: {payload.get('tp1', '—')}\nTP2: {payload.get('tp2', '—')}\nScore: {payload.get('score', '—')}\nAnalysis only · Manage risk carefully."
            elif event_type == "closed":
                text = f"TRADE CLOSED · {symbol} {side}\nEntry: {payload.get('entry', '—')} · Exit: {payload.get('close_price', '—')}\nRealized PnL: {float(payload.get('realized_pnl') or 0):+.2f} USDT\nResult: {payload.get('hit', 'Closed')}\nHistorical result, not a promise of future performance."
            else:
                text = f"LIVE PnL UPDATE · {symbol} {side}\nEntry: {payload.get('entry', '—')} · Mark: {payload.get('current_price', '—')}\nUnrealized PnL: {float(payload.get('unrealized_pnl') or 0):+.2f} USDT\nOpen trade · PnL is not realized."
            result = publish_text(platform, text)
            state[event_key] = now.isoformat()
            daily.update({"date": today, "count": int(daily.get("count") or 0) + 1, "last": now.isoformat()})
            rows[platform] = daily
            state["_daily"] = rows
            db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
            results[platform] = "POSTED"
        except Exception as exc:
            results[platform] = ("FAILED: " + str(exc))[:220]
    return results

def safe_error(exc: Exception) -> str:
    """Return an error string with all configured publishing secrets redacted."""
    safe = str(exc)
    try:
        values = _read_credentials()
        for row in values.values():
            for secret in row.values():
                if secret:
                    safe = safe.replace(str(secret), "[REDACTED]")
    except Exception:
        pass
    return safe[:220]

def _event_worker() -> None:
    while True:
        event_type, payload = _EVENT_QUEUE.get()
        try:
            publish_auto_event(event_type, payload)
        except Exception as exc:
            print("[social-publishing] background event failed:", safe_error(exc))
        finally:
            _EVENT_QUEUE.task_done()


def enqueue_auto_event(event_type: str, payload: Dict[str, Any]) -> None:
    """Queue auto posts so network calls never block scanner or trade-price loops."""
    global _WORKER_STARTED
    with _LOCK:
        if not _WORKER_STARTED:
            worker = threading.Thread(target=_event_worker, name="social-publishing-worker", daemon=True)
            worker.start()
            _WORKER_STARTED = True
        _EVENT_QUEUE.put((str(event_type), dict(payload or {})))

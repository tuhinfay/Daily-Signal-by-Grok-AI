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


def _binance_upload_image(key: str, image_bytes: bytes, filename: str, content_type: str) -> str:
    timeout = httpx.Timeout(45.0, connect=10.0)
    base_v2 = "https://www.binance.com/bapi/composite/v2/public/pgc/openApi"
    headers = {"X-Square-OpenAPI-Key": key, "Content-Type": "application/json", "clienttype": "binanceSkill"}
    response = httpx.post(base_v2 + "/image/presignedUrl", headers=headers,
                          json={"imageName": Path(filename).name or "trade-card.png"}, timeout=timeout)
    data = response.json()
    if not response.is_success or data.get("code") != "000000":
        raise RuntimeError(str(data.get("message") or f"Binance image ticket failed: HTTP {response.status_code}")[:220])
    ticket = data.get("data") or {}
    put = httpx.put(ticket["presignedUrl"], content=image_bytes,
                    headers={"Content-Type": content_type}, timeout=timeout)
    if not put.is_success:
        raise RuntimeError(f"Binance image upload failed: HTTP {put.status_code}")
    for _ in range(10):
        status_response = httpx.post(base_v2 + "/image/imageStatus", headers=headers,
                                     json={"fileTicket": ticket["fileTicket"]}, timeout=timeout)
        status_data = status_response.json()
        if not status_response.is_success or status_data.get("code") != "000000":
            raise RuntimeError(str(status_data.get("message") or "Binance image status check failed")[:220])
        image_status = status_data.get("data") or {}
        if image_status.get("status") == 1:
            return str(image_status["imageUrl"])
        if image_status.get("status") == 2:
            raise RuntimeError("Binance image processing failed: " + str(image_status.get("failedReason") or "unknown")[:160])
        import time
        time.sleep(3)
    raise RuntimeError("Binance image processing timed out")


def _publish_binance_square(message: str, image_bytes: bytes | None = None,
                            filename: str = "trade-card.png", content_type: str = "image/png") -> Dict[str, Any]:
    key = _credentials("binance_square").get("openapi_key", "")
    if not key:
        raise RuntimeError("Binance Square OpenAPI Key is not configured")
    body: Dict[str, Any] = {"contentType": 1, "bodyTextOnly": message}
    if image_bytes:
        image_url = _binance_upload_image(key, image_bytes, filename, content_type)
        body["imageList"] = [image_url]
    response = httpx.post(
        "https://www.binance.com/bapi/composite/v1/public/pgc/openApi/content/add",
        headers={"X-Square-OpenAPI-Key": key, "Content-Type": "application/json", "clienttype": "binanceSkill"},
        json=body, timeout=httpx.Timeout(45.0, connect=10.0),
    )
    if response.status_code == 504:
        return {"ok": True, "platform": "binance_square", "post_id": None, "url": None,
                "note": "Square may have accepted the post but returned 504; check Square before retrying."}
    try:
        data = response.json()
    except ValueError as exc:
        raise RuntimeError(f"Binance Square returned non-JSON HTTP {response.status_code}") from exc
    if not response.is_success or data.get("code") != "000000":
        raise RuntimeError(str(data.get("message") or f"Binance Square returned HTTP {response.status_code} (code {data.get('code')})")[:220])
    result = data.get("data") or {}
    return {"ok": True, "platform": "binance_square", "post_id": str(result.get("id") or "") or None,
            "url": result.get("shareLink")}


def publish_post(platform: str, text: str, image_bytes: bytes | None = None,
                 filename: str = "attachment.png", content_type: str = "image/png") -> Dict[str, Any]:
    platform = str(platform or "").lower()
    message = str(text or "").strip()
    if not message:
        raise ValueError("Post text cannot be empty")
    if platform not in _ALLOWED:
        raise ValueError("Unsupported publishing platform")
    item = _credentials(platform)
    timeout = httpx.Timeout(45.0, connect=10.0)
    if platform == "binance_square":
        return _publish_binance_square(message, image_bytes, filename, content_type)
    if platform == "telegram":
        token, chat_id = item.get("bot_token", ""), item.get("chat_id", "")
        if not token or not chat_id:
            raise RuntimeError("Telegram credentials are not configured")
        if image_bytes:
            response = httpx.post(f"https://api.telegram.org/bot{token}/sendPhoto",
                data={"chat_id": chat_id, "caption": message},
                files={"photo": (Path(filename).name, image_bytes, content_type)}, timeout=timeout)
        else:
            response = httpx.post(f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": message, "disable_web_page_preview": False}, timeout=timeout)
        data = response.json()
        if not response.is_success or not data.get("ok"):
            raise RuntimeError(str(data.get("description") or f"Telegram returned HTTP {response.status_code}")[:220])
        result = data.get("result") or {}
        return {"ok": True, "platform": platform, "post_id": str(result.get("message_id") or ""), "url": None}
    if platform == "facebook":
        page_id, token = item.get("page_id", ""), item.get("page_access_token", "")
        if not page_id or not token:
            raise RuntimeError("Facebook Page credentials are not configured")
        if image_bytes:
            response = httpx.post(f"https://graph.facebook.com/v27.0/{page_id}/photos",
                data={"caption": message, "published": "true", "access_token": token},
                files={"source": (Path(filename).name, image_bytes, content_type)}, timeout=timeout)
        else:
            response = httpx.post(f"https://graph.facebook.com/v27.0/{page_id}/feed",
                data={"message": message, "access_token": token}, timeout=timeout)
        data = response.json()
        if not response.is_success or data.get("error"):
            raise RuntimeError(str((data.get("error") or {}).get("message") or f"Facebook returned HTTP {response.status_code}")[:220])
        post_id = str(data.get("post_id") or data.get("id") or "")
        return {"ok": True, "platform": platform, "post_id": post_id,
                "url": f"https://www.facebook.com/{post_id}" if post_id else None}
    raise ValueError("Unsupported publishing platform")


def publish_text(platform: str, text: str) -> Dict[str, Any]:
    return publish_post(platform, text)


def render_binance_trade_card(payload: Dict[str, Any]) -> bytes:
    """Render the existing Binance share-card template for a running/closed trade."""
    from PIL import Image, ImageDraw, ImageFont
    import io
    template = _ROOT / "share_assets" / "binance_template.webp"
    if not template.is_file():
        raise RuntimeError("Binance share-card template is missing")
    image = Image.open(template).convert("RGB")
    image = image.resize((2242, 3072), Image.Resampling.LANCZOS)
    draw = ImageDraw.Draw(image)
    font_paths = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
        "C:/Windows/Fonts/arial.ttf",
    ]
    bold_paths = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
    ]
    def font(size: int, bold: bool = False):
        for path in (bold_paths if bold else font_paths):
            try:
                return ImageFont.truetype(path, size)
            except OSError:
                continue
        return ImageFont.load_default()
    def put(value: Any, x: int, y: int, size: int, color: str, bold: bool = False, max_width: int = 0):
        f = font(size, bold)
        text_value = str(value)
        if max_width:
            while size > 28 and draw.textbbox((0, 0), text_value, font=f)[2] > max_width:
                size -= 2
                f = font(size, bold)
        draw.text((x * 2, y * 2), text_value, font=f, fill=color, anchor="ls")
    closed = str(payload.get("status") or "").upper() == "CLOSED"
    pnl = float(payload.get("realized_pnl") or 0) if closed else (
        float(payload.get("realized_pnl") or 0) + float(payload.get("unrealized_pnl") or 0))
    entry = float(payload.get("entry") or 0)
    exit_price = float((payload.get("average_close_price") or payload.get("close_price") or payload.get("current_price") or entry) if closed else (payload.get("current_price") or entry))
    leverage = float(payload.get("leverage") or 0)
    qty = float(payload.get("qty") or 0)
    notional = float(payload.get("notional") or (entry * qty))
    margin = float(payload.get("margin") or (notional / leverage if leverage > 0 else 0))
    pct = pnl / margin * 100 if margin > 0 else 0
    green, red = "#27c997", "#f6465d"
    side = str(payload.get("side") or "LONG").upper()
    stamp_value = payload.get("closed_at") if closed else (payload.get("opened_at") or payload.get("created_at"))
    try:
        stamp = datetime.fromisoformat(str(stamp_value).replace("Z", "+00:00")).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        stamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
    symbol = str(payload.get("symbol") or "—").replace("/", "").replace(":USDT", "").replace(":", "")
    def price(value: float) -> str:
        return f"{value:.8f}".rstrip("0").rstrip(".") if value else "—"
    put("Win Ratio 100% VIP Trader", 202, 140, 86, "#ffffff", True, 1700)
    put(stamp, 202, 274, 58, "#e8e8e8")
    put(symbol + " Perpetual", 68, 510, 122, "#ffffff", True, 1960)
    put("Long" if side == "LONG" else "Short", 68, 585, 82, green if side == "LONG" else red)
    put("|", 184, 585, 82, "#555555")
    put((f"{leverage:g}x" if leverage else "—"), 230, 585, 82, "#dddddd")
    put(("+" if pnl >= 0 else "-") + f"{abs(pnl):,.2f} USDT", 68, 760, 176, green if pnl >= 0 else red, True, 1800)
    put(("+" if pct >= 0 else "") + f"{pct:.2f}%", 68, 865, 110, green if pnl >= 0 else red, True)
    put("Entry Price", 68, 1002, 68, "#999999")
    put("Average Close Price" if closed else "Mark Price", 550, 1002, 68, "#999999")
    put(price(entry), 68, 1070, 94, "#ffffff")
    put(price(exit_price), 550, 1070, 94, "#ffffff")
    output = io.BytesIO()
    image.save(output, format="PNG", optimize=True)
    return output.getvalue()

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
    event_at = now
    if event_type == "signal" and payload.get("_social_event_created_at"):
        try:
            event_at = datetime.fromisoformat(str(payload["_social_event_created_at"]).replace("Z", "+00:00")).astimezone(timezone.utc)
        except Exception:
            event_at = now
    try:
        from zoneinfo import ZoneInfo
        bd_now = event_at.astimezone(ZoneInfo("Asia/Dhaka"))
    except Exception:
        bd_now = now.astimezone(timezone.utc)
    today = bd_now.strftime("%Y-%m-%d")
    if event_type == "signal":
        if settings.get("signal_time_filter_enabled", False):
            mode = settings.get("signal_time_mode", "ranges")
            minute = bd_now.hour * 60 + bd_now.minute
            allowed = False
            if mode == "hours":
                allowed = bd_now.hour in (settings.get("signal_time_hours") or [])
            else:
                for row in settings.get("signal_time_ranges") or []:
                    try:
                        start_h, start_m = map(int, row["from"].split(":"))
                        end_h, end_m = map(int, row["to"].split(":"))
                        start, end = start_h * 60 + start_m, end_h * 60 + end_m
                        if (start < end and start <= minute < end) or (start > end and (minute >= start or minute < end)):
                            allowed = True
                            break
                    except Exception:
                        continue
            if not allowed:
                return {}
    signal_symbol = str(payload.get("symbol") or "").upper().replace("/", "").replace(":USDT", "")
    if signal_symbol.endswith("USDT"): signal_symbol = signal_symbol[:-4]
    signal_symbol = "".join(ch for ch in signal_symbol if ch.isalnum())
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
        if event_type == "signal":
            coin_rows = state.get("_coin_daily") if isinstance(state.get("_coin_daily"), dict) else {}
            coin_key = f"{platform}:{today}:{signal_symbol}"
            coin_limit = max(1, min(100, int(settings.get("coin_daily_limit", 1) or 1)))
            if int(coin_rows.get(coin_key) or 0) >= coin_limit:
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
                base = symbol.upper().replace("/", "").replace(":USDT", "")
                if base.endswith("USDT"):
                    base = base[:-4]
                base = "".join(ch for ch in base if ch.isalnum())
                style_name = str(payload.get("trade_style") or "").lower()
                if not style_name:
                    tf_hint = str(payload.get("entry_timeframe") or "15m").lower()
                    style_name = "scalp" if tf_hint == "5m" else "swing" if tf_hint == "1h" else "day"
                style_label = {"scalp": "SCALPING", "scalping": "SCALPING",
                               "day": "DAY", "swing": "SWING", "hybrid": "DAY"}.get(style_name, "DAY")
                tf = str(payload.get("entry_timeframe") or
                         {"scalp": "5m", "scalping": "5m", "day": "15m",
                          "swing": "1h", "hybrid": "15m"}.get(style_name, "15m")).upper()

                def signal_price(value: Any) -> str:
                    if value is None or value == "":
                        return "—"
                    try:
                        number = float(value)
                        precision = payload.get("price_precision")
                        if precision is not None:
                            decimals = max(0, min(12, int(precision)))
                            return format(number, f".{decimals}f")
                        return f"{number:.12f}".rstrip("0").rstrip(".")
                    except (TypeError, ValueError):
                        return str(value)

                entry = payload.get("entry")
                if entry is None:
                    entry = payload.get("entry_zone_low")
                if entry is None and isinstance(payload.get("entry_zone"), dict):
                    entry = payload["entry_zone"].get("low")
                rr1 = payload.get("rr")
                rr2 = payload.get("rr2")
                rr_line = "⚖️ Risk/Reward: TP1 " + ("—" if rr1 is None else "1:" + str(rr1))
                if rr2 is not None:
                    rr_line += " & TP2 1:" + str(rr2)
                direction = "🟢 LONG" if side == "LONG" else "🔴 SHORT"
                lines = [
                    base + "USDT " + direction + " SIGNAL · " + style_label,
                    "🎯 Entry: " + signal_price(entry) + " (Follow " + tf + " Candle)",
                    "🛡️ Stop Loss: " + signal_price(payload.get("stop_loss")),
                    "🥇 TP1: " + signal_price(payload.get("tp1")),
                    "🥈 TP2: " + signal_price(payload.get("tp2")),
                    rr_line,
                    "📣 Follow me for daily market analysis, crypto insights and trading signals.",
                    "",
                    "#" + base if base else "",
                ]
                text = "\n".join(line for line in lines if line or line == "")
            elif event_type == "closed":
                text = f"TRADE CLOSED · {symbol} {side}\nEntry: {payload.get('entry', '—')} · Exit: {payload.get('close_price', '—')}\nRealized PnL: {float(payload.get('realized_pnl') or 0):+.2f} USDT\nResult: {payload.get('hit', 'Closed')}\nHistorical result, not a promise of future performance."
            else:
                text = f"LIVE PnL UPDATE · {symbol} {side}\nEntry: {payload.get('entry', '—')} · Mark: {payload.get('current_price', '—')}\nUnrealized PnL: {float(payload.get('unrealized_pnl') or 0):+.2f} USDT\nOpen trade · PnL is not realized."
            image_bytes = render_binance_trade_card(payload) if event_type in ("running", "closed") else None
            result = publish_post(platform, text, image_bytes, f"{symbol}-{event_type}.png", "image/png")
            state[event_key] = now.isoformat()
            if event_type == "signal":
                coin_rows = state.get("_coin_daily") if isinstance(state.get("_coin_daily"), dict) else {}
                coin_key = f"{platform}:{today}:{signal_symbol}"
                coin_rows[coin_key] = int(coin_rows.get(coin_key) or 0) + 1
                state["_coin_daily"] = coin_rows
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
        queued_payload = dict(payload or {})
        if str(event_type).lower() == "signal":
            queued_payload.setdefault("_social_event_created_at", datetime.now(timezone.utc).isoformat())
        _EVENT_QUEUE.put((str(event_type), queued_payload))

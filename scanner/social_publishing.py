"""Social publishing adapters for Telegram, Facebook Pages and Binance Square.

Credentials are encrypted at rest in the app database. A local Fernet key is
created with restrictive permissions on first use, or supplied via
SOCIAL_CREDENTIALS_KEY for portable deployments/backups.
"""
from __future__ import annotations

import json
import os
import queue
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from functools import lru_cache
from typing import Any, Dict

import httpx
from cryptography.fernet import Fernet, InvalidToken

from . import db

_ROOT = Path(__file__).resolve().parent.parent
_KEY_FILE = _ROOT / ".social_credentials.key"
_CREDENTIALS_V1_META = "social_publishing_credentials_v1"
_CREDENTIALS_V2_META = "social_publishing_credentials_v2"
_LOCK = threading.RLock()
_ALLOWED = {"telegram", "facebook", "binance_square"}
_EVENT_QUEUE = queue.Queue()
_WORKER_STARTED = False
_OUTBOX_META_KEY = "social_publishing_outbox_v1"
_OUTBOX_MAX_ITEMS = 1000
_OUTBOX_MAX_ATTEMPTS = 5
_LOG_THROTTLE: Dict[str, float] = {}

def _log_limited(key: str, message: str, interval: float = 300.0) -> None:
    now = time.monotonic()
    with _LOCK:
        previous = _LOG_THROTTLE.get(key, 0.0)
        if now - previous < interval:
            return
        _LOG_THROTTLE[key] = now
        if len(_LOG_THROTTLE) > 256:
            cutoff = now - max(300.0, interval)
            for old_key, stamp in list(_LOG_THROTTLE.items()):
                if stamp < cutoff: _LOG_THROTTLE.pop(old_key, None)
    print(message)


def _read_outbox():
    try:
        rows = json.loads(db.get_meta(_OUTBOX_META_KEY, "[]") or "[]")
        return [row for row in rows if isinstance(row, dict) and row.get("id") and row.get("event_type")]
    except Exception:
        return []

def _write_outbox(rows):
    db.set_meta(_OUTBOX_META_KEY, json.dumps(rows, separators=(",", ":")))

def _update_outbox_attempt(event_id, attempts):
    with _LOCK:
        rows = _read_outbox()
        for row in rows:
            if row.get("id") == event_id:
                row["attempts"] = int(attempts)
                break
        _write_outbox(rows)

def _remove_outbox_event(event_id):
    if not event_id:
        return
    with _LOCK:
        rows = [row for row in _read_outbox() if row.get("id") != event_id]
        _write_outbox(rows)


def _schedule_outbox_row(row, delay_seconds: float = 0) -> None:
    """Schedule a durable event without blocking the publishing worker."""
    payload = dict(row.get("payload") or {})
    payload["_social_outbox_id"] = row["id"]
    payload["_social_attempts"] = int(row.get("attempts") or 0)
    timer = threading.Timer(max(0.0, float(delay_seconds or 0)),
                            _EVENT_QUEUE.put,
                            args=((str(row["event_type"]), payload),))
    timer.daemon = True
    timer.start()


def _defer_outbox_event(event_id: str, payload: Dict[str, Any], delay_seconds: int = 30) -> None:
    """Keep an event durable while waiting for final exchange accounting or rate limits."""
    with _LOCK:
        rows = _read_outbox()
        for row in rows:
            if row.get("id") == event_id:
                row["payload"] = dict(payload)
                delay = max(5, int(delay_seconds))
                row["not_before"] = datetime.now(timezone.utc).timestamp() + delay
                _write_outbox(rows)
                _schedule_outbox_row(row, delay)
                return


def _latest_closed_trade(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Refresh a closed-trade event from durable trade storage before publishing."""
    trade_id = str(payload.get("id") or "")
    if not trade_id:
        return dict(payload)
    try:
        latest = db.load_trades().get(trade_id)
    except Exception:
        latest = None
    return dict(latest) if isinstance(latest, dict) else dict(payload)


def _closed_trade_pnl_ready(payload: Dict[str, Any]) -> bool:
    if str(payload.get("status") or "").upper() != "CLOSED":
        return False
    if payload.get("realized_pnl") is None or payload.get("pnl_sync_pending"):
        return False
    executions = payload.get("exchange_executions") or {}
    if executions:
        closed_rows = [row for row in executions.values()
                       if isinstance(row, dict) and str(row.get("status") or "").upper() == "CLOSED"]
        if not closed_rows or any(row.get("net_realized_pnl") is None for row in closed_rows):
            return False
    return True


def _closed_event_already_completed(payload: Dict[str, Any]) -> bool:
    """Avoid recreating a finished closed-trade event on every market-price refresh."""
    try:
        settings = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
        state = json.loads(db.get_meta("social_publishing_state_v1", "{}") or "{}")
    except Exception:
        return False
    identity = str(payload.get("id") or (
        str(payload.get("symbol") or "unknown") + ":" + str(payload.get("side") or "")
    ))
    try:
        pnl = float(payload.get("realized_pnl")) if payload.get("realized_pnl") is not None else None
    except (TypeError, ValueError):
        pnl = None
    targets = []
    for platform in sorted(_ALLOWED):
        cfg = (settings.get("platforms") or {}).get(platform) or {}
        if not cfg.get("enabled") or not cfg.get("results_enabled"):
            continue
        mode = cfg.get("result_filter", "all")
        if pnl is not None and ((mode == "profit" and pnl <= 0) or (mode == "loss" and pnl >= 0)):
            continue
        if pnl is not None and pnl > 0 and pnl < float(cfg.get("min_profit_usdt") or 0):
            continue
        if pnl is not None and pnl < 0 and float(cfg.get("max_loss_usdt") or 0) > 0 and abs(pnl) > float(cfg.get("max_loss_usdt") or 0):
            continue
        targets.append(platform)
    if not targets:
        return True
    return all(bool(state.get(f"{platform}:closed:{identity}")) for platform in targets)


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


def _credential_key_candidates() -> list[Fernet]:
    candidates: list[Fernet] = []
    raw_values = []
    env_key = (os.getenv("SOCIAL_CREDENTIALS_KEY") or "").strip()
    if env_key:
        raw_values.append(env_key)
    if not _KEY_FILE.exists():
        _fernet()  # Create the local key when no environment key/file exists.
    if _KEY_FILE.exists():
        raw_values.append(_KEY_FILE.read_text(encoding="ascii").strip())
    seen = set()
    for raw in raw_values:
        if not raw or raw in seen:
            continue
        seen.add(raw)
        try:
            candidates.append(Fernet(raw.encode("ascii")))
        except Exception:
            continue
    return candidates


def _legacy_credentials_unreadable() -> bool:
    encrypted = db.get_meta(_CREDENTIALS_V1_META, "") or ""
    if not encrypted:
        return False
    for cipher in _credential_key_candidates():
        try:
            cipher.decrypt(encrypted.encode("ascii"))
            return False
        except (InvalidToken, ValueError, UnicodeError):
            continue
    return True


def _read_credentials() -> Dict[str, Dict[str, str]]:
    # New writes use a versioned slot. Keep the legacy blob untouched so a
    # matching historical key can still recover it later.
    encrypted_v2 = db.get_meta(_CREDENTIALS_V2_META, "") or ""
    if encrypted_v2:
        try:
            decoded = _fernet().decrypt(encrypted_v2.encode("ascii"))
            value = json.loads(decoded.decode("utf-8"))
            return value if isinstance(value, dict) else {}
        except (InvalidToken, ValueError, UnicodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("Saved social credentials v2 cannot be decrypted. Restore the matching .social_credentials.key or SOCIAL_CREDENTIALS_KEY.") from exc

    encrypted_v1 = db.get_meta(_CREDENTIALS_V1_META, "") or ""
    if not encrypted_v1:
        return {}
    for cipher in _credential_key_candidates():
        try:
            decoded = cipher.decrypt(encrypted_v1.encode("ascii"))
            value = json.loads(decoded.decode("utf-8"))
            if isinstance(value, dict):
                return value
            return {}
        except (InvalidToken, ValueError, UnicodeError, json.JSONDecodeError):
            continue
    # The legacy ciphertext is deliberately preserved; an unreadable legacy
    # key must not prevent the user from saving a fresh credential set.
    return {}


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
        db.set_meta(_CREDENTIALS_V2_META, encrypted)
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
        result[platform] = {"configured": ready, "legacy_credentials_unreadable": _legacy_credentials_unreadable()}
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


BINANCE_TRADE_CARD_TEMPLATES = {
    "binance_1": {"file": "1797007080626-6558c33f08584e62aff9f490acb2390c.png", "pnl": "both"},
    "binance_2": {"file": "1797007279525-b34e9b5c94a246e29e3a760a4b4fd7a0.png", "pnl": "both"},
}

@lru_cache(maxsize=2)
def get_clean_binance_template_bytes(template_id: str) -> bytes:
    """Serve the two user-edited, clean Binance template PNGs without masking."""
    meta = BINANCE_TRADE_CARD_TEMPLATES.get(str(template_id or "binance_1"),
                                             BINANCE_TRADE_CARD_TEMPLATES["binance_1"])
    source = _ROOT / "share_assets" / meta["file"]
    if not source.is_file():
        raise RuntimeError(f"Binance share-card template is missing: {meta['file']}")
    return source.read_bytes()


def render_binance_trade_card(payload: Dict[str, Any]) -> bytes:
    """Render a trade on one of the two approved original Binance card designs."""
    from PIL import Image, ImageDraw, ImageFont, ImageFilter
    import io

    template_id = str(payload.get("share_template_id") or "binance_1")
    template_meta = BINANCE_TRADE_CARD_TEMPLATES.get(template_id, BINANCE_TRADE_CARD_TEMPLATES["binance_1"])
    filename = template_meta["file"]
    pnl_mode = template_meta["pnl"]
    template = _ROOT / "share_assets" / filename
    if not template.is_file():
        raise RuntimeError(f"Binance share-card template is missing: {filename}")

    image = Image.open(io.BytesIO(get_clean_binance_template_bytes(template_id))).convert("RGB")
    # The browser renderer uses a 2x backing canvas for crisp export. Keep the
    # server renderer at the same 2x pixel dimensions before applying 2x text coordinates.
    resampling = getattr(Image, "Resampling", Image)
    base_width, base_height = image.size
    image = image.resize((base_width * 2, base_height * 2), resampling.LANCZOS)

    # Reuse the exact QR artwork embedded in the user's second Binance design.
    qr_source_path = _ROOT / "share_assets" / BINANCE_TRADE_CARD_TEMPLATES["binance_2"]["file"]
    if qr_source_path.is_file():
        with Image.open(qr_source_path) as qr_source_image:
            qr_source_image = qr_source_image.convert("RGB")
            # The QR is in the lower-right footer of the second approved design.
            # Crop the complete white QR tile (including its quiet zone), not the
            # empty lower-right area used by the first design.
            sx0, sy0, sx1, sy1 = (
                round(qr_source_image.width * 0.774),
                round(qr_source_image.height * 0.764),
                round(qr_source_image.width * 0.956),
                round(qr_source_image.height * 0.890),
            )
            qr_art = qr_source_image.crop((sx0, sy0, sx1, sy1))
        tx0, ty0, tx1, ty1 = (
            round(base_width * 0.774),
            round(base_height * 0.764),
            round(base_width * 0.956),
            round(base_height * 0.890),
        )
        qr_art = qr_art.resize(((tx1 - tx0) * 2, (ty1 - ty0) * 2), resampling.LANCZOS)
        image.paste(qr_art, (tx0 * 2, ty0 * 2))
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

    # Dynamic sample fields were cleared once in the cached template above.
    draw = ImageDraw.Draw(image)

    def put(value: Any, x: int, y: int, size: int, color: str, bold: bool = False, max_width: int = 0):
        text_value = str(value)
        f = font(size * 2, bold)
        if max_width:
            limit = max_width * 2
            while size > 14 and draw.textbbox((0, 0), text_value, font=f)[2] > limit:
                size -= 2
                f = font(size * 2, bold)
        draw.text((x * 2, y * 2), text_value, font=f, fill=color, anchor="ls")

    def put_centered(value: Any, center_x: int, y: int, size: int, color: str,
                     bold: bool = False, max_width: int = 0):
        text_value = str(value)
        f = font(size * 2, bold)
        if max_width:
            limit = max_width * 2
            while size > 14 and draw.textbbox((0, 0), text_value, font=f)[2] > limit:
                size -= 2
                f = font(size * 2, bold)
        draw.text((center_x * 2, y * 2), text_value, font=f, fill=color, anchor="ms")

    closed = str(payload.get("status") or "").upper() == "CLOSED"
    if closed:
        if payload.get("realized_pnl") is None:
            raise ValueError("Closed-trade card requires a confirmed realized PnL value")
        pnl = float(payload["realized_pnl"])
    else:
        pnl = float(payload.get("realized_pnl") or 0) + float(payload.get("unrealized_pnl") or 0)

    entry = float(payload.get("entry") or 0)
    exit_price = float(
        (payload.get("average_close_price") or payload.get("close_price") or payload.get("current_price") or entry)
        if closed else (payload.get("current_price") or entry)
    )
    leverage = float(payload.get("leverage") or 0)
    qty = float(payload.get("qty") or 0)
    notional = float(payload.get("notional") or (entry * qty))
    margin = float(payload.get("margin") or (notional / leverage if leverage > 0 else 0))
    pct = pnl / margin * 100 if margin > 0 else 0
    green, red = "#27c997", "#f6465d"
    side = str(payload.get("side") or "LONG").upper()
    # Binance share cards are snapshots: stamp the exact render/share moment,
    # not the trade's open/close event time. Always use Bangladesh local time.
    stamp = datetime.now(timezone.utc).astimezone(
        __import__("zoneinfo").ZoneInfo("Asia/Dhaka")
    ).strftime("%Y-%m-%d %H:%M:%S")

    raw_symbol = str(payload.get("symbol") or "—")
    symbol = raw_symbol.replace("/", "").replace(":USDT", "").replace(":USDC", "").replace(":", "")
    quote = "USDC" if "USDC" in raw_symbol.upper() else "USDT"

    def price(value: float) -> str:
        precision = payload.get("price_precision")
        if precision is not None:
            try:
                return f"{value:,.{max(0, min(12, int(precision)))}f}"
            except (TypeError, ValueError):
                pass
        return f"{value:,.8f}".rstrip("0").rstrip(".")

    # Keep the trader/profile name exactly as printed in the original share_assets image.
    put(stamp, 180, 250, 27, "#e8e8e8")
    put(symbol + " Perpetual", 60, 455, 48, "#ffffff", True, 820)
    put("Long" if side == "LONG" else "Short", 60, 520, 34, green if side == "LONG" else red)
    put("|", 164, 520, 34, "#555555")
    put((f"{leverage:g}x" if leverage else "—"), 190, 520, 34, "#dddddd")
    if pnl_mode in {"amount", "both"}:
        put(("+" if pnl >= 0 else "-") + f"{abs(pnl):,.2f} {quote}", 60, 655, 72, green if pnl >= 0 else red, True, 820)
    if pnl_mode == "percent":
        put(("+" if pct >= 0 else "") + f"{pct:.2f}%", 60, 690, 70, green if pnl >= 0 else red, True, 820)
    elif pnl_mode == "both":
        put(("+" if pct >= 0 else "") + f"{pct:.2f}%", 60, 745, 48, green if pnl >= 0 else red, True, 420)
    # Both approved designs use the same dynamic price labels and values.
    put("Entry Price", 60, 835, 32, "#8b8b8b", False, 380)
    put("Average Close Price" if closed else "Mark Price",
        490, 835, 32, "#8b8b8b", False, 380)
    put(price(entry), 60, 895, 38, "#ffffff", False, 380)
    put(price(exit_price), 490, 895, 38, "#ffffff", False, 380)


    output = io.BytesIO()
    image.save(output, format="PNG", optimize=True)
    return output.getvalue()


SIGNAL_POST_TEMPLATES = [
    {"id": "classic", "name": "Classic Signal", "description": "Current approved layout · unchanged", "hashtags": "light", "follow": True},
    {"id": "hook_market", "name": "Hook First · Market Story", "description": "Specific coin hook, evidence-based context, then trade levels", "hashtags": "light", "follow": True},
    {"id": "minimal_clean", "name": "Minimal Clean", "description": "Short, no clutter, no emoji-heavy formatting", "hashtags": "none", "follow": False},
    {"id": "analysis_brief", "name": "Analysis Summary", "description": "Compact reason summary before Entry and targets", "hashtags": "standard", "follow": True},
    {"id": "analysis_deep", "name": "Detailed Analysis", "description": "More context and indicator evidence when data exists", "hashtags": "standard", "follow": False},
    {"id": "no_emoji_pro", "name": "No Emoji · Professional", "description": "Plain professional trader note", "hashtags": "light", "follow": False},
    {"id": "levels_first", "name": "Levels First", "description": "Entry, invalidation and targets appear immediately", "hashtags": "none", "follow": False},
    {"id": "community_question", "name": "Community Question", "description": "Opens with a real market question to invite discussion", "hashtags": "standard", "follow": True},
    {"id": "trader_journal", "name": "Trader Journal", "description": "Setup, timeframe, thesis and invalidation framing", "hashtags": "light", "follow": False},
    {"id": "hashtag_discovery", "name": "Discovery Tags", "description": "Coin and relevant topic tags, kept controlled", "hashtags": "extended", "follow": True},
    {"id": "premium_thesis", "name": "Premium Thesis", "description": "Thesis-led professional format with concise conviction", "hashtags": "standard", "follow": True},
    {"id": "hook_plan", "name": "Hook + Plan", "description": "Hook, verified analysis facts and percentage levels", "hashtags": "standard", "follow": True},
    {"id": "trade_card", "name": "Trade Card", "description": "Compact entry, stop, targets and directional percentages", "hashtags": "light", "follow": False},
    {"id": "discussion", "name": "Discussion", "description": "Evidence-led setup with a community question", "hashtags": "standard", "follow": True},
    {"id": "how_read", "name": "How I Read It", "description": "Explains only the analysis evidence supplied by the signal", "hashtags": "light", "follow": True},
    {"id": "long_short_poll", "name": "Long vs Short Poll", "description": "Invites a directional view without inventing market levels", "hashtags": "light", "follow": False},
    {"id": "if_then", "name": "If / Then Scenario", "description": "Uses the actual entry confirmation and stop invalidation", "hashtags": "standard", "follow": False},
    {"id": "risk_lesson", "name": "Risk Lesson", "description": "Risk-first framing using the real signal levels", "hashtags": "light", "follow": True},
    {"id": "closed_result", "name": "Result Recap", "description": "Only for verified closed-trade results", "hashtags": "light", "follow": False},
    {"id": "pretrade_checklist", "name": "Pre-Trade Checklist", "description": "Checklist based on the actual signal levels and timeframe", "hashtags": "light", "follow": False},
]
_SIGNAL_TEMPLATE_IDS = {row["id"] for row in SIGNAL_POST_TEMPLATES}
_SIGNAL_ONLY_TEMPLATE_IDS = _SIGNAL_TEMPLATE_IDS - {"closed_result"}


def _signal_template_context(payload: Dict[str, Any]) -> Dict[str, str]:
    symbol = str(payload.get("symbol") or "MARKET").upper().replace("/", "").replace(":USDT", "")
    if symbol.endswith("USDT"):
        base = symbol[:-4]
    else:
        base = symbol
    base = "".join(ch for ch in base if ch.isalnum()) or "MARKET"
    side = str(payload.get("side") or "LONG").upper()
    style_name = str(payload.get("trade_style") or payload.get("style") or ((payload.get("styles") or [""])[0]) or "").lower()
    if not style_name:
        tf_hint = str(payload.get("entry_timeframe") or "15m").lower()
        style_name = "scalp" if tf_hint == "5m" else "swing" if tf_hint == "1h" else "day"
    style = {"scalp": "SCALPING", "scalping": "SCALPING", "day": "DAY", "swing": "SWING", "hybrid": "DAY"}.get(style_name, "DAY")
    tf = str(payload.get("entry_timeframe") or {"scalp": "5m", "scalping": "5m", "day": "15m", "swing": "1h", "hybrid": "15m"}.get(style_name, "15m")).upper()

    def price(value: Any) -> str:
        if value is None or value == "":
            return "—"
        try:
            number = float(value)
            precision = payload.get("price_precision")
            if precision is not None:
                return format(number, f".{max(0, min(12, int(precision)))}f")
            return f"{number:.12f}".rstrip("0").rstrip(".")
        except (TypeError, ValueError):
            return str(value)

    entry = payload.get("entry")
    if entry is None:
        entry = payload.get("entry_zone_low")
    if entry is None and isinstance(payload.get("entry_zone"), dict):
        entry = payload["entry_zone"].get("low")
    rr1, rr2 = payload.get("rr"), payload.get("rr2")
    rr = "TP1 " + ("—" if rr1 is None else "1:" + str(rr1))
    if rr2 is not None:
        rr += " · TP2 1:" + str(rr2)

    # Only use analysis facts that are actually present in the signal payload.
    reasons = payload.get("reasons") if isinstance(payload.get("reasons"), list) else []
    reasons_text = " · ".join(str(item).strip() for item in reasons if str(item).strip())
    summary = str(payload.get("analysis_summary") or payload.get("reason_summary") or payload.get("signal_reason") or reasons_text).strip()
    details = str(payload.get("analysis_details") or payload.get("analysis_reason") or payload.get("reason") or "").strip()
    trend = str(payload.get("trend_summary") or payload.get("trend") or "").strip()
    rsi = payload.get("rsi")
    adx = payload.get("adx")
    momentum = []
    if rsi not in (None, ""):
        momentum.append("RSI " + str(rsi))
    if adx not in (None, ""):
        momentum.append("ADX " + str(adx))
    momentum_text = " · ".join(momentum)
    if not summary:
        summary = trend or ("Wait for the " + tf + " candle close; enter only if price confirms the " + side + " direction.")
    if not details:
        facts = [x for x in (reasons_text, trend, momentum_text) if x]
        details = " | ".join(facts) if facts else summary
    def directional_pct(level: Any, kind: str) -> str:
        try:
            e, p = float(entry), float(level)
            if e <= 0 or p <= 0:
                return ""
            favorable = (p - e) / e * 100 if side == "LONG" else (e - p) / e * 100
            return f"{favorable:+.2f}%"
        except (TypeError, ValueError):
            return ""

    return {
        "base": base, "side": side, "direction": "🟢 LONG" if side == "LONG" else "🔴 SHORT",
        "style": style, "tf": tf, "entry": price(entry), "sl": price(payload.get("stop_loss")),
        "tp1": price(payload.get("tp1")), "tp2": price(payload.get("tp2")), "rr": rr,
        "sl_pct": directional_pct(payload.get("stop_loss"), "sl"),
        "tp1_pct": directional_pct(payload.get("tp1"), "tp"),
        "tp2_pct": directional_pct(payload.get("tp2"), "tp"),
        "summary": summary[:420], "details": details[:700], "trend": trend[:220],
        "momentum": momentum_text, "symbol": base + "USDT",
    }


def render_custom_signal_post(payload: Dict[str, Any], template: Dict[str, Any]) -> str:
    """Render user-authored text using a strict placeholder allowlist."""
    import re
    ctx = _signal_template_context(payload)
    allowed = {
        "symbol": ctx["symbol"], "coin": ctx["base"], "side": ctx["side"],
        "direction": ctx["direction"], "style": ctx["style"], "timeframe": ctx["tf"],
        "entry": ctx["entry"], "sl": ctx["sl"], "tp1": ctx["tp1"],
        "tp2": ctx["tp2"], "rr": ctx["rr"], "summary": ctx["summary"],
        "details": ctx["details"], "trend": ctx["trend"], "momentum": ctx["momentum"],
        "sl_pct": ctx["sl_pct"], "tp1_pct": ctx["tp1_pct"], "tp2_pct": ctx["tp2_pct"],
    }
    body = str(template.get("body") or "")[:5000]
    if not body.strip():
        raise ValueError("Custom template body cannot be empty")
    rendered = re.sub(r"\{\{([a-z_]+)\}\}", lambda m: str(allowed.get(m.group(1), "")), body)
    rendered = re.sub(r"\{\{[^{}]*\}\}", "", rendered).strip()
    if not rendered:
        raise ValueError("Custom template rendered empty text")
    if "#" + ctx["base"] not in rendered:
        rendered += "\n#" + ctx["base"]
    return rendered[:6000]

def render_signal_post(payload: Dict[str, Any], template_id: str = "classic",
                       hashtag_mode: str = "template", follow_mode: str = "template") -> str:
    """Render one of the curated signal-post formats; missing analysis is never invented."""
    import random
    ctx = _signal_template_context(payload)
    # Result Recap is reserved for verified closed-trade events, never fresh signals.
    template_id = template_id if template_id in _SIGNAL_ONLY_TEMPLATE_IDS else "classic"
    meta = next(row for row in SIGNAL_POST_TEMPLATES if row["id"] == template_id)
    # Curated non-default templates preserve useful exchange price precision;
    # the approved classic layout remains unchanged.
    if template_id != "classic":
        entry_raw = payload.get("entry")
        if entry_raw is None:
            entry_raw = payload.get("entry_zone_low")
        if entry_raw is None and isinstance(payload.get("entry_zone"), dict):
            entry_raw = payload["entry_zone"].get("low")
        raw_prices = {"entry": entry_raw, "sl": payload.get("stop_loss"), "tp1": payload.get("tp1"), "tp2": payload.get("tp2")}
        try:
            precision_hint = max(0, min(12, int(payload.get("price_precision") or 0)))
        except (TypeError, ValueError):
            precision_hint = 0
        for field, raw in raw_prices.items():
            try:
                value = float(raw)
                if value >= 10_000 and value.is_integer():
                    ctx[field] = str(int(value))
                elif value >= 1:
                    raw_text = str(raw)
                    raw_decimals = len(raw_text.partition(".")[2]) if "." in raw_text else 0
                    ctx[field] = format(value, f".{max(2, min(12, max(raw_decimals, precision_hint)))}f")
            except (TypeError, ValueError):
                pass
    b, d, tf = ctx["base"], ctx["direction"], ctx["tf"]
    lines_by_template = {
        "classic": [
            f'{ctx["symbol"]} {d} SIGNAL · {ctx["style"]}',
            f'🎯 Entry: {ctx["entry"]} (Follow {tf} Candle)',
            f'🛡️ SL: {ctx["sl"]}', f'🥇 TP1: {ctx["tp1"]}', f'🥈 TP2: {ctx["tp2"]}',
            f'⚖️ Risk/Reward: {ctx["rr"]}',
        ],
        "hook_market": [
            f'🔎 {ctx["base"]}: a setup worth watching on the {tf}',
            f'{ctx["symbol"]} Perp · {d} · {ctx["style"]}',
            f'Market read: {ctx["summary"]}',
            f'🎯 Entry: {ctx["entry"]} (confirm on {tf} candle)',
            f'🛡️ SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'🥇 TP1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · 🥈 TP2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'⚖️ Risk/Reward: {ctx["rr"]}',
            'Would you take it or wait for a retest?',
        ],
        "minimal_clean": [
            f'{ctx["symbol"]} | {ctx["side"]} | {ctx["style"]}',
            f'Entry: {ctx["entry"]} · {tf} candle',
            f'SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/Reward: {ctx["rr"]}',
        ],
        "analysis_brief": [
            f'📊 {ctx["symbol"]} {d} · {ctx["style"]}',
            f'Why this setup: {ctx["summary"]}',
            f'Entry: {ctx["entry"]} (confirm {tf} candle)',
            f'SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'Targets: TP1 {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2 {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/Reward: {ctx["rr"]}',
        ],
        "analysis_deep": [
            f'📈 {ctx["symbol"]} · Full Trade Breakdown',
            f'{d} · {ctx["style"]} · Entry timeframe {tf}',
            f'Market context: {ctx["details"]}',
            f'Entry plan: {ctx["entry"]} (wait for {tf} candle close)',
            f'Invalidation: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'Profit targets: TP1 {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2 {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/Reward: {ctx["rr"]}',
        ],
        "no_emoji_pro": [
            f'{ctx["symbol"]} {ctx["side"]} | {ctx["style"]} setup',
            f'Entry: {ctx["entry"]} | timeframe: {tf}',
            f'Invalidation: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'Target 1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) | Target 2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/reward: {ctx["rr"]}',
        ],
        "levels_first": [
            f'📍 {ctx["symbol"]} · {ctx["side"]} TRADE LEVELS',
            f'Entry: {ctx["entry"]} · {tf} candle confirmation',
            f'SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'{ctx["style"]} · Risk/Reward: {ctx["rr"]}',
            f'Thesis: {ctx["summary"]}',
        ],
        "community_question": [
            f'💬 {ctx["base"]}: Does this {ctx["side"]} setup still make sense?',
            f'{ctx["symbol"]} Perp · {ctx["style"]} · {tf}',
            f'Market view: {ctx["summary"]}',
            f'Entry: {ctx["entry"]} · SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            'Share your view below.',
        ],
        "trader_journal": [
            f'📓 TRADE PLAN · {ctx["symbol"]} {ctx["side"]}',
            f'Setup: {ctx["style"]} | Entry timeframe: {tf}',
            f'Thesis: {ctx["summary"]}',
            f'Execution: {ctx["entry"]} (confirm on {tf} close)',
            f'Invalidation: {ctx["sl"]} ({ctx["sl_pct"] or "—"}) | Targets: {ctx["tp1"]} / {ctx["tp2"]}',
            f'R:R {ctx["rr"]}',
        ],
        "hashtag_discovery": [
            f'{ctx["symbol"]} {d} SIGNAL',
            f'{ctx["style"]} · {tf} timeframe',
            f'What matters: {ctx["summary"]}',
            f'🎯 Entry: {ctx["entry"]} · 🛡️ SL: {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'🥇 TP1: {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · 🥈 TP2: {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'⚖️ {ctx["rr"]}',
        ],
        "premium_thesis": [
            f'💎 {ctx["symbol"]}: {ctx["side"]} thesis · {ctx["style"]}',
            f'Bias: {ctx["summary"]}',
            f'Execution zone: {ctx["entry"]} · {tf} candle confirmation',
            f'Risk control: SL {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'Objectives: TP1 {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2 {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/Reward: {ctx["rr"]}',
        ],
        "hook_plan": [
            f'\u0024{ctx["base"]} is lining up a {ctx["side"].lower()} on the {tf}: here is the plan',
            f'{ctx["symbol"]} Perp · {ctx["style"].title()} · {tf}',
            f'Why it stands out: {ctx["summary"]}',
            f'Entry {ctx["entry"]} · SL {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1 {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2 {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'Risk/Reward: {ctx["rr"]}',
            'Would you take this setup or wait for confirmation?',
        ],
        "trade_card": [
            f'🎯 \u0024{ctx["base"]} {ctx["side"]} · {ctx["style"].title()} · {tf}',
            f'{ctx["symbol"]} Perp',
            f'Entry  {ctx["entry"]}',
            f'SL  {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1  {ctx["tp1"]} ({ctx["tp1_pct"] or "—"})',
            f'TP2  {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            f'⚖️ {ctx["rr"]}',
        ],
        "discussion": [
            f'💬 \u0024{ctx["base"]}: Does this {ctx["side"].lower()} setup still make sense?',
            f'{ctx["symbol"]} Perp · {ctx["style"].title()} · {tf}',
            f'{ctx["summary"]}',
            f'Entry {ctx["entry"]} · SL {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'TP1 {ctx["tp1"]} ({ctx["tp1_pct"] or "—"}) · TP2 {ctx["tp2"]} ({ctx["tp2_pct"] or "—"})',
            'Share your view below.',
        ],
        "how_read": [
            f'🧠 How I read \u0024{ctx["base"]} on the {tf}',
            f'{ctx["symbol"]} · {ctx["side"]} bias · {ctx["style"].title()}',
            f'What the available analysis shows: {ctx["details"]}',
            f'Entry zone {ctx["entry"]} · Invalidation {ctx["sl"]}',
            f'Targets {ctx["tp1"]} → {ctx["tp2"]}',
            'What would make you skip this setup?',
        ],
        "long_short_poll": [
            f'🗳️ {ctx["symbol"]} (${ctx["base"]}) right now: Long or Short?',
            f'Current signal bias: {ctx["side"]} · {ctx["style"].title()} · {tf}',
            f'Analysis: {ctx["summary"]}',
            f'Plan: {ctx["side"]} at {ctx["entry"]} · SL {ctx["sl"]} · TP1 {ctx["tp1"]}',
            'Vote in the comments: 🟢 Long, 🔴 Short, or sitting out?',
        ],
        "if_then": [
            f'🔀 {ctx["symbol"]} (${ctx["base"]}): two checkpoints on the {tf}',
            (f'✅ If the {tf} candle confirms LONG above the entry area {ctx["entry"]} → follow the signal plan.'
             if ctx["side"] == "LONG" else
             f'✅ If the {tf} candle confirms SHORT below the entry area {ctx["entry"]} → follow the signal plan.'),
            f'❌ If price reaches the invalidation / SL at {ctx["sl"]} → setup invalid; respect the stop.',
            f'Targets: TP1 {ctx["tp1"]} · TP2 {ctx["tp2"]}',
            'Which scenario are you watching?',
        ],
        "risk_lesson": [
            f'⚠️ One rule for every {ctx["symbol"]} {ctx["side"].lower()} setup',
            'Define the stop-loss and risk before thinking about the target.',
            f'Today’s plan: Entry {ctx["entry"]} · SL {ctx["sl"]} ({ctx["sl_pct"] or "—"})',
            f'Target: TP1 {ctx["tp1"]} · Risk/Reward {ctx["rr"]}',
            'Never risk more than your own trading plan allows.',
        ],
        "pretrade_checklist": [
            f'📝 Pre-trade checklist · {ctx["symbol"]} (${ctx["base"]}) {ctx["side"]}',
            f'☑️ Strategy: {ctx["style"]}',
            f'☑️ Wait for {tf} candle confirmation',
            f'☑️ Entry level defined: {ctx["entry"]}',
            f'☑️ Invalidation / stop defined: {ctx["sl"]}',
            f'☑️ Target planned: TP1 {ctx["tp1"]} · TP2 {ctx["tp2"]}',
            f'Risk/Reward: {ctx["rr"]}',
        ],
    }
    lines = list(lines_by_template[template_id])
    # Keep a coin-specific ticker hashtag on every format; add at most two relevant tags.
    side_tag = b + ("Long" if ctx["side"] == "LONG" else "Short")
    style_tag = b + ctx["style"].title().replace(" ", "")
    tags = {
        # No global/trending tags; only coin-specific tags are emitted.
        "none": [f"#{b}"],
        "light": [f"#{b}"],
        "standard": [f"#{b}", f"#{ctx['symbol']}", f"#{side_tag}"],
        "extended": [f"#{b}", f"#{ctx['symbol']}", f"#{side_tag}", f"#{style_tag}", f"#{b}Setup"],
    }
    selected_hashtags = hashtag_mode if hashtag_mode in tags else meta["hashtags"]
    tag_lines = tags[selected_hashtags]
    include_follow = meta["follow"] if follow_mode == "template" else follow_mode == "always"
    if include_follow:
        lines.append("📣 Follow me for daily market analysis, crypto insights and trading signals.")
    if template_id == "classic":
        # Keep the previously approved default layout and its CTA placement unchanged.
        lines.extend([""] if tag_lines else [])
        lines.extend(tag_lines)
    else:
        lines.extend(tag_lines)
    return "\n".join(line for line in lines if line or (template_id == "classic" and tag_lines)).strip()


def render_closed_trade_post(payload: Dict[str, Any], hashtag_mode: str = "template") -> str:
    """Render a result recap only from a durable, verified closed-trade payload."""
    symbol = str(payload.get("symbol") or "MARKET").upper().replace("/", "").replace(":USDT", "")
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    side = str(payload.get("side") or "").upper()
    pnl = float(payload.get("realized_pnl") or 0)
    entry = payload.get("entry", "—")
    exit_price = payload.get("average_close_price") or payload.get("close_price") or "—"
    reason = str(payload.get("close_reason") or payload.get("exit_reason") or payload.get("close_type") or "").lower()
    milestones = payload.get("milestones") if isinstance(payload.get("milestones"), dict) else {}
    tp1_hit = bool(payload.get("tp1_hit") or milestones.get("tp1"))
    if tp1_hit or "tp1" in reason:
        result = "TP1 hit"
    elif pnl < 0 and ("sl" in reason or "stop" in reason):
        result = "closed at SL"
    elif pnl > 0:
        result = "closed in profit"
    elif pnl < 0:
        result = "closed in loss"
    else:
        result = "closed at breakeven"
    lines = [
        f'{"✅" if pnl > 0 else "❌" if pnl < 0 else "➖"} \u0024{base} trade closed: {result}',
        f'{side} · Entry {entry} → Average close {exit_price}',
        f'Realized result: {pnl:+.2f} USDT',
        'Result recorded from the closed position. Past results do not guarantee future performance.',
    ]
    mode = hashtag_mode if hashtag_mode in ("none", "light", "standard", "extended") else "light"
    tags = [f"#{base}"]
    if mode in ("standard", "extended"):
        tags.append("#CryptoTrading")
    if mode == "extended" and side in ("LONG", "SHORT"):
        tags.append(f"#{side.title()}")
    lines.extend(tags[:3])
    return "\n".join(lines)


def render_win_trade_post(payload: Dict[str, Any], hashtag_mode: str = "template") -> str:
    """Render a dedicated TP1 milestone post, distinct from final closed-trade results."""
    symbol = str(payload.get("symbol") or "MARKET").upper().replace("/", "").replace(":USDT", "")
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    base = "".join(ch for ch in base if ch.isalnum()) or "MARKET"
    side = str(payload.get("side") or "").upper()
    entry = payload.get("entry", "—")
    target = payload.get("tp1", "—")
    fully_closed = bool(payload.get("scalp_full_exit")) or str(payload.get("status") or "").upper() == "CLOSED"
    lines = [
        "🎯 $" + base + " · TP1 HIT",
        f"{side} · Entry {entry} → TP1 {target}",
        ("First target reached and the position was closed at TP1."
         if fully_closed else
         "First target reached. The remaining position continues under its existing risk-management plan."),
        "Milestone update only; this is not a final closed-trade PnL report.",
    ]
    mode = hashtag_mode if hashtag_mode in ("none", "light", "standard", "extended") else "light"
    tags = [f"#{base}"]
    if mode in ("standard", "extended"):
        tags.append("#CryptoTrading")
    if mode == "extended" and side in ("LONG", "SHORT"):
        tags.append(f"#{side.title()}")
    lines.extend(tags[:3])
    return "\n".join(lines)



EVENT_POST_TEMPLATE_OPTIONS = {
    "tp_hit": {"tp_hit_classic", "tp_hit_compact"},
    "daily_summary": {"daily_summary_classic", "daily_summary_compact"},
    "profit": {"profit_classic", "profit_compact"},
    "closed_trade": {"closed_trade_classic", "closed_trade_compact"},
}


def render_event_post(category: str, payload: Dict[str, Any], template_id: str = "") -> str:
    """Render event-specific posts; each event category has an independent template."""
    category = str(category or "").lower()
    allowed = EVENT_POST_TEMPLATE_OPTIONS.get(category)
    if not allowed:
        raise ValueError("Unsupported social event template category")
    selected = template_id if template_id in allowed else sorted(allowed)[0]
    compact = selected.endswith("_compact")
    if category in ("tp_hit", "closed_trade"):
        text = render_win_trade_post(payload) if category == "tp_hit" else render_closed_trade_post(payload)
        if compact:
            rows = text.splitlines()
            text = "\n".join(rows[:3] + rows[-1:])
        return text
    if category == "profit":
        symbol = str(payload.get("symbol") or "MARKET").upper().replace("/", "").replace(":USDT", "")
        base = symbol[:-4] if symbol.endswith("USDT") else symbol
        side = str(payload.get("side") or "").upper()
        pnl = float(payload.get("unrealized_pnl") or 0)
        label = "IN PROFIT" if pnl > 0 else "IN LOSS" if pnl < 0 else "NEAR ENTRY"
        rows = [f"{'🟢' if pnl > 0 else '🔴' if pnl < 0 else '⚪'} ${base} · {side} · {label}",
                f"Unrealized PnL: {pnl:+.2f} USDT",
                f"Entry: {payload.get('entry', '—')} · Mark: {payload.get('current_price', '—')}",
                "Open position update; this is not a realized result."]
        return "\n".join(rows[:2] if compact else rows)
    stats = payload
    signals = int(stats.get("signals") or 0)
    rejected = int(stats.get("rejected") or 0)
    wins = int(stats.get("wins") or 0)
    losses = int(stats.get("losses") or 0)
    running = int(stats.get("running") or 0)
    resolved = int(stats.get("resolved") or 0)
    win_rate = float(stats.get("win_rate") or 0)
    roi = float(stats.get("estimated_roi") or 0)
    tp1 = int(stats.get("tp1_hits") or wins)
    tp2 = int(stats.get("tp2_hits") or 0)
    tp3 = int(stats.get("tp3_hits") or 0)
    if compact:
        return (f"DAILY SUMMARY · BDT\nSignals {signals} · TP1 {tp1} · TP2 {tp2} · TP3 {tp3} · SL {losses}\n"
                f"Win rate {win_rate:.2f}% · ROI {roi:+.4f}%")
    return (f"DAILY SIGNAL SUMMARY · BDT\nSignals: {signals} · Rejected: {rejected}\n"
            f"TP1: {tp1} · TP2: {tp2} · TP3: {tp3} · SL: {losses} · Running: {running}\n"
            f"Win rate: {win_rate:.2f}% ({resolved} resolved)\n"
            f"Estimated ROI: {roi:+.4f}%\n"
            "Gross signal-level estimate; excludes fees, funding and slippage. Not realized account ROI.")


def mover_signal_post_allowed(settings: Dict[str, Any], payload: Dict[str, Any], event_at=None) -> bool:
    """Filter Main Signals using the shared Movers tag and the Social Post time window."""
    if not settings.get("mover_posting_enabled", False):
        return True
    group = str(payload.get("mover_group") or "").strip().upper()
    universe = str(settings.get("mover_posting_universe") or "both").lower()
    if group not in ("GAINER", "LOSER"):
        return False
    if universe == "gainers" and group != "GAINER":
        return False
    if universe == "losers" and group != "LOSER":
        return False
    if str(settings.get("mover_posting_mode") or "schedule").lower() == "always":
        return True
    try:
        from zoneinfo import ZoneInfo
        current = event_at or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        local = current.astimezone(ZoneInfo("Asia/Dhaka"))
        start_h, start_m = map(int, str(settings.get("mover_posting_start") or "06:00").split(":"))
        end_h, end_m = map(int, str(settings.get("mover_posting_end") or "00:00").split(":"))
        minute = local.hour * 60 + local.minute
        start, end = start_h * 60 + start_m, end_h * 60 + end_m
        if start == end:
            return False
        return (start <= minute < end) if start < end else (minute >= start or minute < end)
    except Exception:
        return False


def publish_auto_event(event_type: str, payload: Dict[str, Any]) -> Dict[str, str]:
    """Best-effort auto publishing with per-platform dedupe, daily cap and gap."""
    event_type = str(event_type or "").lower()
    if event_type not in ("signal", "closed", "running", "win"):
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
        if settings.get("mover_posting_enabled", False):
            if not mover_signal_post_allowed(settings, payload, event_at):
                return {}
        elif settings.get("signal_time_filter_enabled", False):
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
        if event_type == "win" and not cfg.get("win_enabled"):
            continue
        if event_type == "closed":
            if not cfg.get("results_enabled"):
                continue
            if str(payload.get("status") or "").upper() != "CLOSED" or payload.get("realized_pnl") is None:
                results[platform] = "SKIPPED: final realized PnL is not available"
                continue
            try:
                pnl = float(payload["realized_pnl"])
            except (TypeError, ValueError):
                results[platform] = "SKIPPED: invalid final realized PnL"
                continue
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
            if settings.get("coin_repost_mode", "until_resolved") == "until_resolved":
                locks = state.get("_coin_open") if isinstance(state.get("_coin_open"), dict) else {}
                lock_key = f"{platform}:{signal_symbol}"
                locked_at = locks.get(lock_key)
                if locked_at:
                    # "until_resolved" means exactly that: never expire by wall-clock
                    # age. Only a verified closed-trade event releases this lock.
                    continue
        rows = state.get("_daily") if isinstance(state.get("_daily"), dict) else {}
        daily = rows.get(platform) if isinstance(rows.get(platform), dict) else {}
        if daily.get("date") != today:
            daily = {"date": today, "count": 0, "last": ""}
        default_daily_limit = 100 if platform == "binance_square" else 20
        default_gap_minutes = 15 if platform == "binance_square" else 5
        try:
            daily_limit = max(1, min(500, int(cfg.get("daily_limit", default_daily_limit) or default_daily_limit)))
            min_gap_minutes = max(0, min(1440, int(cfg.get("min_gap_minutes", default_gap_minutes))))
        except (TypeError, ValueError):
            daily_limit, min_gap_minutes = default_daily_limit, default_gap_minutes
        if int(daily.get("count") or 0) >= daily_limit:
            if event_type in ("closed", "win"):
                results[platform] = "DEFERRED: platform daily post limit"
            continue
        if daily.get("last"):
            try:
                elapsed = (now - datetime.fromisoformat(daily["last"])).total_seconds() / 60
                if elapsed < min_gap_minutes:
                    if event_type in ("closed", "win"):
                        results[platform] = "DEFERRED: platform minimum posting gap"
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

                template_mode = str(settings.get("post_template_mode") or "default")
                custom_templates = settings.get("custom_post_templates") if isinstance(settings.get("custom_post_templates"), list) else []
                custom_by_id = {str(row.get("id")): row for row in custom_templates if isinstance(row, dict) and row.get("id")}
                enabled_templates = [x for x in (settings.get("enabled_post_templates") or []) if x in _SIGNAL_ONLY_TEMPLATE_IDS or x in custom_by_id]
                if not enabled_templates:
                    enabled_templates = ["classic"]
                if template_mode == "random":
                    selected_template = random.choice(enabled_templates)
                elif template_mode == "selected":
                    selected_template = str(settings.get("post_template_id") or "classic")
                else:
                    selected_template = "classic"
                if selected_template in custom_by_id:
                    text = render_custom_signal_post(payload, custom_by_id[selected_template])
                else:
                    text = render_signal_post(payload, selected_template,
                        hashtag_mode=str(settings.get("hashtag_mode") or "template"),
                        follow_mode=str(settings.get("follow_mode") or "template"))
            elif event_type == "win":
                event_templates = settings.get("event_post_templates") if isinstance(settings.get("event_post_templates"), dict) else {}
                tp_cfg = event_templates.get("tp_hit") if isinstance(event_templates.get("tp_hit"), dict) else {}
                text = render_event_post("tp_hit", payload, str(tp_cfg.get("template_id") or "tp_hit_classic"))
            elif event_type == "closed":
                pnl = float(payload["realized_pnl"])
                exit_price = payload.get("average_close_price") or payload.get("close_price") or "—"
                result_label = "PROFIT" if pnl > 0 else "LOSS" if pnl < 0 else "BREAKEVEN"
                event_templates = settings.get("event_post_templates") if isinstance(settings.get("event_post_templates"), dict) else {}
                closed_cfg = event_templates.get("closed_trade") if isinstance(event_templates.get("closed_trade"), dict) else {}
                text = render_event_post("closed_trade", payload, str(closed_cfg.get("template_id") or "closed_trade_classic"))
            else:
                pnl = float(payload.get("unrealized_pnl") or 0)
                result_label = "IN PROFIT" if pnl > 0 else "IN LOSS" if pnl < 0 else "NEAR ENTRY"
                event_templates = settings.get("event_post_templates") if isinstance(settings.get("event_post_templates"), dict) else {}
                profit_cfg = event_templates.get("profit") if isinstance(event_templates.get("profit"), dict) else {}
                text = render_event_post("profit", payload, str(profit_cfg.get("template_id") or "profit_classic"))
            image_bytes = None
            if event_type in ("running", "closed", "win"):
                try:
                    image_bytes = render_binance_trade_card(payload)
                except Exception as image_exc:
                    # A missing Pillow install or card asset must not suppress a TP1/close text event.
                    print("[social-publishing] event card unavailable; sending text-only:", safe_error(image_exc))
            result = publish_post(platform, text, image_bytes, f"{symbol}-{event_type}.png", "image/png")
            state[event_key] = now.isoformat()
            if event_type == "signal":
                coin_rows = state.get("_coin_daily") if isinstance(state.get("_coin_daily"), dict) else {}
                coin_key = f"{platform}:{today}:{signal_symbol}"
                coin_rows[coin_key] = int(coin_rows.get(coin_key) or 0) + 1
                state["_coin_daily"] = coin_rows
                if settings.get("coin_repost_mode", "until_resolved") == "until_resolved":
                    locks = state.get("_coin_open") if isinstance(state.get("_coin_open"), dict) else {}
                    locks[f"{platform}:{signal_symbol}"] = now.isoformat()
                    state["_coin_open"] = locks
            daily.update({"date": today, "count": int(daily.get("count") or 0) + 1, "last": now.isoformat()})
            rows[platform] = daily
            state["_daily"] = rows
            db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
            results[platform] = "POSTED"
        except Exception as exc:
            results[platform] = ("FAILED: " + str(exc))[:220]
    return results

def publish_daily_summary(now=None) -> Dict[str, str]:
    """Publish the current Bangladesh-day summary from the active Signal Analytics tracker."""
    try:
        from zoneinfo import ZoneInfo
        from scanner import signal_analytics
        current = now or datetime.now(timezone.utc)
        bd_now = current.astimezone(ZoneInfo("Asia/Dhaka"))
        if bd_now.hour < 23 or (bd_now.hour == 23 and bd_now.minute < 55):
            return {}
        day = bd_now.strftime("%Y-%m-%d")
        stats = signal_analytics.summary(period="today", amount=1.0)
        scenarios = stats.get("target_scenarios") or {}
        summary_payload = {
            "signals": int(stats.get("total") or 0),
            "rejected": int(stats.get("rejected") or 0),
            "wins": int(stats.get("wins") or 0),
            "losses": int(stats.get("losses") or 0),
            "running": int(stats.get("running") or 0),
            "resolved": int(stats.get("resolved") or 0),
            "win_rate": float(stats.get("win_ratio") or 0),
            "pnl_1usdt": float(stats.get("net_pnl_usdt") or 0),
            "estimated_roi": float(stats.get("roi_pct") or 0),
            "tp1_hits": int((scenarios.get("tp1") or {}).get("wins") or 0),
            "tp2_hits": int((scenarios.get("tp2") or {}).get("wins") or 0),
            "tp3_hits": int((scenarios.get("tp3") or {}).get("wins") or 0),
        }
        state = json.loads(db.get_meta("social_publishing_state_v1", "{}") or "{}")
        daily = state.get("_daily") if isinstance(state.get("_daily"), dict) else {}
        results = {}
        for platform in sorted(_ALLOWED):
            cfg = (json.loads(db.get_meta("social_publishing_settings", "{}") or "{}").get("platforms") or {}).get(platform) or {}
            if not cfg.get("enabled") or not cfg.get("daily_summary_enabled"):
                continue
            key = f"{platform}:daily_summary:{day}"
            if state.get(key):
                continue
            row = daily.get(platform) if isinstance(daily.get(platform), dict) else {}
            default_limit = 100 if platform == "binance_square" else 20
            limit = max(1, min(500, int(cfg.get("daily_limit", default_limit) or default_limit)))
            if row.get("date") == day and int(row.get("count") or 0) >= limit:
                results[platform] = "SKIPPED: daily post limit"
                continue
            if row.get("last"):
                try:
                    if (current - datetime.fromisoformat(row["last"])).total_seconds() < max(0, int(cfg.get("min_gap_minutes", 15))) * 60:
                        results[platform] = "SKIPPED: minimum posting gap"
                        continue
                except Exception:
                    pass
            state[key] = "PENDING"
            db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
            try:
                event_templates = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}").get("event_post_templates") or {}
                daily_cfg = event_templates.get("daily_summary") if isinstance(event_templates.get("daily_summary"), dict) else {}
                message = render_event_post("daily_summary", summary_payload,
                    str(daily_cfg.get("template_id") or "daily_summary_classic"))
                publish_post(platform, message)
                state[key] = current.isoformat()
                row = row if row.get("date") == day else {"date": day, "count": 0, "last": ""}
                row.update({"date": day, "count": int(row.get("count") or 0) + 1, "last": current.isoformat()})
                daily[platform] = row
                state["_daily"] = daily
                db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
                results[platform] = "POSTED"
            except Exception as exc:
                state.pop(key, None)
                db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
                results[platform] = ("FAILED: " + safe_error(exc))[:220]
        return results
    except Exception as exc:
        print("[social-publishing] daily summary skipped:", safe_error(exc))
        return {}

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
        event_type, queued_payload = _EVENT_QUEUE.get()
        event_id = queued_payload.pop("_social_outbox_id", None)
        attempts = int(queued_payload.pop("_social_attempts", 0) or 0)
        retry = False
        deferred = False
        try:
            if event_type == "signal":
                created = queued_payload.get("_social_event_created_at")
                try:
                    age = (datetime.now(timezone.utc) - datetime.fromisoformat(
                        str(created).replace("Z", "+00:00"))).total_seconds() if created else 0
                except Exception:
                    age = 10**9
                if age > 60:
                    print(f"[social-publishing] stale signal {queued_payload.get('symbol') or 'unknown'} discarded")
                    continue

            if event_type == "closed":
                queued_payload = _latest_closed_trade(queued_payload)
                if not _closed_trade_pnl_ready(queued_payload):
                    deferred = bool(event_id)
                    if not event_id:
                        print(f"[social-publishing] closed trade {queued_payload.get('id') or 'unknown'} is waiting for final PnL")
                    continue
                # Release repost locks only after the durable trade record confirms
                # final realized PnL and all exchange execution fee syncs are complete.
                _release_coin_repost_lock(queued_payload)

            results = publish_auto_event(event_type, queued_payload)
            symbol = str(queued_payload.get("symbol") or "unknown")
            failed = any(str(status).startswith("FAILED:") for status in (results or {}).values())
            deferred = any(str(status).startswith("DEFERRED:") for status in (results or {}).values())
            if not results:
                _log_limited("no_post:" + event_type, f"[social-publishing] auto {event_type} {symbol}: no post (check eligibility, platform toggles, time window, dedupe and limits)")
            else:
                for platform, status in results.items():
                    if status == "POSTED":
                        print(f"[social-publishing] auto {event_type} {symbol} {platform}: POSTED")
                    else:
                        _log_limited("event:" + event_type + ":" + platform + ":" + str(status).split(":", 1)[0], f"[social-publishing] auto {event_type} {symbol} {platform}: {status}")
            retry = failed
        except Exception as exc:
            print("[social-publishing] background event failed:", safe_error(exc))
            retry = bool(event_id and event_type != "signal")
        finally:
            if deferred and event_id:
                _defer_outbox_event(event_id, queued_payload, 30 if event_type == "closed" else 60)
            elif retry and event_id and attempts < _OUTBOX_MAX_ATTEMPTS:
                attempts += 1
                delay = min(5 * (2 ** (attempts - 1)), 60)
                with _LOCK:
                    rows = _read_outbox()
                    row = next((item for item in rows if item.get("id") == event_id), None)
                    if row:
                        row["attempts"] = attempts
                        row["not_before"] = datetime.now(timezone.utc).timestamp() + delay
                        _write_outbox(rows)
                if row:
                    _schedule_outbox_row(row, delay)
            else:
                if retry:
                    print(f"[social-publishing] outbox event {event_id or 'unknown'} exhausted retries")
                _remove_outbox_event(event_id)
            _EVENT_QUEUE.task_done()


def start_worker() -> None:
    """Restore durable running/closed events; old queued signals are intentionally discarded."""
    global _WORKER_STARTED
    with _LOCK:
        if _WORKER_STARTED:
            return
        rows = _read_outbox()
        keep = []
        for row in rows:
            if str(row.get("event_type") or "").lower() == "signal":
                continue
            keep.append(row)
            due_at = float(row.get("not_before") or 0)
            delay = max(0.0, due_at - datetime.now(timezone.utc).timestamp())
            _schedule_outbox_row(row, delay)
        if len(keep) != len(rows):
            _write_outbox(keep)
        worker = threading.Thread(target=_event_worker, name="social-publishing-worker", daemon=True)
        worker.start()
        _WORKER_STARTED = True


def _coin_base_symbol(payload: Dict[str, Any]) -> str:
    raw = str(payload.get("symbol") or "").upper().replace("/", "").replace(":USDT", "")
    if raw.endswith("USDT"): raw = raw[:-4]
    return "".join(ch for ch in raw if ch.isalnum())


def _release_coin_repost_lock(payload: Dict[str, Any]) -> None:
    """A closed trade resolves the social repost lock for that coin."""
    coin = _coin_base_symbol(payload)
    if not coin: return
    try:
        state = json.loads(db.get_meta("social_publishing_state_v1", "{}") or "{}")
        locks = state.get("_coin_open") if isinstance(state.get("_coin_open"), dict) else {}
        changed = False
        for key in list(locks):
            if key.endswith(":" + coin):
                locks.pop(key, None); changed = True
        if changed:
            state["_coin_open"] = locks
            db.set_meta("social_publishing_state_v1", json.dumps(state, separators=(",", ":")))
    except Exception:
        return

def enqueue_auto_event(event_type: str, payload: Dict[str, Any]) -> None:
    """Signals are transient; running/closed trade events survive restarts."""
    event_type = str(event_type or "").lower()
    if event_type not in ("signal", "closed", "running", "win"):
        return
    # A close notification may arrive before exchange fees/PnL have synced.
    # The worker releases the coin lock only after _closed_trade_pnl_ready passes.
    # Avoid waking/starting the worker for events that no enabled platform can post.
    try:
        settings = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
        platforms = settings.get("platforms") or {}
        setting_key = {"signal": "signals_enabled", "running": "running_enabled",
                       "closed": "results_enabled", "win": "win_enabled"}[event_type]
        if not any(bool((cfg or {}).get("enabled") and (cfg or {}).get(setting_key))
                   for cfg in platforms.values()):
            return
    except Exception:
        return
    start_worker()
    queued_payload = dict(payload or {})
    if event_type == "closed" and _closed_event_already_completed(queued_payload):
        return
    if event_type == "signal":
        queued_payload["_social_event_created_at"] = datetime.now(timezone.utc).isoformat()
        # Do not persist or retry a signal: a later scan will produce a fresh one.
        _EVENT_QUEUE.put((event_type, queued_payload))
        return

    event_id = uuid.uuid4().hex
    row = {"id": event_id, "event_type": event_type,
           "payload": queued_payload, "attempts": 0,
           "queued_at": datetime.now(timezone.utc).isoformat()}
    if event_type == "closed":
        try:
            settings = json.loads(db.get_meta("social_publishing_settings", "{}") or "{}")
            delay_minutes = max(0, min(60, int(settings.get("result_delay_minutes", 2))))
        except Exception:
            delay_minutes = 2
        row["not_before"] = datetime.now(timezone.utc).timestamp() + delay_minutes * 60
    elif event_type == "win":
        # Give the original signal post a moment to leave the publishing queue first.
        row["not_before"] = datetime.now(timezone.utc).timestamp() + 1.0

    identity = str(queued_payload.get("id") or "")
    with _LOCK:
        rows = _read_outbox()
        existing = next((item for item in rows
                         if item.get("event_type") == event_type
                         and identity and str((item.get("payload") or {}).get("id") or "") == identity), None)
        if existing:
            existing["payload"] = queued_payload
            _write_outbox(rows)
            return
        if len(rows) >= _OUTBOX_MAX_ITEMS:
            print("[social-publishing] durable outbox is full; event was not queued")
            return
        rows.append(row)
        _write_outbox(rows)
    delay = max(0.0, float(row.get("not_before") or 0) - datetime.now(timezone.utc).timestamp())
    _schedule_outbox_row(row, delay)

"""Low-overhead, read-only broadcast controls and token storage."""
from __future__ import annotations
import hashlib
import secrets
from scanner import db

_META_KEY = "daily_signal_broadcast_v1"


def _load():
    import json
    try:
        value = json.loads(db.get_meta(_META_KEY, "{}") or "{}")
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def get_settings():
    state = _load()
    return {"enabled": bool(state.get("enabled", False)),
            "token_configured": bool(state.get("token_hash")),
            "updated_at": state.get("updated_at")}


def set_enabled(enabled):
    state = _load()
    state["enabled"] = bool(enabled)
    from datetime import datetime, timezone
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    import json
    db.set_meta(_META_KEY, json.dumps(state, separators=(",", ":")))
    return get_settings()


def rotate_token():
    state = _load()
    token = secrets.token_urlsafe(32)
    state["token_hash"] = hashlib.sha256(token.encode("utf-8")).hexdigest()
    from datetime import datetime, timezone
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    import json
    db.set_meta(_META_KEY, json.dumps(state, separators=(",", ":")))
    return {"token": token, **get_settings()}


def token_valid(token):
    if not token:
        return False
    state = _load()
    if not state.get("enabled") or not state.get("token_hash"):
        return False
    candidate = hashlib.sha256(str(token).encode("utf-8")).hexdigest()
    return secrets.compare_digest(candidate, str(state["token_hash"]))

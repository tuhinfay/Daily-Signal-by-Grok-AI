"""Low-overhead, read-only broadcast controls and per-destination token profiles."""
from __future__ import annotations
import hashlib
import secrets
import uuid
from datetime import datetime, timezone
from scanner import db

_META_KEY = "daily_signal_broadcast_v1"


def _now():
    return datetime.now(timezone.utc).isoformat()


def _load():
    import json
    try:
        value = json.loads(db.get_meta(_META_KEY, "{}") or "{}")
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}


def _save(state):
    import json
    db.set_meta(_META_KEY, json.dumps(state, separators=(",", ":")))


def _profiles(state):
    profiles = state.get("profiles")
    if not isinstance(profiles, list):
        profiles = []
        legacy_hash = state.get("token_hash")
        if legacy_hash:
            profiles.append({"id": "default", "label": "Main Broadcast", "platform": "General",
                             "token_hash": legacy_hash, "content": "all", "rotation_seconds": 30,
                             "enabled": True, "created_at": state.get("updated_at")})
        state["profiles"] = profiles
    return profiles


def get_settings():
    state = _load()
    profiles = _profiles(state)
    return {"enabled": bool(state.get("enabled", False)),
            "token_configured": bool(profiles),
            "profiles": [{"id": p.get("id"), "label": p.get("label"), "platform": p.get("platform"),
                          "content": p.get("content", "all"), "rotation_seconds": int(p.get("rotation_seconds", 30)),
                          "enabled": bool(p.get("enabled", True))}
                         for p in profiles],
            "updated_at": state.get("updated_at")}


def set_enabled(enabled):
    state = _load()
    state["enabled"] = bool(enabled)
    state["updated_at"] = _now()
    _save(state)
    return get_settings()


def _new_token():
    return secrets.token_urlsafe(32)


def _hash(token):
    return hashlib.sha256(str(token).encode("utf-8")).hexdigest()


def create_profile(label="Broadcast", platform="General", content="all", rotation_seconds=30):
    state = _load()
    profiles = _profiles(state)
    allowed = {"all", "signals", "running", "closed", "signals_running", "running_closed"}
    content = str(content or "all").lower()
    if content not in allowed:
        content = "all"
    try:
        rotation_seconds = max(0, min(300, int(rotation_seconds)))
    except (TypeError, ValueError):
        rotation_seconds = 30
    token = _new_token()
    profile = {"id": uuid.uuid4().hex[:12], "label": str(label or "Broadcast")[:48],
               "platform": str(platform or "General")[:32], "token_hash": _hash(token),
               "content": content, "rotation_seconds": rotation_seconds, "enabled": True,
               "created_at": _now()}
    profiles.append(profile)
    state["profiles"] = profiles[-20:]
    state["updated_at"] = _now()
    _save(state)
    return {"token": token, "profile": {k: v for k, v in profile.items() if k != "token_hash"}}


def update_profile(profile_id, **changes):
    state = _load()
    for profile in _profiles(state):
        if profile.get("id") != profile_id:
            continue
        if "label" in changes:
            profile["label"] = str(changes["label"] or "Broadcast")[:48]
        if "platform" in changes:
            profile["platform"] = str(changes["platform"] or "General")[:32]
        if "content" in changes and changes["content"] in {"all", "signals", "running", "closed", "signals_running", "running_closed"}:
            profile["content"] = changes["content"]
        if "rotation_seconds" in changes:
            try:
                profile["rotation_seconds"] = max(0, min(300, int(changes["rotation_seconds"])))
            except (TypeError, ValueError):
                pass
        if "enabled" in changes:
            profile["enabled"] = bool(changes["enabled"])
        if changes.get("rotate"):
            token = _new_token()
            profile["token_hash"] = _hash(token)
            state["updated_at"] = _now()
            _save(state)
            return {"ok": True, "token": token, "profile": {k: v for k, v in profile.items() if k != "token_hash"}}
        state["updated_at"] = _now()
        _save(state)
        return {"ok": True, "profile": {k: v for k, v in profile.items() if k != "token_hash"}}
    return {"ok": False, "error": "Broadcast profile not found"}


def revoke_profile(profile_id):
    state = _load()
    profiles = [p for p in _profiles(state) if p.get("id") != profile_id]
    if len(profiles) == len(state.get("profiles", [])):
        return {"ok": False, "error": "Broadcast profile not found"}
    state["profiles"] = profiles
    state["updated_at"] = _now()
    _save(state)
    return {"ok": True}


def rotate_token():
    state = _load()
    profiles = _profiles(state)
    default = next((p for p in profiles if p.get("id") == "default"), None)
    if default is None:
        created = create_profile("Main Broadcast", "General", "all", 30)
        migrated = _load()
        migrated_profiles = _profiles(migrated)
        created_hash = _hash(created["token"])
        for profile in migrated_profiles:
            if secrets.compare_digest(str(profile.get("token_hash") or ""), created_hash):
                profile["id"] = "default"
                break
        migrated["profiles"] = migrated_profiles
        _save(migrated)
        created["profile"]["id"] = "default"
        return created
    token = _new_token()
    default["token_hash"] = _hash(token)
    state["updated_at"] = _now()
    _save(state)
    return {"token": token, **get_settings()}


def profile_for_token(token):
    if not token:
        return None
    state = _load()
    if not state.get("enabled"):
        return None
    candidate = _hash(token)
    for profile in _profiles(state):
        if profile.get("enabled", True) and secrets.compare_digest(candidate, str(profile.get("token_hash") or "")):
            return {k: v for k, v in profile.items() if k != "token_hash"}
    return None


def token_valid(token):
    return profile_for_token(token) is not None

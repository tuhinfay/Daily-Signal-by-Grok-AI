"""Optional, isolated signal-outcome tracker for the experimental Signal Analytics panel.

This module stores only analysis signals/outcomes in the existing meta store. It never
reads or writes paper/exchange trades, balances, or the existing Win Ratio.
"""
from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

from scanner import db

_META_KEY = "experimental_signal_analytics_v1"
_LOCK = threading.RLock()
_MAX_RECORDS = 5000
_DEDUPE_MINUTES = 90


def _now():
    return datetime.now(timezone.utc)


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _load():
    try:
        raw = json.loads(db.get_meta(_META_KEY, "{}") or "{}")
        if not isinstance(raw, dict):
            raw = {}
    except Exception:
        raw = {}
    raw.setdefault("enabled", True)
    raw.setdefault("records", [])
    return raw


def _save(state):
    state["records"] = (state.get("records") or [])[-_MAX_RECORDS:]
    db.set_meta(_META_KEY, json.dumps(state, separators=(",", ":"), ensure_ascii=True))


def set_enabled(enabled):
    with _LOCK:
        state = _load()
        state["enabled"] = bool(enabled)
        _save(state)
        return {"enabled": state["enabled"]}


def clear():
    with _LOCK:
        state = _load()
        state["records"] = []
        _save(state)
        return {"ok": True, "enabled": state.get("enabled", True)}


def _float(value):
    try:
        result = float(value)
        return result if result > 0 else None
    except (TypeError, ValueError):
        return None


def _same_setup(existing, candidate, now):
    created = _parse(existing.get("created_at"))
    if not created or (now - created) > timedelta(minutes=_DEDUPE_MINUTES):
        return False
    if existing.get("symbol") != candidate.get("symbol") or existing.get("side") != candidate.get("side"):
        return False
    # Repeated scan refreshes are not new signals. A new direction or a later
    # setup after the dedupe window gets its own record.
    return existing.get("style") == candidate.get("style")


def _hit(side, price, target, is_stop=False):
    if price is None or target is None:
        return False
    if is_stop:
        return price <= target if side == "LONG" else price >= target
    return price >= target if side == "LONG" else price <= target


def record_scan(signals, prices):
    """Register unique scan signals and update existing outcomes using scan prices."""
    with _LOCK:
        state = _load()
        if not state.get("enabled"):
            return
        records = state.get("records") or []
        now = _now()
        now_iso = now.isoformat()
        price_map = prices if isinstance(prices, dict) else {}

        for signal in (signals or []):
            symbol = str(signal.get("symbol") or "").upper().replace("/", "").replace("-", "")
            side = str(signal.get("side") or "").upper()
            entry = _float(signal.get("entry"))
            stop = _float(signal.get("stop_loss") or signal.get("sl"))
            tp1 = _float(signal.get("tp1"))
            tp2 = _float(signal.get("tp2"))
            tp3 = _float(signal.get("tp3"))
            if not symbol or side not in ("LONG", "SHORT") or not entry or not stop or not tp1:
                continue
            candidate = {
                "symbol": symbol, "side": side,
                "style": str((signal.get("styles") or [signal.get("style") or "day"])[0]).lower(),
            }
            if any(_same_setup(row, candidate, now) for row in reversed(records)):
                continue
            records.append({
                "id": uuid.uuid4().hex,
                "symbol": symbol, "side": side, "style": candidate["style"],
                "score": int(signal.get("score") or 0),
                "entry": entry, "sl": stop, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "created_at": now_iso, "updated_at": now_iso,
                "milestones": {"tp1": False, "tp2": False, "tp3": False, "sl": False},
                "final_status": "RUNNING",
            })

        for row in records:
            if row.get("final_status") != "RUNNING":
                continue
            price = _float(price_map.get(row.get("symbol")))
            if price is None:
                continue
            milestones = row.setdefault("milestones", {})
            side = row.get("side")
            for key in ("tp1", "tp2", "tp3"):
                target = _float(row.get(key))
                if target and not milestones.get(key) and _hit(side, price, target):
                    milestones[key] = True
                    row["updated_at"] = now_iso
            stop = _float(row.get("sl"))
            if stop and not milestones.get("sl") and _hit(side, price, stop, is_stop=True):
                milestones["sl"] = True
                row["updated_at"] = now_iso
                row["final_status"] = "SL_HIT"
            elif milestones.get("tp3") or milestones.get("tp2"):
                row["final_status"] = "FULL_PROFIT"
                row["updated_at"] = now_iso
            # TP1 remains a milestone, not a terminal outcome; the signal stays
            # under observation until TP2/TP3, SL, or expiry.

        # Bound retention and expire stale open signals without fabricating a win/loss.
        expiry = {"scalp": 24, "day": 72, "hybrid": 72, "swing": 168}
        for row in records:
            if row.get("final_status") == "RUNNING":
                created = _parse(row.get("created_at"))
                hours = expiry.get(row.get("style"), 72)
                if created and now - created > timedelta(hours=hours):
                    row["final_status"] = "EXPIRED"
                    row["updated_at"] = now_iso
        _save(state)


def summary(period="today"):
    with _LOCK:
        state = _load()
        now = _now()
        if period == "today":
            dhaka_now = now.astimezone(ZoneInfo("Asia/Dhaka"))
            cutoff = dhaka_now.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        else:
            windows = {"7d": timedelta(days=7), "30d": timedelta(days=30), "all": None}
            window = windows.get(period, windows["7d"])
            cutoff = now - window if window else None
        rows = []
        for row in state.get("records") or []:
            created = _parse(row.get("created_at"))
            if created and (cutoff is None or created >= cutoff):
                rows.append(row)
        milestones = [r.get("milestones") or {} for r in rows]
        total = len(rows)
        tp1 = sum(bool(m.get("tp1")) for m in milestones)
        tp2 = sum(bool(m.get("tp2")) for m in milestones)
        tp3 = sum(bool(m.get("tp3")) for m in milestones)
        full = sum(bool(m.get("tp2") or m.get("tp3")) for m in milestones)
        sl = sum(bool(m.get("sl")) for m in milestones)
        running = sum(r.get("final_status") == "RUNNING" for r in rows)
        expired = sum(r.get("final_status") == "EXPIRED" for r in rows)
        return {
            "enabled": bool(state.get("enabled", True)), "period": period,
            "total": total, "unique_coins": len({r.get("symbol") for r in rows}),
            "tp1_hit": tp1, "tp2_hit": tp2, "tp3_hit": tp3,
            "full_profit": full, "sl_hit": sl, "running": running, "expired": expired,
            "tp1_rate": round(tp1 * 100 / total, 1) if total else 0,
            "full_rate": round(full * 100 / total, 1) if total else 0,
            "sl_rate": round(sl * 100 / total, 1) if total else 0,
            "recent": list(reversed(rows[-30:])),
        }

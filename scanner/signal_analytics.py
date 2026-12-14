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


def record_scan(signals, prices, scan_id=None):
    """Register unique scan signals and update outcomes; scan_id makes UI fallback idempotent."""
    with _LOCK:
        state = _load()
        if not state.get("enabled"):
            return {"enabled": False, "received": 0, "added": 0, "duplicates": 0, "rejected": 0}

        scan_token = str(scan_id) if scan_id is not None else None
        if scan_token and state.get("last_scan_id") == scan_token:
            return state.get("last_scan_result") or {
                "enabled": True, "received": 0, "added": 0, "duplicates": 0, "rejected": 0
            }

        records = state.get("records")
        if not isinstance(records, list):
            records = []
            state["records"] = records
        now = _now()
        now_iso = now.isoformat()
        price_map = prices if isinstance(prices, dict) else {}
        signal_list = list(signals or [])
        received = len(signal_list)
        added = duplicates = rejected = 0
        changed = False

        for signal in signal_list:
            if not isinstance(signal, dict):
                rejected += 1
                continue
            symbol = str(signal.get("symbol") or signal.get("coin") or "").upper().replace("/", "").replace("-", "")
            side = str(signal.get("side") or signal.get("direction") or "").upper()
            entry = _float(signal.get("entry") or signal.get("entry_price"))
            stop = _float(signal.get("stop_loss")) or _float(signal.get("sl"))
            tp1 = _float(signal.get("tp1")) or _float(signal.get("take_profit_1"))
            tp2 = _float(signal.get("tp2")) or _float(signal.get("take_profit_2"))
            tp3 = _float(signal.get("tp3")) or _float(signal.get("take_profit_3"))
            if not symbol or side not in ("LONG", "SHORT") or not entry or not stop or not tp1:
                rejected += 1
                continue
            styles = signal.get("styles")
            if isinstance(styles, (list, tuple)) and styles:
                style = styles[0]
            else:
                style = signal.get("style") or signal.get("trade_style") or "day"
            candidate = {"symbol": symbol, "side": side, "style": str(style).lower()}
            if any(_same_setup(row, candidate, now) for row in reversed(records)):
                duplicates += 1
                continue
            try:
                score = int(float(signal.get("score") or 0))
            except (TypeError, ValueError):
                score = 0
            records.append({
                "id": uuid.uuid4().hex,
                "symbol": symbol, "side": side, "style": candidate["style"],
                "score": score,
                "entry": entry, "sl": stop, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "created_at": now_iso, "updated_at": now_iso,
                "entry_timeframe": str(signal.get("entry_timeframe") or signal.get("timeframe") or ""),
                "max_adverse_pct": 0.0, "max_favorable_pct": 0.0,
                "milestones": {"tp1": False, "tp2": False, "tp3": False, "sl": False},
                "final_status": "RUNNING",
            })
            added += 1
            changed = True

        for row in records:
            if row.get("final_status") != "RUNNING":
                continue
            price = _float(price_map.get(row.get("symbol")))
            if price is not None:
                milestones = row.setdefault("milestones", {})
                side = row.get("side")
                row_changed = False
                for key in ("tp1", "tp2", "tp3"):
                    target = _float(row.get(key))
                    if target and not milestones.get(key) and _hit(side, price, target):
                        milestones[key] = True
                        row_changed = True
                stop = _float(row.get("sl"))
                if stop and not milestones.get("sl") and _hit(side, price, stop, is_stop=True):
                    milestones["sl"] = True
                    row["final_status"] = "SL_HIT"
                    row_changed = True
                elif milestones.get("tp3") or milestones.get("tp2"):
                    if row.get("final_status") != "FULL_PROFIT":
                        row["final_status"] = "FULL_PROFIT"
                        row_changed = True
                entry = _float(row.get("entry"))
                if entry and price is not None:
                    favorable = (price - entry) / entry * 100 if side == "LONG" else (entry - price) / entry * 100
                    adverse = max(0.0, -favorable)
                    if adverse > float(row.get("max_adverse_pct") or 0):
                        row["max_adverse_pct"] = round(adverse, 4)
                        row_changed = True
                    if favorable > float(row.get("max_favorable_pct") or 0):
                        row["max_favorable_pct"] = round(favorable, 4)
                        row_changed = True
                if row_changed:
                    row["updated_at"] = now_iso
                    changed = True

        expiry = {"scalp": 24, "day": 72, "hybrid": 72, "swing": 168}
        for row in records:
            if row.get("final_status") == "RUNNING":
                created = _parse(row.get("created_at"))
                hours = expiry.get(row.get("style"), 72)
                if created and now - created > timedelta(hours=hours):
                    row["final_status"] = "EXPIRED"
                    row["updated_at"] = now_iso
                    changed = True

        result = {
            "enabled": True, "received": received, "added": added,
            "duplicates": duplicates, "rejected": rejected,
        }
        if scan_token:
            state["last_scan_id"] = scan_token
            state["last_scan_at"] = now_iso
            state["last_scan_result"] = result
            changed = True
        if changed:
            _save(state)
        return result

def summary(period="today", style="all", side="all", outcome="all", drawdown="all"):
    with _LOCK:
        state = _load()
        now = _now()
        yesterday_end = None
        if period == "today":
            dhaka_now = now.astimezone(ZoneInfo("Asia/Dhaka"))
            cutoff = dhaka_now.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        elif period == "yesterday":
            dhaka_now = now.astimezone(ZoneInfo("Asia/Dhaka"))
            today_start = dhaka_now.replace(hour=0, minute=0, second=0, microsecond=0)
            cutoff = (today_start - timedelta(days=1)).astimezone(timezone.utc)
            yesterday_end = today_start.astimezone(timezone.utc)
        else:
            windows = {"7d": timedelta(days=7), "30d": timedelta(days=30), "all": None}
            window = windows.get(period, windows["7d"])
            cutoff = now - window if window else None
        rows = []
        for row in state.get("records") or []:
            created = _parse(row.get("created_at"))
            if not created:
                continue
            if period == "yesterday":
                if not (cutoff <= created < yesterday_end):
                    continue
            elif cutoff is not None and created < cutoff:
                continue
            row_style = str(row.get("style") or "day").lower()
            row_side = str(row.get("side") or "").upper()
            milestones = row.get("milestones") or {}
            won = bool(milestones.get("tp1"))
            lost = bool(milestones.get("sl")) and not won
            status = str(row.get("final_status") or "RUNNING").upper()
            if style != "all" and row_style != style: continue
            if side != "all" and row_side != side: continue
            if outcome == "win" and not won: continue
            if outcome == "loss" and not lost: continue
            if outcome == "running" and status != "RUNNING": continue
            if outcome == "expired" and status != "EXPIRED": continue
            dd = float(row.get("max_adverse_pct") or 0)
            if drawdown == "zero" and dd > 0: continue
            if drawdown == "0-0.5" and not (0 < dd <= 0.5): continue
            if drawdown == "0.5-1" and not (0.5 < dd <= 1): continue
            if drawdown == "1-2" and not (1 < dd <= 2): continue
            if drawdown == "2-5" and not (2 < dd <= 5): continue
            if drawdown == "5+" and dd <= 5: continue
            item = dict(row)
            item["result"] = "WIN" if won else ("LOSS" if lost else status)
            rows.append(item)
        milestones = [r.get("milestones") or {} for r in rows]
        total = len(rows)
        tp1 = sum(bool(m.get("tp1")) for m in milestones)
        tp2 = sum(bool(m.get("tp2")) for m in milestones)
        tp3 = sum(bool(m.get("tp3")) for m in milestones)
        full = sum(bool(m.get("tp2") or m.get("tp3")) for m in milestones)
        sl = sum(bool(m.get("sl")) for m in milestones)
        wins = sum(r.get("result") == "WIN" for r in rows)
        losses = sum(r.get("result") == "LOSS" for r in rows)
        running = sum(r.get("final_status") == "RUNNING" for r in rows)
        expired = sum(r.get("final_status") == "EXPIRED" for r in rows)
        drawdowns = [float(r.get("max_adverse_pct") or 0) for r in rows]
        resolved = wins + losses
        return {
            "enabled": bool(state.get("enabled", True)), "period": period,
            "filters": {"style": style, "side": side, "outcome": outcome, "drawdown": drawdown},
            "total": total, "unique_coins": len({r.get("symbol") for r in rows}),
            "wins": wins, "losses": losses,
            "win_ratio": round(wins * 100 / resolved, 1) if resolved else 0,
            "resolved": resolved, "tp1_hit": tp1, "tp2_hit": tp2, "tp3_hit": tp3,
            "full_profit": full, "sl_hit": sl, "running": running, "expired": expired,
            "tp1_rate": round(tp1 * 100 / total, 1) if total else 0,
            "full_rate": round(full * 100 / total, 1) if total else 0,
            "sl_rate": round(sl * 100 / total, 1) if total else 0,
            "zero_drawdown": sum(dd == 0 for dd in drawdowns),
            "avg_drawdown": round(sum(drawdowns) / len(drawdowns), 3) if drawdowns else 0,
            "max_drawdown": round(max(drawdowns), 3) if drawdowns else 0,
            "recent": list(reversed(rows[-30:])),
            "last_scan": state.get("last_scan_result"), "last_scan_at": state.get("last_scan_at"),
        }

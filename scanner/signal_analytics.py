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


def _migrate_legacy_record(row):
    """Split legacy combined milestones into actual and no-SL shadow paths."""
    milestones = row.get("milestones") or {}
    times = row.get("milestone_times") or {}
    if "shadow_milestones" not in row:
        row["shadow_milestones"] = dict(milestones)
        row["shadow_milestone_times"] = dict(times)
        row["shadow_max_adverse_pct"] = float(row.get("max_adverse_pct") or 0)
        row["shadow_max_favorable_pct"] = float(row.get("max_favorable_pct") or 0)
    if times.get("sl"):
        sl_time = _parse(times.get("sl"))
        if sl_time:
            actual = dict(milestones)
            actual_times = dict(times)
            for key in ("tp1", "tp2", "tp3"):
                target_time = _parse(times.get(key))
                if target_time and target_time > sl_time:
                    actual[key] = False
                    actual_times.pop(key, None)
            if actual != milestones or actual_times != times:
                row["milestones"] = actual
                row["milestone_times"] = actual_times
    return row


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
        migrated = False
        if not state.get("milestones_migrated_v2"):
            for row in records:
                if isinstance(row, dict):
                    before = json.dumps(row, sort_keys=True)
                    _migrate_legacy_record(row)
                    migrated = migrated or before != json.dumps(row, sort_keys=True)
            state["milestones_migrated_v2"] = True
            migrated = True
        now = _now()
        now_iso = now.isoformat()
        price_map = prices if isinstance(prices, dict) else {}
        signal_list = list(signals or [])
        received = len(signal_list)
        added = duplicates = rejected = 0
        changed = migrated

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
                "score": score, "quality": str(signal.get("quality") or "").upper(),
                "entry": entry, "sl": stop, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "created_at": now_iso, "updated_at": now_iso,
                "entry_timeframe": str(signal.get("entry_timeframe") or signal.get("timeframe") or ""),
                "max_adverse_pct": 0.0, "max_favorable_pct": 0.0,
                "milestones": {"tp1": False, "tp2": False, "tp3": False, "sl": False},
                "milestone_times": {},
                "shadow_milestones": {"tp1": False, "tp2": False, "tp3": False, "sl": False},
                "shadow_milestone_times": {}, "shadow_max_adverse_pct": 0.0,
                "shadow_max_favorable_pct": 0.0, "tracking_complete": False,
                "final_status": "RUNNING",
            })
            added += 1
            changed = True

        for row in records:
            if row.get("tracking_complete"):
                continue
            price = _float(price_map.get(row.get("symbol")))
            if price is None:
                continue
            side = row.get("side")
            entry = _float(row.get("entry"))
            actual = row.setdefault("milestones", {})
            actual_times = row.setdefault("milestone_times", {})
            shadow = row.setdefault("shadow_milestones", {"tp1": False, "tp2": False, "tp3": False, "sl": False})
            shadow_times = row.setdefault("shadow_milestone_times", {})
            row_changed = False

            # Shadow path deliberately keeps observing after the real SL.
            for key in ("tp1", "tp2", "tp3"):
                target = _float(row.get(key))
                if target and not shadow.get(key) and _hit(side, price, target):
                    shadow[key] = True
                    shadow_times.setdefault(key, now_iso)
                    row_changed = True
            stop = _float(row.get("sl"))
            if stop and not shadow.get("sl") and _hit(side, price, stop, is_stop=True):
                shadow["sl"] = True
                shadow_times.setdefault("sl", now_iso)
                row_changed = True

            # Actual outcome is frozen at SL. Later target touches belong only
            # to the no-SL shadow simulation and must not inflate Basic stats.
            if not actual.get("sl"):
                for key in ("tp1", "tp2", "tp3"):
                    target = _float(row.get(key))
                    if target and not actual.get(key) and _hit(side, price, target):
                        actual[key] = True
                        actual_times.setdefault(key, now_iso)
                        row_changed = True
                if stop and not actual.get("sl") and _hit(side, price, stop, is_stop=True):
                    actual["sl"] = True
                    actual_times.setdefault("sl", now_iso)
                    target_times = [actual_times.get(k) for k in ("tp2", "tp3") if actual_times.get(k)]
                    row["final_status"] = "FULL_PROFIT" if target_times else "SL_HIT"
                    row_changed = True
                elif actual.get("tp2") or actual.get("tp3"):
                    row["final_status"] = "FULL_PROFIT"

                if entry:
                    favorable = (price - entry) / entry * 100 if side == "LONG" else (entry - price) / entry * 100
                    adverse = max(0.0, -favorable)
                    if adverse > float(row.get("max_adverse_pct") or 0):
                        row["max_adverse_pct"] = round(adverse, 4)
                        row_changed = True
                    if favorable > float(row.get("max_favorable_pct") or 0):
                        row["max_favorable_pct"] = round(favorable, 4)
                        row_changed = True

            if entry:
                shadow_favorable = (price - entry) / entry * 100 if side == "LONG" else (entry - price) / entry * 100
                shadow_adverse = max(0.0, -shadow_favorable)
                if shadow_adverse > float(row.get("shadow_max_adverse_pct") or 0):
                    row["shadow_max_adverse_pct"] = round(shadow_adverse, 4)
                    row_changed = True
                if shadow_favorable > float(row.get("shadow_max_favorable_pct") or 0):
                    row["shadow_max_favorable_pct"] = round(shadow_favorable, 4)
                    row_changed = True
            if row_changed:
                row["updated_at"] = now_iso
                changed = True

        expiry = {"scalp": 24, "day": 72, "hybrid": 72, "swing": 168}
        for row in records:
            if not row.get("tracking_complete"):
                created = _parse(row.get("created_at"))
                hours = expiry.get(row.get("style"), 72)
                if created and now - created > timedelta(hours=hours):
                    row["tracking_complete"] = True
                    if row.get("final_status") == "RUNNING":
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

def _minutes_between(start, end):
    a, b = _parse(start), _parse(end)
    if not a or not b: return None
    return max(0.0, (b-a).total_seconds()/60.0)


def summary(period="today", style="all", side="all", outcome="all", drawdown="all",
            symbol="all", timeframe="all", min_score=None, max_score=None, amount=1.0, quality="all", milestone="all"):
    with _LOCK:
        state=_load(); now=_now(); yesterday_end=None
        migrated = False
        if not state.get("milestones_migrated_v2"):
            for row in state.get("records") or []:
                if isinstance(row, dict):
                    before = json.dumps(row, sort_keys=True)
                    _migrate_legacy_record(row)
                    migrated = migrated or before != json.dumps(row, sort_keys=True)
            state["milestones_migrated_v2"] = True
            migrated = True
        if migrated:
            _save(state)
        if period=="today":
            dhaka=now.astimezone(ZoneInfo("Asia/Dhaka"))
            cutoff=dhaka.replace(hour=0,minute=0,second=0,microsecond=0).astimezone(timezone.utc)
        elif period=="yesterday":
            dhaka=now.astimezone(ZoneInfo("Asia/Dhaka"))
            today=dhaka.replace(hour=0,minute=0,second=0,microsecond=0)
            cutoff=(today-timedelta(days=1)).astimezone(timezone.utc); yesterday_end=today.astimezone(timezone.utc)
        else:
            window={"7d":timedelta(days=7),"30d":timedelta(days=30),"90d":timedelta(days=90),"all":None}.get(period,timedelta(days=7))
            cutoff=now-window if window else None
        symbol_filter=str(symbol or "all").upper().replace("/","").replace("-","")
        tf_filter=str(timeframe or "all").lower()
        try: amount=min(1000000.0,max(0.01,float(amount)))
        except (TypeError,ValueError): amount=1.0
        try: min_score=int(min_score) if min_score not in (None,"") else None
        except (TypeError,ValueError): min_score=None
        try: max_score=int(max_score) if max_score not in (None,"") else None
        except (TypeError,ValueError): max_score=None
        rows=[]
        for row in state.get("records") or []:
            created=_parse(row.get("created_at"))
            if not created: continue
            if period=="yesterday":
                if not (cutoff<=created<yesterday_end): continue
            elif cutoff is not None and created<cutoff: continue
            rs=str(row.get("style") or "day").lower(); sd=str(row.get("side") or "").upper()
            sym=str(row.get("symbol") or "").upper(); tf=str(row.get("entry_timeframe") or "").lower()
            score=int(row.get("score") or 0); times=row.get("milestone_times") or {}
            sl_at=times.get("sl")
            milestones=row.get("milestones") or {}
            tp_hits=[times.get(key) for key in ("tp1","tp2","tp3") if times.get(key)]
            first_tp=min((_parse(value) for value in tp_hits if _parse(value)), default=None)
            sl_dt=_parse(sl_at) if sl_at else None
            if first_tp or sl_dt:
                # Any actual TP reached before (or on the same observed scan as) SL is a win.
                won=bool(first_tp and (not sl_dt or first_tp<=sl_dt))
                lost=bool(sl_dt and (not first_tp or sl_dt<first_tp))
            else:
                won=any(bool(milestones.get(key)) for key in ("tp1","tp2","tp3"))
                lost=bool(milestones.get("sl")) and not won
            status=str(row.get("final_status") or "RUNNING").upper()
            if style!="all" and rs!=style: continue
            if side!="all" and sd!=side: continue
            if symbol_filter!="ALL" and symbol_filter not in sym: continue
            if tf_filter!="all" and tf!=tf_filter: continue
            if min_score is not None and score<min_score: continue
            if max_score is not None and score>max_score: continue
            quality_filter = str(quality or "all").upper()
            if quality_filter != "ALL" and str(row.get("quality") or "UNKNOWN").upper() != quality_filter: continue
            milestone_filter = str(milestone or "all").lower()
            if milestone_filter != "all":
                hit_map = row.get("milestones") or {}
                hit_times = row.get("milestone_times") or {}
                if milestone_filter == "full":
                    if not (hit_map.get("tp2") or hit_map.get("tp3")): continue
                elif milestone_filter == "tp1_sl":
                    tp1_at, sl_at = _parse(hit_times.get("tp1")), _parse(hit_times.get("sl"))
                    if not (hit_map.get("tp1") and hit_map.get("sl") and tp1_at and sl_at and tp1_at < sl_at): continue
                elif milestone_filter in {"tp1", "tp2", "tp3", "sl"} and not hit_map.get(milestone_filter): continue
            if outcome=="win" and not won: continue
            if outcome=="loss" and not lost: continue
            if outcome=="running" and status!="RUNNING": continue
            if outcome=="expired" and status!="EXPIRED": continue
            dd=float(row.get("max_adverse_pct") or 0)
            if drawdown=="zero" and dd>0: continue
            if drawdown=="0-0.5" and not (0<dd<=0.5): continue
            if drawdown=="0.5-1" and not (0.5<dd<=1): continue
            if drawdown=="1-2" and not (1<dd<=2): continue
            if drawdown=="2-5" and not (2<dd<=5): continue
            if drawdown=="5+" and dd<=5: continue
            item=dict(row); item["result"]="WIN" if won else ("LOSS" if lost else status); rows.append(item)
        ms=[r.get("milestones") or {} for r in rows]; total=len(rows)
        tp1=sum(bool(m.get("tp1")) for m in ms); tp2=sum(bool(m.get("tp2")) for m in ms)
        tp3=sum(bool(m.get("tp3")) for m in ms); full=sum(bool(m.get("tp2") or m.get("tp3")) for m in ms)
        sl=sum(bool(m.get("sl")) for m in ms); wins=sum(r["result"]=="WIN" for r in rows)
        losses=sum(r["result"]=="LOSS" for r in rows); running=sum(r.get("final_status")=="RUNNING" for r in rows)
        # Count shadow-path targets reached strictly after an actual SL.
        # These are post-stop hypothetical recoveries, not actual-path wins.
        sl_then_tp = 0
        for row in rows:
            actual_times = row.get("milestone_times") or {}
            shadow_times = row.get("shadow_milestone_times") or {}
            sl_at = _parse(actual_times.get("sl") or shadow_times.get("sl"))
            if sl_at and any((tp_at := _parse(shadow_times.get(key))) and tp_at > sl_at
                             for key in ("tp1", "tp2", "tp3")):
                sl_then_tp += 1
        expired=sum(r.get("final_status")=="EXPIRED" for r in rows)
        tp1_then_sl=sum(bool((r.get("milestones") or {}).get("tp1")) and bool((r.get("milestones") or {}).get("sl"))
                        and bool((r.get("milestone_times") or {}).get("tp1"))
                        and bool((r.get("milestone_times") or {}).get("sl"))
                        and _parse((r.get("milestone_times") or {}).get("tp1")) < _parse((r.get("milestone_times") or {}).get("sl"))
                        for r in rows)
        dd_values=[float(r.get("max_adverse_pct") or 0) for r in rows]; resolved=wins+losses
        roi={}
        for target_key in ("tp1","tp2","tp3"):
            pnl=0.0; count=target_wins=0
            for row in rows:
                times=row.get("milestone_times") or {}; ta,sa=times.get(target_key),times.get("sl")
                entry,target,stop=_float(row.get("entry")),_float(row.get(target_key)),_float(row.get("sl"))
                if not entry: continue
                if ta and (not sa or ta<=sa) and target:
                    pct=((target-entry)/entry*100)*(1 if row.get("side")=="LONG" else -1)
                    pnl+=amount*pct/100; count+=1; target_wins+=1
                elif sa and (not ta or sa<ta) and stop:
                    pct=((stop-entry)/entry*100)*(1 if row.get("side")=="LONG" else -1)
                    pnl+=amount*pct/100; count+=1
            roi[target_key]={"signals":count,"wins":target_wins,"pnl_usdt":round(pnl,6),
                "roi_pct":round(pnl/(amount*count)*100,4) if count else 0,"notional_usdt":round(amount*count,4)}
        # SL-only hypothetical exit is shown separately from the TP target scenarios.
        sl_pnl = 0.0
        sl_count = 0
        for row in rows:
            times = row.get("milestone_times") or {}
            if not times.get("sl"):
                continue
            entry, stop = _float(row.get("entry")), _float(row.get("sl"))
            if not entry or not stop:
                continue
            pct = ((stop-entry)/entry*100) * (1 if row.get("side") == "LONG" else -1)
            sl_pnl += amount * pct / 100
            sl_count += 1
        roi["sl"] = {"signals": sl_count, "wins": 0, "pnl_usdt": round(sl_pnl, 6),
                     "roi_pct": round(sl_pnl/(amount*sl_count)*100, 4) if sl_count else 0,
                     "notional_usdt": round(amount*sl_count, 4)}

        # Net PNL / expected value retain the conservative TP1-or-SL scenario.
        # Average R instead uses the highest actual TP milestone observed before SL.
        resolved_pnls = []
        r_values = []
        side_stats = {"LONG": {"signals": 0, "wins": 0, "losses": 0},
                      "SHORT": {"signals": 0, "wins": 0, "losses": 0}}
        streak = 0
        max_win_streak = max_loss_streak = 0
        best_streak = worst_streak = 0

        def observed_r(row):
            entry, stop = _float(row.get("entry")), _float(row.get("sl"))
            if not entry or not stop:
                return None
            risk_pct = abs(entry-stop)/entry*100
            if not risk_pct:
                return None
            if row.get("result") == "LOSS":
                return -1.0
            hit_map = row.get("milestones") or {}
            hit_times = row.get("milestone_times") or {}
            sl_at = _parse(hit_times.get("sl"))
            reached = []
            for key in ("tp1", "tp2", "tp3"):
                if not hit_map.get(key):
                    continue
                tp_at = _parse(hit_times.get(key))
                # Legacy rows without event timestamps retain their milestone flag;
                # timestamped rows must have reached TP no later than the SL.
                if sl_at and tp_at and tp_at > sl_at:
                    continue
                if sl_at and not tp_at:
                    continue
                reached.append(key)
            target_key = reached[-1] if reached else ("tp1" if row.get("result") == "WIN" else None)
            target = _float(row.get(target_key)) if target_key else None
            if not target:
                return None
            reward_pct = abs(target-entry)/entry*100
            return reward_pct/risk_pct

        ordered_resolved = sorted(rows, key=lambda r: _parse(r.get("created_at")) or now)
        for row in ordered_resolved:
            result = row.get("result")
            if result not in ("WIN", "LOSS"):
                continue
            entry, stop, target = _float(row.get("entry")), _float(row.get("sl")), _float(row.get("tp1"))
            if not entry or not stop:
                continue
            risk_pct = abs(entry-stop)/entry*100
            if result == "WIN" and target:
                reward_pct = abs(target-entry)/entry*100
                pnl = amount * reward_pct / 100
            else:
                pnl = -amount * risk_pct / 100
            r_value = observed_r(row)
            if r_value is not None:
                r_values.append(r_value)
            if result == "WIN":
                streak = streak + 1 if streak >= 0 else 1
                max_win_streak = max(max_win_streak, streak)
            else:
                streak = streak - 1 if streak <= 0 else -1
                max_loss_streak = max(max_loss_streak, abs(streak))
            resolved_pnls.append(pnl)
            side_key = row.get("side") if row.get("side") in side_stats else None
            if side_key:
                side_stats[side_key]["signals"] += 1
                side_stats[side_key]["wins" if result == "WIN" else "losses"] += 1
        gross_profit = sum(x for x in resolved_pnls if x > 0)
        gross_loss = abs(sum(x for x in resolved_pnls if x < 0))
        net_pnl = sum(resolved_pnls)
        expected_value = net_pnl/len(resolved_pnls) if resolved_pnls else 0
        entry_hours = {}
        for row in rows:
            created = _parse(row.get("created_at"))
            if not created:
                continue
            hour = created.astimezone(ZoneInfo("Asia/Dhaka")).hour
            bucket = entry_hours.setdefault(hour, {"signals": 0, "wins": 0, "losses": 0, "r_values": []})
            bucket["signals"] += 1
            if row.get("result") == "WIN":
                bucket["wins"] += 1
            elif row.get("result") == "LOSS":
                bucket["losses"] += 1
            r_value = observed_r(row)
            if r_value is not None:
                bucket["r_values"].append(r_value)
        top_entry_hours = []
        eligible_hours = [(h, v) for h, v in entry_hours.items() if v["wins"] + v["losses"] >= 2]
        eligible_hours.sort(key=lambda x: (
            x[1]["wins"]/(x[1]["wins"]+x[1]["losses"]),
            sum(x[1]["r_values"])/len(x[1]["r_values"]) if x[1]["r_values"] else -999,
            x[1]["wins"]+x[1]["losses"],
        ), reverse=True)
        for hour, bucket in eligible_hours[:4]:
            resolved_hour = bucket["wins"] + bucket["losses"]
            top_entry_hours.append({
                "hour": hour, "signals": bucket["signals"], "resolved": resolved_hour,
                "wins": bucket["wins"], "losses": bucket["losses"],
                "win_rate": round(bucket["wins"]*100/resolved_hour, 1),
                "average_r": round(sum(bucket["r_values"])/len(bucket["r_values"]), 3) if bucket["r_values"] else None,
            })
        best_hour = top_entry_hours[0]["hour"] if top_entry_hours else None

        # No-SL shadow path continues observing price after SL; snapshots may miss intrainterval extremes.
        actual_no_sl=[r for r in rows if not (r.get("milestones") or {}).get("sl")]
        no_sl_mfe=[float(r.get("shadow_max_favorable_pct") or 0) for r in rows]
        no_sl_dd=[float(r.get("shadow_max_adverse_pct") or 0) for r in rows]
        no_sl_tp1=sum(bool((r.get("shadow_milestones") or {}).get("tp1")) for r in rows)
        no_sl_tp2=sum(bool((r.get("shadow_milestones") or {}).get("tp2")) for r in rows)
        no_sl_tp3=sum(bool((r.get("shadow_milestones") or {}).get("tp3")) for r in rows)
        ordered=sorted(rows,key=lambda r:_parse(r.get("created_at")) or now)
        gaps=[_minutes_between(ordered[i-1].get("created_at"),ordered[i].get("created_at")) for i in range(1,len(ordered))]
        gaps=[x for x in gaps if x is not None]
        hit_times={k:[] for k in ("tp1","tp2","tp3","sl")}
        for row in rows:
            times=row.get("milestone_times") or {}
            for key in hit_times:
                mins=_minutes_between(row.get("created_at"),times.get(key))
                if mins is not None: hit_times[key].append(mins)
        avg_times={k:round(sum(v)/len(v),1) if v else None for k,v in hit_times.items()}
        return {
            "enabled":bool(state.get("enabled",True)),"period":period,
            "filters":{"style":style,"side":side,"outcome":outcome,"drawdown":drawdown,"symbol":symbol_filter,
                "timeframe":tf_filter,"min_score":min_score,"max_score":max_score,"amount":amount,
                "quality":str(quality or "all").upper(),"milestone":str(milestone or "all").lower()},
            "total":total,"unique_coins":len({r.get("symbol") for r in rows}),"wins":wins,"losses":losses,
            "win_ratio":round(wins*100/resolved,1) if resolved else 0,"resolved":resolved,
            "tp1_hit":tp1,"tp2_hit":tp2,"tp3_hit":tp3,"full_profit":full,"sl_hit":sl,
            "tp1_then_sl":tp1_then_sl,"sl_then_tp":sl_then_tp,"running":running,"expired":expired,
            "tp1_rate":round(tp1*100/total,1) if total else 0,"full_rate":round(full*100/total,1) if total else 0,
            "sl_rate":round(sl*100/total,1) if total else 0,
            "zero_drawdown":sum(x==0 for x in dd_values),
            "avg_drawdown":round(sum(dd_values)/len(dd_values),3) if dd_values else 0,
            "max_drawdown":round(max(dd_values),3) if dd_values else 0,"roi_per_target":roi,
            "performance":{"net_pnl_usdt":round(net_pnl,6),"gross_profit_usdt":round(gross_profit,6),
                "gross_loss_usdt":round(gross_loss,6),"profit_factor":round(gross_profit/gross_loss,3) if gross_loss else (None if gross_profit==0 else "∞"),
                "expected_value_usdt":round(expected_value,6),"average_pnl_usdt":round(expected_value,6),
                "average_r":round(sum(r_values)/len(r_values),3) if r_values else 0,
                "max_win_streak":max_win_streak,"max_loss_streak":max_loss_streak,
                "best_entry_hour_dhaka":best_hour,"top_entry_hours_dhaka":top_entry_hours,"entry_hour_sample_count":sum(v["signals"] for v in entry_hours.values()),
                "long":side_stats["LONG"],"short":side_stats["SHORT"]},
            "signal_gap":{"average_minutes":round(sum(gaps)/len(gaps),1) if gaps else None,
                "minimum_minutes":round(min(gaps),1) if gaps else None,"maximum_minutes":round(max(gaps),1) if gaps else None,
                "interval_count":len(gaps)},"hit_time_minutes":avg_times,
            "no_sl":{"signals":total,"tp1_wins":no_sl_tp1,"tp2_hits":no_sl_tp2,"tp3_hits":no_sl_tp3,
                "win_rate":round(no_sl_tp1*100/total,1) if total else 0,
                "average_drawdown":round(sum(no_sl_dd)/len(no_sl_dd),3) if no_sl_dd else 0,
                "maximum_drawdown":round(max(no_sl_dd),3) if no_sl_dd else 0,
                "average_favorable_move":round(sum(no_sl_mfe)/len(no_sl_mfe),3) if no_sl_mfe else 0,
                "maximum_favorable_move":round(max(no_sl_mfe),3) if no_sl_mfe else 0,"without_sl_hit":len(actual_no_sl)},
            "recent":list(reversed(rows[-30:])),"last_scan":state.get("last_scan_result"),"last_scan_at":state.get("last_scan_at"),
        }


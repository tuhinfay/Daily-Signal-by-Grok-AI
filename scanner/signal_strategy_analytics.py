"""Persistent shadow strategy analytics for primary/hedge signal evaluation.

Independent from paper trades and exchange execution. Stores one row per accepted or
rejected qualifying setup in a dedicated database table; no bounded JSON history.
"""
from __future__ import annotations

import hashlib
import json
import uuid
import time
import threading
from datetime import datetime, timezone, timedelta

from scanner import db

_TABLE = "signal_strategy_records"
_SUMMARY_CACHE = {}
_SUMMARY_CACHE_LOCK = threading.RLock()
_SUMMARY_CACHE_TTL = 30.0

def _invalidate_summary_cache():
    with _SUMMARY_CACHE_LOCK:
        _SUMMARY_CACHE.clear()



def _now():
    return datetime.now(timezone.utc)


def _iso(value):
    return value.isoformat()


def _price(value):
    try:
        result = float(value)
        return result if result > 0 else None
    except (TypeError, ValueError):
        return None


def _ensure():
    backend = db._detect_backend()
    with db._lock:
        if backend == "postgres":
            with db._pg_conn() as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS signal_strategy_records (
                        id TEXT PRIMARY KEY, symbol TEXT NOT NULL, role TEXT NOT NULL,
                        side TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
                        fingerprint TEXT NOT NULL, data JSONB NOT NULL
                    )
                """)
                conn.execute("CREATE INDEX IF NOT EXISTS idx_signal_strategy_active ON signal_strategy_records(symbol, status)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_signal_strategy_created ON signal_strategy_records(created_at)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_signal_strategy_fingerprint ON signal_strategy_records(fingerprint, created_at)")
                conn.commit()
        else:
            con = db._sqlite_conn()
            con.executescript("""
                CREATE TABLE IF NOT EXISTS signal_strategy_records (
                    id TEXT PRIMARY KEY, symbol TEXT NOT NULL, role TEXT NOT NULL,
                    side TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
                    fingerprint TEXT NOT NULL, data TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_signal_strategy_active ON signal_strategy_records(symbol, status);
                CREATE INDEX IF NOT EXISTS idx_signal_strategy_created ON signal_strategy_records(created_at);
                CREATE INDEX IF NOT EXISTS idx_signal_strategy_fingerprint ON signal_strategy_records(fingerprint, created_at);
            """)
            con.commit()
            con.close()


def _decode(row):
    if not row:
        return None
    data = row["data"]
    if isinstance(data, str):
        data = json.loads(data)
    return data


def _query(sql, params=()):
    backend = db._detect_backend()
    with db._lock:
        if backend == "postgres":
            with db._pg_conn() as conn:
                rows = conn.execute(sql.replace("?", "%s"), params).fetchall()
                return [_decode(r) for r in rows]
        con = db._sqlite_conn()
        rows = con.execute(sql, params).fetchall()
        con.close()
        return [_decode(r) for r in rows]


def _write(row):
    _invalidate_summary_cache()
    backend = db._detect_backend()
    payload = json.dumps(row, separators=(",", ":"))
    with db._lock:
        if backend == "postgres":
            with db._pg_conn() as conn:
                conn.execute("""
                    INSERT INTO signal_strategy_records
                    (id,symbol,role,side,status,created_at,fingerprint,data)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,data=EXCLUDED.data
                """, (row["id"],row["symbol"],row["role"],row["side"],row["status"],row["created_at"],row["fingerprint"],payload))
                conn.commit()
        else:
            con = db._sqlite_conn()
            con.execute("""
                INSERT INTO signal_strategy_records
                (id,symbol,role,side,status,created_at,fingerprint,data)
                VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET status=excluded.status,data=excluded.data
            """, (row["id"],row["symbol"],row["role"],row["side"],row["status"],row["created_at"],row["fingerprint"],payload))
            con.commit()
            con.close()


def _write_many(rows):
    """Insert a scan's new shadow records in one DB transaction."""
    rows = [row for row in rows if isinstance(row, dict)]
    if not rows:
        return
    _invalidate_summary_cache()
    backend = db._detect_backend()
    values = [(row["id"], row["symbol"], row["role"], row["side"], row["status"],
               row["created_at"], row["fingerprint"],
               json.dumps(row, separators=(",", ":"))) for row in rows]
    with db._lock:
        if backend == "postgres":
            with db._pg_conn() as conn:
                with conn.cursor() as cur:
                    cur.executemany("""
                        INSERT INTO signal_strategy_records
                        (id,symbol,role,side,status,created_at,fingerprint,data)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                        ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,data=EXCLUDED.data
                    """, values)
                conn.commit()
        else:
            con = db._sqlite_conn()
            con.executemany("""
                INSERT INTO signal_strategy_records
                (id,symbol,role,side,status,created_at,fingerprint,data)
                VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET status=excluded.status,data=excluded.data
            """, values)
            con.commit()
            con.close()


def _fingerprint(symbol, side, style, entry, stop, tp1):
    raw = "|".join((symbol,side,style,f"{entry:.8f}",f"{stop:.8f}",f"{tp1:.8f}"))
    return hashlib.sha256(raw.encode()).hexdigest()


def _hit(side, price, target, stop=False):
    if not price or not target:
        return False
    if stop:
        return price <= target if side == "LONG" else price >= target
    return price >= target if side == "LONG" else price <= target


def _pnl(row, exit_price):
    entry = float(row["entry"])
    move = ((exit_price-entry)/entry)*100
    if row["side"] == "SHORT":
        move = -move
    return round(move / 100.0, 8)  # $1 USDT notional per accepted signal


def _resolve(row, price, now):
    """Resolve TP1/SL and independently record later TP milestones."""
    status = row.get("status")
    if status not in ("RUNNING", "TP1") or row.get("monitoring_complete"):
        return False
    milestones = row.get("milestones") if isinstance(row.get("milestones"), dict) else {}
    changed = False
    stop = _price(row.get("sl"))
    if status == "RUNNING":
        tp1 = _price(row.get("tp1"))
        if _hit(row["side"], price, tp1):
            row.update(status="TP1", resolved_at=now, exit_price=tp1, pnl_usdt=_pnl(row, tp1))
            milestones["tp1"] = True
            changed = True
        elif _hit(row["side"], price, stop, stop=True):
            row.update(status="SL", resolved_at=now, exit_price=stop, pnl_usdt=_pnl(row, stop),
                       monitoring_complete=True, milestones=milestones)
            _write(row)
            return True
        else:
            return False
    if row.get("status") == "TP1":
        for key in ("tp2", "tp3"):
            target = _price(row.get(key))
            if target and not milestones.get(key) and _hit(row["side"], price, target):
                milestones[key] = True
                changed = True
        tp2, tp3 = _price(row.get("tp2")), _price(row.get("tp3"))
        if _hit(row["side"], price, stop, stop=True) or ((not tp2 or milestones.get("tp2")) and (not tp3 or milestones.get("tp3"))):
            row["monitoring_complete"] = True
            changed = True
    row["milestones"] = milestones
    if changed:
        _write(row)
    return changed


def record_scan(signals, prices, scan_id=None):
    """Update active shadow positions, then classify unique setups with bounded queries."""
    _ensure()
    now_dt = _now()
    now = _iso(now_dt)
    price_map = prices if isinstance(prices, dict) else {}

    # One active-row read per scan; do not query the same symbol for every signal.
    active = [row for row in _query("SELECT data FROM signal_strategy_records WHERE status IN ('RUNNING','TP1')") if row.get("status") == "RUNNING" or (row.get("status") == "TP1" and isinstance(row.get("milestones"), dict) and not row.get("monitoring_complete"))]
    by_symbol = {}
    for row in active:
        by_symbol.setdefault(row["symbol"], []).append(row)
    for symbol, rows in by_symbol.items():
        price = _price(price_map.get(symbol))
        if price is not None:
            for row in rows:
                _resolve(row, price, now)
    # Drop rows resolved by this scan before matching newly received setups.
    by_symbol = {
        symbol: [row for row in rows if row.get("status") == "RUNNING" or (row.get("status") == "TP1" and not row.get("monitoring_complete"))]
        for symbol, rows in by_symbol.items()
    }

    # Fetch recent fingerprints once, rather than one SELECT for every candidate.
    recent_rows = _query(
        "SELECT data FROM signal_strategy_records WHERE created_at>=?",
        (_iso(now_dt - timedelta(minutes=90)),)
    )
    recent_fingerprints = {str(row.get("fingerprint") or "") for row in recent_rows}
    received = added = hedges = rejected = duplicates = invalid = 0
    new_rows = []
    immediate_rows = []

    for signal in signals or []:
        received += 1
        if not isinstance(signal, dict):
            invalid += 1
            continue
        symbol = str(signal.get("symbol") or signal.get("coin") or "").upper().replace("/", "").replace("-", "")
        side = str(signal.get("side") or signal.get("direction") or "").upper()
        entry = _price(signal.get("entry") or signal.get("entry_price"))
        stop = _price(signal.get("stop_loss") or signal.get("sl"))
        tp1 = _price(signal.get("tp1") or signal.get("take_profit_1"))
        if not symbol or side not in ("LONG", "SHORT") or not entry or not stop or not tp1:
            invalid += 1
            continue
        styles = signal.get("styles")
        style = str((styles[0] if isinstance(styles, (list, tuple)) and styles else signal.get("style") or signal.get("trade_style") or "day")).lower()
        fp = _fingerprint(symbol, side, style, entry, stop, tp1)
        if fp in recent_fingerprints:
            duplicates += 1
            continue
        recent_fingerprints.add(fp)

        current = by_symbol.setdefault(symbol, [])
        primary = next((row for row in current if row.get("role") == "PRIMARY"), None)
        hedge = next((row for row in current if row.get("role") == "HEDGE"), None)
        if primary is None:
            role, status = "PRIMARY", "RUNNING"
            added += 1
        elif side == primary["side"]:
            role, status = "REJECTED", "REJECTED"
            rejected += 1
        elif hedge is None:
            role, status = "HEDGE", "RUNNING"
            hedges += 1
        else:
            role, status = "REJECTED", "REJECTED"
            rejected += 1
        row = {
            "id": uuid.uuid4().hex, "symbol": symbol, "role": role, "side": side, "style": style,
            "status": status, "created_at": now, "fingerprint": fp, "entry": entry, "sl": stop,
            "tp1": tp1, "tp2": _price(signal.get("tp2")), "tp3": _price(signal.get("tp3")),
            "score": signal.get("score"), "quality": str(signal.get("quality") or "").upper(),
            "grade": str(signal.get("grade") or signal.get("quality") or "").upper(),
            "entry_timeframe": str(signal.get("entry_timeframe") or signal.get("timeframe") or ""),
            "resolved_at": None, "exit_price": None, "pnl_usdt": 0.0,
            "milestones": {"tp1": False, "tp2": False, "tp3": False}, "monitoring_complete": False,
            "notional_usdt": 1.0, "scan_id": str(scan_id) if scan_id is not None else None,
        }
        new_rows.append(row)
        if status == "RUNNING":
            current.append(row)
        current_price = _price(price_map.get(symbol))
        if status == "RUNNING" and current_price is not None:
            if _hit(side, current_price, tp1) or _hit(side, current_price, stop, stop=True):
                immediate_rows.append((row, current_price))
                current.remove(row)

    # Batch insert new records; resolve immediately-triggered rows after insertion.
    _write_many(new_rows)
    for row, current_price in immediate_rows:
        _resolve(row, current_price, now)
    return {"received": received, "added": added, "hedges": hedges,
            "rejected": rejected, "duplicates": duplicates, "invalid": invalid,
            "active": sum(len(rows) for rows in by_symbol.values())}

def summary(filters=None):
    """Return Primary/Hedge statistics for the requested Signal Analytics filters.

    Supported filters: period (all/1d/7d/30d/90d), style, timeframe,
    coin, outcome (all/running/tp1/tp2/tp3/sl/rejected), role (all/primary/hedge).
    Older rows remain queryable; fields not recorded historically are treated as
    unknown and therefore excluded only when that specific filter is requested.
    """
    _ensure()
    filters = filters if isinstance(filters, dict) else {}
    period = str(filters.get("period") or "all").lower()
    style = str(filters.get("style") or "all").lower()
    timeframe = str(filters.get("timeframe") or "all").lower()
    coin = str(filters.get("coin") or filters.get("symbol") or "all").upper().replace("/", "").replace("-", "")
    outcome = str(filters.get("outcome") or "all").lower()
    role_filter = str(filters.get("role") or "all").lower()
    min_score = filters.get("min_score")
    max_score = filters.get("max_score")
    grade = str(filters.get("grade") or "all").upper()
    cache_key = json.dumps({
        "period": period, "style": style, "timeframe": timeframe, "coin": coin,
        "outcome": outcome, "role": role_filter, "min_score": min_score,
        "max_score": max_score, "grade": grade,
    }, sort_keys=True, default=str)
    now_mono = time.monotonic()
    with _SUMMARY_CACHE_LOCK:
        cached = _SUMMARY_CACHE.get(cache_key)
        if cached and now_mono - cached[0] < _SUMMARY_CACHE_TTL:
            return json.loads(json.dumps(cached[1]))

    clauses, params = [], []
    if coin not in ("", "ALL"):
        clauses.append("symbol=?")
        params.append(coin if coin.endswith("USDT") else coin + "USDT")
    if outcome in ("running", "tp1", "sl", "rejected"):
        clauses.append("status=?")
        params.append({"running": "RUNNING", "tp1": "TP1", "sl": "SL", "rejected": "REJECTED"}[outcome])
    if role_filter in ("primary", "hedge", "rejected"):
        clauses.append("role=?")
        params.append(role_filter.upper())
    if period in ("1d", "7d", "30d", "90d"):
        days = int(period[:-1])
        clauses.append("created_at>=?")
        params.append(_iso(_now() - timedelta(days=days)))
    sql = "SELECT data FROM signal_strategy_records"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY created_at DESC"
    rows = _query(sql, tuple(params))

    filtered = []
    for row in rows:
        if style not in ("", "all") and str(row.get("style") or "").lower() != style:
            continue
        row_tf = str(row.get("entry_timeframe") or row.get("timeframe") or "").lower()
        if timeframe not in ("", "all") and row_tf != timeframe:
            continue
        if grade not in ("", "ALL") and str(row.get("grade") or row.get("quality") or "").upper() != grade:
            continue
        try:
            score = float(row.get("score")) if row.get("score") is not None else None
        except (TypeError, ValueError):
            score = None
        if min_score not in (None, "") and (score is None or score < float(min_score)):
            continue
        if max_score not in (None, "") and (score is None or score > float(max_score)):
            continue
        milestones = row.get("milestones") if isinstance(row.get("milestones"), dict) else {}
        if outcome == "tp2" and not milestones.get("tp2"):
            continue
        if outcome == "tp3" and not milestones.get("tp3"):
            continue
        filtered.append(row)

    def group(items):
        resolved = [r for r in items if r.get("status") in ("TP1", "SL")]
        wins = sum(r.get("status") == "TP1" for r in resolved)
        losses = sum(r.get("status") == "SL" for r in resolved)
        pnl = round(sum(float(r.get("pnl_usdt") or 0) for r in resolved), 8)
        return {
            "signals": len(items), "resolved": len(resolved),
            "running": sum(r.get("status") == "RUNNING" for r in items),
            "wins": wins, "losses": losses,
            "tp1_hits": sum(bool((r.get("milestones") or {}).get("tp1")) or r.get("status") == "TP1" for r in items),
            "tp2_hits": sum(bool((r.get("milestones") or {}).get("tp2")) for r in items),
            "tp3_hits": sum(bool((r.get("milestones") or {}).get("tp3")) for r in items),
            "win_rate": round(wins / len(resolved) * 100, 2) if resolved else 0,
            "pnl_usdt": pnl,
            "rejected": sum(r.get("status") == "REJECTED" for r in items),
        }

    primary = [r for r in filtered if r.get("role") == "PRIMARY"]
    hedge = [r for r in filtered if r.get("role") == "HEDGE"]
    rejected = [r for r in filtered if r.get("role") == "REJECTED"]
    result = {
        "ok": True,
        "basis": "1 USDT notional per accepted signal; gross price-move PnL, excludes fees/funding/slippage",
        "filters": {"period": period, "style": style, "timeframe": timeframe,
                    "coin": coin, "outcome": outcome, "role": role_filter,
                    "min_score": min_score, "max_score": max_score, "grade": grade},
        "primary": group(primary), "hedge": group(hedge),
        "rejected": group(rejected), "combined": group(primary + hedge),
        "total_events": len(filtered),
    }
    with _SUMMARY_CACHE_LOCK:
        _SUMMARY_CACHE[cache_key] = (time.monotonic(), json.loads(json.dumps(result)))
        if len(_SUMMARY_CACHE) > 128:
            oldest = sorted(_SUMMARY_CACHE.items(), key=lambda item: item[1][0])[:32]
            for key, _ in oldest:
                _SUMMARY_CACHE.pop(key, None)
    return result

def clear():
    _ensure()
    _invalidate_summary_cache()
    backend=db._detect_backend()
    with db._lock:
        if backend=="postgres":
            with db._pg_conn() as conn:
                conn.execute("DELETE FROM signal_strategy_records")
                conn.commit()
        else:
            con=db._sqlite_conn(); con.execute("DELETE FROM signal_strategy_records"); con.commit(); con.close()
    return {"ok":True}

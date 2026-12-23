"""Per-exchange USDT perpetual execution with isolated failures and strict preflight.

No secrets are returned or persisted. Every exchange is handled independently.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable
import hashlib
import json
import threading
import time

_EXECUTION_CACHE_LOCK = threading.RLock()
_MARKET_CACHE = {}
_LEVERAGE_CACHE = {}
_ENTRY_SETTINGS_CACHE = {}
_MARKET_CACHE_TTL = 300.0
_LEVERAGE_CACHE_TTL = 180.0
_ENTRY_SETTINGS_CACHE_TTL = 120.0


def _credential_cache_token(client):
    key = str(getattr(client, 'apiKey', '') or '')
    return hashlib.sha256(key.encode()).hexdigest()[:16] if key else None


def _load_markets_cached(client, exchange_id, mode):
    """Reuse market metadata across short-lived CCXT clients; never cache credentials."""
    token = _credential_cache_token(client)
    if token:
        cache_key = (str(exchange_id), str(mode), token)
        now = time.monotonic()
        with _EXECUTION_CACHE_LOCK:
            cached = _MARKET_CACHE.get(cache_key)
            if cached and now - cached[0] < _MARKET_CACHE_TTL:
                setter = getattr(client, 'set_markets', None)
                if callable(setter):
                    try:
                        setter(cached[1])
                        return client.markets
                    except Exception:
                        # Fall back to the exchange's normal loader if this CCXT
                        # version cannot restore a cached market snapshot.
                        pass
    markets = client.load_markets()
    if token and isinstance(markets, dict) and markets:
        with _EXECUTION_CACHE_LOCK:
            _MARKET_CACHE[cache_key] = (time.monotonic(), markets.copy())
    return markets


def _persistent_leverage_cache_key(exchange_id, mode, symbol, notional_usd):
    raw = "|".join((str(exchange_id).lower(), str(mode).lower(),
                    str(symbol).upper(), f"{float(notional_usd or 0):.2f}"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _read_persistent_leverage_cache(cache_key):
    """Read a small DB-backed cache; failures never block exchange execution."""
    try:
        from scanner import db
        rows = json.loads(db.get_meta("execution_leverage_cache_v1", "{}") or "{}")
        item = rows.get(cache_key) if isinstance(rows, dict) else None
        if not isinstance(item, dict):
            return None
        age = max(0.0, time.time() - float(item.get("saved_at") or 0))
        ttl = 86400.0 if item.get("status") == "ok" else 900.0
        if age > ttl:
            return None
        if item.get("status") == "error":
            return ("error", str(item.get("value") or "LEVERAGE_TIERS_UNAVAILABLE")[:180])
        value = float(item.get("value") or 0)
        return ("ok", value) if value > 0 else None
    except Exception:
        return None


def _write_persistent_leverage_cache(cache_key, cached_value):
    try:
        from scanner import db
        rows = json.loads(db.get_meta("execution_leverage_cache_v1", "{}") or "{}")
        if not isinstance(rows, dict):
            rows = {}
        status, value = cached_value
        rows[cache_key] = {"status": status, "value": value, "saved_at": time.time()}
        # Keep this metadata bounded on long-running installations.
        if len(rows) > 3000:
            rows = dict(sorted(rows.items(), key=lambda pair: float(
                (pair[1] or {}).get("saved_at") or 0), reverse=True)[:2500])
        db.set_meta("execution_leverage_cache_v1", json.dumps(rows, separators=(",", ":")))
    except Exception as exc:
        # The in-memory cache remains useful if the database is temporarily unavailable.
        print(f"[execution-cache] leverage cache persistence skipped: {str(exc)[:120]}")


def _cached_max_tier_leverage(client, exchange_id, mode, symbol, market, notional_usd):
    token = _credential_cache_token(client)
    # Do not share or persist leverage tiers for unauthenticated/test clients:
    # their market metadata may differ and would poison another client's cache.
    if not token:
        return _max_tier_leverage(client, symbol, market, notional_usd)
    key = (str(exchange_id), str(mode), token, str(symbol),
           round(float(notional_usd or 0), 2))
    now = time.monotonic()
    with _EXECUTION_CACHE_LOCK:
        item = _LEVERAGE_CACHE.get(key)
        if item and now - item[0] < _LEVERAGE_CACHE_TTL:
            cached_value = item[1]
            if isinstance(cached_value, tuple) and len(cached_value) == 2:
                if cached_value[0] == "error":
                    raise RuntimeError(cached_value[1])
                return cached_value[1]
            return cached_value

    persistent_key = _persistent_leverage_cache_key(exchange_id, mode, symbol, notional_usd)
    cached_value = _read_persistent_leverage_cache(persistent_key)
    if cached_value is None:
        try:
            value = _max_tier_leverage(client, symbol, market, notional_usd)
            cached_value = ("ok", value)
        except Exception as exc:
            # Negative-cache unsupported tiers briefly to avoid repeated API calls.
            cached_value = ("error", str(exc)[:180])
        _write_persistent_leverage_cache(persistent_key, cached_value)

    with _EXECUTION_CACHE_LOCK:
        _LEVERAGE_CACHE[key] = (time.monotonic(), cached_value)
    if cached_value[0] == "error":
        raise RuntimeError(cached_value[1])
    return cached_value[1]


def _configure_entry_settings(client, exchange_id, mode, symbol, leverage, margin_mode):
    """Avoid repeating confirmed margin/position-mode/leverage writes for every trade."""
    token = _credential_cache_token(client)
    key = (str(exchange_id), str(mode), token, str(symbol), int(leverage), str(margin_mode))
    now = time.monotonic()
    if token:
        with _EXECUTION_CACHE_LOCK:
            stamp = _ENTRY_SETTINGS_CACHE.get(key)
            if stamp and now - stamp < _ENTRY_SETTINGS_CACHE_TTL:
                return
    try:
        client.set_margin_mode('isolated' if margin_mode == 'ISOLATED' else 'cross', symbol)
    except Exception as exc:
        msg = str(exc).lower()
        if not any(x in msg for x in ('no need to change', 'same margin mode', 'margin mode is the same')):
            raise
    try:
        client.set_position_mode(True, symbol)
    except Exception as exc:
        msg = str(exc).lower()
        if not any(x in msg for x in ('not modified', 'no need to change', 'same position mode', 'already')):
            raise RuntimeError(f'POSITION_MODE_SET_FAILED: {str(exc)[:160]}')
    try:
        client.set_leverage(leverage, symbol, {})
    except Exception as exc:
        from scanner.exchange_adapters import get_exchange_adapter
        if not get_exchange_adapter(exchange_id).leverage_already_set(exc):
            raise
    if token:
        with _EXECUTION_CACHE_LOCK:
            _ENTRY_SETTINGS_CACHE[key] = time.monotonic()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _symbol_for_market(client: Any, raw_symbol: str) -> tuple[str, dict]:
    base = str(raw_symbol or "").upper().replace("/", "").replace(":USDT", "")
    if base.endswith("USDT"):
        base = base[:-4]
    candidates = [
        m for m in client.markets.values()
        if m.get("swap") and m.get("quote") == "USDT" and m.get("settle") == "USDT"
        and str(m.get("base") or "").upper() == base and m.get("active") is not False
    ]
    if not candidates:
        raise ValueError(f"No active USDT perpetual market for {raw_symbol}")
    market = candidates[0]
    return market["symbol"], market


def _amount_step(client: Any, market: dict) -> float:
    """Return the smallest amount increment represented by CCXT market precision."""
    precision = ((market.get("precision") or {}).get("amount"))
    if precision in (None, ""):
        return 0.0
    try:
        value = float(precision)
        if value <= 0:
            return 0.0
        try:
            import ccxt
            tick_size_mode = getattr(ccxt, "TICK_SIZE", object())
        except Exception:
            tick_size_mode = object()
        if getattr(client, "precisionMode", None) == tick_size_mode or (value < 1 and not value.is_integer()):
            return value
        return 10.0 ** (-int(value))
    except (TypeError, ValueError, OverflowError):
        return 0.0


def _friendly_execution_error(exchange_id: str, exc: Exception) -> str:
    """Translate common venue permission failures into actionable operator guidance."""
    message = str(exc)
    lowered = message.lower()
    return message[:240]


def _minimum_order_notional(client: Any, market: dict, price: float) -> float:
    """Estimate the minimum executable USDT value from amount step and cost limits."""
    limits = market.get("limits") or {}
    amount_limits = limits.get("amount") or {}
    cost_limits = limits.get("cost") or {}
    contract_size = float(market.get("contractSize") or 1)
    minimum_amount = max(float(amount_limits.get("min") or 0), _amount_step(client, market))
    minimum_cost = float(cost_limits.get("min") or 0)
    return max(minimum_cost, minimum_amount * contract_size * float(price))


def get_market_universe(exchange_ids: list[str], mode: str, client_factory=None) -> dict:
    """Load each enabled venue's active USDT perpetual universe (read-only)."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    universe = {}
    for exchange_id in exchange_ids:
        client = None
        venue = {"markets": {}, "error": None}
        try:
            client = client_factory(exchange_id, mode)
            _load_markets_cached(client, exchange_id, mode)
            for market in (client.markets or {}).values():
                if (not market.get("swap") or market.get("quote") != "USDT"
                        or market.get("settle") != "USDT" or market.get("active") is False):
                    continue
                base = str(market.get("base") or "").upper()
                if not base:
                    continue
                limits = market.get("limits") or {}
                amount_limits = limits.get("amount") or {}
                cost_limits = limits.get("cost") or {}
                venue["markets"][base + "USDT"] = {
                    "symbol": market.get("symbol"),
                    "contract_size": float(market.get("contractSize") or 1),
                    "min_amount": max(float(amount_limits.get("min") or 0), _amount_step(client, market)),
                    "min_cost": float(cost_limits.get("min") or 0),
                }
        except Exception as exc:
            venue["error"] = str(exc)[:180]
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
        universe[exchange_id] = venue
    return universe


def _max_tier_leverage(client: Any, symbol: str, market: dict, notional_usd: float | None = None) -> float:
    tiers_fn = getattr(client, "fetch_leverage_tiers", None)
    if callable(tiers_fn):
        try:
            tiers = tiers_fn([symbol])
            rows = tiers.get(symbol) if isinstance(tiers, dict) else None
            if rows:
                parsed = []
                for tier in rows:
                    if not isinstance(tier, dict):
                        continue
                    leverage = float(tier.get("maxLeverage") or 0)
                    if leverage <= 0:
                        continue
                    minimum = float(tier.get("minNotional") or 0)
                    maximum_raw = tier.get("maxNotional")
                    maximum = float(maximum_raw) if maximum_raw not in (None, "") else float("inf")
                    parsed.append((minimum, maximum, leverage))
                if notional_usd is not None:
                    matching = [lev for minimum, maximum, lev in parsed
                                if minimum <= float(notional_usd) <= maximum]
                    if matching:
                        return max(matching)
                    if parsed:
                        raise RuntimeError("NOTIONAL_OUTSIDE_EXCHANGE_LEVERAGE_TIERS")
                elif parsed:
                    return max(x[2] for x in parsed)
        except RuntimeError as exc:
            if str(exc) == "NOTIONAL_OUTSIDE_EXCHANGE_LEVERAGE_TIERS":
                raise
        except Exception:
            # Some CCXT adapters do not implement leverage-tier endpoints; use
            # the exchange's contract metadata instead, never a global default.
            pass
    info = market.get("info") or {}
    for key in ("maxLever", "maxLeverage", "max_leverage"):
        try:
            value = float(info.get(key) or 0)
            if value > 0:
                return value
        except (TypeError, ValueError):
            pass
    limits = market.get("limits") or {}
    try:
        value = float(((limits.get("leverage") or {}).get("max")) or 0)
        if value > 0:
            return value
    except (TypeError, ValueError):
        pass
    raise RuntimeError("LEVERAGE_TIERS_UNAVAILABLE")


def _free_usdt(client: Any, exchange_id: str) -> float:
    balance = client.fetch_balance()
    free = (balance.get("free") or {}).get("USDT")
    if free is None:
        raise RuntimeError("USDT_FREE_BALANCE_UNAVAILABLE")
    return float(free or 0)


def _fetch_reference_price(client: Any, symbol: str, side: str | None = None) -> float:
    """Use the selected venue's executable-side quote, falling back to its live last/mark."""
    fetch_ticker = getattr(client, "fetch_ticker", None)
    if not callable(fetch_ticker):
        raise RuntimeError("EXCHANGE_LIVE_PRICE_ADAPTER_UNAVAILABLE")
    ticker = fetch_ticker(symbol) or {}
    info = ticker.get("info") or {}
    wanted = str(side or "").upper()
    quote = ticker.get("ask") if wanted == "LONG" else ticker.get("bid") if wanted == "SHORT" else None
    candidates = [quote, ticker.get("last"), ticker.get("mark"), ticker.get("close"),
                  info.get("markPrice"), info.get("lastPrice")]
    value = 0.0
    for raw in candidates:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            value = 0.0
        if value > 0:
            break
    if value <= 0:
        raise RuntimeError("EXCHANGE_LIVE_PRICE_UNAVAILABLE")
    return value


def _fetch_order(client: Any, order_id: str, symbol: str) -> dict:
    """Fetch an order by ID, falling back to CCXT's open/closed-order endpoints."""
    primary_error = None
    try:
        order = client.fetch_order(order_id, symbol)
        if isinstance(order, dict) and (not order.get("id") or str(order.get("id")) == str(order_id)):
            return order
    except Exception as exc:
        primary_error = exc

    for method_name in ("fetch_open_order", "fetch_closed_order"):
        method = getattr(client, method_name, None)
        if not callable(method):
            continue
        try:
            order = method(order_id, symbol)
        except Exception:
            continue
        if isinstance(order, dict) and str(order.get("id") or "") == str(order_id):
            return order

    if primary_error is not None:
        raise primary_error
    raise RuntimeError("EXCHANGE_ORDER_NOT_FOUND_BY_ID")


def _position_params(exchange_id: str, side: str, margin_mode: str) -> dict:
    from scanner.exchange_adapters import get_exchange_adapter
    return get_exchange_adapter(exchange_id).position_params(side)


def _size_order_for_notional(client: Any, symbol: str, market: dict,
                             notional_usd: float, reference_price: float) -> tuple[float, float, float]:
    """Recalculate executable quantity and all venue limits at the exact sizing quote."""
    price = float(reference_price or 0)
    notional = float(notional_usd or 0)
    if price <= 0 or notional <= 0:
        raise RuntimeError("INVALID_ORDER_SIZING_PRICE_OR_NOTIONAL")
    contract_size = float(market.get("contractSize") or 1)
    if contract_size <= 0:
        raise RuntimeError("INVALID_MARKET_CONTRACT_SIZE")
    minimum_notional = _minimum_order_notional(client, market, price)
    if notional + 1e-9 < minimum_notional:
        raise RuntimeError(
            f"BELOW_MINIMUM_NOTIONAL (need at least {minimum_notional:.4f} USDT; requested {notional:.4f} USDT)"
        )
    raw_amount = (notional / price) / contract_size
    amount = float(client.amount_to_precision(symbol, raw_amount))
    if amount <= 0:
        raise RuntimeError("ORDER_AMOUNT_ROUNDED_TO_ZERO")
    limits = market.get("limits") or {}
    amount_limits = limits.get("amount") or {}
    cost_limits = limits.get("cost") or {}
    min_amount, max_amount = amount_limits.get("min"), amount_limits.get("max")
    min_cost, max_cost = cost_limits.get("min"), cost_limits.get("max")
    if min_amount is not None and amount < float(min_amount):
        raise RuntimeError(f"BELOW_MINIMUM_AMOUNT ({min_amount})")
    if max_amount is not None and amount > float(max_amount):
        raise RuntimeError(f"ABOVE_MAXIMUM_AMOUNT ({max_amount})")
    actual_notional = amount * contract_size * price
    if min_cost is not None and actual_notional + 1e-9 < float(min_cost):
        raise RuntimeError(f"BELOW_MINIMUM_NOTIONAL ({min_cost} USDT)")
    if max_cost is not None and actual_notional - 1e-9 > float(max_cost):
        raise RuntimeError(f"ABOVE_MAXIMUM_NOTIONAL ({max_cost} USDT)")
    return amount, actual_notional, contract_size


def execute_entry(
    *,
    exchange_ids: list[str],
    mode: str,
    symbol: str,
    side: str,
    order_type: str,
    price: float,
    notional_usd: float,
    requested_leverage: int,
    margin_mode: str,
    stop_loss: float,
    take_profit: float | None,
    use_max_leverage: bool = False,
    client_factory: Callable[[str, str], Any] | None = None,
) -> dict:
    """Broadcast one target notional to enabled exchanges; no silent downsizing."""
    if mode not in ("demo", "live"):
        raise ValueError("Invalid exchange mode")
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    def _execute_one(exchange_id: str) -> dict:
        row = {
            "exchange": exchange_id, "mode": mode, "status": "REJECTED",
            "reason": None, "order_id": None, "symbol": None,
            "requested_notional": round(float(notional_usd), 8),
            "actual_notional": None, "amount": None, "leverage": None,
            "margin_required": None, "stop_loss": float(stop_loss),
            "take_profit": float(take_profit) if take_profit is not None else None,
            "created_at": _now(),
        }
        client = None
        try:
            client = client_factory(exchange_id, mode)
            _load_markets_cached(client, exchange_id, mode)
            market_symbol, market = _symbol_for_market(client, symbol)
            row["symbol"] = market_symbol
            reference_price = float(price)
            max_leverage = _cached_max_tier_leverage(client, exchange_id, mode, market_symbol, market, float(notional_usd))
            leverage = int(max_leverage) if use_max_leverage else int(requested_leverage)
            row["max_leverage"] = max_leverage
            row["use_max_leverage"] = bool(use_max_leverage)
            if leverage < 1 or leverage > max_leverage:
                raise RuntimeError(f"LEVERAGE_EXCEEDS_EXCHANGE_TIER (max {max_leverage:g}x)")
            if not callable(getattr(client, "set_leverage", None)):
                raise RuntimeError("SET_LEVERAGE_UNSUPPORTED")
            if not callable(getattr(client, "feature_value", None)):
                raise RuntimeError("ORDER_FEATURE_DISCOVERY_UNAVAILABLE")
            sl_supported = client.feature_value(market_symbol, "createOrder", "stopLoss")
            tp_supported = client.feature_value(market_symbol, "createOrder", "takeProfit")
            if not sl_supported or (take_profit is not None and not tp_supported):
                raise RuntimeError("NATIVE_ATTACHED_PROTECTION_UNSUPPORTED")
            free = _free_usdt(client, exchange_id)
            margin_required = float(notional_usd) / leverage
            fee_reserve = float(notional_usd) * 0.001
            required = margin_required + fee_reserve
            row.update({"leverage": leverage, "margin_required": round(margin_required, 8), "available_usdt": round(free, 8)})
            if free + 1e-9 < required:
                raise RuntimeError(f"INSUFFICIENT_EXCHANGE_BALANCE (need {required:.4f} USDT; available {free:.4f} USDT)")
            amount, actual_notional, contract_size = _size_order_for_notional(
                client, market_symbol, market, notional_usd, reference_price
            )
            _configure_entry_settings(client, exchange_id, mode, market_symbol, leverage, margin_mode)
            # Fetch the executable-side quote after all slower setup calls. Market
            # quantity MUST be recalculated from this final quote immediately before submit.
            normalized_order_type = str(order_type or "MARKET").upper()
            if normalized_order_type not in ("MARKET", "LIMIT"):
                raise RuntimeError("UNSUPPORTED_ORDER_TYPE")
            if normalized_order_type == "MARKET":
                reference_price = _fetch_reference_price(client, market_symbol, side)
                amount, actual_notional, contract_size = _size_order_for_notional(
                    client, market_symbol, market, notional_usd, reference_price
                )
            normalized_side = str(side or "").upper()
            if normalized_side not in ("LONG", "SHORT"):
                raise RuntimeError("INVALID_POSITION_SIDE")
            if normalized_side == "LONG" and (float(stop_loss) >= reference_price or
                    (take_profit is not None and float(take_profit) <= reference_price)):
                raise RuntimeError("PROTECTION_LEVELS_CROSSED_BY_LATEST_MARKET_PRICE")
            if normalized_side == "SHORT" and (float(stop_loss) <= reference_price or
                    (take_profit is not None and float(take_profit) >= reference_price)):
                raise RuntimeError("PROTECTION_LEVELS_CROSSED_BY_LATEST_MARKET_PRICE")
            row["exchange_reference_price"] = reference_price
            row["sizing_price"] = reference_price
            row["amount"] = amount
            row["actual_notional"] = round(actual_notional, 8)
            params = _position_params(exchange_id, side, margin_mode)
            params["stopLoss"] = {"triggerPrice": client.price_to_precision(market_symbol, float(stop_loss))}
            if take_profit is not None:
                params["takeProfit"] = {"triggerPrice": client.price_to_precision(market_symbol, float(take_profit))}
            order_side = "buy" if normalized_side == "LONG" else "sell"
            kind = "market" if normalized_order_type == "MARKET" else "limit"
            order_price = None if kind == "market" else client.price_to_precision(market_symbol, float(price))
            order = client.create_order(market_symbol, kind, order_side, amount, order_price, params)
            order_id = str(order.get("id") or "")
            if not order_id:
                raise RuntimeError("EXCHANGE_RETURNED_NO_ORDER_ID")
            status = str(order.get("status") or "").lower()
            filled = float(order.get("filled") or 0)
            status_check_error = None
            if kind == "market" and status not in ("closed", "filled") and filled <= 0:
                # A successful create_order response is authoritative evidence
                # that an order was submitted. A failed lookup must never turn
                # it into REJECTED or trigger an unsafe duplicate retry.
                try:
                    fetched = _fetch_order(client, order_id, market_symbol)
                    status = str(fetched.get("status") or "").lower()
                    filled = float(fetched.get("filled") or 0)
                    order = fetched
                except Exception as exc:
                    status_check_error = str(exc)[:180]
            average_price = order.get("average") or order.get("price") or reference_price
            filled_notional = filled * contract_size * float(average_price) if filled > 0 else 0.0
            row.update({
                "order_id": order_id, "amount": amount,
                "actual_notional": round(actual_notional, 8),
                "filled_amount": round(filled, 12),
                "filled_notional": round(filled_notional, 8),
                "average_price": average_price,
                "status": "PENDING" if status_check_error else ("OPEN" if status in ("closed", "filled") else "PENDING"),
                "exchange_status": status or "unknown",
                "reason": ("ORDER_CREATED_STATUS_UNCONFIRMED: " + status_check_error) if status_check_error else None,
                "updated_at": _now(),
            })
        except Exception as exc:
            row["status"] = "REJECTED"
            row["reason"] = _friendly_execution_error(exchange_id, exc)
            row["updated_at"] = _now()
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
        return row

    if len(exchange_ids) <= 1:
        results = {exchange_id: _execute_one(exchange_id) for exchange_id in exchange_ids}
    else:
        # Exchange clients are independent; parallel preflight/order submission
        # avoids serial network timeouts when multiple venues are enabled.
        from concurrent.futures import ThreadPoolExecutor
        workers = min(len(exchange_ids), 4)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="exchange-entry") as pool:
            rows = list(pool.map(_execute_one, exchange_ids))
        results = dict(zip(exchange_ids, rows))
    return {"mode": mode, "results": results, "success_count": sum(1 for x in results.values() if x["status"] in ("OPEN", "PENDING"))}


def _cancel_order_if_open(client: Any, order_id: str, symbol: str) -> bool:
    try:
        client.cancel_order(order_id, symbol)
        return True
    except Exception:
        try:
            order = client.fetch_order(order_id, symbol)
            status = str(order.get("status") or "").lower()
            if status in ("closed", "filled", "canceled", "cancelled", "expired", "rejected"):
                return True
        except Exception:
            pass
        return False



def execute_add(*, execution: dict, exchange_id: str, mode: str, symbol: str, side: str,
                notional_usd: float, reference_price: float, client_factory=None) -> dict:
    """Fast market DCA into an existing hedge-side position without resetting leverage."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        _load_markets_cached(client, exchange_id, mode)
        market_symbol, market = _symbol_for_market(client, symbol)
        wanted = str(side).upper()
        positions = client.fetch_positions([market_symbol])
        position = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol
                         and str(p.get("side") or "").upper() == wanted
                         and float(p.get("contracts") or 0) > 0), None)
        if not position:
            raise RuntimeError("EXCHANGE_POSITION_NOT_FOUND_FOR_DCA")
        leverage = float(position.get("leverage") or execution.get("leverage") or 1)
        free = _free_usdt(client, exchange_id)
        required = float(notional_usd) / max(1.0, leverage) + float(notional_usd) * 0.001
        if free + 1e-9 < required:
            raise RuntimeError(f"INSUFFICIENT_EXCHANGE_BALANCE_FOR_DCA (need {required:.4f}; available {free:.4f} USDT)")
        # Refresh the venue-side quote after position and balance checks, immediately
        # before calculating the DCA amount and submitting the market order.
        reference_price = _fetch_reference_price(client, market_symbol, wanted)
        contract_size = float(market.get("contractSize") or 1)
        raw_amount = (float(notional_usd) / reference_price) / contract_size
        amount = float(client.amount_to_precision(market_symbol, raw_amount))
        if amount <= 0:
            raise RuntimeError("DCA_AMOUNT_ROUNDED_TO_ZERO")
        order_side = "buy" if wanted == "LONG" else "sell"
        order = client.create_order(market_symbol, "market", order_side, amount, None,
                                    _position_params(exchange_id, wanted, "CROSS"))
        order_id = str(order.get("id") or "")
        if not order_id:
            raise RuntimeError("EXCHANGE_RETURNED_NO_DCA_ORDER_ID")
        status = str(order.get("status") or "").lower()
        filled = float(order.get("filled") or 0)
        if filled <= 0:
            try:
                order = _fetch_order(client, order_id, market_symbol)
                status = str(order.get("status") or "").lower()
                filled = float(order.get("filled") or 0)
            except Exception as exc:
                return {"status": "PENDING", "order_id": order_id, "symbol": market_symbol,
                        "reason": "DCA_ORDER_CREATED_STATUS_UNCONFIRMED: " + str(exc)[:160],
                        "created_at": _now(), "requested_notional": round(float(notional_usd), 8)}
        if filled <= 0:
            return {"status": "PENDING", "order_id": order_id, "symbol": market_symbol,
                    "exchange_status": status, "created_at": _now(),
                    "requested_notional": round(float(notional_usd), 8)}
        average = order.get("average") or order.get("price") or reference_price
        state = fetch_position_state(execution={**execution, "symbol": market_symbol},
                                     exchange_id=exchange_id, mode=mode, side=wanted,
                                     client_factory=lambda _exchange, _mode: client)
        result = {"status": "OPEN" if state.get("found") else "PENDING",
                  "order_id": order_id, "symbol": market_symbol, "filled_amount": filled,
                  "average_price": average, "filled_notional": round(filled * contract_size * float(average), 8),
                  "actual_position_amount": state.get("contracts"),
                  "actual_entry_price": state.get("entry_price"), "actual_mark_price": state.get("mark_price"),
                  "leverage": state.get("leverage") or leverage, "exchange_status": status,
                  "requested_notional": round(float(notional_usd), 8), "created_at": _now()}
        if state.get("found") and float(execution.get("stop_loss") or 0) > 0:
            try:
                result.update(update_position_stop(
                    execution={**execution, "symbol": market_symbol}, exchange_id=exchange_id,
                    mode=mode, side=wanted, stop_loss=float(execution["stop_loss"])))
                result["dca_protection_verified"] = True
            except Exception as protection_exc:
                # Never mislabel a filled DCA as rejected; surface the protection
                # repair failure for immediate operator attention.
                result["dca_protection_verified"] = False
                result["dca_protection_error"] = str(protection_exc)[:200]
        if state.get("found") and execution.get("native_trailing"):
            try:
                result.update(update_position_trailing(
                    execution={**execution, "symbol": market_symbol}, exchange_id=exchange_id,
                    mode=mode, side=wanted,
                    callback_rate=float(execution.get("native_trailing_callback_rate") or 0.5),
                    activation_price=execution.get("native_trailing_activation_price")))
            except Exception as trailing_exc:
                result["dca_trailing_verified"] = False
                result["dca_trailing_error"] = str(trailing_exc)[:200]
        return result
    finally:
        try: client.close()
        except Exception: pass

def cancel_entry_order(*, exchange_id: str, mode: str, symbol: str, order_id: str, client_factory=None) -> dict:
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, market = _symbol_for_market(client, symbol)
        cancel_result = {}
        try:
            cancel_result = client.cancel_order(order_id, market_symbol) or {}
        except Exception:
            # The order may have filled just before the cancel request.
            pass
        try:
            order = _fetch_order(client, order_id, market_symbol)
        except Exception:
            if str(cancel_result.get("status") or "").lower() in ("canceled", "cancelled"):
                return {"status": "CANCELED", "order_id": order_id, "exchange_status": cancel_result.get("status")}
            raise
        exchange_status = str(order.get("status") or cancel_result.get("status") or "").lower()
        filled = float(order.get("filled") or 0)
        average = order.get("average") or order.get("price")
        contract_size = float(market.get("contractSize") or 1)
        filled_notional = filled * contract_size * float(average) if filled > 0 and average else 0.0
        if filled > 0 or exchange_status in ("closed", "filled"):
            mapped = "OPEN"
        elif exchange_status in ("canceled", "cancelled", "expired", "rejected"):
            mapped = "CANCELED"
        else:
            mapped = "PENDING"
        return {"status": mapped, "order_id": order_id, "exchange_status": exchange_status,
                "filled_amount": filled, "filled_notional": round(filled_notional, 8),
                "average_price": average, "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass

def execute_reduce(
    *,
    execution: dict,
    exchange_id: str,
    mode: str,
    side: str,
    fraction: float = 1.0,
    client_factory=None,
) -> dict:
    """Reduce or close the exchange's actual hedge-side position, never the paper qty."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        _load_markets_cached(client, exchange_id, mode)
        market_symbol, market = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        positions = client.fetch_positions([market_symbol])
        wanted = str(side).upper()
        position = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol and str(p.get("side") or "").upper() == wanted and float(p.get("contracts") or 0) > 0), None)
        if not position:
            raise RuntimeError("EXCHANGE_POSITION_NOT_FOUND")
        contracts = float(position.get("contracts") or 0)
        amount = float(client.amount_to_precision(market_symbol, contracts * max(0.0, min(float(fraction), 1.0))))
        if amount <= 0:
            raise RuntimeError("CLOSE_AMOUNT_ROUNDED_TO_ZERO")
        params = _position_params(exchange_id, wanted, "CROSS")
        from scanner.exchange_adapters import get_exchange_adapter
        if get_exchange_adapter(exchange_id).reduce_only_required:
            params["reduceOnly"] = True
        # Binance hedge mode rejects reduceOnly; positionSide makes this close-side unambiguous.
        order = client.create_order(market_symbol, "market", "sell" if wanted == "LONG" else "buy", amount, None, params)
        order_id = str(order.get("id") or "")
        if not order_id:
            raise RuntimeError("EXCHANGE_RETURNED_NO_CLOSE_ORDER_ID")
        status = str(order.get("status") or "").lower()
        filled = float(order.get("filled") or 0)
        if status not in ("closed", "filled") and filled <= 0:
            order = _fetch_order(client, order_id, market_symbol)
            status = str(order.get("status") or "").lower()
            filled = float(order.get("filled") or 0)
        if filled <= 0 and status not in ("closed", "filled"):
            raise RuntimeError("CLOSE_ORDER_NOT_CONFIRMED")
        # A confirmed fill for the full rounded close amount is sufficient evidence
        # for a full exit; avoid a second fetch_positions round trip on the hot path.
        requested_fraction = max(0.0, min(float(fraction), 1.0))
        fully_requested = requested_fraction >= 0.999999 and amount >= contracts * (1.0 - 1e-8)
        fill_confirmed = filled > 0 and filled >= amount * (1.0 - 1e-8)
        if fully_requested and fill_confirmed:
            remaining_amount = 0.0
            closed_amount = min(contracts, filled)
            close_confirmed = True
        else:
            remaining_positions = client.fetch_positions([market_symbol])
            remaining_position = next((p for p in remaining_positions or []
                                       if str(p.get("symbol")) == market_symbol
                                       and str(p.get("side") or "").upper() == wanted
                                       and float(p.get("contracts") or 0) > 0), None)
            remaining_amount = float(remaining_position.get("contracts") or 0) if remaining_position else 0.0
            close_confirmed = remaining_amount <= max(1e-12, contracts * 1e-8)
            closed_amount = max(0.0, contracts - remaining_amount)
        close_price = order.get("average") or order.get("price")
        entry_price = position.get("entryPrice") or position.get("average") or position.get("entryPrice")
        estimated_pnl = None
        if close_price is not None and entry_price is not None:
            base_closed = closed_amount * float(market.get("contractSize") or 1)
            estimated_pnl = ((float(close_price) - float(entry_price)) if wanted == "LONG"
                             else (float(entry_price) - float(close_price))) * base_closed
        stale_protection_orders = list(execution.get("stale_protection_order_ids") or [])
        if close_confirmed:
            protection_ids = [execution.get("stop_order_id"), execution.get("take_profit_order_id"), execution.get("native_trailing_order_id")]
            protection_ids.extend(stale_protection_orders)
            stale_protection_orders = list(dict.fromkeys(str(x) for x in protection_ids if x))
        closed_notional = (closed_amount * float(market.get("contractSize") or 1) * float(close_price)) if close_price is not None else 0.0
        return {"status": "CLOSED" if close_confirmed else "PARTIALLY_CLOSED",
                "close_order_id": order_id, "closed_amount": closed_amount,
                "closed_notional": round(closed_notional, 8),
                "remaining_amount": remaining_amount, "average_price": close_price,
                "estimated_realized_pnl": round(estimated_pnl, 8) if estimated_pnl is not None else None,
                "stale_protection_orders": stale_protection_orders,
                "protection_reconcile_pending": bool(close_confirmed and stale_protection_orders),
                "exchange_status": status, "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass


def update_position_stop(
    *, execution: dict, exchange_id: str, mode: str, side: str,
    stop_loss: float, client_factory=None,
) -> dict:
    """Create a verified reduce-only stop trigger; never mutate local SL alone."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, market = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        positions = client.fetch_positions([market_symbol])
        wanted = str(side).upper()
        position = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol and str(p.get("side") or "").upper() == wanted and float(p.get("contracts") or 0) > 0), None)
        if not position:
            raise RuntimeError("EXCHANGE_POSITION_NOT_FOUND")
        from scanner.exchange_adapters import get_exchange_adapter
        adapter = get_exchange_adapter(exchange_id)
        if adapter.native_stop_mode == "position":
            method = getattr(client, "private_post_v5_position_trading_stop", None) or getattr(client, "privatePostV5PositionTradingStop", None)
            if callable(method):
                payload = {
                    "category": "linear", "symbol": market.get("id"),
                    "tpslMode": "Full",
                    "positionIdx": 1 if wanted == "LONG" else 2,
                    "stopLoss": client.price_to_precision(market_symbol, float(stop_loss)),
                }
                response = method(payload) or {}
                if int(response.get("retCode", 0) or 0) != 0:
                    raise RuntimeError("BYBIT_STOP_UPDATE_FAILED: " + str(response.get("retMsg") or response.get("retCode"))[:180])
                return {"stop_order_id": None, "stop_loss": float(stop_loss),
                        "native_stop": True, "native_stop_type": "BYBIT_POSITION_STOP",
                        "stale_protection_order_ids": list(execution.get("stale_protection_order_ids") or []),
                        "updated_at": _now()}
            # Some CCXT Bybit builds do not expose the V5 position endpoint.
            # Fall through to the verified reduce-only stop-trigger order path.
        if not callable(getattr(client, "feature_value", None)) or not client.feature_value(market_symbol, "createOrder", "stopLossPrice"):
            raise RuntimeError("EXCHANGE_STOP_UPDATE_UNSUPPORTED")
        amount = float(client.amount_to_precision(market_symbol, float(position.get("contracts") or 0)))
        params = _position_params(exchange_id, wanted, "CROSS")
        # Protective close trigger: never allow this order to add/reverse exposure.
        params["reduceOnly"] = True
        params["stopLossPrice"] = client.price_to_precision(market_symbol, float(stop_loss))
        previous_id = execution.get("stop_order_id")
        order = client.create_order(market_symbol, "market", "sell" if wanted == "LONG" else "buy", amount, None, params)
        order_id = str(order.get("id") or "")
        if not order_id:
            raise RuntimeError("EXCHANGE_RETURNED_NO_STOP_ORDER_ID")
        stale = list(execution.get("stale_protection_order_ids") or [])
        if previous_id and not _cancel_order_if_open(client, str(previous_id), market_symbol):
            stale.append(str(previous_id))
        return {"stop_order_id": order_id, "stale_protection_order_ids": stale,
                "stop_loss": float(stop_loss), "native_stop": True,
                "native_stop_type": "BYBIT_STOP_MARKET" if str(exchange_id).lower() == "bybit" else "BINANCE_STOP_MARKET",
                "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass

def update_position_trailing(
    *, execution: dict, exchange_id: str, mode: str, side: str,
    callback_rate: float, activation_price: float | None = None, client_factory=None,
) -> dict:
    """Install exchange-native trailing protection for the actual hedge-side position."""
    rate = float(callback_rate)
    if not 0.1 <= rate <= 5.0:
        raise ValueError("TRAILING_CALLBACK_MUST_BE_0.1_TO_5_PERCENT")
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, market = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        wanted = str(side).upper()
        positions = client.fetch_positions([market_symbol])
        position = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol
                         and str(p.get("side") or "").upper() == wanted
                         and float(p.get("contracts") or 0) > 0), None)
        if not position:
            raise RuntimeError("EXCHANGE_POSITION_NOT_FOUND")
        mark = float(position.get("markPrice") or position.get("last") or 0)
        requested_activation = float(activation_price or 0)
        if requested_activation <= 0:
            requested_activation = float(position.get("entryPrice") or mark)
        # If price has already crossed the requested activation, start tracking
        # immediately. Sending a stale activation can be rejected by Binance or
        # leave a Bybit trailing stop waiting for a price that has already passed.
        activation_reached = mark > 0 and (mark >= requested_activation if wanted == "LONG" else mark <= requested_activation)
        effective_activation = 0.0 if activation_reached else requested_activation
        from scanner.exchange_adapters import get_exchange_adapter
        adapter = get_exchange_adapter(exchange_id)
        if adapter.native_trailing_mode == "bybit_position":
            # Bybit trailingStop is a price distance, not a percentage.
            distance = mark * rate / 100.0
            params = {
                "category": "linear", "symbol": market.get("id"),
                "tpslMode": "Full",
                "positionIdx": 1 if wanted == "LONG" else 2,
                "trailingStop": client.price_to_precision(market_symbol, distance),
            }
            if effective_activation > 0:
                params["activePrice"] = client.price_to_precision(market_symbol, effective_activation)
            method = getattr(client, "private_post_v5_position_trading_stop", None) or getattr(client, "privatePostV5PositionTradingStop", None)
            if not callable(method):
                raise RuntimeError("BYBIT_NATIVE_TRAILING_ENDPOINT_UNAVAILABLE")
            response = method(params) or {}
            result = response.get("result") or {}
            ret_code = response.get("retCode", 0)
            if int(ret_code or 0) != 0:
                raise RuntimeError("BYBIT_TRAILING_UPDATE_FAILED: " + str(response.get("retMsg") or ret_code)[:180])
            return {"native_trailing": True, "native_trailing_type": "BYBIT_POSITION_TRAILING",
                    "native_trailing_callback_rate": rate, "native_trailing_activation_price": effective_activation or None,
                    "native_trailing_requested_activation_price": requested_activation,
                    "native_trailing_amount": None, "native_trailing_distance": distance,
                    "native_trailing_order_id": None, "native_trailing_updated_at": _now()}
        if adapter.native_trailing_mode == "binance_order":
            amount = float(client.amount_to_precision(market_symbol, float(position.get("contracts") or 0)))
            if amount <= 0:
                raise RuntimeError("TRAILING_AMOUNT_ROUNDED_TO_ZERO")
            params = {"callbackRate": rate, "positionSide": wanted, "workingType": "MARK_PRICE"}
            if effective_activation > 0:
                params["activationPrice"] = client.price_to_precision(market_symbol, effective_activation)
            old_id = execution.get("native_trailing_order_id")
            order = client.create_order(market_symbol, "trailingStopMarket",
                                        "sell" if wanted == "LONG" else "buy",
                                        amount, None, params)
            order_id = str(order.get("id") or "")
            if not order_id:
                raise RuntimeError("BINANCE_TRAILING_ORDER_ID_MISSING")
            if old_id and not _cancel_order_if_open(client, str(old_id), market_symbol):
                # Keep the previous protection if replacement cannot be confirmed.
                # Roll back the newly-created order to avoid two active close triggers.
                rolled_back = _cancel_order_if_open(client, order_id, market_symbol)
                suffix = "" if rolled_back else f"; NEW_ORDER_ROLLBACK_FAILED:{order_id}"
                raise RuntimeError("OLD_BINANCE_TRAILING_ORDER_CANCEL_UNCONFIRMED" + suffix)
            return {"native_trailing": True, "native_trailing_type": "BINANCE_TRAILING_STOP_MARKET",
                    "native_trailing_callback_rate": rate, "native_trailing_activation_price": effective_activation or None,
                    "native_trailing_requested_activation_price": requested_activation,
                    "native_trailing_amount": float(position.get("contracts") or 0),
                    "native_trailing_order_id": order_id, "native_trailing_updated_at": _now()}
        raise RuntimeError("NATIVE_TRAILING_UNSUPPORTED_EXCHANGE")
    finally:
        try:
            client.close()
        except Exception:
            pass


def fetch_entry_status(*, execution: dict, exchange_id: str, mode: str, client_factory=None) -> dict:
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        symbol = execution.get("symbol") or execution.get("requested_symbol") or ""
        market_symbol, _ = _symbol_for_market(client, symbol)
        order = _fetch_order(client, execution["order_id"], market_symbol)
        status = str(order.get("status") or "").lower()
        filled = float(order.get("filled") or 0)
        market = client.market(market_symbol)
        contract_size = float(market.get("contractSize") or 1)
        average_price = order.get("average") or order.get("price")
        remainder_canceled = False
        if filled > 0 and status in ("open", "new"):
            # Preserve the confirmed partial position; cancel any unfilled remainder.
            client.cancel_order(execution["order_id"], market_symbol)
            remainder_canceled = True
        mapped = "OPEN" if filled > 0 or status in ("closed", "filled") else (
            "CANCELED" if status in ("canceled", "cancelled", "expired", "rejected") else "PENDING")
        filled_notional = filled * contract_size * float(average_price) if filled > 0 and average_price else 0.0
        return {"status": mapped, "exchange_status": status, "filled_amount": filled,
                "filled_notional": round(filled_notional, 8), "average_price": average_price,
                "unfilled_remainder_canceled": remainder_canceled, "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass


def fetch_position_state(*, execution: dict, exchange_id: str, mode: str, side: str, client_factory=None) -> dict:
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, _ = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        positions = client.fetch_positions([market_symbol])
        wanted = str(side).upper()
        match = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol
                      and str(p.get("side") or "").upper() == wanted
                      and float(p.get("contracts") or 0) > 0), None)
        info = (match.get("info") or {}) if match else {}
        return {"found": bool(match), "contracts": float(match.get("contracts") or 0) if match else 0.0,
                "entry_price": match.get("entryPrice") if match else None,
                "mark_price": match.get("markPrice") if match else None,
                "leverage": match.get("leverage") if match else None,
                "liquidation_price": match.get("liquidationPrice") if match else None,
                "unrealized_pnl": match.get("unrealizedPnl") if match else None,
                "stop_loss": (match.get("stopLossPrice") or match.get("stopLoss") or info.get("stopLossPrice") or info.get("stopLoss") or info.get("stopLossTriggerPrice")) if match else None,
                "take_profit": (match.get("takeProfitPrice") or match.get("takeProfit") or info.get("takeProfitPrice") or info.get("takeProfit") or info.get("stopSurplusPrice")) if match else None}
    finally:
        try: client.close()
        except Exception: pass


def fetch_position_close_summary(*, execution: dict, exchange_id: str, mode: str, side: str,
                                 entry_price: float | None = None, client_factory=None) -> dict:
    """Reconcile only fills belonging to this position's lifetime; refuse cross-trade totals."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)

    def _to_ms(value):
        if value in (None, ""):
            return None
        if isinstance(value, (int, float)):
            raw = float(value)
            return int(raw if raw > 10**12 else raw * 1000)
        try:
            return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp() * 1000)
        except Exception:
            return None

    def _fill_ms(fill):
        info = fill.get("info") or {}
        for value in (fill.get("timestamp"), info.get("execTime"), info.get("tradeTime"), info.get("time")):
            stamp = _to_ms(value)
            if stamp is not None:
                return stamp
        return None

    def _order_id(fill):
        info = fill.get("info") or {}
        value = fill.get("order") or fill.get("orderId") or info.get("orderId") or info.get("order_id")
        return str(value.get("id") if isinstance(value, dict) else value or "")

    try:
        client.load_markets()
        market_symbol, market = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        since_ms = _to_ms(execution.get("created_at") or execution.get("opened_at"))
        explicit_until_ms = _to_ms(execution.get("closed_at") or execution.get("close_time"))
        has_time_window = since_ms is not None or explicit_until_ms is not None
        until_ms = explicit_until_ms or int(time.time() * 1000)
        since = since_ms
        fetch_trades = getattr(client, "fetch_my_trades", None)
        if not callable(fetch_trades):
            return {"available": False, "reason": "EXCHANGE_TRADE_HISTORY_UNSUPPORTED"}
        fills = fetch_trades(market_symbol, since, 1000) or []
        wanted = str(side).upper()
        close_side = "sell" if wanted == "LONG" else "buy"
        contract_size = float(market.get("contractSize") or 1)
        quote = str(market.get("quote") or "USDT").upper()
        base = str(market.get("base") or "").upper()

        # Entry and DCA order amounts give a sanity ceiling for the position's
        # total close fills. A larger result means unrelated fills were mixed in.
        def _amount_sum(items):
            total = 0.0
            for item in items or []:
                if isinstance(item, dict):
                    try:
                        total += abs(float(item.get("filled_amount") or item.get("filled") or item.get("amount") or 0))
                    except (TypeError, ValueError):
                        pass
            return total

        entry_orders = execution.get("entry_orders") if isinstance(execution.get("entry_orders"), list) else []
        add_orders = execution.get("add_orders") if isinstance(execution.get("add_orders"), list) else []
        expected_opened = _amount_sum(entry_orders) + _amount_sum(add_orders)
        if expected_opened <= 0:
            expected_opened = abs(float(execution.get("filled_amount") or execution.get("actual_position_amount") or 0))

        known_entry_ids = {_order_id(x) for x in entry_orders + add_orders if isinstance(x, dict)}
        known_entry_ids.discard("")
        known_protection_ids = set()
        for key in ("take_profit_order_ids", "close_order_ids"):
            values = execution.get(key) or []
            if not isinstance(values, (list, tuple, set)):
                values = [values]
            known_protection_ids.update(str(x) for x in values if x not in (None, ""))
        for key in ("stop_order_id", "native_trailing_order_id", "take_profit_order_id"):
            value = execution.get(key)
            if value not in (None, ""):
                known_protection_ids.add(str(value))

        # Prefer the venue's own fee data. Binance account-tier rates must never
        # be applied to Bybit fills.
        fee_rates = {}
        fee_source = "ACTUAL_FILL_FEES"
        if str(exchange_id).lower() == "binance":
            try:
                from scanner.exchange_manager import get_binance_main_fee_rates
                fee_rates = get_binance_main_fee_rates(market.get("id") or market_symbol) or {}
                fee_source = str(fee_rates.get("source") or "BINANCE_ACCOUNT_FEE_ESTIMATE")
            except Exception:
                fee_rates = {}
        else:
            fee_rates = {
                "maker": market.get("maker"),
                "taker": market.get("taker"),
            }
            fee_source = f"{str(exchange_id).upper()}_MARKET_FEE_ESTIMATE"
            fetch_fee = getattr(client, "fetch_trading_fee", None)
            if callable(fetch_fee):
                try:
                    venue_fee = fetch_fee(market_symbol) or {}
                    fee_rates = {
                        "maker": venue_fee.get("maker", fee_rates.get("maker")),
                        "taker": venue_fee.get("taker", fee_rates.get("taker")),
                    }
                    if venue_fee.get("maker") is not None or venue_fee.get("taker") is not None:
                        fee_source = f"{str(exchange_id).upper()}_ACCOUNT_FEE_ESTIMATE"
                except Exception:
                    pass
        if not fee_rates.get("taker"):
            fallback = {"bybit": 0.00055, "binance": 0.0005}.get(str(exchange_id).lower())
            if fallback:
                fee_rates["taker"] = fallback
                fee_source = f"{str(exchange_id).upper()}_STANDARD_TAKER_ESTIMATE"

        matched, closing = [], []
        close_order_ids, close_order_types, close_order_details = set(), set(), []
        fees = 0.0
        fee_known = True
        actual_fee_seen = False
        estimated_fee_seen = False
        for fill in fills:
            if not isinstance(fill, dict):
                continue
            info = fill.get("info") or {}
            stamp = _fill_ms(fill)
            if stamp is not None:
                if since_ms is not None and stamp < since_ms - 2000:
                    continue
                if until_ms is not None and stamp > until_ms + 5000:
                    continue
            position_side = str(info.get("positionSide") or info.get("position_side") or info.get("positionIdx") or "").upper()
            if position_side == "1":
                position_side = "LONG"
            elif position_side == "2":
                position_side = "SHORT"
            if position_side in ("LONG", "SHORT") and position_side != wanted:
                continue

            order_id = _order_id(fill)
            # If the exchange gives an order id, it is useful evidence; unknown
            # close orders are still accepted only inside this position's time
            # window and only when reduce-only or realized PNL confirms a close.
            fill_side = str(fill.get("side") or "").lower()
            reduce_only = bool(fill.get("reduceOnly") or info.get("reduceOnly") or info.get("reduce_only"))
            has_realized = any(info.get(k) not in (None, "") for k in ("realizedPnl", "closedPnl", "realisedPnl"))
            if stamp is None and has_time_window and order_id not in (known_entry_ids | known_protection_ids):
                # Without a timestamp or a tracked order id this fill cannot be
                # safely attributed to this position's lifetime.
                continue
            matched.append(fill)

            fee_obj = fill.get("fee") if isinstance(fill.get("fee"), dict) else {}
            fee_cost = fee_obj.get("cost")
            fee_currency = str(fee_obj.get("currency") or quote).upper()
            price = abs(float(fill.get("price") or 0))
            amount = abs(float(fill.get("amount") or 0))
            if fee_cost not in (None, ""):
                actual_fee_seen = True
                try:
                    cost = abs(float(fee_cost))
                    if fee_currency == quote or fee_currency == "USDT":
                        fees += cost
                    elif fee_currency == base and price > 0:
                        fees += cost * price
                    else:
                        fee_known = False
                except (TypeError, ValueError):
                    fee_known = False
            else:
                estimated_fee_seen = True
                liquidity = str(fill.get("takerOrMaker") or "").lower()
                if liquidity not in ("maker", "taker"):
                    maker_flag = info.get("maker") if info.get("maker") is not None else info.get("isMaker")
                    liquidity = "maker" if maker_flag is True else "taker"
                try:
                    rate = float(fee_rates.get(liquidity) or fee_rates.get("taker") or 0)
                    if rate <= 0 or rate > 0.01:
                        fee_known = False
                    else:
                        fees += amount * price * contract_size * rate
                except (TypeError, ValueError):
                    fee_known = False

            if fill_side == close_side and (reduce_only or has_realized or position_side == wanted or order_id in known_protection_ids):
                closing.append(fill)
                if order_id:
                    close_order_ids.add(order_id)
                order_type = fill.get("type") or info.get("origType") or info.get("orderType") or info.get("stopOrderType")
                if order_type not in (None, ""):
                    close_order_types.add(str(order_type).upper())
                close_order_details.append({
                    "order_id": order_id or None,
                    "type": str(order_type or "").upper() or None,
                    "stop_order_type": info.get("stopOrderType"),
                    "trigger_price": info.get("triggerPrice") or info.get("trigger_price"),
                    "trigger_direction": info.get("triggerDirection") or info.get("trigger_direction"),
                    "reduce_only": reduce_only,
                    "position_idx": info.get("positionIdx"),
                    "order_link_id": info.get("orderLinkId") or info.get("order_link_id"),
                    "timestamp": stamp,
                })

        closed_amount = sum(abs(float(x.get("amount") or 0)) for x in closing)
        if expected_opened > 0 and closed_amount > expected_opened * 1.02:
            return {
                "available": False,
                "reason": "CLOSE_FILL_QUANTITY_EXCEEDS_POSITION",
                "expected_opened_amount": round(expected_opened, 12),
                "observed_closed_amount": round(closed_amount, 12),
                "fill_count": len(closing),
            }
        if expected_opened > 0 and closed_amount < expected_opened * 0.98:
            return {
                "available": False,
                "reason": "CLOSE_FILL_HISTORY_INCOMPLETE",
                "expected_opened_amount": round(expected_opened, 12),
                "observed_closed_amount": round(closed_amount, 12),
                "fill_count": len(closing),
            }

        weighted = sum(abs(float(x.get("amount") or 0)) * float(x.get("price") or 0) for x in closing)
        close_price = weighted / closed_amount if closed_amount > 0 else None
        actual_entry = float(entry_price or execution.get("actual_entry_price") or execution.get("average_price") or 0)
        raw_realized = []
        for fill in closing:
            info = fill.get("info") or {}
            value = next((info.get(k) for k in ("realizedPnl", "closedPnl", "realisedPnl") if info.get(k) not in (None, "")), None)
            if value is not None:
                try:
                    raw_realized.append(float(value))
                except (TypeError, ValueError):
                    pass
        gross = sum(raw_realized) if raw_realized and len(raw_realized) == len(closing) else None
        if gross is None and close_price is not None and actual_entry > 0:
            gross = ((close_price - actual_entry) if wanted == "LONG" else (actual_entry - close_price)) * closed_amount * contract_size

        funding = None
        ledger_fn = getattr(client, "fetch_ledger", None)
        if callable(ledger_fn):
            try:
                ledger = ledger_fn("USDT", since, 1000) or []
                market_id = str(market.get("id") or (str(market.get("base") or "") + str(market.get("quote") or "USDT"))).upper()
                relevant = []
                for item in ledger:
                    if not isinstance(item, dict):
                        continue
                    info = item.get("info") or {}
                    item_symbol = str(info.get("symbol") or item.get("symbol") or "").upper()
                    if item_symbol and item_symbol != market_id:
                        continue
                    stamp = _fill_ms(item)
                    if stamp is None and has_time_window:
                        continue
                    if stamp is not None and ((since_ms is not None and stamp < since_ms - 2000) or (until_ms is not None and stamp > until_ms + 5000)):
                        continue
                    if "fund" in str(item.get("type") or info.get("incomeType") or "").lower():
                        relevant.append(item)
                funding = sum(float(x.get("amount") or 0) for x in relevant)
            except Exception:
                funding = None

        if actual_fee_seen and estimated_fee_seen:
            fee_source = "MIXED_ACTUAL_AND_VENUE_ESTIMATED_FEES"
        elif actual_fee_seen:
            fee_source = "ACTUAL_EXCHANGE_FILL_FEES"
        fee_total = round(fees, 10) if fee_known else None
        net = round(float(gross) - float(fee_total or 0) + float(funding or 0), 8) if gross is not None and fee_total is not None else None
        return {
            "available": bool(closing),
            "closed_amount": round(closed_amount, 12),
            "expected_opened_amount": round(expected_opened, 12) if expected_opened > 0 else None,
            "close_price": round(close_price, 12) if close_price is not None else None,
            "gross_realized_pnl": round(gross, 8) if gross is not None else None,
            "trading_fees": fee_total,
            "fee_rate_source": fee_source,
            "fee_rates_verified": bool((actual_fee_seen and not estimated_fee_seen) or fee_rates.get("verified")),
            "funding_pnl": round(funding, 8) if funding is not None else None,
            "net_realized_pnl": net,
            "fee_data_available": fee_total is not None,
            "funding_data_available": funding is not None,
            "fill_count": len(closing),
            "close_order_ids": sorted(close_order_ids),
            "close_order_types": sorted(close_order_types),
            "close_order_details": close_order_details,
            "accounting_status": "COMPLETE" if net is not None and funding is not None else "PARTIAL",
            "position_window_start_ms": since_ms,
            "position_window_end_ms": until_ms,
        }
    finally:
        try:
            client.close()
        except Exception:
            pass

def update_position_take_profit(
    *, execution: dict, exchange_id: str, mode: str, side: str,
    take_profit: float, amount_fraction: float = 1.0,
    order_slot: str = "tp1", client_factory=None,
) -> dict:
    """Create/replace one reduce-only TP trigger without disturbing other TP levels."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    fraction = float(amount_fraction)
    if not 0 < fraction <= 1:
        raise ValueError("TAKE_PROFIT_AMOUNT_FRACTION_MUST_BE_0_TO_1")
    slot = str(order_slot or "tp1").lower()
    if slot not in ("tp1", "tp2"):
        raise ValueError("INVALID_TAKE_PROFIT_ORDER_SLOT")
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, _ = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        positions = client.fetch_positions([market_symbol])
        wanted = str(side).upper()
        position = next((p for p in positions or [] if str(p.get("symbol")) == market_symbol
                         and str(p.get("side") or "").upper() == wanted
                         and float(p.get("contracts") or 0) > 0), None)
        if not position:
            raise RuntimeError("EXCHANGE_POSITION_NOT_FOUND")
        if not callable(getattr(client, "feature_value", None)) or not client.feature_value(market_symbol, "createOrder", "takeProfitPrice"):
            raise RuntimeError("EXCHANGE_TAKE_PROFIT_UPDATE_UNSUPPORTED")
        raw_amount = float(position.get("contracts") or 0) * fraction
        amount = float(client.amount_to_precision(market_symbol, raw_amount))
        if amount <= 0 or amount > float(position.get("contracts") or 0):
            raise RuntimeError("TAKE_PROFIT_AMOUNT_ROUNDED_INVALID")
        params = _position_params(exchange_id, wanted, "CROSS")
        params["takeProfitPrice"] = client.price_to_precision(market_symbol, float(take_profit))
        from scanner.exchange_adapters import get_exchange_adapter
        if get_exchange_adapter(exchange_id).reduce_only_required:
            params["reduceOnly"] = True
        ids = dict(execution.get("take_profit_order_ids") or {})
        previous_id = ids.get(slot) or (execution.get("take_profit_order_id") if slot == "tp1" else None)
        # Create first. The previous protective order is retained unless the new
        # trigger is accepted by the venue and returns a verifiable order ID.
        order = client.create_order(market_symbol, "market", "sell" if wanted == "LONG" else "buy", amount, None, params)
        order_id = str(order.get("id") or "")
        if not order_id:
            raise RuntimeError("EXCHANGE_RETURNED_NO_TP_ORDER_ID")
        stale = list(execution.get("stale_protection_order_ids") or [])
        if previous_id and str(previous_id) != order_id and not _cancel_order_if_open(client, str(previous_id), market_symbol):
            stale.append(str(previous_id))
        ids[slot] = order_id
        return {"take_profit_order_ids": ids, "take_profit_order_id": ids.get("tp1"),
                "take_profit": float(take_profit), "native_take_profit": True,
                "take_profit_amounts": {**(execution.get("take_profit_amounts") or {}), slot: amount},
                "take_profit_prices": {**(execution.get("take_profit_prices") or {}), slot: float(take_profit)},
                "stale_protection_order_ids": list(dict.fromkeys(stale)),
                "protection_reconcile_pending": bool(stale),
                "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass

def fetch_protection_order_status(*, execution: dict, exchange_id: str, mode: str,
                                   order_id: str, client_factory=None) -> dict:
    """Read a tracked native TP order so VPS recovery can recognize exchange-side fills."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        client.load_markets()
        market_symbol, _ = _symbol_for_market(client, execution.get("symbol") or execution.get("requested_symbol") or "")
        order = _fetch_order(client, str(order_id), market_symbol)
        return {"status": str(order.get("status") or "unknown").lower(),
                "filled": float(order.get("filled") or 0),
                "amount": float(order.get("amount") or 0),
                "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass


def preflight_entry(
    *, exchange_ids: list[str], mode: str, symbol: str, side: str,
    price: float, notional_usd: float, requested_leverage: int,
    use_max_leverage: bool = False,
    margin_mode: str = "CROSS", stop_loss: float | None = None,
    take_profit: float | None = None, client_factory=None,
) -> dict:
    """Read-only exchange readiness check. Does not set leverage or submit/cancel orders."""
    if mode not in ("demo", "live"):
        raise ValueError("Invalid exchange mode")
    if float(price) <= 0 or float(notional_usd) <= 0 or int(requested_leverage) < 1:
        raise ValueError("Invalid preflight price, notional or leverage")
    normalized_side = str(side).upper()
    if normalized_side not in ("LONG", "SHORT") or stop_loss is None or float(stop_loss) <= 0:
        raise ValueError("A valid LONG/SHORT side and Stop Loss are required")
    if (normalized_side == "LONG" and float(stop_loss) >= float(price)) or (normalized_side == "SHORT" and float(stop_loss) <= float(price)):
        raise ValueError("Stop Loss must be on the protective side of the reference price")
    if take_profit is not None and ((normalized_side == "LONG" and float(take_profit) <= float(price)) or (normalized_side == "SHORT" and float(take_profit) >= float(price))):
        raise ValueError("TP2 must be on the profitable side of the reference price")
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    results = {}
    for exchange_id in exchange_ids:
        row = {"exchange": exchange_id, "mode": mode, "status": "REJECTED",
               "requested_notional": round(float(notional_usd), 8)}
        client = None
        try:
            client = client_factory(exchange_id, mode)
            client.load_markets()
            market_symbol, market = _symbol_for_market(client, symbol)
            max_leverage = _max_tier_leverage(client, market_symbol, market, float(notional_usd))
            leverage = int(max_leverage) if use_max_leverage else int(requested_leverage)
            row.update({"symbol": market_symbol, "max_leverage": max_leverage,
                        "requested_leverage": int(requested_leverage),
                        "leverage": leverage, "use_max_leverage": bool(use_max_leverage)})
            if leverage < 1 or leverage > max_leverage:
                raise RuntimeError(f"LEVERAGE_EXCEEDS_EXCHANGE_TIER (max {max_leverage:g}x)")
            if not callable(getattr(client, "feature_value", None)) or not client.feature_value(market_symbol, "createOrder", "stopLoss"):
                raise RuntimeError("NATIVE_ATTACHED_STOP_LOSS_UNSUPPORTED")
            if take_profit is not None and not client.feature_value(market_symbol, "createOrder", "takeProfit"):
                raise RuntimeError("NATIVE_ATTACHED_TAKE_PROFIT_UNSUPPORTED")
            free = _free_usdt(client, exchange_id)
            required = float(notional_usd) / leverage + float(notional_usd) * 0.001
            row.update({"available_usdt": round(free, 8), "margin_required": round(float(notional_usd) / leverage, 8),
                        "required_with_fee_reserve": round(required, 8)})
            if free + 1e-9 < required:
                raise RuntimeError(f"INSUFFICIENT_EXCHANGE_BALANCE (need {required:.4f} USDT; available {free:.4f} USDT)")
            amount, actual_notional, contract_size = _size_order_for_notional(
                client, market_symbol, market, notional_usd, float(price)
            )
            row.update({"status": "READY", "amount": amount, "order_notional": round(actual_notional, 8),
                        "contract_size": contract_size, "protection": "NATIVE_STOP" + ("_AND_TP2" if take_profit is not None else "")})
        except Exception as exc:
            row["reason"] = str(exc)[:240]
        finally:
            if client is not None:
                try: client.close()
                except Exception: pass
        results[exchange_id] = row
    return {"mode": mode, "results": results,
            "ready_count": sum(1 for x in results.values() if x["status"] == "READY")}

def cancel_protection_orders(*, execution: dict, exchange_id: str, mode: str, client_factory=None) -> dict:
    """Cancel tracked and untracked conditional protection for a closed hedge-side position."""
    if client_factory is None:
        from scanner.exchange_manager import create_exchange
        client_factory = create_exchange
    client = client_factory(exchange_id, mode)
    try:
        _load_markets_cached(client, exchange_id, mode)
        market_symbol, market = _symbol_for_market(client, execution.get("symbol") or "")
        wanted_side = str(execution.get("side") or "").upper()
        close_side = "SELL" if wanted_side == "LONG" else ("BUY" if wanted_side == "SHORT" else "")
        ids = [execution.get("stop_order_id"), execution.get("take_profit_order_id"),
               execution.get("native_trailing_order_id")]
        ids.extend((execution.get("take_profit_order_ids") or {}).values())
        ids.extend(execution.get("stale_protection_order_ids") or [])
        stale = []
        handled = set()

        if str(exchange_id).lower() == "binance":
            # USD-M Futures moved STOP/TP/TRAILING conditional orders to Algo Service.
            request = getattr(client, "request", None)
            fetch_algo = getattr(client, "fapiPrivateGetOpenAlgoOrders", None)
            cancel_algo = getattr(client, "fapiPrivateDeleteAlgoOrder", None)
            query_algo = getattr(client, "fapiPrivateGetAlgoOrder", None)
            if not callable(fetch_algo) and callable(request):
                fetch_algo = lambda params: request("openAlgoOrders", "fapiPrivate", "GET", params)
            if not callable(cancel_algo) and callable(request):
                cancel_algo = lambda params: request("algoOrder", "fapiPrivate", "DELETE", params)
            if not callable(query_algo) and callable(request):
                query_algo = lambda params: request("algoOrder", "fapiPrivate", "GET", params)
            algo_rows = None
            if callable(fetch_algo):
                try:
                    algo_rows = fetch_algo({"symbol": market.get("id")}) or []
                    if isinstance(algo_rows, dict):
                        algo_rows = algo_rows.get("orders") or algo_rows.get("data") or []
                except Exception:
                    algo_rows = None

            def _cancel_algo(algo_id: str) -> bool:
                if callable(cancel_algo):
                    try:
                        cancel_algo({"algoId": algo_id})
                        return True
                    except Exception:
                        if callable(query_algo):
                            try:
                                state = query_algo({"algoId": algo_id}) or {}
                                status = str(state.get("algoStatus") or state.get("status") or "").upper()
                                if status in ("CANCELED", "CANCELLED", "EXPIRED", "FINISHED", "TRIGGERED", "REJECTED"):
                                    return True
                            except Exception:
                                pass
                return _cancel_order_if_open(client, algo_id, market_symbol)

            algo_ids = {
                str(row.get("algoId") or row.get("id") or "")
                for row in (algo_rows or []) if isinstance(row, dict)
            } if algo_rows is not None else set()
            for order_id in dict.fromkeys(str(value) for value in ids if value):
                handled.add(order_id)
                if order_id in algo_ids:
                    if not _cancel_algo(order_id):
                        stale.append(order_id)
                elif not _cancel_order_if_open(client, order_id, market_symbol):
                    if callable(query_algo) or callable(cancel_algo):
                        if not _cancel_algo(order_id):
                            stale.append(order_id)
                    else:
                        stale.append(order_id)

            # Catch active Algo protection whose IDs were lost during a restart or TP update.
            conditional_types = {
                "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET",
                "TRAILING_STOP_MARKET",
            }
            if algo_rows is not None and close_side and wanted_side in ("LONG", "SHORT"):
                for row in algo_rows:
                    if not isinstance(row, dict):
                        continue
                    algo_id = str(row.get("algoId") or row.get("id") or "")
                    if not algo_id or algo_id in handled:
                        continue
                    row_side = str(row.get("side") or "").upper()
                    position_side = str(row.get("positionSide") or "").upper()
                    order_type = str(row.get("orderType") or row.get("type") or "").upper()
                    if row_side != close_side or position_side != wanted_side or order_type not in conditional_types:
                        continue
                    handled.add(algo_id)
                    if not _cancel_algo(algo_id):
                        stale.append(algo_id)
            # Verify that the same hedge-side Algo protections are no longer open.
            if callable(fetch_algo) and close_side and wanted_side in ("LONG", "SHORT"):
                try:
                    remaining_rows = fetch_algo({"symbol": market.get("id")}) or []
                    if isinstance(remaining_rows, dict):
                        remaining_rows = remaining_rows.get("orders") or remaining_rows.get("data") or []
                    for row in remaining_rows:
                        if not isinstance(row, dict):
                            continue
                        algo_id = str(row.get("algoId") or row.get("id") or "")
                        row_side = str(row.get("side") or "").upper()
                        position_side = str(row.get("positionSide") or "").upper()
                        order_type = str(row.get("orderType") or row.get("type") or "").upper()
                        if (algo_id and row_side == close_side and position_side == wanted_side
                                and order_type in conditional_types):
                            stale.append(algo_id)
                except Exception:
                    pass
        else:
            for order_id in dict.fromkeys(str(value) for value in ids if value):
                handled.add(order_id)
                if not _cancel_order_if_open(client, order_id, market_symbol):
                    stale.append(order_id)

            # Bybit exposes visible reduce-only triggers through CCXT open orders.
            fetch_open_orders = getattr(client, "fetch_open_orders", None)
            if close_side and wanted_side in ("LONG", "SHORT") and callable(fetch_open_orders):
                try:
                    try:
                        open_orders = fetch_open_orders(market_symbol) or []
                    except TypeError:
                        open_orders = fetch_open_orders() or []
                    for order in open_orders:
                        info = order.get("info") if isinstance(order.get("info"), dict) else {}
                        order_id = str(order.get("id") or "")
                        order_side = str(order.get("side") or "").upper()
                        order_type = str(order.get("type") or info.get("type") or "").lower()
                        reduce_flags = (order.get("reduceOnly"), info.get("reduceOnly"),
                                        info.get("reduce_only"), info.get("closePosition"),
                                        info.get("closeOnTrigger"))
                        reduce_only = any(value is True or str(value).lower() in ("true", "1", "yes")
                                          for value in reduce_flags)
                        conditional = any(token in order_type for token in ("stop", "take", "trail")) or any(
                            info.get(key) not in (None, "", 0, "0", False)
                            for key in ("stopPrice", "triggerPrice", "stopLoss", "takeProfit",
                                        "trailingStop", "activatePrice", "callbackRate"))
                        position_side = str(info.get("positionSide") or info.get("positionIdx") or "").upper()
                        if position_side == "1": position_side = "LONG"
                        elif position_side == "2": position_side = "SHORT"
                        elif position_side in ("0", "BOTH"): position_side = ""
                        if (not order_id or order_id in handled or order_side != close_side
                                or not reduce_only or not conditional
                                or (position_side and position_side != wanted_side)):
                            continue
                        handled.add(order_id)
                        if not _cancel_order_if_open(client, order_id, market_symbol):
                            stale.append(order_id)
                except Exception:
                    pass

        return {"stale_protection_order_ids": list(dict.fromkeys(stale)), "updated_at": _now()}
    finally:
        try: client.close()
        except Exception: pass

"""Credential-safe multi-exchange account connectivity.

Credentials are read only from the local process environment / .env file.
No secret values are returned by any public helper.
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any, Dict

_ROOT = Path(__file__).resolve().parent.parent
_ENV_LOADED = False
_ENV_LOCK = threading.Lock()
_STATUS_CACHE: Dict[str, Dict[str, Any]] = {}
_STATUS_LOCK = threading.RLock()
_CACHE_TTL = 20.0

from scanner.exchange_adapters import exchange_configs, get_exchange_adapter

EXCHANGES = exchange_configs()


def _load_local_env() -> None:
    """Load simple KEY=VALUE entries without overriding real process env vars."""
    global _ENV_LOADED
    if _ENV_LOADED:
        return
    with _ENV_LOCK:
        if _ENV_LOADED:
            return
        path = _ROOT / ".env"
        try:
            for raw in path.read_text(encoding="utf-8").splitlines():
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
        except FileNotFoundError:
            pass
        _ENV_LOADED = True


def load_local_env() -> None:
    """Public bootstrap hook so app-level settings also read the local .env."""
    _load_local_env()


def _credentials(exchange_id: str, mode: str) -> Dict[str, str]:
    _load_local_env()
    prefix = exchange_id.upper()
    mode_prefix = f"{prefix}_{mode.upper()}_"
    # Legacy unqualified variables are treated as LIVE only.
    key = os.getenv(mode_prefix + "API_KEY", "")
    secret = os.getenv(mode_prefix + "SECRET_KEY", "")
    password = os.getenv(mode_prefix + "PASSPHRASE", "")
    if mode == "live":
        key = key or os.getenv(prefix + "_API_KEY", "")
        secret = secret or os.getenv(prefix + "_SECRET_KEY", "")
        password = password or os.getenv(prefix + "_PASSPHRASE", "")
    return {"apiKey": key.strip(), "secret": secret.strip(), "password": password.strip()}


def _classify_error(exc: Exception) -> str:
    message = str(exc).lower()
    if any(x in message for x in ("ip whitelist", "ip address", "ip restriction", "ip not in")):
        return "IP_RESTRICTION"
    try:
        import ccxt
        if isinstance(exc, ccxt.AuthenticationError):
            return "INVALID_API"
        if isinstance(exc, ccxt.PermissionDenied):
            return "PERMISSION_ERROR"
        if isinstance(exc, ccxt.RateLimitExceeded):
            return "RATE_LIMITED"
        if isinstance(exc, ccxt.NetworkError):
            return "NETWORK_ERROR"
    except Exception:
        pass
    if any(x in message for x in ("invalid api", "invalid sign", "signature", "api-key", "api key", "passphrase", "authentication")):
        return "INVALID_API"
    if any(x in message for x in ("permission", "not authorized", "unauthorized", "forbidden")):
        return "PERMISSION_ERROR"
    if "rate limit" in message or "too many requests" in message:
        return "RATE_LIMITED"
    return "CONNECTION_FAILED"


def _safe_error_message(exchange_id: str, mode: str, message: str) -> str:
    credentials = _credentials(exchange_id, mode)
    safe = str(message)
    for secret in credentials.values():
        if secret:
            safe = safe.replace(secret, "[REDACTED]")
    return safe[:240]


def create_exchange(exchange_id: str, mode: str):
    """Create a CCXT client in exactly the requested environment."""
    exchange_id = str(exchange_id or "").lower()
    mode = str(mode or "").lower()
    if exchange_id not in EXCHANGES:
        raise ValueError("Unsupported exchange")
    if mode not in ("demo", "live"):
        raise ValueError("Mode must be demo or live")

    credentials = _credentials(exchange_id, mode)
    if not credentials["apiKey"] or not credentials["secret"]:
        raise RuntimeError("API_NOT_CONFIGURED")
    if EXCHANGES[exchange_id]["passphrase"] and not credentials["password"]:
        raise RuntimeError("PASSPHRASE_NOT_CONFIGURED")

    import ccxt
    adapter = get_exchange_adapter(exchange_id)
    class_name = adapter.ccxt_id
    exchange_class = getattr(ccxt, class_name, None)
    if exchange_class is None:
        raise RuntimeError("INSTALLED_CCXT_MISSING_EXCHANGE_ADAPTER")

    config = {
        **credentials,
        "enableRateLimit": True,
        "timeout": 10000,
        "options": {
            "defaultType": "future" if adapter.ccxt_id == "binanceusdm" else "swap",
            "adjustForTimeDifference": True,
        },
    }
    client = exchange_class(config)

    # Demo is deliberately explicit: never silently fall back to live or testnet.
    if mode == "demo":
        if adapter.demo_mode == "demo_trading":
            # Select the venue's demo environment, not a different testnet.
            enable_demo = getattr(client, "enable_demo_trading", None)
            if not callable(enable_demo):
                raise RuntimeError("CCXT_UPDATE_REQUIRED_FOR_DEMO_TRADING")
            enable_demo(True)
        elif adapter.demo_mode == "sandbox":
            sandbox = getattr(client, "set_sandbox_mode", None)
            if not callable(sandbox):
                raise RuntimeError("CCXT_SANDBOX_NOT_SUPPORTED")
            sandbox(True)
        else:
            raise RuntimeError("EXCHANGE_DEMO_MODE_UNSUPPORTED")
    return client



# Binance Main-account USDⓈ-M Futures commission rates are the single fee
# reference for Paper, Demo, and Live trade accounting. Rates are cached per
# symbol so order/price-update paths never repeatedly call the private API.
_BINANCE_FEE_RATE_CACHE: Dict[str, Dict[str, Any]] = {}
_BINANCE_FEE_RATE_CACHE_LOCK = threading.RLock()
_BINANCE_FEE_RATE_TTL = 3600.0
_BINANCE_FEE_FALLBACK = {"maker": 0.0002, "taker": 0.0005}


def get_binance_main_fee_rates(symbol: str) -> Dict[str, Any]:
    """Return Binance Main USDⓈ-M account commission rates for a symbol.

    A live Binance API key with Futures account-read permission is required
    for the account-specific rate. If it is unavailable, return the documented
    Regular User fallback and clearly mark it as unverified.
    """
    key = str(symbol or "").upper().replace("/", "").replace(":USDT", "").replace(":USD", "").strip()
    if not key:
        key = "DEFAULT"
    now = time.monotonic()
    with _BINANCE_FEE_RATE_CACHE_LOCK:
        cached = _BINANCE_FEE_RATE_CACHE.get(key)
        if cached and now - float(cached.get("_cached_at") or 0) < _BINANCE_FEE_RATE_TTL:
            return {k: v for k, v in cached.items() if not k.startswith("_")}
    result = {
        **_BINANCE_FEE_FALLBACK,
        "source": "BINANCE_REGULAR_USER_FALLBACK",
        "verified": False,
        "symbol": key,
    }
    client = None
    try:
        client = create_exchange("binance", "live")
        client.load_markets()
        market = client.markets_by_id.get(key)
        if not market:
            market = client.market(key)
        market_symbol = market.get("symbol") if isinstance(market, dict) else key
        fetch_fee = getattr(client, "fetch_trading_fee", None)
        if callable(fetch_fee):
            fee = fetch_fee(market_symbol) or {}
            maker = float(fee.get("maker"))
            taker = float(fee.get("taker"))
            if 0 <= maker <= 0.01 and 0 <= taker <= 0.01:
                result = {
                    "maker": maker, "taker": taker,
                    "source": "BINANCE_MAIN_ACCOUNT",
                    "verified": True, "symbol": key,
                }
    except Exception as exc:
        result["error"] = _safe_error_message("binance", "live", str(exc))
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
    with _BINANCE_FEE_RATE_CACHE_LOCK:
        _BINANCE_FEE_RATE_CACHE[key] = {**result, "_cached_at": now}
    return result

def _balance_summary(balance: Dict[str, Any]) -> Dict[str, Any]:
    total = balance.get("total") or {}
    free = balance.get("free") or {}
    used = balance.get("used") or {}
    currency = "USDT"
    return {
        "currency": currency,
        "total": round(float(total.get(currency) or 0), 8),
        "free": round(float(free.get(currency) or 0), 8),
        "used": round(float(used.get(currency) or 0), 8),
    }


def _position_summary(positions: Any) -> list[Dict[str, Any]]:
    rows = []
    for item in positions or []:
        if not isinstance(item, dict):
            continue
        contracts = item.get("contracts")
        try:
            contracts = float(contracts or 0)
        except (TypeError, ValueError):
            contracts = 0.0
        if not contracts:
            continue
        info = item.get("info") or {}
        rows.append({
            "symbol": str(item.get("symbol") or ""),
            "side": str(item.get("side") or "").upper(),
            "contracts": round(contracts, 8),
            "entry_price": item.get("entryPrice"),
            "mark_price": item.get("markPrice"),
            "unrealized_pnl": item.get("unrealizedPnl"),
            "position_value_usdt": abs(float(item.get("notional"))) if item.get("notional") not in (None, "") else None,
            "leverage": item.get("leverage"),
            "liquidation_price": item.get("liquidationPrice"),
            "initial_margin": item.get("initialMargin") or item.get("initialMarginValue"),
            "maintenance_margin": item.get("maintenanceMargin"),
            "margin_mode": item.get("marginMode") or info.get("tradeMode") or info.get("marginMode"),
            "stop_loss": item.get("stopLossPrice") or info.get("stopLoss") or info.get("stopLossPrice"),
            "take_profit": item.get("takeProfitPrice") or info.get("takeProfit") or info.get("takeProfitPrice"),
        })
    return rows[:20]


def _order_summary(orders: Any) -> list[Dict[str, Any]]:
    rows = []
    for item in orders or []:
        if not isinstance(item, dict):
            continue
        info = item.get("info") or {}
        rows.append({
            "id": str(item.get("id") or ""),
            "symbol": str(item.get("symbol") or ""),
            "side": str(item.get("side") or "").upper(),
            "type": str(item.get("type") or "").upper(),
            "price": item.get("price"),
            "trigger_price": item.get("triggerPrice") or item.get("stopPrice") or info.get("triggerPrice") or info.get("stopPrice"),
            "amount": item.get("amount"),
            "filled": item.get("filled"),
            "remaining": item.get("remaining"),
            "average": item.get("average"),
            "cost": item.get("cost"),
            "fee_cost": ((item.get("fee") or {}).get("cost") if isinstance(item.get("fee"), dict) else None) or info.get("commission") or info.get("execFee"),
            "realized_pnl": info.get("realizedPnl") or info.get("closedPnl") or info.get("realisedPnl"),
            "reduce_only": bool(item.get("reduceOnly") or info.get("reduceOnly") or info.get("reduce_only")),
            "position_side": info.get("positionSide") or info.get("positionIdx"),
            "status": str(item.get("status") or "").upper(),
            "timestamp": item.get("timestamp"),
        })
    return rows[:10]


def _optional_account_data(client, exchange_id: str, mode: str) -> Dict[str, Any]:
    data = {"positions": [], "open_orders": [], "recent_orders": [],
            "positions_available": False, "orders_available": False,
            "positions_error": None, "orders_error": None, "recent_orders_error": None}
    fetch_positions = getattr(client, "fetch_positions", None)
    if callable(fetch_positions):
        try:
            data["positions"] = _position_summary(fetch_positions())
            for position in data["positions"]:
                try:
                    market = client.market(position["symbol"]) if callable(getattr(client, "market", None)) else {}
                    contract_size = float((market or {}).get("contractSize") or 1)
                    entry_price = float(position.get("entry_price") or 0)
                    mark_price = float(position.get("mark_price") or 0)
                    # Prefer the exchange-reported notional; otherwise estimate current
                    # position value from mark price (entry is only a last-resort fallback).
                    reported_value = position.get("position_value_usdt")
                    calculated_value = abs(float(reported_value)) if reported_value not in (None, "") else (
                        float(position["contracts"]) * contract_size * (mark_price or entry_price)
                    ) if (mark_price > 0 or entry_price > 0) else None
                    if calculated_value is not None:
                        position["position_value_usdt"] = round(calculated_value, 8)
                except (TypeError, ValueError, KeyError):
                    pass
            data["positions_available"] = True
        except Exception as exc:
            data["positions_error"] = _safe_error_message(exchange_id, mode, str(exc))
    fetch_open_orders = getattr(client, "fetch_open_orders", None)
    if callable(fetch_open_orders):
        try:
            data["open_orders"] = _order_summary(fetch_open_orders())
            data["orders_available"] = True
        except Exception as exc:
            data["orders_error"] = _safe_error_message(exchange_id, mode, str(exc))
    fetch_closed_orders = getattr(client, "fetch_closed_orders", None)
    if callable(fetch_closed_orders):
        try:
            closed_orders = _order_summary(fetch_closed_orders(None, None, 30))
            data["recent_orders"] = closed_orders[:10]
            data["recent_closes"] = [x for x in closed_orders if x.get("reduce_only") or x.get("realized_pnl") is not None][:10]
        except Exception as exc:
            data["recent_orders_error"] = _safe_error_message(exchange_id, mode, str(exc))
            data["recent_closes_error"] = data["recent_orders_error"]
    fetch_my_trades = getattr(client, "fetch_my_trades", None)
    if callable(fetch_my_trades):
        try:
            fills = fetch_my_trades(None, None, 20) or []
            data["recent_fills"] = [{
                "id": str(x.get("id") or ""), "order_id": str(x.get("order") or ""),
                "symbol": str(x.get("symbol") or ""), "side": str(x.get("side") or "").upper(),
                "price": x.get("price"), "amount": x.get("amount"), "cost": x.get("cost"),
                "fee_cost": ((x.get("fee") or {}).get("cost") if isinstance(x.get("fee"), dict) else None) or (x.get("info") or {}).get("commission") or (x.get("info") or {}).get("execFee"),
                "realized_pnl": (x.get("info") or {}).get("realizedPnl") or (x.get("info") or {}).get("closedPnl"),
                "timestamp": x.get("timestamp"), "reduce_only": bool(x.get("reduceOnly") or (x.get("info") or {}).get("reduceOnly")),
                "position_side": (x.get("info") or {}).get("positionSide") or (x.get("info") or {}).get("positionIdx"),
            } for x in fills[-20:]][::-1]
            close_fills = []
            for fill in data["recent_fills"]:
                position_side = str(fill.get("position_side") or "").upper()
                if position_side == "1": position_side = "LONG"
                elif position_side == "2": position_side = "SHORT"
                close_side = "SELL" if position_side == "LONG" else ("BUY" if position_side == "SHORT" else "")
                if fill.get("reduce_only") or fill.get("realized_pnl") is not None or (close_side and fill.get("side") == close_side):
                    close_fills.append({
                        "id": fill.get("id"), "order_id": fill.get("order_id"),
                        "symbol": fill.get("symbol"), "side": fill.get("side"),
                        "type": "MARKET", "status": "FILLED",
                        "price": fill.get("price"), "average": fill.get("price"),
                        "filled": fill.get("amount"), "amount": fill.get("amount"),
                        "fee_cost": fill.get("fee_cost"), "realized_pnl": fill.get("realized_pnl"),
                        "reduce_only": fill.get("reduce_only"), "timestamp": fill.get("timestamp"),
                    })
            if close_fills:
                existing = data.get("recent_closes") or []
                known = {str(x.get("id") or x.get("order_id") or "") for x in existing}
                data["recent_closes"] = (existing + [x for x in close_fills
                                            if str(x.get("id") or x.get("order_id") or "") not in known])[:10]
        except Exception as exc:
            data["recent_fills_error"] = _safe_error_message(exchange_id, mode, str(exc))
    return data


def check_connection(exchange_id: str, mode: str, force: bool = False, include_account_data: bool = False) -> Dict[str, Any]:
    """Validate credentials by reading the private account balance."""
    cache_key = f"{exchange_id}:{mode}"
    now = time.time()
    with _STATUS_LOCK:
        cached = _STATUS_CACHE.get(cache_key)
        if cached and not force and now - cached.get("_checked_at", 0) < _CACHE_TTL and (not include_account_data or "positions" in cached):
            return {k: v for k, v in cached.items() if not k.startswith("_")}

    result: Dict[str, Any] = {
        "exchange": exchange_id,
        "mode": mode,
        "status": "NOT_CONFIGURED",
        "message": "API credentials have not been added",
        "balance": None,
        "checked_at": int(now),
    }
    try:
        client = create_exchange(exchange_id, mode)
        balance = client.fetch_balance()
        result.update({
            "status": "CONNECTED",
            "message": "API authentication successful",
            "balance": _balance_summary(balance),
        })
        if include_account_data:
            result.update(_optional_account_data(client, exchange_id, mode))
    except Exception as exc:
        message = str(exc)
        if message == "API_NOT_CONFIGURED":
            result.update(status="NOT_CONFIGURED", message="API key and secret are missing")
        elif message == "PASSPHRASE_NOT_CONFIGURED":
            result.update(status="NOT_CONFIGURED", message="API passphrase is missing")
        elif message == "CCXT_UPDATE_REQUIRED_FOR_DEMO_TRADING":
            result.update(status="UNSUPPORTED", message="Installed ccxt is too old for native Demo Trading; upgrade to the required version")
        elif message == "INSTALLED_CCXT_MISSING_EXCHANGE_ADAPTER":
            result.update(status="UNSUPPORTED", message="Installed ccxt does not include this exchange adapter")
        else:
            result.update(status=_classify_error(exc), message=_safe_error_message(exchange_id, mode, message))
    result["_checked_at"] = now
    with _STATUS_LOCK:
        _STATUS_CACHE[cache_key] = result
    return {k: v for k, v in result.items() if not k.startswith("_")}


def invalidate_status(exchange_id: str | None = None) -> None:
    with _STATUS_LOCK:
        if exchange_id:
            for mode in ("demo", "live"):
                _STATUS_CACHE.pop(f"{exchange_id}:{mode}", None)
        else:
            _STATUS_CACHE.clear()


def public_exchange_config() -> Dict[str, Any]:
    return {
        key: {
            "label": value["label"],
            "products": list(value["products"]),
            "passphrase_required": value["passphrase"],
        }
        for key, value in EXCHANGES.items()
    }

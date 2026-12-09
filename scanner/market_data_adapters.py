"""Public market-data adapter registry with explicit REST and WebSocket capabilities.

Public clients do not require exchange API keys. WebSocket streaming is opt-in and
uses CCXT Pro when installed; callers must keep a REST fallback for unsupported venues.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict


@dataclass(frozen=True)
class MarketDataAdapterSpec:
    exchange_id: str
    ccxt_id: str
    default_type: str = "swap"
    supports_rest_ticker: bool = True
    supports_rest_ohlcv: bool = True
    supports_websocket: bool = True

    def create_rest_client(self, ccxt_module=None):
        if ccxt_module is None:
            import ccxt as ccxt_module
        exchange_class = getattr(ccxt_module, self.ccxt_id, None)
        if exchange_class is None:
            raise RuntimeError(f"CCXT_MARKET_DATA_ADAPTER_UNAVAILABLE:{self.ccxt_id}")
        return exchange_class({
            "enableRateLimit": True,
            "timeout": 4000,
            "options": {"defaultType": self.default_type},
        })

    def create_websocket_client(self, ccxt_pro_module=None):
        if not self.supports_websocket:
            raise RuntimeError("WEBSOCKET_MARKET_DATA_UNSUPPORTED")
        if ccxt_pro_module is None:
            try:
                import ccxt.pro as ccxt_pro_module
            except Exception as exc:
                raise RuntimeError("CCXT_PRO_NOT_INSTALLED; use REST market-data fallback") from exc
        exchange_class = getattr(ccxt_pro_module, self.ccxt_id, None)
        if exchange_class is None:
            raise RuntimeError(f"CCXT_PRO_MARKET_DATA_ADAPTER_UNAVAILABLE:{self.ccxt_id}")
        return exchange_class({
            "enableRateLimit": True,
            "timeout": 4000,
            "options": {"defaultType": self.default_type},
        })


# This registry intentionally includes public context venues as well as the two
# authenticated execution venues. Public-data coverage and trade capability are
# separate concerns and must not be conflated.
_SPECS: Dict[str, MarketDataAdapterSpec] = {
    "binance": MarketDataAdapterSpec("binance", "binanceusdm", "future"),
    "binanceusdm": MarketDataAdapterSpec("binanceusdm", "binanceusdm", "future"),
    "bybit": MarketDataAdapterSpec("bybit", "bybit", "swap"),
    "okx": MarketDataAdapterSpec("okx", "okx", "swap"),
    "gateio": MarketDataAdapterSpec("gateio", "gateio", "swap"),
    "mexc": MarketDataAdapterSpec("mexc", "mexc", "swap"),
    "kucoinfutures": MarketDataAdapterSpec("kucoinfutures", "kucoinfutures", "swap"),
    "hyperliquid": MarketDataAdapterSpec("hyperliquid", "hyperliquid", "swap"),
}


def get_market_data_adapter(exchange_id: str) -> MarketDataAdapterSpec:
    key = str(exchange_id or "").strip().lower()
    try:
        return _SPECS[key]
    except KeyError:
        raise ValueError(f"Market-data adapter is not registered: {key or 'empty'}") from None


def register_market_data_adapter(spec: MarketDataAdapterSpec) -> None:
    key = str(spec.exchange_id or "").strip().lower()
    if not key or key != spec.exchange_id:
        raise ValueError("Market-data adapter ID must be a non-empty lowercase key")
    if not spec.ccxt_id:
        raise ValueError("CCXT market-data client ID is required")
    _SPECS[key] = spec


def list_market_data_adapters() -> dict[str, MarketDataAdapterSpec]:
    return dict(_SPECS)


def create_public_market_data_client(exchange_id: str, ccxt_module=None) -> Any:
    return get_market_data_adapter(exchange_id).create_rest_client(ccxt_module)


def create_websocket_market_data_client(exchange_id: str, ccxt_pro_module=None) -> Any:
    return get_market_data_adapter(exchange_id).create_websocket_client(ccxt_pro_module)

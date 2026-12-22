"""Declarative exchange adapter registry shared by execution and account clients.

Adding a venue starts with a spec here. Venue-specific behavior is explicit;
unsupported protection capabilities are never silently advertised as available.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict


@dataclass(frozen=True)
class ExchangeAdapterSpec:
    exchange_id: str
    label: str
    ccxt_id: str
    products: tuple[str, ...]
    passphrase: bool = False
    demo_mode: str = "sandbox"  # sandbox | demo_trading
    position_mode: str = "generic"  # generic | binance_hedge | bybit_hedge
    reduce_only_required: bool = True
    native_stop_mode: str = "trigger_order"  # trigger_order | position
    native_trailing_mode: str = "unsupported"  # unsupported | binance_order | bybit_position

    def position_params(self, side: str) -> dict:
        normalized = str(side or "").upper()
        if normalized not in ("LONG", "SHORT"):
            raise ValueError("Position side must be LONG or SHORT")
        if self.position_mode == "bybit_hedge":
            return {"positionIdx": 1 if normalized == "LONG" else 2}
        if self.position_mode == "binance_hedge":
            return {"positionSide": normalized}
        return {}

    def leverage_already_set(self, error: Exception) -> bool:
        message = str(error).lower()
        return self.exchange_id == "bybit" and "110043" in message and "leverage not modified" in message

    def public_config(self) -> dict:
        return {
            "label": self.label,
            "ccxt_id": self.ccxt_id,
            "passphrase": self.passphrase,
            "demo_method": self.demo_mode,
            "products": list(self.products),
        }


_ADAPTERS: Dict[str, ExchangeAdapterSpec] = {
    "binance": ExchangeAdapterSpec(
        exchange_id="binance", label="Binance", ccxt_id="binanceusdm",
        products=("Spot", "USDT-M Futures"), demo_mode="sandbox",
        position_mode="binance_hedge", reduce_only_required=False,
        native_stop_mode="trigger_order", native_trailing_mode="binance_order",
    ),
    "bybit": ExchangeAdapterSpec(
        exchange_id="bybit", label="Bybit", ccxt_id="bybit",
        products=("Spot", "USDT Perpetual"), demo_mode="demo_trading",
        position_mode="bybit_hedge", reduce_only_required=True,
        native_stop_mode="position", native_trailing_mode="bybit_position",
    ),
}


def get_exchange_adapter(exchange_id: str) -> ExchangeAdapterSpec:
    key = str(exchange_id or "").strip().lower()
    try:
        return _ADAPTERS[key]
    except KeyError:
        raise ValueError(f"Unsupported exchange adapter: {key or 'empty'}") from None


def list_exchange_adapters() -> dict[str, ExchangeAdapterSpec]:
    return dict(_ADAPTERS)


def exchange_configs() -> dict:
    return {key: spec.public_config() for key, spec in _ADAPTERS.items()}

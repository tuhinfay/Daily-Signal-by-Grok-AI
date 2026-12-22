import unittest

from scanner.exchange_adapters import (
    ExchangeAdapterSpec, exchange_configs, get_exchange_adapter,
)


class ExchangeAdapterRegistryTests(unittest.TestCase):
    def test_existing_venues_keep_expected_hedge_parameters(self):
        self.assertEqual(get_exchange_adapter("binance").position_params("LONG"), {"positionSide": "LONG"})
        self.assertEqual(get_exchange_adapter("binance").position_params("SHORT"), {"positionSide": "SHORT"})
        self.assertEqual(get_exchange_adapter("bybit").position_params("LONG"), {"positionIdx": 1})
        self.assertEqual(get_exchange_adapter("bybit").position_params("SHORT"), {"positionIdx": 2})

    def test_adapter_registry_exposes_only_explicitly_supported_capabilities(self):
        self.assertEqual(get_exchange_adapter("binance").native_trailing_mode, "binance_order")
        self.assertEqual(get_exchange_adapter("bybit").native_trailing_mode, "bybit_position")
        self.assertEqual(get_exchange_adapter("bybit").native_stop_mode, "position")
        self.assertEqual(set(exchange_configs()), {"binance", "bybit"})

    def test_generic_future_adapter_has_no_false_native_trailing_claim(self):
        generic = ExchangeAdapterSpec(
            exchange_id="sample", label="Sample", ccxt_id="sample",
            products=("USDT Perpetual",), native_trailing_mode="unsupported",
        )
        self.assertEqual(generic.position_params("LONG"), {})
        self.assertFalse(generic.reduce_only_required is False)
        self.assertEqual(generic.native_trailing_mode, "unsupported")

    def test_unknown_exchange_is_rejected_until_registered(self):
        with self.assertRaisesRegex(ValueError, "Unsupported exchange adapter"):
            get_exchange_adapter("not-registered")


if __name__ == "__main__":
    unittest.main()


def test_binance_spot_product_is_available_without_changing_futures_adapter():
    spec = get_exchange_adapter("binance")
    assert "Spot" in spec.products
    assert "USDT-M Futures" in spec.products
    assert spec.ccxt_id == "binanceusdm"

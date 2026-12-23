import unittest
from unittest.mock import patch
from types import SimpleNamespace

from scanner.market_data_adapters import (
    MarketDataAdapterSpec, create_public_market_data_client,
    create_websocket_market_data_client, get_market_data_adapter,
)


class FakeExchange:
    def __init__(self, config):
        self.config = config


class MarketDataAdapterTests(unittest.TestCase):
    def test_binance_and_bybit_public_market_data_adapters_are_registered(self):
        self.assertEqual(get_market_data_adapter("binance").ccxt_id, "binanceusdm")
        self.assertEqual(get_market_data_adapter("bybit").ccxt_id, "bybit")

    def test_rest_client_uses_public_rate_limited_configuration(self):
        module = SimpleNamespace(sample=FakeExchange)
        spec = MarketDataAdapterSpec("sample", "sample", "swap")
        client = spec.create_rest_client(module)
        self.assertTrue(client.config["enableRateLimit"])
        self.assertEqual(client.config["options"]["defaultType"], "swap")
        self.assertNotIn("apiKey", client.config)

    def test_missing_public_adapter_is_negative_cached(self):
        from scanner import multi_exchange_data
        exchange_id = "missing_test_adapter"
        multi_exchange_data._clients.pop(exchange_id, None)
        multi_exchange_data._client_failures.pop(exchange_id, None)
        with patch("scanner.market_data_adapters.create_public_market_data_client", side_effect=RuntimeError("CCXT_MARKET_DATA_ADAPTER_UNAVAILABLE")) as factory:
            self.assertIsNone(multi_exchange_data._client(exchange_id))
            self.assertIsNone(multi_exchange_data._client(exchange_id))
            self.assertEqual(factory.call_count, 1)
        multi_exchange_data._client_failures.pop(exchange_id, None)
    def test_websocket_factory_requires_explicit_ccxt_pro_adapter(self):
        spec = MarketDataAdapterSpec("sample", "sample", supports_websocket=False)
        with self.assertRaisesRegex(RuntimeError, "WEBSOCKET_MARKET_DATA_UNSUPPORTED"):
            spec.create_websocket_client(SimpleNamespace(sample=FakeExchange))

    def test_websocket_factory_uses_ccxt_pro_client_when_registered(self):
        module = SimpleNamespace(sample=FakeExchange)
        spec = MarketDataAdapterSpec("sample", "sample")
        client = spec.create_websocket_client(module)
        self.assertTrue(client.config["enableRateLimit"])


if __name__ == "__main__":
    unittest.main()

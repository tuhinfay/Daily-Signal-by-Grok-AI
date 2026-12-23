import unittest

from scanner.execution_manager import _size_order_for_notional


class _SizingClient:
    precisionMode = None

    def amount_to_precision(self, symbol, amount):
        return f"{float(amount):.3f}"


class EntrySizingRegressionTests(unittest.TestCase):
    def setUp(self):
        self.client = _SizingClient()
        self.market = {
            "contractSize": 1,
            "precision": {"amount": 3},
            "limits": {
                "amount": {"min": 0.001, "max": 100000},
                "cost": {"min": 5, "max": 1000000},
            },
        }

    def test_quantity_is_recalculated_when_market_price_changes(self):
        requested_notional = 100.0
        old_amount, old_value, _ = _size_order_for_notional(
            self.client, "BTC/USDT:USDT", self.market, requested_notional, 100.0
        )
        latest_amount, latest_value, _ = _size_order_for_notional(
            self.client, "BTC/USDT:USDT", self.market, requested_notional, 110.0
        )
        self.assertNotEqual(old_amount, latest_amount)
        self.assertAlmostEqual(old_amount, 1.0)
        self.assertAlmostEqual(latest_amount, 0.909)
        self.assertAlmostEqual(latest_value, 99.99, places=6)
        self.assertAlmostEqual(old_value, 100.0, places=6)

    def test_latest_quote_rechecks_market_minimum_and_amount_limits(self):
        with self.assertRaisesRegex(RuntimeError, "BELOW_MINIMUM_NOTIONAL"):
            _size_order_for_notional(
                self.client, "BTC/USDT:USDT", self.market, 4.0, 100.0
            )
        restrictive = {**self.market, "limits": {
            "amount": {"min": 0.001, "max": 0.5},
            "cost": {"min": 5, "max": 1000000},
        }}
        with self.assertRaisesRegex(RuntimeError, "ABOVE_MAXIMUM_AMOUNT"):
            _size_order_for_notional(
                self.client, "BTC/USDT:USDT", restrictive, 100.0, 100.0
            )


if __name__ == "__main__":
    unittest.main()

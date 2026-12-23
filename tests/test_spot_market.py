import unittest

from scanner.spot_market import _spot_symbol


class SpotMarketTests(unittest.TestCase):
    def test_accepts_active_spot_usdt_market(self):
        market = {"base": "SOL", "quote": "USDT", "spot": True, "active": True}
        self.assertEqual(_spot_symbol(market), "SOLUSDT")

    def test_rejects_non_spot_or_non_usdt_markets(self):
        self.assertIsNone(_spot_symbol({"base": "BTC", "quote": "USDT", "spot": False, "active": True}))
        self.assertIsNone(_spot_symbol({"base": "BTC", "quote": "BTC", "spot": True, "active": True}))
        self.assertIsNone(_spot_symbol({"base": "BTC", "quote": "USDT", "spot": True, "active": False}))

    def test_rejects_stablecoin_and_fiat_bases(self):
        for base in ("USDC", "FDUSD", "DAI", "EUR"):
            with self.subTest(base=base):
                self.assertIsNone(_spot_symbol({"base": base, "quote": "USDT", "spot": True, "active": True}))

    def test_rejects_leveraged_token_pairs(self):
        for base in ("BTCUP", "BTCDOWN", "ETHBULL", "ETHBEAR", "BTC2L", "BTC3S"):
            with self.subTest(base=base):
                self.assertIsNone(_spot_symbol({"base": base, "quote": "USDT", "spot": True, "active": True}))


if __name__ == "__main__":
    unittest.main()
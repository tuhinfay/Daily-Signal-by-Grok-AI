import os
import unittest
from unittest.mock import patch

import pandas as pd

from scanner.us_stocks import (
    STOCK_UNIVERSE,
    StockDataError,
    _headers,
    _to_four_hour,
    provider_status,
)


class USStockScannerTests(unittest.TestCase):
    def test_curated_us_equity_universe_contains_major_nasdaq_and_nyse_names(self):
        self.assertIn("AAPL", STOCK_UNIVERSE)
        self.assertIn("NVDA", STOCK_UNIVERSE)
        self.assertIn("JPM", STOCK_UNIVERSE)
        self.assertGreaterEqual(len(STOCK_UNIVERSE), 25)

    def test_provider_reports_missing_credentials_without_claiming_available(self):
        with patch.dict(os.environ, {}, clear=True):
            status = provider_status()
            self.assertFalse(status["configured"])
            self.assertFalse(status["available"])
            with self.assertRaises(StockDataError):
                _headers()

    def test_provider_defaults_to_iex_feed(self):
        with patch.dict(os.environ, {"ALPACA_API_KEY_ID": "test", "ALPACA_API_SECRET_KEY": "test"}, clear=True):
            self.assertEqual(provider_status()["feed"], "iex")

    def test_hourly_bars_can_be_resampled_to_four_hour_bars(self):
        index = pd.date_range("2024-06-03T13:30:00Z", periods=12, freq="h")
        frame = pd.DataFrame({
            "open": range(100, 112),
            "high": range(101, 113),
            "low": range(99, 111),
            "close": range(100, 112),
            "volume": [10] * 12,
        }, index=index)
        result = _to_four_hour(frame)
        self.assertFalse(result.empty)
        self.assertIn("close", result.columns)
        self.assertTrue((result["volume"] > 0).all())


if __name__ == "__main__":
    unittest.main()

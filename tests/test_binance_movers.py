import unittest

from scanner.binance_client import BinanceClient


class FakeFuturesExchange:
    def __init__(self):
        self.exchange_info_calls = 0
        self.ticker_calls = 0

    def fapiPublicGetExchangeInfo(self):
        self.exchange_info_calls += 1
        return {
            "symbols": [
                {"symbol": "BTCUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "PERPETUAL", "status": "TRADING"},
                {"symbol": "ETHUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "PERPETUAL", "status": "TRADING"},
                {"symbol": "XRPUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "PERPETUAL", "status": "TRADING"},
                {"symbol": "ADAUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "PERPETUAL", "status": "TRADING"},
                {"symbol": "BTCUSDC", "quoteAsset": "USDC", "marginAsset": "USDC",
                 "contractType": "PERPETUAL", "status": "TRADING"},
                {"symbol": "OLDUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "CURRENT_QUARTER", "status": "TRADING"},
                {"symbol": "HALTEDUSDT", "quoteAsset": "USDT", "marginAsset": "USDT",
                 "contractType": "PERPETUAL", "status": "SETTLING"},
            ]
        }

    def fapiPublicGetTicker24hr(self):
        self.ticker_calls += 1
        return [
            {"symbol": "BTCUSDT", "priceChangePercent": "8.25",
             "quoteVolume": "500000000", "lastPrice": "100.0100"},
            {"symbol": "ETHUSDT", "priceChangePercent": "-10.5",
             "quoteVolume": "300000000", "lastPrice": "2000.00"},
            {"symbol": "XRPUSDT", "priceChangePercent": "12.75",
             "quoteVolume": "100000000", "lastPrice": "0.5000"},
            {"symbol": "ADAUSDT", "priceChangePercent": "-4.0",
             "quoteVolume": "50000000", "lastPrice": "0.4000"},
            {"symbol": "BTCUSDC", "priceChangePercent": "30",
             "quoteVolume": "900000000", "lastPrice": "100"},
            {"symbol": "OLDUSDT", "priceChangePercent": "99",
             "quoteVolume": "900000000", "lastPrice": "100"},
            {"symbol": "HALTEDUSDT", "priceChangePercent": "99",
             "quoteVolume": "900000000", "lastPrice": "100"},
            {"symbol": "MISSINGUSDT", "priceChangePercent": "99",
             "quoteVolume": "900000000", "lastPrice": "100"},
            {"symbol": "BADUSDT", "priceChangePercent": "NaN",
             "quoteVolume": "100", "lastPrice": "1"},
            {"symbol": "ZEROUSDT", "priceChangePercent": "5",
             "quoteVolume": "100", "lastPrice": "0"},
        ]


class BinanceFuturesMoversTests(unittest.TestCase):
    def _client(self):
        client = BinanceClient.__new__(BinanceClient)
        client.exchange = FakeFuturesExchange()
        client.rate_limited = False
        return client

    def test_movers_rank_only_active_usd_m_perpetual_contracts(self):
        client = self._client()

        result = client.get_movers(top_n=2, min_volume=999_000_000_000)

        self.assertEqual([row["symbol"] for row in result["gainers"]],
                         ["BTCUSDC", "XRPUSDT"])
        self.assertEqual([row["symbol"] for row in result["losers"]],
                         ["ETHUSDT", "ADAUSDT"])
        self.assertEqual(result["gainers"][0]["price_text"], "0.5000")
        self.assertEqual(result["gainers"][0]["period"], "rolling 24h")
        self.assertEqual(client.exchange.exchange_info_calls, 1)
        self.assertEqual(client.exchange.ticker_calls, 1)

    def test_zero_limit_and_rate_limited_state_return_empty_lists(self):
        client = self._client()
        self.assertEqual(client.get_movers(top_n=0), {"gainers": [], "losers": []})

        client.rate_limited = True
        self.assertEqual(client.get_movers(top_n=10), {"gainers": [], "losers": []})
        self.assertEqual(client.exchange.exchange_info_calls, 0)
        self.assertEqual(client.exchange.ticker_calls, 0)


if __name__ == "__main__":
    unittest.main()

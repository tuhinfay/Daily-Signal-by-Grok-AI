import asyncio
import unittest

import api


class ExchangeApiIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.originals = {}
        for name in (
            "_get_exchange_ui_state", "_account", "_trades", "_calc_equity",
            "_update_trade_liquidation_fields", "_freeze_trade_market_context",
        ):
            self.originals[name] = getattr(api, name)
        self.original_db = (api.db.save_trade, api.db.save_trades_and_account)
        self.original_entry = api.execution_manager.execute_entry
        self.original_add = api.execution_manager.execute_add
        self.original_reduce = api.execution_manager.execute_reduce

        exchange_ids = list(api.exchange_manager.EXCHANGES)
        api._get_exchange_ui_state = lambda: {
            "mode": "demo",
            "enabled": {key: key in ("binance", "bybit") for key in exchange_ids},
        }
        api._account = {"balance": 1000.0, "equity": 1000.0, "start_balance": 1000.0, "realized_pnl": 0.0}
        api._trades = {}
        api._calc_equity = lambda: None
        api._update_trade_liquidation_fields = lambda trade: None
        api._freeze_trade_market_context = lambda trade: trade.update({
            "closed_indicator_snapshot": {"timeframe_trends": dict(trade.get("timeframe_trends") or {})},
            "closed_indicator_snapshot_at": "2026-01-01T00:00:00+00:00",
        })
        api.db.save_trade = lambda *args, **kwargs: None
        api.db.save_trades_and_account = lambda *args, **kwargs: None

    def tearDown(self):
        for name, value in self.originals.items():
            setattr(api, name, value)
        api.db.save_trade, api.db.save_trades_and_account = self.original_db
        api.execution_manager.execute_entry = self.original_entry
        api.execution_manager.execute_add = self.original_add
        api.execution_manager.execute_reduce = self.original_reduce

    def test_partial_rejection_dca_and_close_are_exchange_routed(self):
        api.execution_manager.execute_entry = lambda **kwargs: {
            "mode": "demo",
            "success_count": 1,
            "results": {
                "binance": {
                    "exchange": "binance", "status": "OPEN", "order_id": "bg-1",
                    "symbol": "BTC/USDT:USDT", "leverage": 10, "max_leverage": 125,
                    "requested_notional": 100, "actual_notional": 100,
                    "amount": 1, "margin_required": 10, "filled_amount": 1,
                },
                "bybit": {
                    "exchange": "bybit", "status": "REJECTED",
                    "reason": "INSUFFICIENT_EXCHANGE_BALANCE", "requested_notional": 100,
                },
            },
        }
        body = api.TradeCreate(
            symbol="BTCUSDT", side="LONG", entry=100, stop_loss=95,
            tp1=110, tp2=120, leverage=10, amount_usd=100, margin_mode="ISOLATED",
        )
        created = api.create_trade(body)
        self.assertTrue(created["ok"])
        trade = created["trade"]
        self.assertEqual(trade["status"], "OPEN")
        self.assertEqual(trade["exchange_executions"]["binance"]["status"], "OPEN")
        self.assertEqual(trade["exchange_executions"]["bybit"]["status"], "REJECTED")

        api.execution_manager.execute_add = lambda **kwargs: {
            "status": "OPEN", "order_id": "bg-dca", "symbol": "BTC/USDT:USDT",
            "requested_notional": 50, "filled_amount": 0.5, "average_price": 100,
            "actual_position_amount": 1.5, "actual_entry_price": 100, "leverage": 10,
        }
        dca = asyncio.run(api.dca_trade(trade["id"], api.DcaBody(amount_usd=50, price=100)))
        self.assertTrue(dca["ok"])
        self.assertEqual(len(trade["exchange_executions"]["binance"]["add_orders"]), 1)

        api.execution_manager.execute_reduce = lambda **kwargs: {
            "status": "CLOSED", "close_order_id": "bg-close",
            "closed_amount": 1.5, "remaining_amount": 0,
        }
        closed = asyncio.run(api.close_trade(trade["id"]))
        self.assertTrue(closed["ok"])
        self.assertEqual(closed["trade"]["status"], "CLOSED")


    def test_auto_dca_isolates_one_exchange_failure(self):
        def execute_add(**kwargs):
            if kwargs["exchange_id"] == "binance":
                raise RuntimeError("SYMBOL_NOT_SUPPORTED")
            return {
                "status": "OPEN", "order_id": "bybit-dca", "symbol": "BTC/USDT:USDT",
                "filled_amount": 0.25, "average_price": 100,
                "filled_notional": 25, "actual_position_amount": 1.25,
                "actual_entry_price": 100, "leverage": 10,
            }

        api.execution_manager.execute_add = execute_add
        trade = {
            "id": "auto-dca-test", "symbol": "BTCUSDT", "side": "LONG",
            "exchange_mode": "demo",
            "exchange_executions": {
                "binance": {"status": "OPEN"},
                "bybit": {"status": "OPEN"},
            },
        }
        result = api._execute_exchange_add(trade, 25, 100, auto_dca=True)
        self.assertTrue(result["ok"])
        self.assertEqual(result["results"]["binance"]["status"], "REJECTED")
        self.assertIn("SYMBOL_NOT_SUPPORTED", result["results"]["binance"]["reason"])
        self.assertEqual(result["results"]["bybit"]["status"], "OPEN")
        self.assertTrue(trade["exchange_executions"]["bybit"]["add_orders"][0]["auto_dca"])
        self.assertTrue(trade["exchange_executions"]["bybit"]["add_orders"][0]["dca_batch_id"])

    def test_all_exchange_rejections_include_venue_reason(self):
        api.execution_manager.execute_entry = lambda **kwargs: {
            "mode": "demo",
            "success_count": 0,
            "results": {
                "binance": {
                    "exchange": "binance",
                    "status": "REJECTED",
                    "reason": "No active USDT perpetual market for BULLAUSDT",
                },
            },
        }
        result = api._execute_exchange_entry({
            "symbol": "BULLAUSDT", "side": "LONG", "entry": 10.0,
            "notional": 50.0, "leverage": 10, "stop_loss": 9.0,
            "tp2": 12.0, "margin_mode": "ISOLATED",
        })
        self.assertFalse(result["ok"])
        self.assertIn("BINANCE: No active USDT perpetual market for BULLAUSDT", result["error"])
        self.assertEqual(
            result["exchange_results"]["binance"]["reason"],
            "No active USDT perpetual market for BULLAUSDT",
        )


if __name__ == "__main__":
    unittest.main()

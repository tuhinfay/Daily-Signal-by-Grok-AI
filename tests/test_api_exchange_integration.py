import asyncio
import unittest
from unittest.mock import patch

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
        self.original_cleanup = api.execution_manager.cancel_protection_orders
        api.execution_manager.cancel_protection_orders = lambda **kwargs: {
            "stale_protection_order_ids": [], "updated_at": "test"
        }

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
        api.execution_manager.cancel_protection_orders = self.original_cleanup

    def test_top_mover_social_posting_defaults_off_with_bangladesh_range(self):
        settings = api._social_publishing_defaults()
        self.assertFalse(settings["mover_posting_enabled"])
        self.assertEqual(settings["mover_posting_mode"], "schedule")
        self.assertEqual(settings["mover_posting_start"], "06:00")
        self.assertEqual(settings["mover_posting_end"], "00:00")
        self.assertEqual(settings["mover_posting_universe"], "both")

    def test_top_mover_social_posting_settings_restore_independently(self):
        import json
        saved = {"mover_posting_enabled": True, "mover_posting_universe": "losers",
                 "mover_posting_mode": "always", "mover_posting_start": "07:15",
                 "mover_posting_end": "22:45"}
        with patch.object(api.db, "get_meta", return_value=json.dumps(saved)):
            settings = api._get_social_publishing_settings()
        self.assertTrue(settings["mover_posting_enabled"])
        self.assertEqual(settings["mover_posting_universe"], "losers")
        self.assertEqual(settings["mover_posting_mode"], "always")
        self.assertEqual(settings["mover_posting_start"], "07:15")
        self.assertEqual(settings["mover_posting_end"], "22:45")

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
        dca = api.dca_trade(trade["id"], api.DcaBody(amount_usd=50, price=100))
        self.assertTrue(dca["ok"])
        self.assertTrue(dca["exchange_placing"])
        import time
        deadline = time.time() + 3
        while (len(trade["exchange_executions"]["binance"].get("add_orders") or []) < 1
               or trade.get("exchange_action_in_progress") == "DCA") and time.time() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(trade["exchange_executions"]["binance"]["add_orders"]), 1)
        self.assertNotEqual(trade.get("exchange_action_in_progress"), "DCA")

        api.execution_manager.execute_reduce = lambda **kwargs: {
            "status": "CLOSED", "close_order_id": "bg-close",
            "closed_amount": 1.5, "remaining_amount": 0,
        }
        closed = api.close_trade(trade["id"])
        self.assertTrue(closed["ok"])
        self.assertTrue(closed.get("closing"))
        import time
        deadline = time.time() + 3
        while trade.get("status") != "CLOSED" and time.time() < deadline:
            time.sleep(0.01)
        self.assertEqual(trade["status"], "CLOSED")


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

    def test_manual_trailing_change_updates_exchange_and_persists_failed_venue_for_retry(self):
        trade = {
            "id": "trailing-update-test", "status": "OPEN", "symbol": "BTCUSDT",
            "side": "LONG", "entry": 100.0, "current_price": 105.0,
            "stop_loss": 95.0, "tp1": 110.0, "tp2": 120.0,
            "callback_rate": 0.5, "trailing_pct": 0.5,
            "exchange_mode": "demo",
            "exchange_executions": {
                "binance": {"status": "OPEN", "native_trailing": True,
                            "native_trailing_callback_rate": 0.5,
                            "native_trailing_requested_activation_price": 100.0,
                            "native_trailing_amount": 1.0},
                "bybit": {"status": "OPEN", "native_trailing": True,
                          "native_trailing_callback_rate": 0.5,
                          "native_trailing_requested_activation_price": 100.0},
            },
        }
        api._trades = {trade["id"]: trade}
        original = api.execution_manager.update_position_trailing
        calls = []

        def update(**kwargs):
            calls.append(kwargs)
            if kwargs["exchange_id"] == "bybit":
                raise RuntimeError("temporary venue error")
            return {
                "native_trailing": True,
                "native_trailing_callback_rate": kwargs["callback_rate"],
                "native_trailing_requested_activation_price": kwargs["activation_price"],
                "native_trailing_amount": 1.0,
            }

        api.execution_manager.update_position_trailing = update
        try:
            result = asyncio.run(api.update_trade(
                trade["id"], api.TradeUpdate(callback_rate=0.8)))
        finally:
            api.execution_manager.update_position_trailing = original

        self.assertEqual(result.status_code, 409)
        self.assertEqual(trade["callback_rate"], 0.8)
        self.assertEqual(trade["exchange_executions"]["binance"]["native_trailing_callback_rate"], 0.8)
        self.assertIn("bybit", result.body.decode("utf-8"))
        self.assertEqual(len(calls), 2)
        self.assertTrue(api._native_trailing_config_needs_update(
            trade["exchange_executions"]["bybit"], "bybit", 0.8, 100.0, 1.0))

    def test_activation_only_edit_updates_exchange_trailing_configuration(self):
        trade = {
            "id": "trailing-activation-test", "status": "OPEN", "symbol": "BTCUSDT",
            "side": "LONG", "entry": 100.0, "current_price": 105.0,
            "stop_loss": 95.0, "tp1": 110.0, "tp2": 120.0,
            "callback_rate": 0.5, "trailing_pct": 0.5,
            "exchange_mode": "demo",
            "exchange_executions": {
                "binance": {"status": "OPEN", "native_trailing": True,
                            "native_trailing_callback_rate": 0.5,
                            "native_trailing_requested_activation_price": 100.0,
                            "native_trailing_amount": 1.0},
            },
        }
        api._trades = {trade["id"]: trade}
        original = api.execution_manager.update_position_trailing
        calls = []
        api.execution_manager.update_position_trailing = lambda **kwargs: (
            calls.append(kwargs) or {
                "native_trailing": True,
                "native_trailing_callback_rate": kwargs["callback_rate"],
                "native_trailing_requested_activation_price": kwargs["activation_price"],
                "native_trailing_amount": 1.0,
            }
        )
        try:
            result = asyncio.run(api.update_trade(
                trade["id"], api.TradeUpdate(trailing_activation_price=102.0)))
        finally:
            api.execution_manager.update_position_trailing = original
        self.assertTrue(result["ok"])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["activation_price"], 102.0)
        self.assertEqual(trade["trailing_activation_price"], 102.0)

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



    def test_paper_fee_ledger_is_idempotent_and_uses_position_notional(self):
        trade = {"id": "paper-fee", "symbol": "BTCUSDT", "side": "LONG", "status": "OPEN"}
        with patch.object(api, "_binance_main_fee_rates", return_value={
            "maker": 0.0002, "taker": 0.0005,
            "source": "BINANCE_MAIN_ACCOUNT", "verified": True,
        }):
            first = api._record_paper_trade_fee(trade, 100.0, "taker", "entry:paper-fee")
            duplicate = api._record_paper_trade_fee(trade, 100.0, "taker", "entry:paper-fee")
        self.assertAlmostEqual(first, 0.05)
        self.assertEqual(duplicate, 0.0)
        self.assertAlmostEqual(trade["trading_fees_usdt"], 0.05)
        self.assertEqual(len(trade["fee_ledger"]), 1)
        self.assertAlmostEqual(api._account["balance"], 999.95)
        self.assertAlmostEqual(api._account["realized_pnl"], -0.05)

    def test_paper_dca_persists_trade_and_updated_account_snapshot_atomically(self):
        trade = {
            "id": "paper-dca-account", "symbol": "BTCUSDT", "side": "LONG",
            "status": "OPEN", "entry": 100.0, "current_price": 102.0,
            "qty": 1.0, "notional": 100.0, "margin": 10.0,
            "leverage": 10, "unrealized_pnl": 2.0, "margin_mode": "CROSS",
        }
        api._trades = {trade["id"]: trade}
        api._calc_equity = self.originals["_calc_equity"]
        persisted = []
        api.db.save_trades_and_account = lambda trades, account: persisted.append((list(trades), dict(account)))

        result = api.dca_trade(trade["id"], api.DcaBody(amount_usd=50, price=100))

        self.assertTrue(result["ok"])
        self.assertAlmostEqual(trade["qty"], 1.5)
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0][0][0]["id"], trade["id"])
        self.assertAlmostEqual(trade["trading_fees_usdt"], 0.025)
        self.assertAlmostEqual(persisted[0][1]["equity"], 1001.98)


    def test_paper_close_queues_social_post_and_persists_account_atomically(self):
        trade = {
            "id": "paper-close-account", "symbol": "BTCUSDT", "side": "LONG",
            "status": "OPEN", "entry": 100.0, "current_price": 105.0,
            "qty": 1.0, "unrealized_pnl": 5.0, "margin_mode": "CROSS",
        }
        api._trades = {trade["id"]: trade}
        api._calc_equity = self.originals["_calc_equity"]
        persisted, events = [], []
        api.db.save_trades_and_account = lambda trades, account: persisted.append((list(trades), dict(account)))
        original_enqueue = api.social_publishing.enqueue_auto_event
        original_publish = api.social_publishing.publish_auto_event
        api.social_publishing.enqueue_auto_event = lambda event, payload: events.append((event, payload["id"]))
        api.social_publishing.publish_auto_event = lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("paper close must not publish synchronously")
        )
        try:
            result = api.close_trade(trade["id"])
        finally:
            api.social_publishing.enqueue_auto_event = original_enqueue
            api.social_publishing.publish_auto_event = original_publish

        self.assertTrue(result["ok"])
        self.assertEqual(trade["status"], "CLOSED")
        self.assertAlmostEqual(trade["trading_fees_usdt"], 0.0525)
        self.assertAlmostEqual(api._account["balance"], 1004.95)
        self.assertAlmostEqual(api._account["realized_pnl"], 4.95)
        self.assertEqual(events, [("closed", trade["id"])])
        self.assertEqual(len(persisted), 1)
        self.assertAlmostEqual(persisted[0][1]["equity"], 1004.95)


    def test_exchange_close_runs_venues_in_parallel(self):
        from threading import Barrier
        barrier = Barrier(2, timeout=3)
        original_cancel = api._cancel_exchange_pending
        original_reduce = api.execution_manager.execute_reduce
        original_history = api.execution_manager.fetch_position_close_summary
        api._cancel_exchange_pending = lambda trade: {"ok": True}
        calls = []

        def reduce(**kwargs):
            calls.append(kwargs["exchange_id"])
            barrier.wait()
            return {"status": "CLOSED", "closed_amount": 1.0, "remaining_amount": 0.0,
                    "estimated_realized_pnl": 1.0}

        api.execution_manager.execute_reduce = reduce
        api.execution_manager.fetch_position_close_summary = lambda **kwargs: {"available": False}
        trade = {
            "id": "parallel-close-test", "symbol": "BTCUSDT", "side": "LONG",
            "exchange_mode": "demo",
            "exchange_executions": {
                "binance": {"status": "OPEN", "symbol": "BTC/USDT:USDT"},
                "bybit": {"status": "OPEN", "symbol": "BTC/USDT:USDT"},
            },
        }
        try:
            result = api._execute_exchange_reduce(trade, fraction=1.0)
        finally:
            api._cancel_exchange_pending = original_cancel
            api.execution_manager.execute_reduce = original_reduce
            api.execution_manager.fetch_position_close_summary = original_history
        self.assertTrue(result["ok"], result)
        self.assertCountEqual(calls, ["binance", "bybit"])
        self.assertEqual(trade["exchange_executions"]["binance"]["status"], "CLOSED")
        self.assertEqual(trade["exchange_executions"]["bybit"]["status"], "CLOSED")

    def test_manual_exchange_close_is_offloaded_from_event_loop(self):
        import threading
        import asyncio
        trade = {
            "id": "threaded-close-test", "symbol": "BTCUSDT", "side": "LONG",
            "status": "OPEN", "entry": 100.0, "current_price": 101.0,
            "exchange_accounting_enabled": True,
            "exchange_executions": {"binance": {"status": "OPEN"}},
        }
        api._trades = {trade["id"]: trade}
        caller_thread = threading.get_ident()
        execution_threads = []
        execution_done = threading.Event()
        original_reduce = api._execute_exchange_reduce

        def reduce(target, fraction=1.0):
            execution_threads.append(threading.get_ident())
            target["exchange_executions"]["binance"].update({
                "status": "CLOSED", "net_realized_pnl": 1.0,
                "actual_closed_amount": 1.0, "actual_close_price": 101.0,
            })
            execution_done.set()
            return {"ok": True, "failures": {}, "remaining": 0}

        api._execute_exchange_reduce = reduce
        try:
            result = api.close_trade(trade["id"])
            self.assertTrue(result["closing"])
            self.assertTrue(execution_done.wait(timeout=2))
            import time
            deadline = time.time() + 2
            while trade.get("status") != "CLOSED" and time.time() < deadline:
                time.sleep(0.01)
        finally:
            api._execute_exchange_reduce = original_reduce
        self.assertTrue(result["ok"])
        self.assertEqual(len(execution_threads), 1)
        self.assertEqual(trade["status"], "CLOSED")
        self.assertNotEqual(execution_threads[0], caller_thread)
        self.assertAlmostEqual(api._account["balance"], 1001.0)
        self.assertAlmostEqual(api._account["realized_pnl"], 1.0)


    def test_exchange_realized_pnl_is_applied_once_and_late_venue_data_is_incremental(self):
        trade = {
            "id": "accounting-idempotency-test",
            "exchange_accounting_enabled": True,
            "exchange_executions": {
                "binance": {"status": "OPEN", "net_realized_pnl": 1.25},
                "bybit": {"status": "OPEN", "net_realized_pnl": None},
            },
        }
        first = api._apply_exchange_realized_accounting(trade)
        repeated = api._apply_exchange_realized_accounting(trade)
        self.assertAlmostEqual(first, 1.25)
        self.assertAlmostEqual(repeated, 0.0)
        self.assertAlmostEqual(api._account["balance"], 1001.25)
        self.assertAlmostEqual(api._account["realized_pnl"], 1.25)

        trade["exchange_executions"]["bybit"]["net_realized_pnl"] = -0.25
        correction = api._apply_exchange_realized_accounting(trade)
        self.assertAlmostEqual(correction, -0.25)
        self.assertAlmostEqual(api._account["balance"], 1001.0)
        self.assertAlmostEqual(api._account["realized_pnl"], 1.0)


    def test_account_stats_include_realized_pnl_from_open_partial_exchange_trade(self):
        api._trades = {
            "partial-open": {
                "id": "partial-open", "status": "OPEN",
                "realized_pnl": 3.75, "unrealized_pnl": 1.25,
            },
            "exchange-open": {
                "id": "exchange-open", "status": "OPEN",
                "realized_pnl": 99.0, "pnl_sync_pending": True,
                "exchange_executions": {
                    "binance": {"status": "OPEN", "net_realized_pnl": 2.0},
                },
                "unrealized_pnl": 0.0,
            },
            "closed": {
                "id": "closed", "status": "CLOSED",
                "realized_pnl": 2.0, "hit": "TP1",
            },
        }
        stats = api._stats()
        self.assertAlmostEqual(stats["total_pnl"], 7.75)
        self.assertAlmostEqual(stats["realized_open_pnl"], 5.75)
        self.assertAlmostEqual(stats["unrealized_pnl"], 1.25)


    def test_closed_exchange_stats_ignore_estimate_until_fills_are_synced(self):
        trade = {
            "id": "pending-close", "status": "CLOSED",
            "realized_pnl": 99.0, "estimated_exchange_realized_pnl": 99.0,
            "pnl_sync_pending": True,
            "exchange_executions": {
                "binance": {"status": "CLOSED", "net_realized_pnl": 1.25},
                "bybit": {"status": "CLOSED", "net_realized_pnl": None},
            },
        }
        self.assertAlmostEqual(api._closed_trade_pnl(trade), 1.25)


    def test_legacy_closed_exchange_pnl_is_baselined_without_retroactive_balance_credit(self):
        trade = {
            "id": "legacy-accounting-baseline",
            "exchange_executions": {
                "binance": {"status": "CLOSED", "net_realized_pnl": 25.0},
            },
        }
        delta = api._apply_exchange_realized_accounting(trade)
        self.assertEqual(delta, 0.0)
        self.assertAlmostEqual(api._account["balance"], 1000.0)
        self.assertAlmostEqual(trade["exchange_accounted_realized_pnl"], 25.0)


    def test_exchange_close_reason_matches_native_trailing_and_tp_order_ids(self):
        trade = {
            "side": "LONG", "entry": 100.0, "initial_stop_loss": 95.0,
            "stop_loss": 95.0, "tp2": 120.0, "trailing_active": True,
            "exchange_executions": {"binance": {
                "status": "CLOSED", "native_trailing_order_id": "trail-123",
                "take_profit_order_ids": {"tp1": "tp1-123", "tp2": "tp2-123"},
                "close_order_ids": ["trail-123"],
            }},
        }
        self.assertEqual(api._infer_exchange_close_reason(trade, 101.0), "TP_TRAILING")
        trade["exchange_executions"]["binance"]["close_order_ids"] = ["tp2-123"]
        self.assertEqual(api._infer_exchange_close_reason(trade, 107.0), "TP2")

        trade["exchange_executions"]["binance"].update({
            "stop_order_id": "sl-123", "close_order_ids": ["sl-123"],
        })
        trade["stop_loss"] = 102.0
        self.assertEqual(api._infer_exchange_close_reason(trade, 101.5), "TP_TRAILING")
        trade["stop_loss"] = 95.0
        trade["trailing_active"] = False
        self.assertEqual(api._infer_exchange_close_reason(trade, 94.9), "SL")

        trade["exchange_executions"]["binance"].update({
            "stop_order_id": None, "close_order_ids": [],
            "close_order_types": ["TAKE_PROFIT_MARKET"],
        })
        self.assertEqual(api._infer_exchange_close_reason(trade, 120.0), "TP2")


    def test_exchange_close_cleans_tracked_protection_and_infers_exit_reason(self):
        original_pending = api._cancel_exchange_pending
        original_reduce = api.execution_manager.execute_reduce
        original_cleanup = api.execution_manager.cancel_protection_orders
        cleanup_calls = []
        api._cancel_exchange_pending = lambda trade: {"ok": True}
        api.execution_manager.execute_reduce = lambda **kwargs: {
            "status": "CLOSED", "close_order_id": "close-1",
            "closed_amount": 1.0, "remaining_amount": 0.0,
            "stale_protection_orders": ["sl-1", "tp-1", "trail-1"],
        }
        def cleanup(**kwargs):
            cleanup_calls.append(kwargs["execution"])
            return {"stale_protection_order_ids": [], "updated_at": "test"}
        api.execution_manager.cancel_protection_orders = cleanup
        trade = {
            "id": "protection-cleanup-test", "symbol": "BTCUSDT", "side": "LONG",
            "exchange_mode": "demo",
            "exchange_executions": {"binance": {
                "status": "OPEN", "symbol": "BTC/USDT:USDT",
                "stop_order_id": "sl-1", "take_profit_order_id": "tp-1",
                "native_trailing_order_id": "trail-1",
            }},
        }
        try:
            result = api._execute_exchange_reduce(trade, fraction=1.0)
        finally:
            api._cancel_exchange_pending = original_pending
            api.execution_manager.execute_reduce = original_reduce
            api.execution_manager.cancel_protection_orders = original_cleanup
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(cleanup_calls), 1)
        self.assertEqual(cleanup_calls[0]["side"], "LONG")
        row = trade["exchange_executions"]["binance"]
        self.assertFalse(row["protection_reconcile_pending"])
        self.assertEqual(row["stale_protection_order_ids"], [])

    def test_exchange_close_reason_preserves_opposite_signal_and_native_trailing(self):
        opposite = {
            "side": "LONG", "entry": 100.0, "hit": "AUTO_SIGNAL_EXIT",
            "exit_reason_detail": "Strong opposite SHORT signal (score 88, threshold 75)",
        }
        self.assertEqual(api._infer_exchange_close_reason(opposite, 99.0), "OPPOSITE_SIGNAL_EXIT")
        native_trailing = {
            "side": "LONG", "entry": 100.0,
            "exchange_executions": {"bybit": {
                "status": "CLOSED", "native_trailing": True,
                "native_trailing_activation_reached": True,
                "native_trailing_requested_activation_price": 101.0,
            }},
        }
        self.assertEqual(api._infer_exchange_close_reason(native_trailing, 101.2), "TP_TRAILING")

    def test_exchange_close_reason_uses_tp_sl_and_trailing_levels(self):
        base = {
            "side": "LONG", "entry": 100.0, "initial_stop_loss": 95.0,
            "stop_loss": 108.0, "tp1": 110.0, "tp2": 120.0,
            "trailing_active": True,
        }
        self.assertEqual(api._infer_exchange_close_reason(base, 108.0), "TP_TRAILING")
        self.assertEqual(api._infer_exchange_close_reason(base, 111.0), "TP1")
        base["stop_loss"] = 95.0
        self.assertEqual(api._infer_exchange_close_reason(base, 94.9), "SL")
        self.assertEqual(api._infer_exchange_close_reason({**base, "tp2": 120.0}, 120.1), "TP2")

    def test_overlapping_exchange_actions_for_one_trade_are_rejected(self):
        import threading
        trade = {"id": "action-lock-test"}
        started = threading.Event()
        release = threading.Event()
        original = api._execute_exchange_add_unlocked
        result_rows = []

        def slow_add(target, notional, price, auto_dca=False):
            started.set()
            release.wait(timeout=3)
            return {"ok": True}

        api._execute_exchange_add_unlocked = slow_add
        worker = threading.Thread(
            target=lambda: result_rows.append(api._execute_exchange_add(trade, 10, 100)))
        try:
            worker.start()
            self.assertTrue(started.wait(timeout=2))
            duplicate = api._execute_exchange_add(trade, 10, 100)
            self.assertFalse(duplicate["ok"])
            self.assertIn("already running", duplicate["error"])
            release.set()
            worker.join(timeout=3)
            self.assertFalse(worker.is_alive())
            self.assertEqual(result_rows, [{"ok": True}])
        finally:
            release.set()
            api._execute_exchange_add_unlocked = original

if __name__ == "__main__":
    unittest.main()


class ExchangePositionPollingThrottleTests(unittest.TestCase):


    def test_native_exchange_tp1_fill_emits_one_win_event_only_after_all_venues_fill(self):
        from unittest.mock import patch

        trade = {
            "id": "native-tp1-win-test", "symbol": "BTCUSDT", "side": "LONG",
            "exchange_mode": "demo", "status": "OPEN", "entry": 100.0,
            "tp1": 110.0,
            "exchange_executions": {
                "binance": {
                    "status": "OPEN", "actual_position_amount": 0.0,
                    "take_profit_order_ids": {"tp1": "binance-tp1"},
                },
                "bybit": {
                    "status": "OPEN", "actual_position_amount": 0.0,
                    "take_profit_order_ids": {"tp1": "bybit-tp1"},
                },
            },
        }
        venue_status = {"binance": "filled", "bybit": "open"}
        queued = []

        def order_status(**kwargs):
            return {"status": venue_status[kwargs["exchange_id"]]}

        with patch.object(api.execution_manager, "fetch_protection_order_status", side_effect=order_status), \
             patch.object(api.social_publishing, "enqueue_auto_event",
                          side_effect=lambda event, payload: queued.append((event, payload["id"]))):
            api._sync_exchange_take_profits(trade, only_slots=("tp1",))
            self.assertFalse(trade.get("tp1_filled", False))
            self.assertEqual(queued, [])

            venue_status["bybit"] = "filled"
            api._sync_exchange_take_profits(trade, only_slots=("tp1",))
            self.assertTrue(trade["tp1_filled"])
            self.assertEqual(queued, [("win", "native-tp1-win-test")])

            api._sync_exchange_take_profits(trade, only_slots=("tp1",))
            self.assertEqual(queued, [("win", "native-tp1-win-test")])



    def test_open_exchange_position_reconciliation_is_throttled_to_ten_seconds(self):
        from datetime import datetime, timedelta, timezone

        now = datetime(2026, 12, 18, 4, 0, tzinfo=timezone.utc)
        row = {"position_checked_at": (now - timedelta(seconds=9)).isoformat()}
        self.assertFalse(api._exchange_position_poll_due(row, now=now))
        row["position_checked_at"] = (now - timedelta(seconds=10)).isoformat()
        self.assertTrue(api._exchange_position_poll_due(row, now=now))
        row["position_checked_at"] = "invalid timestamp"
        self.assertTrue(api._exchange_position_poll_due(row, now=now))
        self.assertTrue(api._exchange_position_poll_due({}, now=now))



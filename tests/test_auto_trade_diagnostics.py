import unittest
from unittest.mock import patch
from datetime import datetime, timezone

from fastapi.responses import JSONResponse

import api


class AutoTradeDiagnosticsTests(unittest.TestCase):

    def test_legacy_auto_trade_config_restores_unrestricted_mover_universe(self):
        restored = api._restore_auto_trade_config('{"enabled": true}')
        self.assertTrue(restored["enabled"])
        self.assertEqual(restored["mover_universe"], "all")
        explicit = api._restore_auto_trade_config('{"mover_universe": "both"}')
        self.assertEqual(explicit["mover_universe"], "both")
        invalid = api._restore_auto_trade_config('{"mover_universe": "unexpected"}')
        self.assertEqual(invalid["mover_universe"], "all")

    def test_auto_trade_save_defaults_missing_or_invalid_mover_universe_to_all(self):
        with patch.object(api, "_bot_config", {}), patch.object(api.db, "set_meta"):
            result = api.set_auto_trade({})
            self.assertTrue(result["ok"])
            self.assertEqual(result["config"]["mover_universe"], "all")
            result = api.set_auto_trade({"mover_universe": "invalid"})
            self.assertTrue(result["ok"])
            self.assertEqual(result["config"]["mover_universe"], "all")

    def test_normal_dict_result_is_preserved(self):
        payload = {"ok": True, "trade": {"id": "abc"}}
        parsed, status = api._auto_trade_result_payload(payload)
        self.assertEqual(parsed, payload)
        self.assertIsNone(status)

    def test_json_response_rejection_is_decoded(self):
        response = JSONResponse(
            {"ok": False, "error": "All enabled exchanges rejected this order",
             "exchange_results": {"binance": {"status": "REJECTED", "reason": "BELOW_MINIMUM_NOTIONAL"}}},
            status_code=409,
        )
        parsed, status = api._auto_trade_result_payload(response)
        self.assertEqual(status, 409)
        self.assertFalse(parsed["ok"])
        self.assertEqual(parsed["exchange_results"]["binance"]["reason"], "BELOW_MINIMUM_NOTIONAL")

    def test_engine_reports_selected_demo_exchange(self):
        with patch.object(api, "_enabled_exchange_state",
                          return_value=({"mode": "demo", "enabled": {"binance": True}}, ["binance"])):
            info = api._auto_trade_engine_info()
        self.assertEqual(info["engine"], "MULTI_EXCHANGE_DEMO")
        self.assertEqual(info["execution_mode"], "EXCHANGE")
        self.assertEqual(info["enabled_exchanges"], ["binance"])

    def test_engine_reports_paper_when_no_exchange_enabled(self):
        with patch.object(api, "_enabled_exchange_state",
                          return_value=({"mode": "demo", "enabled": {"binance": False}}, [])):
            info = api._auto_trade_engine_info()
        self.assertEqual(info["engine"], "SIMULATED_PAPER_ONLY")
        self.assertEqual(info["execution_mode"], "PAPER")

    def test_manual_open_positions_do_not_consume_auto_bot_quota(self):
        cfg = {
            "enabled": True, "symbols": "", "min_score": 75, "min_quality": "A",
            "amount_usd": 50, "max_open": 1, "trailing_pct": 0, "exit_on_opposite": False,
            "trade_style": "scalp", "cooldown_minutes": 0, "max_symbol_trades_day": 3,
            "max_daily_loss_pct": 2, "min_rr": 1.5, "direction": "both",
            "advanced_enabled": False, "dca_enabled": False,
        }
        signal = {
            "symbol": "BTCUSDT", "side": "LONG", "score": 90, "quality": "A+",
            "styles": ["scalp"], "rr": 2.0, "market_price": 100.0,
            "entry": 100.0, "stop_loss": 95.0, "tp1": 110.0, "tp2": 115.0,
            "max_leverage": 20,
        }
        manual_positions = {
            "manual-1": {"id": "manual-1", "symbol": "ETHUSDT", "side": "LONG", "status": "OPEN"},
            "manual-2": {"id": "manual-2", "symbol": "SOLUSDT", "side": "SHORT", "status": "OPEN"},
        }
        with (
            patch.object(api, "_bot_config", cfg),
            patch.object(api, "_trades", manual_positions),
            patch.object(api, "_account", {"balance": 1000, "start_balance": 1000, "realized_pnl": 0, "equity": 1000}),
            patch.object(api, "_cache", {"prices": {"BTCUSDT": 100.0}}),
            patch.object(api, "_symbol_leverage_cap", return_value=20),
            patch.object(api, "_auto_trade_engine_info", return_value={
                "engine": "MULTI_EXCHANGE_DEMO", "execution_mode": "EXCHANGE",
                "mode": "demo", "enabled_exchanges": ["binance"],
            }),
            patch.object(api.execution_manager, "get_market_universe", return_value={
                "binance": {"markets": {"BTCUSDT": {"min_cost": 5, "min_amount": 0.001, "contract_size": 1}}}
            }),
            patch.object(api, "create_trade", return_value={"ok": False, "error": "mock rejection"}) as create_mock,
            patch.object(api, "_calc_equity", return_value=None),
            patch.object(api.db, "save_account", return_value=None),
            patch.object(api, "_store_auto_trade_runtime",
                         side_effect=lambda data: setattr(api, "_auto_trade_runtime", dict(data))),
        ):
            api._run_paper_auto_bot([signal])
            runtime = api._auto_trade_runtime
        create_mock.assert_called_once()
        self.assertEqual(runtime["attempted"], 1)

    def test_auto_bot_records_jsonresponse_exchange_rejection(self):
        cfg = {
            "enabled": True, "symbols": "", "min_score": 75, "min_quality": "A",
            "amount_usd": 50, "max_open": 2, "trailing_pct": 0, "exit_on_opposite": False,
            "trade_style": "scalp", "cooldown_minutes": 0, "max_symbol_trades_day": 3,
            "max_daily_loss_pct": 2, "min_rr": 1.5, "direction": "both",
            "advanced_enabled": False, "dca_enabled": False,
        }
        signal = {
            "symbol": "BTCUSDT", "side": "LONG", "score": 90, "quality": "A+",
            "styles": ["scalp"], "rr": 2.0, "market_price": 100.0,
            "entry": 100.0, "stop_loss": 95.0, "tp1": 110.0, "tp2": 115.0,
            "max_leverage": 20,
        }
        rejection = JSONResponse(
            {"ok": False, "error": "All enabled exchanges rejected this order",
             "exchange_results": {"binance": {"status": "REJECTED", "reason": "BELOW_MINIMUM_NOTIONAL"}}},
            status_code=409,
        )
        with (
            patch.object(api, "_bot_config", cfg),
            patch.object(api, "_trades", {}),
            patch.object(api, "_account", {"balance": 1000, "start_balance": 1000, "realized_pnl": 0, "equity": 1000}),
            patch.object(api, "_cache", {"prices": {"BTCUSDT": 100.0}}),
            patch.object(api, "_symbol_leverage_cap", return_value=20),
            patch.object(api, "_auto_trade_engine_info", return_value={
                "engine": "MULTI_EXCHANGE_DEMO", "execution_mode": "EXCHANGE",
                "mode": "demo", "enabled_exchanges": ["binance"],
            }),
            patch.object(api.execution_manager, "get_market_universe", return_value={
                "binance": {"markets": {"BTCUSDT": {"min_cost": 5, "min_amount": 0.001, "contract_size": 1}}}
            }),
            patch.object(api, "create_trade", return_value=rejection),
            patch.object(api, "_calc_equity", return_value=None),
            patch.object(api.db, "save_account", return_value=None),
            patch.object(api, "_store_auto_trade_runtime",
                         side_effect=lambda data: setattr(api, "_auto_trade_runtime", dict(data))),
        ):
            api._run_paper_auto_bot([signal])
            runtime = api._auto_trade_runtime
        self.assertEqual(runtime["status"], "REJECTED")
        self.assertEqual(runtime["attempted"], 1)
        self.assertEqual(runtime["rejections"][-1]["exchange_results"]["binance"]["reason"],
                         "BELOW_MINIMUM_NOTIONAL")

    def test_auto_bot_skips_symbols_not_listed_on_enabled_exchange(self):
        cfg = {
            "enabled": True, "symbols": "", "min_score": 75, "min_quality": "A",
            "amount_usd": 50, "max_open": 2, "trailing_pct": 0, "exit_on_opposite": False,
            "trade_style": "scalp", "cooldown_minutes": 0, "max_symbol_trades_day": 3,
            "max_daily_loss_pct": 2, "min_rr": 1.5, "direction": "both",
            "advanced_enabled": False, "dca_enabled": False,
        }
        signal = {
            "symbol": "FIGHTUSDT", "side": "LONG", "score": 90, "quality": "A+",
            "styles": ["scalp"], "rr": 2.0, "market_price": 1.0,
            "entry": 1.0, "stop_loss": 0.9, "tp1": 1.2, "tp2": 1.3,
            "max_leverage": 20,
        }
        with (
            patch.object(api, "_bot_config", cfg),
            patch.object(api, "_trades", {}),
            patch.object(api, "_account", {"balance": 1000, "start_balance": 1000, "realized_pnl": 0, "equity": 1000}),
            patch.object(api, "_cache", {"prices": {"FIGHTUSDT": 1.0}}),
            patch.object(api, "_auto_trade_engine_info", return_value={
                "engine": "MULTI_EXCHANGE_DEMO", "execution_mode": "EXCHANGE",
                "mode": "demo", "enabled_exchanges": ["binance"],
            }),
            patch.object(api.execution_manager, "get_market_universe", return_value={"binance": {"markets": {}}}),
            patch.object(api, "create_trade") as create_mock,
            patch.object(api, "_calc_equity", return_value=None),
            patch.object(api.db, "save_account", return_value=None),
            patch.object(api, "_store_auto_trade_runtime",
                         side_effect=lambda data: setattr(api, "_auto_trade_runtime", dict(data))),
        ):
            api._run_paper_auto_bot([signal])
            runtime = api._auto_trade_runtime
        create_mock.assert_not_called()
        self.assertEqual(runtime["attempted"], 0)
        self.assertEqual(runtime["status"], "NO_COMPATIBLE_MARKET")
        self.assertIn("no active USDT perpetual market", runtime["market_skips"][-1]["reason"])

    def test_auto_bot_skips_order_below_venue_minimum_value(self):
        cfg = {
            "enabled": True, "symbols": "", "min_score": 75, "min_quality": "A",
            "amount_usd": 5, "max_open": 2, "trailing_pct": 0, "exit_on_opposite": False,
            "trade_style": "scalp", "cooldown_minutes": 0, "max_symbol_trades_day": 3,
            "max_daily_loss_pct": 2, "min_rr": 1.5, "direction": "both",
            "advanced_enabled": False, "dca_enabled": False,
        }
        signal = {
            "symbol": "XAUUSDT", "side": "LONG", "score": 90, "quality": "A+",
            "styles": ["scalp"], "rr": 2.0, "market_price": 4000.0,
            "entry": 4000.0, "stop_loss": 3900.0, "tp1": 4100.0, "tp2": 4200.0,
            "max_leverage": 20,
        }
        with (
            patch.object(api, "_bot_config", cfg),
            patch.object(api, "_trades", {}),
            patch.object(api, "_account", {"balance": 1000, "start_balance": 1000, "realized_pnl": 0, "equity": 1000}),
            patch.object(api, "_cache", {"prices": {"XAUUSDT": 4000.0}}),
            patch.object(api, "_auto_trade_engine_info", return_value={
                "engine": "MULTI_EXCHANGE_DEMO", "execution_mode": "EXCHANGE",
                "mode": "demo", "enabled_exchanges": ["binance"],
            }),
            patch.object(api.execution_manager, "get_market_universe", return_value={
                "binance": {"markets": {"XAUUSDT": {"min_cost": 5, "min_amount": 0.01, "contract_size": 1}}}
            }),
            patch.object(api, "create_trade") as create_mock,
            patch.object(api, "_calc_equity", return_value=None),
            patch.object(api.db, "save_account", return_value=None),
            patch.object(api, "_store_auto_trade_runtime",
                         side_effect=lambda data: setattr(api, "_auto_trade_runtime", dict(data))),
        ):
            api._run_paper_auto_bot([signal])
            runtime = api._auto_trade_runtime
        create_mock.assert_not_called()
        self.assertEqual(runtime["attempted"], 0)
        self.assertEqual(runtime["status"], "NO_COMPATIBLE_MARKET")
        self.assertIn("minimum order value about 40.0000 USDT", runtime["market_skips"][-1]["reason"])


    def test_trailing_label_requires_a_real_stop_move(self):
        label, trailing = api._classify_trailing_exit_hit(
            "SL", "LONG", 100.0, 95.0, 95.0,
            trailing_active=True, smart_trailing_active=False, tp1_filled=True,
        )
        self.assertEqual(label, "SL")
        self.assertFalse(trailing)

    def test_profitable_moved_stop_is_trailing_exit(self):
        label, trailing = api._classify_trailing_exit_hit(
            "SL", "LONG", 100.0, 95.0, 102.0,
            trailing_active=True, smart_trailing_active=False, tp1_filled=False,
        )
        self.assertEqual(label, "TP_TRAILING")
        self.assertTrue(trailing)

    def test_tp1_and_tp2_are_never_labeled_as_trailing_exits(self):
        for trigger in ("TP1", "TP2"):
            label, trailing = api._classify_trailing_exit_hit(
                trigger, "LONG", 100.0, 95.0, 102.0,
                trailing_active=True, smart_trailing_active=True, tp1_filled=True,
            )
            self.assertEqual(label, trigger)
            self.assertFalse(trailing)

    def test_short_profitable_moved_stop_is_trailing_exit(self):
        label, trailing = api._classify_trailing_exit_hit(
            "SL", "SHORT", 100.0, 105.0, 98.0,
            trailing_active=True, smart_trailing_active=False, tp1_filled=True,
        )
        self.assertEqual(label, "TP_TRAILING")
        self.assertTrue(trailing)


if __name__ == "__main__":
    unittest.main()


class AutoTradeScheduleTests(unittest.TestCase):
    def test_schedule_off_never_blocks_entries(self):
        self.assertEqual(api._auto_trade_schedule_status({
            "schedule_enabled": False
        })[0], True)

    def test_schedule_waits_before_start_in_dhaka_time(self):
        now = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
        allowed, message = api._auto_trade_schedule_status({
            "schedule_enabled": True,
            "schedule_start": "2026-12-18T10:00",
            "schedule_end": "2026-12-18T18:00",
        }, now=now)
        self.assertFalse(allowed)
        self.assertIn("Waiting", message)

    def test_schedule_allows_entries_inside_dhaka_window(self):
        now = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)
        allowed, message = api._auto_trade_schedule_status({
            "schedule_enabled": True,
            "schedule_start": "2026-12-18T10:00",
            "schedule_end": "2026-12-18T18:00",
        }, now=now)
        self.assertTrue(allowed)
        self.assertIn("active", message)

    def test_schedule_rejects_missing_or_reversed_window(self):
        allowed, message = api._auto_trade_schedule_status({
            "schedule_enabled": True, "schedule_start": "", "schedule_end": "",
        })
        self.assertFalse(allowed)
        self.assertIn("missing", message)
        allowed, message = api._auto_trade_schedule_status({
            "schedule_enabled": True,
            "schedule_start": "2026-12-18T18:00",
            "schedule_end": "2026-12-18T10:00",
        })
        self.assertFalse(allowed)
        self.assertIn("later", message)

class AutoTradeMoverUniverseTests(unittest.TestCase):
    def setUp(self):
        self.cache = {
            "movers_updated_at": 1000.0,
            "gainers": [{"symbol": "BTCUSDT"}, {"symbol": "SOLUSDT"}],
            "losers": [{"symbol": "ETHUSDT"}, {"symbol": "SOLUSDT"}],
        }

    def test_both_mode_accepts_union_of_current_gainers_and_losers(self):
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
            allowed, reason = api._auto_trade_mover_universe_allows(
                symbol, {"mover_universe": "both"}, self.cache, now=1100.0
            )
            self.assertTrue(allowed, reason)

    def test_gainers_only_excludes_losers_and_unranked_coins(self):
        self.assertTrue(api._auto_trade_mover_universe_allows(
            "BTCUSDT", {"mover_universe": "gainers"}, self.cache, now=1100.0
        )[0])
        self.assertFalse(api._auto_trade_mover_universe_allows(
            "ETHUSDT", {"mover_universe": "gainers"}, self.cache, now=1100.0
        )[0])

    def test_losers_only_excludes_gainers_and_unranked_coins(self):
        self.assertTrue(api._auto_trade_mover_universe_allows(
            "ETHUSDT", {"mover_universe": "losers"}, self.cache, now=1100.0
        )[0])
        self.assertFalse(api._auto_trade_mover_universe_allows(
            "BTCUSDT", {"mover_universe": "losers"}, self.cache, now=1100.0
        )[0])

    def test_auto_trade_uses_same_visible_top20_membership_as_main_signals(self):
        self.cache["gainers"] = [{"symbol": f"G{i}USDT"} for i in range(21)]
        self.cache["losers"] = [{"symbol": f"L{i}USDT"} for i in range(21)]
        self.assertTrue(api._auto_trade_mover_universe_allows(
            "G19USDT", {"mover_universe": "gainers"}, self.cache, now=1100.0
        )[0])
        self.assertFalse(api._auto_trade_mover_universe_allows(
            "G20USDT", {"mover_universe": "gainers"}, self.cache, now=1100.0
        )[0])
        self.assertTrue(api._auto_trade_mover_universe_allows(
            "L19/USDT", {"mover_universe": "losers"}, self.cache, now=1100.0
        )[0])
        groups = api._current_mover_groups(self.cache, now=1100.0)
        self.assertEqual(groups["G19"], "GAINER")
        self.assertEqual(groups["L19"], "LOSER")
        self.assertNotIn("G20", groups)

    def test_movers_only_modes_fail_closed_when_list_is_stale(self):
        allowed, reason = api._auto_trade_mover_universe_allows(
            "BTCUSDT", {"mover_universe": "both"}, self.cache, now=1301.0
        )
        self.assertFalse(allowed)
        self.assertIn("unavailable", reason.lower())

    def test_all_eligible_mode_does_not_depend_on_movers_cache(self):
        allowed, reason = api._auto_trade_mover_universe_allows(
            "DOGEUSDT", {"mover_universe": "all"}, {}, now=1301.0
        )
        self.assertTrue(allowed)
        self.assertIsNone(reason)

    def test_legacy_config_without_mover_setting_keeps_unrestricted_universe(self):
        allowed, reason = api._auto_trade_mover_universe_allows(
            "DOGEUSDT", {}, {}, now=1301.0
        )
        self.assertTrue(allowed)
        self.assertIsNone(reason)

    def test_legacy_runtime_reports_all_eligible_coins(self):
        cfg = {"enabled": True, "max_daily_loss_pct": 0, "max_open": 2}
        captured = {}
        with (
            patch.object(api, "_bot_config", cfg),
            patch.object(api, "_trades", {}),
            patch.object(api, "_account", {"balance": 1000, "start_balance": 1000}),
            patch.object(api, "_auto_trade_engine_info", return_value={
                "engine": "SIMULATED_PAPER_ONLY", "execution_mode": "PAPER",
                "mode": "demo", "enabled_exchanges": [],
            }),
            patch.object(api, "_auto_trade_schedule_status", return_value=(False, "test pause")),
            patch.object(api, "_store_auto_trade_runtime",
                         side_effect=lambda value: captured.update(value)),
        ):
            api._run_paper_auto_bot([])
        self.assertEqual(captured["mover_universe"], "all")


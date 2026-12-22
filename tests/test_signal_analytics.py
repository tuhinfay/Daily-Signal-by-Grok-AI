import json
import unittest
from unittest.mock import patch

from scanner import signal_analytics


class TestSignalAnalytics(unittest.TestCase):
    def setUp(self):
        self.store = {}
        self.state = {"enabled": True, "records": []}

        def load_state():
            return json.loads(json.dumps(self.state))

        def save_state(state):
            self.state.clear()
            self.state.update(json.loads(json.dumps(state)))

        self.load_patch = patch.object(signal_analytics, "_load", side_effect=load_state)
        self.save_patch = patch.object(signal_analytics, "_save", side_effect=save_state)
        self.load_patch.start()
        self.save_patch.start()
        self.addCleanup(self.load_patch.stop)
        self.addCleanup(self.save_patch.stop)

    def test_any_target_before_sl_counts_as_win(self):
        created = "2026-12-15T00:00:00+00:00"
        self.state["records"] = [{
            "id": "tp2-only", "symbol": "BTCUSDT", "side": "LONG", "style": "day",
            "entry": 100, "sl": 95, "tp1": 105, "tp2": 110, "tp3": 115,
            "created_at": created, "updated_at": created, "final_status": "SL_HIT",
            "milestones": {"tp1": False, "tp2": True, "tp3": False, "sl": True},
            "milestone_times": {"tp2": "2026-12-15T00:01:00+00:00", "sl": "2026-12-15T00:02:00+00:00"},
        }]
        result = signal_analytics.summary("all")
        self.assertEqual(result["wins"], 1)
        self.assertEqual(result["losses"], 0)

    def test_tp1_then_sl_and_expired_counts(self):
        self.state["records"] = [
            {
                "id": "tp1-then-sl", "symbol": "BTCUSDT", "side": "LONG", "style": "day",
                "entry": 100, "sl": 95, "tp1": 105, "tp2": 110, "tp3": 115,
                "created_at": "2026-12-15T00:00:00+00:00", "final_status": "SL_HIT",
                "milestones": {"tp1": True, "tp2": False, "tp3": False, "sl": True},
                "milestone_times": {"tp1": "2026-12-15T00:01:00+00:00", "sl": "2026-12-15T00:02:00+00:00"},
            },
            {
                "id": "tp2-win", "symbol": "ETHUSDT", "side": "LONG", "style": "day",
                "entry": 100, "sl": 95, "tp1": 105, "tp2": 110, "tp3": 115,
                "created_at": "2026-12-15T00:10:00+00:00", "final_status": "FULL_PROFIT",
                "milestones": {"tp1": True, "tp2": True, "tp3": False, "sl": False},
                "milestone_times": {"tp1": "2026-12-15T00:11:00+00:00", "tp2": "2026-12-15T00:12:00+00:00"},
            },
            {
                "id": "expired", "symbol": "SOLUSDT", "side": "SHORT", "style": "day",
                "entry": 100, "sl": 105, "tp1": 95, "tp2": 90, "tp3": 85,
                "created_at": "2026-12-15T01:00:00+00:00", "final_status": "EXPIRED",
                "tracking_complete": True,
                "milestones": {"tp1": False, "tp2": False, "tp3": False, "sl": False},
                "milestone_times": {},
            },
        ]
        result = signal_analytics.summary("all")
        self.assertEqual(result["wins"], 2)
        self.assertEqual(result["tp1_then_sl"], 1)
        self.assertEqual(result["expired"], 1)
        filtered = signal_analytics.summary("all", milestone="tp1_sl")
        self.assertEqual(filtered["total"], 1)

    def test_legacy_post_sl_milestones_are_moved_to_shadow_only(self):
        created = signal_analytics._now().isoformat()
        sl_time = "2026-12-15T00:00:00+00:00"
        tp1_time = "2026-12-15T00:01:00+00:00"
        self.state["records"] = [{
            "id": "legacy", "symbol": "BTCUSDT", "side": "LONG", "style": "day",
            "entry": 100, "sl": 95, "tp1": 105, "tp2": 110, "tp3": 115,
            "created_at": created, "updated_at": created, "final_status": "SL_HIT",
            "max_adverse_pct": 6.0, "max_favorable_pct": 6.0,
            "milestones": {"tp1": True, "tp2": True, "tp3": False, "sl": True},
            "milestone_times": {"sl": sl_time, "tp1": tp1_time, "tp2": tp1_time},
        }]
        result = signal_analytics.summary("all")
        self.assertEqual(result["wins"], 0)
        self.assertEqual(result["losses"], 1)
        self.assertEqual(result["tp1_hit"], 0)
        self.assertEqual(result["tp2_hit"], 0)
        self.assertEqual(result["no_sl"]["tp1_wins"], 1)
        self.assertEqual(result["no_sl"]["tp2_hits"], 1)
        self.assertTrue(self.state["records"][0]["shadow_milestones"]["tp1"])

    def test_scan_tracking_records_and_deduplicates(self):
        signal = {
            "symbol": "BTCUSDT",
            "side": "LONG",
            "entry": 100,
            "stop_loss": 95,
            "tp1": 105,
            "tp2": 110,
            "styles": ["scalp"],
            "score": 82,
        }

        first = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-1")
        self.assertEqual(first, {
            "enabled": True, "received": 1, "added": 1, "duplicates": 0, "rejected": 0
        })

        # Re-reading the same completed scan must not count it twice.
        second = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-1")
        self.assertEqual(second, first)

        # A later scan of the same setup is deduplicated within 90 minutes.
        third = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-2")
        self.assertEqual(third["added"], 0)
        self.assertEqual(third["duplicates"], 1)
        self.assertEqual(len(self.state["records"]), 1)

    def test_shadow_tracking_continues_after_sl_for_no_sl_analysis(self):
        signal = {
            "symbol": "XRPUSDT", "side": "LONG", "entry": 100,
            "sl": 95, "tp1": 105, "tp2": 110, "tp3": 115, "style": "day",
        }
        signal_analytics.record_scan([signal], {"XRPUSDT": 100}, scan_id="shadow-a")
        signal_analytics.record_scan([], {"XRPUSDT": 94}, scan_id="shadow-b")
        signal_analytics.record_scan([], {"XRPUSDT": 106}, scan_id="shadow-c")
        result = signal_analytics.summary("all", amount=1)
        self.assertEqual(result["wins"], 0)
        self.assertEqual(result["losses"], 1)
        self.assertEqual(result["tp1_hit"], 0)  # post-SL TP1 must not enter actual Basic stats
        self.assertEqual(result["sl_then_tp"], 1)
        self.assertEqual(result["side_stats"]["LONG"]["wins"], 0)
        self.assertEqual(result["side_stats"]["LONG"]["losses"], 1)
        self.assertAlmostEqual(result["side_stats"]["LONG"]["expectancy_usdt"], -0.05, places=5)
        self.assertFalse(result["no_sl"]["executable"])
        self.assertEqual(result["no_sl"]["pnl_method"], "MAX_FAVORABLE_EXCURSION")
        self.assertAlmostEqual(result["net_pnl_usdt"], -0.05, places=5)
        self.assertAlmostEqual(result["roi_pct"], -5.0, places=3)
        self.assertEqual(result["no_sl"]["tp1_wins"], 1)  # shadow path still observes it
        self.assertEqual(result["no_sl"]["maximum_drawdown"], 6.0)
        self.assertEqual(result["no_sl"]["maximum_favorable_move"], 6.0)
        self.assertAlmostEqual(result["no_sl"]["pnl_usdt"], 0.06, places=5)
        self.assertAlmostEqual(result["no_sl"]["roi_pct"], 6.0, places=3)
        self.assertIn("roi_pct", result)
        self.assertIn("pnl_usdt", result["no_sl"])
        self.assertIn("roi_pct", result["no_sl"])


    def test_profit_factor_expectancy_and_daily_scan_counters(self):
        signal_analytics.record_scan([
            {"symbol": "BTCUSDT", "side": "LONG", "entry": 100, "stop_loss": 95,
             "tp1": 105, "styles": ["day"], "score": 82,
             "v5_score_breakdown": {"momentum": 8, "regime": 9},
             "v5_evidence": {"regime": "BULL"}, "adx": 24.5, "rsi": 57},
            {"symbol": "ETHUSDT", "side": "SHORT", "entry": 100, "stop_loss": 105,
             "tp1": 95, "styles": ["day"], "score": 76},
        ], {"BTCUSDT": 106, "ETHUSDT": 100}, scan_id="pf-a")
        signal_analytics.record_scan([], {"ETHUSDT": 106}, scan_id="pf-b")
        result = signal_analytics.summary("all")
        self.assertAlmostEqual(result["profit_factor"], 1.0, places=3)
        self.assertAlmostEqual(result["expectancy_usdt"], 0.0, places=5)
        self.assertEqual(result["side_stats"]["LONG"]["profit_factor"], None)
        self.assertAlmostEqual(result["side_stats"]["SHORT"]["profit_factor"], 1.0, places=3)
        stored = next(row for row in self.state["records"] if row["symbol"] == "BTCUSDT")
        self.assertEqual(stored["v5_score_breakdown"]["momentum"], 8)
        self.assertEqual(stored["v5_evidence"]["regime"], "BULL")
        self.assertEqual(stored["indicator_snapshot"]["adx"], 24.5)

        signal_analytics.record_scan([{"symbol": "bad"}], {}, scan_id="pf-c")
        today = signal_analytics.summary("today")
        self.assertEqual(today["rejected"], 1)
        self.assertEqual(today["scan_counts"]["received"], 3)


    def test_scan_tracking_updates_tp1_then_sl(self):
        signal = {
            "symbol": "ETHUSDT",
            "side": "LONG",
            "entry": 100,
            "sl": 95,
            "tp1": 105,
            "tp2": 110,
            "style": "day",
        }

        signal_analytics.record_scan([signal], {"ETHUSDT": 100}, scan_id="scan-a")
        signal_analytics.record_scan([], {"ETHUSDT": 106}, scan_id="scan-b")
        after_tp1 = signal_analytics.summary("all")
        self.assertEqual(after_tp1["total"], 1)
        self.assertEqual(after_tp1["tp1_hit"], 1)
        self.assertEqual(after_tp1["running"], 1)

        signal_analytics.record_scan([], {"ETHUSDT": 94}, scan_id="scan-c")
        # Later target touches are shadow-only after the real SL has closed the signal.
        signal_analytics.record_scan([], {"ETHUSDT": 111}, scan_id="scan-d")
        after_sl = signal_analytics.summary("all")
        self.assertEqual(after_sl["sl_hit"], 1)
        self.assertEqual(after_sl["tp1_hit"], 1)
        self.assertEqual(after_sl["tp2_hit"], 0)
        self.assertEqual(after_sl["no_sl"]["tp2_hits"], 1)
        self.assertEqual(after_sl["running"], 0)
        self.assertEqual(after_sl["recent"][0]["final_status"], "SL_HIT")



class TestSignalAnalyticsFilters(unittest.TestCase):
    def setUp(self):
        self.state={"enabled":True,"records":[
            {"id":"1","symbol":"BTCUSDT","side":"LONG","style":"scalp","created_at":signal_analytics._now().isoformat(),"final_status":"FULL_PROFIT","quality":"A+","max_adverse_pct":0.0,"milestones":{"tp1":True,"tp2":True,"tp3":False,"sl":False}},
            {"id":"2","symbol":"ETHUSDT","side":"SHORT","style":"day","created_at":signal_analytics._now().isoformat(),"final_status":"SL_HIT","quality":"B","max_adverse_pct":0.7,"milestones":{"tp1":False,"tp2":False,"tp3":False,"sl":True}},
            {"id":"3","symbol":"SOLUSDT","side":"LONG","style":"swing","created_at":signal_analytics._now().isoformat(),"final_status":"RUNNING","quality":"A","max_adverse_pct":1.4,"milestones":{"tp1":False,"tp2":False,"tp3":False,"sl":False}},
        ]}
        self.patch=patch.object(signal_analytics,"_load",side_effect=lambda:json.loads(json.dumps(self.state)))
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.save_patch=patch.object(signal_analytics,"_save")
        self.save_patch.start()
        self.addCleanup(self.save_patch.stop)

    def test_win_loss_ratio_and_filters(self):
        result=signal_analytics.summary("all")
        self.assertEqual((result["total"],result["wins"],result["losses"]),(3,1,1))
        self.assertEqual(result["win_ratio"],50.0)
        self.assertEqual(signal_analytics.summary("all",style="scalp")["total"],1)
        self.assertEqual(signal_analytics.summary("all",side="SHORT")["losses"],1)
        self.assertEqual(signal_analytics.summary("all",outcome="running")["total"],1)
        self.assertEqual(signal_analytics.summary("all",drawdown="zero")["total"],1)
        self.assertEqual(signal_analytics.summary("all",quality="A+")["total"],1)
        self.assertEqual(signal_analytics.summary("all",milestone="tp2")["total"],1)
        self.assertEqual(signal_analytics.summary("all",milestone="sl")["total"],1)


if __name__ == "__main__":
    unittest.main()

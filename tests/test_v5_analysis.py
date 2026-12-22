"""Tests for V5 evidence aggregation and hard execution filters."""
import unittest
import pandas as pd
from scanner.v5_analysis import apply_futures_evidence, finalize_v5, validate_v5_frames, reward_risk_at_price, qualify_v5_signal, _supertrend_alignment
from scanner.data_validator import has_consistent_intervals


class V5AnalysisTests(unittest.TestCase):
    def test_supertrend_alignment_rewards_both_timeframes_and_not_mixed_bias(self):
        self.assertEqual(_supertrend_alignment({"supertrend_direction": 1}, {"supertrend_direction": 1}, "LONG"), 1.0)
        self.assertEqual(_supertrend_alignment({"supertrend_direction": 1}, {"supertrend_direction": -1}, "LONG"), 0.5)
        self.assertEqual(_supertrend_alignment({"supertrend_direction": -1}, {"supertrend_direction": -1}, "LONG"), 0.0)
        self.assertEqual(_supertrend_alignment({"supertrend_direction": -1}, {"supertrend_direction": -1}, "SHORT"), 1.0)

    def test_missing_futures_data_does_not_create_futures_credit(self):
        evidence = {"volume_futures": 0.2}
        result = apply_futures_evidence(evidence, "LONG", {})
        self.assertEqual(result["volume_futures"], 0.2)

    def test_observed_futures_context_is_used(self):
        evidence = {"volume_futures": 0.2}
        result = apply_futures_evidence(
            evidence, "LONG",
            {"funding_rate": -0.0001, "oi_change_pct": 2, "book_imbalance_pct": 20},
        )
        self.assertGreater(result["volume_futures"], evidence["volume_futures"])

    def test_fresh_cvd_and_footprint_are_blended_as_confirmation(self):
        base = {"volume_futures": 0.5, "price_change_1h_pct": 0.2}
        aligned = apply_futures_evidence(base, "LONG", {
            "cvd": {"values_usdt": {"15m": 500.0}, "stale": False, "age_seconds": 2},
            "footprint": {"status": "ready", "delta_usdt": 400.0,
                          "trade_count": 50, "age_seconds": 2},
        })
        opposed = apply_futures_evidence(base, "LONG", {
            "cvd": {"values_usdt": {"15m": -500.0}, "stale": False, "age_seconds": 2},
            "footprint": {"status": "ready", "delta_usdt": -400.0,
                          "trade_count": 50, "age_seconds": 2},
        })
        self.assertGreater(aligned["volume_futures"], base["volume_futures"])
        self.assertLess(opposed["volume_futures"], base["volume_futures"])

    def test_stacked_imbalance_and_opposing_delta_divergence_adjust_confirmation(self):
        base={"volume_futures":0.5}
        aligned=apply_futures_evidence(base,"LONG",{"footprint":{"status":"ready","delta_usdt":400,
            "trade_count":50,"age_seconds":2,"stacked_buy_imbalance_levels":3,"delta_divergence":None}})
        divergent=apply_futures_evidence(base,"LONG",{"footprint":{"status":"ready","delta_usdt":400,
            "trade_count":50,"age_seconds":2,"stacked_buy_imbalance_levels":0,"delta_divergence":"bearish"}})
        self.assertGreater(aligned["volume_futures"],divergent["volume_futures"])

    def test_v5_qualification_records_baseline_vs_enhanced_shadow_scores(self):
        signal = {
            "symbol": "BTCUSDT", "side": "LONG", "styles": ["hybrid"],
            "volume_24h": 100_000_000, "entry": 100, "stop_loss": 95,
            "tp1": 110, "mark_price": 100, "atr": 2, "v5_data_valid": True,
            "v5_evidence": {"regime_detail": {"regime": "TRENDING"},
                "volume_futures": 0.5, "market_regime": 0.8,
                "htf_alignment": 0.8, "market_structure": 0.8,
                "momentum": 0.8, "entry_risk": 0.8, "supertrend_alignment": 0.8},
        }
        result, _, _ = qualify_v5_signal(signal, {"mark_price":100,
            "cvd":{"values_usdt":{"15m":500},"stale":False,"age_seconds":1},
            "footprint":{"15m":{"status":"ready","delta_usdt":500,"trade_count":30,"age_seconds":1}}})
        self.assertIn("baseline_score", result["v5_shadow_comparison"])
        self.assertIn("enhanced_score", result["v5_shadow_comparison"])
        self.assertEqual(result["v5_shadow_comparison"]["score_delta"],
            result["v5_shadow_comparison"]["enhanced_score"]-result["v5_shadow_comparison"]["baseline_score"])

    def test_stale_or_warming_flow_does_not_change_futures_evidence(self):
        base = {"volume_futures": 0.5}
        result = apply_futures_evidence(base, "LONG", {
            "cvd": {"values_usdt": {"15m": 500.0}, "stale": True, "age_seconds": 90},
            "footprint": {"status": "warming_up", "delta_usdt": 500.0,
                          "trade_count": 5, "age_seconds": 2},
        })
        self.assertEqual(result["volume_futures"], base["volume_futures"])

    def test_funding_neutral_is_neutral_and_crowding_is_not_full_credit(self):
        base = {"volume_futures": 0.5}
        neutral = apply_futures_evidence(base, "LONG", {"funding_rate": 0.0001})
        crowded = apply_futures_evidence(base, "LONG", {"funding_rate": 0.0008})
        favorable = apply_futures_evidence(base, "LONG", {"funding_rate": -0.0008})
        self.assertAlmostEqual(neutral["volume_futures"], 0.5)
        self.assertLess(crowded["volume_futures"], neutral["volume_futures"])
        self.assertGreater(favorable["volume_futures"], neutral["volume_futures"])

    def test_small_orderbook_imbalance_is_neutral_and_large_imbalance_is_capped(self):
        base = {"volume_futures": 0.5}
        small = apply_futures_evidence(base, "LONG", {"book_imbalance_pct": 2.0})
        strong = apply_futures_evidence(base, "LONG", {"book_imbalance_pct": 40.0})
        opposed = apply_futures_evidence(base, "LONG", {"book_imbalance_pct": -40.0})
        self.assertAlmostEqual(small["volume_futures"], 0.5)
        self.assertAlmostEqual(strong["volume_futures"], 0.625)
        self.assertAlmostEqual(opposed["volume_futures"], 0.375)

    def test_missing_futures_observations_leave_base_score_unchanged(self):
        baseline = {"volume_futures": 0.4}
        self.assertEqual(apply_futures_evidence(baseline, "LONG", {})["volume_futures"], 0.4)

    def test_missing_spread_fails_closed(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        scored, ok, reason = finalize_v5(
            evidence, rr=3, spread_pct=None, data_valid=True, candle_closed=True
        )
        self.assertEqual(scored["score"], 100)
        self.assertFalse(ok)
        self.assertEqual(reason, "SPREAD_UNAVAILABLE")

    def test_wide_spread_cannot_be_overridden_by_score(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        _, ok, reason = finalize_v5(
            evidence, rr=3, spread_pct=0.11, data_valid=True, candle_closed=True
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "SPREAD_TOO_WIDE")

    def test_recent_candle_window_rejects_gaps_duplicates_and_unsorted_rows(self):
        now = pd.Timestamp.now(tz="UTC")
        index = pd.date_range(end=now - pd.Timedelta(minutes=1), periods=8, freq="15min")
        frame = pd.DataFrame({"close": [100.0] * 8}, index=index)
        self.assertTrue(has_consistent_intervals(frame, 900))
        self.assertFalse(has_consistent_intervals(frame.drop(index=index[4]), 900))
        duplicated = pd.concat([frame, frame.iloc[[-1]]]).sort_index()
        self.assertFalse(has_consistent_intervals(duplicated, 900))
        self.assertFalse(has_consistent_intervals(frame.iloc[::-1], 900))

    def test_v5_requires_recent_timestamped_frames(self):
        now = pd.Timestamp.now(tz="UTC")
        frames = {}
        for timeframe, seconds in (("1d", 86400), ("4h", 14400), ("1h", 3600), ("15m", 900)):
            index = pd.date_range(end=now - pd.Timedelta(minutes=1), periods=55, freq=pd.Timedelta(seconds=seconds))
            frames[timeframe] = pd.DataFrame({
                "open": [100.0] * 55, "high": [102.0] * 55,
                "low": [99.0] * 55, "close": [101.0] * 55, "volume": [10.0] * 55,
            }, index=index)
        self.assertTrue(validate_v5_frames(frames))
        frames["15m"].index = frames["15m"].index - pd.Timedelta(hours=2)
        self.assertFalse(validate_v5_frames(frames))

    def test_required_mark_price_and_current_rr_are_hard_filters(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        rr = reward_risk_at_price("LONG", 101, 95, 113)
        self.assertEqual(rr, 2.0)
        _, ok, reason = finalize_v5(
            evidence, rr=rr, spread_pct=0.02, data_valid=True, candle_closed=True,
            mark_price=102, entry=100, atr=1, require_mark_price=True,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "MARK_PRICE_DEVIATION_TOO_LARGE")

    def test_shared_pipeline_accepts_only_fully_qualified_signal(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        signal = {
            "side":"LONG", "entry":100, "stop_loss":95, "tp1":110,
            "atr":1, "spread_pct":0.02, "volume_24h":20_000_000, "v5_data_valid":True,
            "v5_evidence":{**evidence, "regime_detail":{"regime":"STRONG_BULL","bias":"bull","confidence":70}}, "mark_price":100,
        }
        result, accepted, reason = qualify_v5_signal(signal)
        self.assertTrue(accepted)
        self.assertEqual(reason, "QUALIFIED")
        self.assertEqual(result["score"], 100)
        self.assertEqual(result["rr"], 2.0)
        signal["mark_price"] = None
        _, accepted, reason = qualify_v5_signal(signal)
        self.assertFalse(accepted)
        self.assertEqual(reason, "MARK_PRICE_UNAVAILABLE")

    def test_low_liquidity_is_rejected(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        signal = {"side":"LONG","entry":100,"stop_loss":95,"tp1":110,"atr":1,
                  "spread_pct":0.01,"volume_24h":1_000_000,"v5_data_valid":True,
                  "mark_price":100,"v5_evidence":{**evidence,"regime_detail":{"regime":"STRONG_BULL"}}}
        _, accepted, reason = qualify_v5_signal(signal)
        self.assertFalse(accepted)
        self.assertEqual(reason, "INSUFFICIENT_24H_QUOTE_VOLUME")

    def test_unknown_regime_fails_closed(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        signal = {"side":"LONG","entry":100,"stop_loss":95,"tp1":110,"atr":1,
                  "spread_pct":0.01,"volume_24h":20_000_000,"v5_data_valid":True,"mark_price":100,
                  "v5_evidence":{**evidence,"regime_detail":{"regime":"UNKNOWN"}}}
        _, accepted, reason = qualify_v5_signal(signal)
        self.assertFalse(accepted)
        self.assertEqual(reason, "REGIME_UNAVAILABLE")

    def test_rr_below_two_fails(self):
        evidence = {k: 1.0 for k in (
            "market_regime", "htf_alignment", "market_structure",
            "momentum", "volume_futures", "entry_risk", "supertrend_alignment",
        )}
        _, ok, reason = finalize_v5(
            evidence, rr=1.9, spread_pct=0.02, data_valid=True, candle_closed=True
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "RISK_REWARD_BELOW_MINIMUM")


if __name__ == "__main__":
    unittest.main()

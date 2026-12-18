import unittest

from scanner import social_publishing


class TestSocialPostTemplates(unittest.TestCase):
    def setUp(self):
        self.signal = {
            "symbol": "BTCUSDT",
            "side": "LONG",
            "trade_style": "day",
            "entry_timeframe": "15m",
            "entry": 100000,
            "stop_loss": 99300,
            "tp1": 101000,
            "tp2": 102100,
            "rr": 1.4,
            "rr2": 3.0,
            "analysis_summary": "4H structure breakout with rising volume",
            "analysis_details": "Above VWAP · ADX 27 · RSI 61",
            "rsi": 61,
            "adx": 27,
        }

    def test_classic_layout_remains_unchanged(self):
        text = social_publishing.render_signal_post(self.signal, "classic")
        self.assertIn("BTCUSDT 🟢 LONG SIGNAL · DAY", text)
        self.assertIn("🎯 Entry: 100000 (Follow 15M Candle)", text)
        self.assertIn("⚖️ Risk/Reward: TP1 1:1.4 · TP2 1:3.0", text)
        self.assertTrue(text.endswith("#BTC"))

    def test_twenty_templates_are_registered(self):
        self.assertEqual(len(social_publishing.SIGNAL_POST_TEMPLATES), 20)
        self.assertEqual(len(social_publishing._SIGNAL_ONLY_TEMPLATE_IDS), 19)

    def test_new_templates_render_with_real_signal_levels(self):
        for template_id in (
            "hook_plan", "trade_card", "discussion", "how_read",
            "long_short_poll", "if_then", "risk_lesson", "pretrade_checklist",
        ):
            with self.subTest(template=template_id):
                text = social_publishing.render_signal_post(self.signal, template_id)
                self.assertIn("BTC", text)
                self.assertIn("100000", text)
                self.assertIn("#BTC", text)
                self.assertNotIn("#CryptoTrading #Day #Scalping", text)

    def test_directional_percentages_are_correct(self):
        text = social_publishing.render_signal_post(self.signal, "trade_card")
        self.assertIn("SL  99300 (-0.70%)", text)
        self.assertIn("TP1  101000 (+1.00%)", text)
        self.assertIn("TP2  102100 (+2.10%)", text)

    def test_custom_template_renders_only_supported_placeholders(self):
        template = {
            "id": "custom_primary", "name": "My format",
            "body": "{{symbol}} {{direction}}\\nEntry {{entry}} · SL {{sl}}\\nTP {{tp1}} / {{tp2}}\\n{{unknown}}",
        }
        text = social_publishing.render_custom_signal_post(self.signal, template)
        self.assertIn("BTCUSDT", text)
        self.assertIn("LONG", text)
        self.assertIn("Entry 100000", text)
        self.assertIn("#BTC", text)
        self.assertNotIn("{{unknown}}", text)

    def test_coin_repost_lock_blocks_until_closed_event_releases_it(self):
        settings = {
            "coin_daily_limit": 10, "coin_repost_mode": "until_resolved",
            "platforms": {"binance_square": {"enabled": True, "signals_enabled": True, "daily_limit": 20, "min_gap_minutes": 0}},
        }
        state = {}
        import json
        from unittest.mock import patch
        def get_meta(key, default="{}"):
            return json.dumps(settings if key == "social_publishing_settings" else state)
        def set_meta(key, value):
            state.clear(); state.update(json.loads(value))
        posts = []
        with patch.object(social_publishing.db, "get_meta", side_effect=get_meta), patch.object(social_publishing.db, "set_meta", side_effect=set_meta), patch.object(social_publishing, "publish_post", side_effect=lambda platform, text, *a, **k: posts.append(text) or {"ok": True}):
            first = social_publishing.publish_auto_event("signal", {**self.signal, "id": "signal-1"})
            second = social_publishing.publish_auto_event("signal", {**self.signal, "id": "signal-2"})
            self.assertEqual(first["binance_square"], "POSTED")
            self.assertEqual(second, {})
            social_publishing._release_coin_repost_lock({"symbol": "BTCUSDT", "status": "CLOSED"})
            third = social_publishing.publish_auto_event("signal", {**self.signal, "id": "signal-3"})
            self.assertEqual(third["binance_square"], "POSTED")
        self.assertEqual(len(posts), 2)
    def test_custom_template_rejects_empty_body(self):
        with self.assertRaises(ValueError):
            social_publishing.render_custom_signal_post(self.signal, {"body": " "})
    def test_every_signal_template_renders(self):
        for template_id in social_publishing._SIGNAL_ONLY_TEMPLATE_IDS:
            with self.subTest(template=template_id):
                text = social_publishing.render_signal_post(self.signal, template_id)
                self.assertTrue(text.strip())
                self.assertIn("#BTC", text)

    def test_short_percentages_are_directionally_correct(self):
        short = {
            **self.signal, "side": "SHORT", "entry": 2.35,
            "stop_loss": 2.372, "tp1": 2.318, "tp2": 2.290,
        }
        text = social_publishing.render_signal_post(short, "trade_card")
        self.assertIn("SL  2.372 (-0.94%)", text)
        self.assertIn("TP1  2.318 (+1.36%)", text)
        self.assertIn("TP2  2.29 (+2.55%)", text)


    def test_event_template_categories_have_independent_renderers(self):
        tp = {"symbol": "BTCUSDT", "side": "LONG", "entry": 100, "tp1": 110, "status": "OPEN"}
        closed = {"symbol": "BTCUSDT", "side": "LONG", "entry": 100, "average_close_price": 110,
                  "realized_pnl": 10, "status": "CLOSED", "tp1_hit": True}
        profit = {"symbol": "BTCUSDT", "side": "LONG", "entry": 100, "current_price": 105,
                  "unrealized_pnl": 5}
        summary = {"signals": 20, "rejected": 2, "wins": 12, "losses": 3, "running": 5,
                   "resolved": 15, "win_rate": 80, "estimated_roi": 2.5}
        for category, payload in (("tp_hit", tp), ("closed_trade", closed),
                                  ("profit", profit), ("daily_summary", summary)):
            with self.subTest(category=category):
                options = social_publishing.EVENT_POST_TEMPLATE_OPTIONS[category]
                self.assertEqual(len(options), 2)
                standard = social_publishing.render_event_post(category, payload, next(x for x in options if x.endswith("_classic")))
                compact = social_publishing.render_event_post(category, payload, next(x for x in options if x.endswith("_compact")))
                self.assertTrue(standard.strip())
                self.assertTrue(compact.strip())
                self.assertNotEqual(standard, compact)

    def test_unknown_event_template_falls_back_to_category_default(self):
        payload = {"symbol": "BTCUSDT", "side": "LONG", "entry": 100, "tp1": 110}
        actual = social_publishing.render_event_post("tp_hit", payload, "not_a_tp_template")
        expected = social_publishing.render_event_post("tp_hit", payload, "tp_hit_classic")
        self.assertEqual(actual, expected)

    def test_mover_social_posting_is_off_by_default_and_preserves_normal_signals(self):
        from datetime import datetime, timezone
        payload = {**self.signal, "mover_group": "GAINER"}
        now = datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc)  # 06:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed({}, payload, now))
        self.assertTrue(social_publishing.mover_signal_post_allowed(
            {"mover_posting_enabled": False, "mover_posting_universe": "losers"}, payload, now))

    def test_mover_social_posting_filters_group_and_bangladesh_schedule(self):
        from datetime import datetime, timezone
        settings = {"mover_posting_enabled": True, "mover_posting_universe": "gainers",
                    "mover_posting_mode": "schedule", "mover_posting_start": "06:00",
                    "mover_posting_end": "00:00"}
        gainer = {**self.signal, "mover_group": "GAINER"}
        loser = {**self.signal, "mover_group": "LOSER"}
        in_window = datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc)  # 06:30 Bangladesh
        before_window = datetime(2026, 12, 17, 23, 30, tzinfo=timezone.utc)  # 05:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed(settings, gainer, in_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, loser, in_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, gainer, before_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, self.signal, in_window))

    def test_mover_social_posting_always_mode_ignores_schedule(self):
        from datetime import datetime, timezone
        settings = {"mover_posting_enabled": True, "mover_posting_universe": "both",
                    "mover_posting_mode": "always", "mover_posting_start": "06:00",
                    "mover_posting_end": "00:00"}
        at_night = datetime(2026, 12, 18, 18, 30, tzinfo=timezone.utc)  # 00:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed(
            settings, {**self.signal, "mover_group": "LOSER"}, at_night))

    def test_mover_social_posting_is_off_by_default_and_preserves_normal_signals(self):
        from datetime import datetime, timezone
        payload = {**self.signal, "mover_group": "GAINER"}
        now = datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc)  # 06:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed({}, payload, now))
        self.assertTrue(social_publishing.mover_signal_post_allowed(
            {"mover_posting_enabled": False, "mover_posting_universe": "losers"}, payload, now))

    def test_mover_social_posting_filters_group_and_bangladesh_schedule(self):
        from datetime import datetime, timezone
        settings = {"mover_posting_enabled": True, "mover_posting_universe": "gainers",
                    "mover_posting_mode": "schedule", "mover_posting_start": "06:00",
                    "mover_posting_end": "00:00"}
        gainer = {**self.signal, "mover_group": "GAINER"}
        loser = {**self.signal, "mover_group": "LOSER"}
        in_window = datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc)  # 06:30 Bangladesh
        before_window = datetime(2026, 12, 17, 23, 30, tzinfo=timezone.utc)  # 05:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed(settings, gainer, in_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, loser, in_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, gainer, before_window))
        self.assertFalse(social_publishing.mover_signal_post_allowed(settings, self.signal, in_window))

    def test_mover_social_posting_always_mode_ignores_schedule(self):
        from datetime import datetime, timezone
        settings = {"mover_posting_enabled": True, "mover_posting_universe": "both",
                    "mover_posting_mode": "always", "mover_posting_start": "06:00",
                    "mover_posting_end": "00:00"}
        at_night = datetime(2026, 12, 18, 18, 30, tzinfo=timezone.utc)  # 00:30 Bangladesh
        self.assertTrue(social_publishing.mover_signal_post_allowed(
            settings, {**self.signal, "mover_group": "LOSER"}, at_night))

    def test_auto_signal_publishing_applies_mover_universe_gate(self):
        import json
        from unittest.mock import patch
        settings = {
            "mover_posting_enabled": True, "mover_posting_universe": "gainers",
            "mover_posting_mode": "always",
            "platforms": {"binance_square": {"enabled": True, "signals_enabled": True,
                "daily_limit": 20, "min_gap_minutes": 0}},
        }
        state = {}
        posts = []
        def get_meta(key, default="{}"):
            return json.dumps(settings if key == "social_publishing_settings" else state)
        def set_meta(key, value):
            state.clear()
            state.update(json.loads(value))
        with patch.object(social_publishing.db, "get_meta", side_effect=get_meta), \
             patch.object(social_publishing.db, "set_meta", side_effect=set_meta), \
             patch.object(social_publishing, "publish_post",
                          side_effect=lambda platform, text, *a, **k: posts.append(text) or {"ok": True}):
            rejected = social_publishing.publish_auto_event(
                "signal", {**self.signal, "id": "loser-1", "mover_group": "LOSER"})
            accepted = social_publishing.publish_auto_event(
                "signal", {**self.signal, "id": "gainer-1", "mover_group": "GAINER"})
        self.assertEqual(rejected, {})
        self.assertEqual(accepted.get("binance_square"), "POSTED")
        self.assertEqual(len(posts), 1)

    def test_coin_hashtag_is_kept_even_in_coin_only_mode(self):
        text = social_publishing.render_signal_post(self.signal, "minimal_clean", hashtag_mode="none")
        self.assertTrue(text.endswith("#BTC"))

    def test_closed_result_only_uses_verified_closed_trade_payload(self):
        payload = {
            "symbol": "SUIUSDT", "side": "LONG", "entry": 3.85,
            "average_close_price": 3.94, "realized_pnl": 12.5,
            "status": "CLOSED", "tp1_hit": True,
        }
        text = social_publishing.render_closed_trade_post(payload)
        self.assertIn("$SUI trade closed: TP1 hit", text)
        self.assertIn("+12.50 USDT", text)
        self.assertIn("#SUI", text)

    def test_closed_loss_does_not_claim_stop_loss_without_reason(self):
        payload = {
            "symbol": "LINKUSDT", "side": "SHORT", "entry": 22.4,
            "average_close_price": 22.8, "realized_pnl": -4.2,
            "status": "CLOSED",
        }
        text = social_publishing.render_closed_trade_post(payload)
        self.assertIn("closed in loss", text)
        self.assertNotIn("closed at SL", text)


if __name__ == "__main__":
    unittest.main()


def test_until_resolved_coin_lock_does_not_expire_after_24_hours(monkeypatch):
    import json
    from unittest.mock import patch

    settings = {
        "coin_daily_limit": 10, "coin_repost_mode": "until_resolved",
        "platforms": {"binance_square": {"enabled": True, "signals_enabled": True,
            "daily_limit": 20, "min_gap_minutes": 0}},
    }
    state = {"_coin_open": {"binance_square:BTC": "2020-01-01T00:00:00+00:00"}}
    posts = []
    def get_meta(key, default="{}"):
        return json.dumps(settings if key == "social_publishing_settings" else state)
    def set_meta(key, value):
        state.clear()
        state.update(json.loads(value))
    with patch.object(social_publishing.db, "get_meta", side_effect=get_meta) as _get, patch.object(social_publishing.db, "set_meta", side_effect=set_meta) as _set, patch.object(social_publishing, "publish_post", side_effect=lambda platform, text, *a, **k: posts.append(text) or {"ok": True}) as _publish:
        result = social_publishing.publish_auto_event("signal", {**self_signal(), "id": "signal-after-day"})
    assert result == {}
    assert posts == []
    assert "binance_square:BTC" in state["_coin_open"]


def self_signal():
    return {
        "symbol": "BTCUSDT", "side": "LONG", "trade_style": "day",
        "entry_timeframe": "15m", "entry": 100000, "stop_loss": 99300,
        "tp1": 101000, "tp2": 102100, "rr": 1.4, "rr2": 3.0,
    }

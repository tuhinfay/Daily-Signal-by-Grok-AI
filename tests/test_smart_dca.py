import api


def test_traditional_dca_last_reference_uses_previous_confirmed_fill():
    position = {
        "symbol": "BTCUSDT", "side": "LONG", "entry": 95.0,
        "original_entry": 100.0, "dca_reference_entry": 100.0,
        "previous_dca_fill": 96.0, "dca_count": 1, "dca_next_step": 2,
        "dca_history": [{"price": 100.0}, {"price": 96.0}],
    }
    plan = api._traditional_dca_trigger_plan(position, 94.9, {
        "dca_gap_pct": 1.0, "dca_max_orders": 100,
        "dca_reference_mode": "last", "dca_smart_catchup": False,
    })
    assert plan is not None
    assert plan["anchor"] == 96.0
    assert plan["trigger_mode"] == "TRADITIONAL"


def test_hybrid_smart_dca_uses_fixed_gap_only_when_zone_history_is_unavailable():
    key = "DCA-TESTUSDT"
    old = api._trade_indicator_frames.get(key)
    api._trade_indicator_frames.pop(key, None)
    try:
        position = {
            "symbol": key, "side": "LONG", "entry": 99.0,
            "original_entry": 100.0, "dca_reference_entry": 100.0,
            "previous_dca_fill": 100.0, "dca_count": 0, "dca_next_step": 1,
        }
        plan = api._auto_dca_trigger_plan(position, 98.4, {
            "dca_mode": "hybrid", "dca_gap_pct": 1.5, "dca_max_orders": 100,
            "dca_reference_mode": "original", "dca_smart_catchup": True,
            "dca_fixed_fallback": True, "dca_atr_multiplier": 1.0,
            "dca_confirmation_score": 2,
        })
        assert plan is not None
        assert plan["trigger_mode"] == "HYBRID_FALLBACK"
        assert "Fixed %" in plan["reason"]
    finally:
        if old is not None:
            api._trade_indicator_frames[key] = old


def test_hybrid_smart_dca_does_not_fallback_when_zone_exists_but_is_not_confirmed(monkeypatch):
    monkeypatch.setattr(api, "_hybrid_smart_dca_plan", lambda *args: {
        "wait": True, "reason": "Waiting for zone confirmation"
    })
    position = {
        "symbol": "BTCUSDT", "side": "LONG", "entry": 100.0,
        "original_entry": 100.0, "dca_count": 0,
    }
    plan = api._auto_dca_trigger_plan(position, 98.0, {
        "dca_mode": "hybrid", "dca_gap_pct": 1.0, "dca_max_orders": 100,
        "dca_reference_mode": "original", "dca_fixed_fallback": True,
    })
    assert plan is None


def test_dca_order_cap_remains_at_one_hundred():
    position = {
        "symbol": "BTCUSDT", "side": "LONG", "entry": 100.0,
        "original_entry": 100.0, "dca_count": 100, "dca_next_step": 101,
    }
    plan = api._traditional_dca_trigger_plan(position, 50.0, {
        "dca_gap_pct": 1.0, "dca_max_orders": 200,
        "dca_reference_mode": "original", "dca_smart_catchup": False,
    })
    assert plan is None


def test_hybrid_smart_dca_respects_cooldown_and_one_fill_per_zone(monkeypatch):
    from datetime import datetime, timezone
    zone_1h = {
        "center": 99.0, "lower": 98.5, "upper": 99.5, "atr": 1.0,
        "last_open": 98.9, "last_close": 99.2, "last_high": 99.4, "last_low": 98.7,
        "rsi": 52.0, "previous_rsi": 49.0, "volume_ratio": 1.0, "pivot_time": "1h-pivot",
    }
    zone_4h = {
        "center": 99.1, "lower": 98.6, "upper": 99.6, "atr": 1.2,
        "last_open": 98.8, "last_close": 99.1, "last_high": 99.5, "last_low": 98.6,
        "rsi": 51.0, "previous_rsi": 48.0, "volume_ratio": 1.0, "pivot_time": "4h-pivot",
    }
    monkeypatch.setattr(api, "_dca_swing_zone", lambda frame, side, mark, timeframe: zone_1h if timeframe == "1H" else zone_4h)
    position = {
        "symbol": "DCA-TESTUSDT", "side": "LONG", "entry": 100.0,
        "original_entry": 100.0, "dca_count": 1,
        "dca_last_filled_at": datetime.now(timezone.utc).isoformat(),
    }
    cfg = {"dca_cooldown_seconds": 300, "dca_confirmation_score": 2, "dca_max_orders": 100}
    plan = api._hybrid_smart_dca_plan(position, 99.2, cfg)
    assert plan and plan.get("wait")
    assert "cooldown" in plan["reason"].lower()

    position["dca_last_filled_at"] = None
    position["dca_last_zone_id"] = "LONG:4h-pivot:1h-pivot"
    position["dca_zone_rearmed"] = False
    plan = api._hybrid_smart_dca_plan(position, 99.2, cfg)
    assert plan and plan.get("wait")
    assert "already been used" in plan["reason"].lower()


def test_hybrid_fixed_fallback_also_obeys_cooldown():
    from datetime import datetime, timezone
    position = {
        "symbol": "DCA-FALLBACK-TESTUSDT", "side": "LONG",
        "entry": 99.0, "original_entry": 100.0, "dca_count": 1,
        "dca_last_filled_at": datetime.now(timezone.utc).isoformat(),
    }
    plan = api._auto_dca_trigger_plan(position, 98.0, {
        "dca_mode": "hybrid", "dca_gap_pct": 1.5, "dca_max_orders": 100,
        "dca_reference_mode": "original", "dca_fixed_fallback": True,
        "dca_cooldown_seconds": 300,
    })
    assert plan is None


def test_initial_exchange_fill_updates_all_entry_references_before_any_dca():
    trade = {
        "entry": 100.0, "original_entry": 99.5, "dca_reference_entry": 99.5,
        "previous_dca_fill": 99.5, "dca_count": 0, "leverage": 10,
        "dca_history": [{"price": 99.5, "qty": 1, "notional": 99.5}],
    }
    api._sync_initial_entry_reference(trade, 100.25, qty=2.0, notional=200.5)
    assert trade["original_entry"] == 100.25
    assert trade["dca_reference_entry"] == 100.25
    assert trade["previous_dca_fill"] == 100.25
    assert trade["dca_history"][0]["price"] == 100.25
    assert trade["dca_history"][0]["qty"] == 2.0


def test_initial_entry_reference_never_changes_after_first_dca():
    trade = {
        "entry": 95.0, "original_entry": 100.0, "dca_reference_entry": 100.0,
        "previous_dca_fill": 96.0, "dca_count": 1, "leverage": 10,
        "dca_history": [{"price": 100.0}, {"price": 96.0}],
    }
    api._sync_initial_entry_reference(trade, 94.0, qty=3.0, notional=282.0)
    assert trade["original_entry"] == 100.0
    assert trade["dca_reference_entry"] == 100.0
    assert trade["previous_dca_fill"] == 96.0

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

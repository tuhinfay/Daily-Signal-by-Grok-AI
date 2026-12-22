from scanner.v5_analysis import apply_recent_market_context


def test_recent_market_context_fills_only_missing_fields():
    signal = {"spread_pct": None, "mark_price": None, "funding_rate": 0.0001}
    snapshot = {"spread_pct": 0.025, "mark_price": 101.5, "funding_rate": 0.0003, "oi_change_1h_pct": 2.4, "book_imbalance_pct": 12}

    copied = apply_recent_market_context(signal, snapshot, age_seconds=20)

    assert copied == 4
    assert signal["spread_pct"] == 0.025
    assert signal["mark_price"] == 101.5
    assert signal["funding_rate"] == 0.0001
    assert signal["oi_change_1h_pct"] == 2.4
    assert signal["orderbook_imbalance_pct"] == 12


def test_stale_or_invalid_market_context_is_not_reused():
    signal = {"spread_pct": None, "mark_price": None}
    snapshot = {"spread_pct": 0.025, "mark_price": 101.5}

    assert apply_recent_market_context(signal, snapshot, age_seconds=61) == 0
    assert apply_recent_market_context(signal, snapshot, age_seconds=None) == 0
    assert signal == {"spread_pct": None, "mark_price": None}

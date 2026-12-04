from scanner.trade_management import adaptive_stop_candidate


def test_atr_trailing_activates_only_after_profit_threshold_and_tightens_long():
    assert adaptive_stop_candidate(
        side="LONG", entry=100, price=100.5, current_stop=95,
        atr=2, supertrend=None, supertrend_direction=0,
        mode="atr", atr_multiplier=2, activation_pct=1,
    ) is None
    candidate = adaptive_stop_candidate(
        side="LONG", entry=100, price=103, current_stop=95,
        atr=1, supertrend=None, supertrend_direction=0,
        mode="atr", atr_multiplier=2, activation_pct=1,
    )
    assert candidate == 101


def test_supertrend_only_uses_direction_aligned_line():
    good = adaptive_stop_candidate(
        side="LONG", entry=100, price=105, current_stop=98,
        atr=1, supertrend=102, supertrend_direction=1,
        mode="supertrend", activation_pct=1,
    )
    wrong = adaptive_stop_candidate(
        side="LONG", entry=100, price=105, current_stop=98,
        atr=1, supertrend=102, supertrend_direction=-1,
        mode="supertrend", activation_pct=1,
    )
    assert good == 102
    assert wrong is None


def test_combined_trailing_never_widens_existing_stop():
    long_stop = adaptive_stop_candidate(
        side="LONG", entry=100, price=110, current_stop=100,
        atr=3, supertrend=104, supertrend_direction=1,
        mode="combined", atr_multiplier=2, activation_pct=1,
    )
    short_stop = adaptive_stop_candidate(
        side="SHORT", entry=100, price=90, current_stop=100,
        atr=3, supertrend=96, supertrend_direction=-1,
        mode="combined", atr_multiplier=2, activation_pct=1,
    )
    assert long_stop == 104
    assert short_stop == 96


def test_adaptive_trailing_is_off_by_default_and_rejects_unknown_mode():
    for mode in ("off", "unknown"):
        assert adaptive_stop_candidate(
            side="LONG", entry=100, price=110, current_stop=95,
            atr=2, supertrend=105, supertrend_direction=1,
            mode=mode,
        ) is None

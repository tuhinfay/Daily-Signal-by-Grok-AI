import json

from scanner.social_publishing import (
    BINANCE_TRADE_CARD_TEMPLATES,
    SIGNAL_POST_TEMPLATES,
    _ROOT,
    render_binance_trade_card,
    render_signal_post,
)


def sample_signal():
    return {
        "symbol": "SOLUSDT",
        "side": "LONG",
        "trade_style": "scalp",
        "entry_timeframe": "5m",
        "entry": 150.25,
        "stop_loss": 148.90,
        "tp1": 152.10,
        "tp2": 154.00,
        "rr": 1.4,
        "rr2": 2.8,
        "adx": 28.4,
        "rsi": 61.2,
        "reasons": ["5M bullish structure", "RSI momentum positive"],
    }


def test_all_curated_templates_render_nonempty_text():
    payload = sample_signal()
    for template in SIGNAL_POST_TEMPLATES:
        text = render_signal_post(payload, template["id"])
        assert "SOLUSDT" in text
        assert "150.25" in text
        if template["id"] in {"classic", "closed_result"}:
            assert "148.9" in text  # approved classic layout remains unchanged
        else:
            assert "148.90" in text
        assert text.strip()


def test_default_template_preserves_current_signal_layout():
    text = render_signal_post(sample_signal(), "classic")
    lines = text.splitlines()
    assert lines[0] == "SOLUSDT 🟢 LONG SIGNAL · SCALPING"
    assert lines[1] == "🎯 Entry: 150.25 (Follow 5M Candle)"
    assert lines[2] == "🛡️ SL: 148.9"
    assert lines[3].startswith("🥇 TP1:")
    assert lines[4].startswith("🥈 TP2:")


def test_hashtag_and_follow_overrides_are_applied():
    no_tags_no_follow = render_signal_post(
        sample_signal(), "classic", hashtag_mode="none", follow_mode="never"
    )
    assert "#SOL" in no_tags_no_follow
    assert "#CryptoTrading" not in no_tags_no_follow
    assert "Follow for" not in no_tags_no_follow

    extended = render_signal_post(
        sample_signal(), "classic", hashtag_mode="extended", follow_mode="always"
    )
    assert len([line for line in extended.splitlines() if line.startswith("#")]) == 5
    assert "📣 Follow me for daily market analysis, crypto insights and trading signals." in extended


def test_analysis_templates_use_signal_reasons_not_generic_claims():
    text = render_signal_post(sample_signal(), "analysis_brief")
    assert "5M bullish structure" in text
    assert "RSI momentum positive" in text


def test_auto_random_template_mode_publishes_signal(monkeypatch):
    import scanner.social_publishing as social

    settings = {
        "post_template_mode": "random",
        "enabled_post_templates": ["classic", "hook_market"],
        "hashtag_mode": "none",
        "follow_mode": "never",
        "coin_daily_limit": 1,
        "platforms": {
            "binance_square": {
                "enabled": True,
                "signals_enabled": True,
                "daily_limit": 20,
                "min_gap_minutes": 0,
            }
        },
    }
    state = {}
    monkeypatch.setattr(
        social.db,
        "get_meta",
        lambda key, default="{}": json.dumps(settings if key == "social_publishing_settings" else state),
    )
    monkeypatch.setattr(social.db, "set_meta", lambda key, value: None)
    monkeypatch.setattr(social.random, "choice", lambda choices: choices[0])
    monkeypatch.setattr(
        social,
        "publish_post",
        lambda platform, text, *args, **kwargs: {"ok": True, "platform": platform},
    )

    result = social.publish_auto_event("signal", sample_signal())
    assert result == {"binance_square": "POSTED"}


def test_only_two_approved_binance_share_designs_exist_and_render():
    payload = {
        "status": "CLOSED",
        "symbol": "ETHUSDC",
        "side": "SHORT",
        "leverage": 100,
        "entry": 1954.04,
        "average_close_price": 1937.65,
        "realized_pnl": 7.97,
        "qty": 0.04,
        "notional": 78.16,
        "margin": 0.7816,
        "closed_at": "2026-12-11T10:25:51+06:00",
    }
    assert set(BINANCE_TRADE_CARD_TEMPLATES) == {"binance_1", "binance_2"}
    assert len(BINANCE_TRADE_CARD_TEMPLATES) == 2
    for template_id, template_meta in BINANCE_TRADE_CARD_TEMPLATES.items():
        filename = template_meta["file"]
        assert (_ROOT / "share_assets" / filename).is_file(), filename
        image = render_binance_trade_card({**payload, "share_template_id": template_id})
        assert image.startswith(bytes((137, 80, 78, 71, 13, 10, 26, 10)))
        assert len(image) > 20_000


def test_closed_binance_share_card_requires_verified_realized_pnl():
    payload = {
        "status": "CLOSED",
        "symbol": "BTCUSDT",
        "entry": 100000,
        "average_close_price": 101000,
        "realized_pnl": None,
    }
    import pytest

    with pytest.raises(ValueError, match="confirmed realized PnL"):
        render_binance_trade_card(payload)

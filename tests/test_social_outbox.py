import json
import queue
from datetime import datetime, timezone

import scanner.social_publishing as social


def test_closed_trade_releases_coin_repost_lock(monkeypatch):
    state = {"_coin_open": {"telegram:SOL": "2026-12-18T00:00:00+00:00", "binance_square:SOL": "2026-12-18T00:00:00+00:00", "facebook:BTC": "2026-12-18T00:00:00+00:00"}}
    writes = []
    monkeypatch.setattr(social.db, "get_meta", lambda key, default="{}": json.dumps(state))
    monkeypatch.setattr(social.db, "set_meta", lambda key, value: writes.append(json.loads(value)))
    social._release_coin_repost_lock({"symbol": "SOLUSDT", "status": "CLOSED"})
    assert writes[-1]["_coin_open"] == {"facebook:BTC": "2026-12-18T00:00:00+00:00"}


def test_daily_summary_publishes_once_after_2355_bangladesh(monkeypatch):
    from datetime import timedelta
    from zoneinfo import ZoneInfo
    state = {}
    settings = {"platforms": {"binance_square": {"enabled": True, "daily_summary_enabled": True, "daily_limit": 100, "min_gap_minutes": 0}}}
    monkeypatch.setattr(social.db, "get_meta", lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else json.dumps(state))
    monkeypatch.setattr(social.db, "set_meta", lambda key, value: state.update(json.loads(value)))
    monkeypatch.setattr("scanner.signal_analytics.summary", lambda **kwargs: {
        "total": 12, "wins": 7, "losses": 3, "running": 2, "resolved": 10,
        "win_ratio": 70.0, "roi_pct": 2.5, "rejected": 1,
        "target_scenarios": {
            "tp1": {"wins": 7}, "tp2": {"wins": 5}, "tp3": {"wins": 2},
        },
    })
    posted = []
    monkeypatch.setattr(social, "publish_post", lambda platform, message: posted.append((platform, message)) or {"ok": True})
    now = datetime(2026, 12, 18, 23, 56, tzinfo=ZoneInfo("Asia/Dhaka"))
    result = social.publish_daily_summary(now)
    assert result["binance_square"] == "POSTED"
    assert len(posted) == 1 and "Estimated ROI: +2.5000%" in posted[0][1]
    assert "USDT" not in posted[0][1]
    assert "TP1: 7 · TP2: 5 · TP3: 2" in posted[0][1]
    assert "excludes fees" in posted[0][1]
    assert social.publish_daily_summary(now) == {}
    assert len(posted) == 1

def test_new_signal_is_transient_and_not_saved_to_outbox(monkeypatch):
    pending = queue.Queue()
    writes = []
    settings = {"platforms": {"binance_square": {"enabled": True, "signals_enabled": True}}}
    monkeypatch.setattr(social.db, "get_meta", lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else default)
    monkeypatch.setattr(social, "start_worker", lambda: None)
    monkeypatch.setattr(social, "_EVENT_QUEUE", pending)
    monkeypatch.setattr(social, "_read_outbox", lambda: [])
    monkeypatch.setattr(social, "_write_outbox", lambda rows: writes.append(rows))

    social.enqueue_auto_event("signal", {"symbol": "BTCUSDT", "side": "LONG"})

    event_type, payload = pending.get_nowait()
    assert event_type == "signal"
    assert payload["symbol"] == "BTCUSDT"
    assert payload["_social_event_created_at"]
    assert writes == []


def test_closed_trade_is_persisted_with_configured_verification_delay(monkeypatch):
    writes = []
    scheduled = []
    monkeypatch.setattr(social, "start_worker", lambda: None)
    monkeypatch.setattr(social, "_read_outbox", lambda: writes[-1] if writes else [])
    monkeypatch.setattr(social, "_write_outbox", lambda rows: writes.append([dict(row) for row in rows]))
    monkeypatch.setattr(social, "_schedule_outbox_row", lambda row, delay: scheduled.append((row, delay)))
    settings = {
        "result_delay_minutes": 2,
        "platforms": {"binance_square": {"enabled": True, "results_enabled": True}},
    }
    monkeypatch.setattr(
        social.db,
        "get_meta",
        lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else "{}",
    )
    before = datetime.now(timezone.utc).timestamp()

    social.enqueue_auto_event("closed", {
        "id": "trade-1", "symbol": "ETHUSDT", "side": "SHORT",
        "status": "CLOSED", "realized_pnl": 4.25,
    })

    row = writes[-1][0]
    assert row["event_type"] == "closed"
    assert row["payload"]["id"] == "trade-1"
    assert 119 <= row["not_before"] - before <= 121
    assert scheduled and 119 <= scheduled[0][1] <= 121


def test_repeated_closed_event_updates_existing_outbox_item(monkeypatch):
    writes = []
    scheduled = []
    monkeypatch.setattr(social, "start_worker", lambda: None)
    monkeypatch.setattr(social, "_read_outbox", lambda: writes[-1] if writes else [])
    monkeypatch.setattr(social, "_write_outbox", lambda rows: writes.append([dict(row) for row in rows]))
    monkeypatch.setattr(social, "_schedule_outbox_row", lambda row, delay: scheduled.append(row))
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps({
            "platforms": {"binance_square": {"enabled": True, "results_enabled": True}}
        }) if key == "social_publishing_settings" else "{}",
    )

    social.enqueue_auto_event("closed", {
        "id": "trade-2", "status": "CLOSED", "realized_pnl": 1.0,
    })
    social.enqueue_auto_event("closed", {
        "id": "trade-2", "status": "CLOSED", "realized_pnl": 2.0,
    })

    assert len(writes[-1]) == 1
    assert writes[-1][0]["payload"]["realized_pnl"] == 2.0
    assert len(scheduled) == 1


def test_closed_trade_pnl_readiness_waits_for_exchange_fee_sync():
    base = {
        "id": "trade-3", "status": "CLOSED", "realized_pnl": 0.0,
        "exchange_executions": {
            "binance": {
                "status": "CLOSED", "net_realized_pnl": None,
            }
        },
    }
    assert not social._closed_trade_pnl_ready(base)
    base["exchange_executions"]["binance"]["net_realized_pnl"] = 0.0
    assert social._closed_trade_pnl_ready(base)
    base["pnl_sync_pending"] = True
    assert not social._closed_trade_pnl_ready(base)


def test_closed_trade_event_uses_latest_persisted_trade(monkeypatch):
    latest = {
        "id": "trade-4", "symbol": "SOLUSDT", "status": "CLOSED",
        "realized_pnl": 3.75, "average_close_price": 151.2,
    }
    monkeypatch.setattr(social.db, "load_trades", lambda: {"trade-4": latest})
    refreshed = social._latest_closed_trade({"id": "trade-4", "realized_pnl": None})
    assert refreshed["realized_pnl"] == 3.75
    assert refreshed["average_close_price"] == 151.2


def test_completed_closed_event_is_not_requeued(monkeypatch):
    settings = {
        "platforms": {"binance_square": {"enabled": True, "results_enabled": True}},
    }
    state = {"binance_square:closed:trade-5": "2026-12-13T10:00:00+00:00"}
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else json.dumps(state),
    )
    assert social._closed_event_already_completed({
        "id": "trade-5", "status": "CLOSED", "realized_pnl": 2.0,
    })


def test_incomplete_closed_event_does_not_release_coin_repost_lock(monkeypatch):
    released = []
    monkeypatch.setattr(social, "_release_coin_repost_lock", lambda payload: released.append(payload))
    monkeypatch.setattr(social, "start_worker", lambda: None)
    monkeypatch.setattr(social, "_closed_event_already_completed", lambda payload: False)
    monkeypatch.setattr(social, "_read_outbox", lambda: [])
    monkeypatch.setattr(social, "_write_outbox", lambda rows: None)
    monkeypatch.setattr(social, "_schedule_outbox_row", lambda row, delay: None)
    settings = {"platforms": {"binance_square": {"enabled": True, "results_enabled": True}}}
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else "{}",
    )

    social.enqueue_auto_event("closed", {
        "id": "trade-pending", "symbol": "SOLUSDT", "status": "CLOSED",
        "realized_pnl": None, "pnl_sync_pending": True,
    })

    assert released == []


def test_win_post_is_a_separate_tp1_milestone_template():
    text = social.render_win_trade_post({
        "symbol": "SOLUSDT", "side": "LONG", "entry": 100,
        "tp1": 110, "status": "OPEN",
    })
    assert "SOL" in text and "TP1 HIT" in text
    assert "LONG" in text and "Entry 100" in text and "TP1 110" in text
    assert "remaining position continues" in text
    assert "Realized result" not in text


def test_win_event_falls_back_to_text_when_trade_card_rendering_fails(monkeypatch):
    state = {}
    settings = {"platforms": {"telegram": {
        "enabled": True, "win_enabled": True, "daily_limit": 100, "min_gap_minutes": 0,
    }}}
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps(settings if key == "social_publishing_settings" else state),
    )
    monkeypatch.setattr(
        social.db, "set_meta",
        lambda key, value: state.update(json.loads(value)) if key == "social_publishing_state_v1" else None,
    )
    monkeypatch.setattr(social, "render_binance_trade_card", lambda payload: (_ for _ in ()).throw(ModuleNotFoundError("PIL")))
    posted = []
    monkeypatch.setattr(
        social, "publish_post",
        lambda platform, text, image_bytes=None, *args, **kwargs: posted.append((platform, text, image_bytes)) or {"ok": True},
    )
    result = social.publish_auto_event("win", {
        "id": "trade-win-no-image", "symbol": "SOLUSDT", "side": "LONG",
        "entry": 100, "tp1": 110, "status": "OPEN",
    })
    assert result == {"telegram": "POSTED"}
    assert len(posted) == 1 and posted[0][2] is None
    assert "TP1 HIT" in posted[0][1]


def test_win_event_posts_once_per_trade_when_platform_win_toggle_is_enabled(monkeypatch):
    state = {}
    settings = {
        "hashtag_mode": "light",
        "platforms": {
            "telegram": {
                "enabled": True, "win_enabled": True,
                "daily_limit": 100, "min_gap_minutes": 0,
            }
        },
    }
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps(
            settings if key == "social_publishing_settings" else state
        ),
    )
    monkeypatch.setattr(
        social.db, "set_meta",
        lambda key, value: state.update(json.loads(value))
        if key == "social_publishing_state_v1" else None,
    )
    posted = []
    monkeypatch.setattr(
        social, "publish_post",
        lambda platform, text, *args, **kwargs: posted.append((platform, text)) or {"ok": True},
    )
    monkeypatch.setattr(social, "render_binance_trade_card", lambda payload: None)
    payload = {
        "id": "trade-win-1", "symbol": "SOLUSDT", "side": "LONG",
        "entry": 100, "tp1": 110, "status": "OPEN",
    }

    first = social.publish_auto_event("win", payload)
    second = social.publish_auto_event("win", payload)

    assert first == {"telegram": "POSTED"}
    assert second == {}
    assert len(posted) == 1
    assert "TP1 HIT" in posted[0][1]




def test_enqueue_win_event_is_durable_and_waits_one_second(monkeypatch):
    settings = {
        "platforms": {"telegram": {"enabled": True, "win_enabled": True}},
    }
    outbox = []
    scheduled = []
    monkeypatch.setattr(
        social.db, "get_meta",
        lambda key, default="{}": json.dumps(settings) if key == "social_publishing_settings" else "[]",
    )
    monkeypatch.setattr(social, "start_worker", lambda: None)
    monkeypatch.setattr(social, "_read_outbox", lambda: list(outbox))
    monkeypatch.setattr(social, "_write_outbox", lambda rows: outbox.__setitem__(slice(None), rows))
    monkeypatch.setattr(social, "_schedule_outbox_row", lambda row, delay: scheduled.append((row, delay)))

    social.enqueue_auto_event("win", {
        "id": "trade-win-queued", "symbol": "SOLUSDT", "side": "LONG",
        "tp1_filled": True, "tp1": 110,
    })

    assert len(outbox) == 1
    assert outbox[0]["event_type"] == "win"
    assert outbox[0]["payload"]["tp1_filled"] is True
    assert len(scheduled) == 1
    assert 0.8 <= scheduled[0][1] <= 1.1



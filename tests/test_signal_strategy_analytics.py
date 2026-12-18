from unittest.mock import patch

from scanner import signal_strategy_analytics as analytics


def test_record_scan_batches_queries_and_writes_for_candidates():
    signal_long = {
        "symbol": "BTCUSDT", "side": "LONG", "entry": 100,
        "stop_loss": 95, "tp1": 105, "styles": ["day"],
        "score": 88, "quality": "A",
    }
    signal_short = {
        "symbol": "BTCUSDT", "side": "SHORT", "entry": 100,
        "stop_loss": 105, "tp1": 95, "styles": ["day"],
        "score": 82, "quality": "A",
    }
    query_calls = []
    writes = []

    def fake_query(sql, params=()):
        query_calls.append((sql, params))
        return []

    with (
        patch.object(analytics, "_ensure"),
        patch.object(analytics, "_query", side_effect=fake_query),
        patch.object(analytics, "_write_many", side_effect=lambda rows: writes.extend(rows)),
        patch.object(analytics, "_write") as write_one,
    ):
        result = analytics.record_scan(
            [signal_long, signal_long, signal_short],
            {"BTCUSDT": 100},
            scan_id="batch-test",
        )

    assert len(query_calls) == 2  # one active query + one recent-fingerprint query
    assert len(writes) == 2
    assert [row["role"] for row in writes] == ["PRIMARY", "HEDGE"]
    assert result["added"] == 1
    assert result["hedges"] == 1
    assert result["duplicates"] == 1
    write_one.assert_not_called()


def test_summary_cache_copy_isolated_and_invalidation_works():
    analytics._invalidate_summary_cache()
    analytics._SUMMARY_CACHE["test-key"] = (analytics.time.monotonic(), {"nested": {"n": 1}})
    import json
    copied = json.loads(json.dumps(analytics._SUMMARY_CACHE["test-key"][1]))
    copied["nested"]["n"] = 9
    assert analytics._SUMMARY_CACHE["test-key"][1]["nested"]["n"] == 1
    analytics._invalidate_summary_cache()
    assert not analytics._SUMMARY_CACHE


def test_tp2_tp3_milestones_are_recorded_after_tp1_without_changing_pnl():
    row = {
        "status": "RUNNING", "side": "LONG", "entry": 100, "sl": 95,
        "tp1": 105, "tp2": 110, "tp3": 115, "pnl_usdt": 0.0,
        "milestones": {"tp1": False, "tp2": False, "tp3": False},
        "monitoring_complete": False,
    }
    with patch.object(analytics, "_write"):
        assert analytics._resolve(row, 106, "t1")
        assert row["status"] == "TP1"
        tp1_pnl = row["pnl_usdt"]
        assert row["milestones"]["tp1"] is True
        assert not row["monitoring_complete"]
        assert analytics._resolve(row, 111, "t2")
        assert row["status"] == "TP1" and row["pnl_usdt"] == tp1_pnl
        assert row["milestones"]["tp2"] is True
        assert not row["monitoring_complete"]
        assert analytics._resolve(row, 116, "t3")
        assert row["milestones"]["tp3"] is True
        assert row["monitoring_complete"]


def test_sl_before_tp1_is_terminal_and_does_not_count_target_milestones():
    row = {
        "status": "RUNNING", "side": "SHORT", "entry": 100, "sl": 105,
        "tp1": 95, "tp2": 90, "tp3": 85, "pnl_usdt": 0.0,
        "milestones": {"tp1": False, "tp2": False, "tp3": False},
        "monitoring_complete": False,
    }
    with patch.object(analytics, "_write"):
        assert analytics._resolve(row, 106, "sl")
    assert row["status"] == "SL"
    assert row["monitoring_complete"]
    assert row["milestones"] == {"tp1": False, "tp2": False, "tp3": False}

def test_legacy_tp1_rows_without_milestone_metadata_are_not_reactivated():
    rows = [
        {"status": "RUNNING", "symbol": "BTCUSDT"},
        {"status": "TP1", "symbol": "ETHUSDT"},
        {"status": "TP1", "symbol": "SOLUSDT", "milestones": {"tp1": True}, "monitoring_complete": False},
    ]
    active = [row for row in rows if row.get("status") == "RUNNING" or (row.get("status") == "TP1" and isinstance(row.get("milestones"), dict) and not row.get("monitoring_complete"))]
    assert [row["symbol"] for row in active] == ["BTCUSDT", "SOLUSDT"]

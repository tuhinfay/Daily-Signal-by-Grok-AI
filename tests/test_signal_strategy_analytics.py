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

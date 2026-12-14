import json

from scanner import signal_analytics


def _memory_store(monkeypatch):
    store = {}

    def get_meta(key, default=""):
        return store.get(key, default)

    def set_meta(key, value):
        store[key] = value

    monkeypatch.setattr(signal_analytics.db, "get_meta", get_meta)
    monkeypatch.setattr(signal_analytics.db, "set_meta", set_meta)
    return store


def test_scan_tracking_records_and_deduplicates(monkeypatch):
    store = _memory_store(monkeypatch)
    signal = {
        "symbol": "BTCUSDT",
        "side": "LONG",
        "entry": 100,
        "stop_loss": 95,
        "tp1": 105,
        "tp2": 110,
        "styles": ["scalp"],
        "score": 82,
    }

    first = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-1")
    assert first == {
        "enabled": True, "received": 1, "added": 1, "duplicates": 0, "rejected": 0
    }

    # Re-reading the same completed scan must not write or count it twice.
    second = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-1")
    assert second == first

    # A later scan of the same setup is deduplicated within the 90-minute window.
    third = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-2")
    assert third["added"] == 0
    assert third["duplicates"] == 1
    assert len(json.loads(store["experimental_signal_analytics_v1"])["records"]) == 1


def test_scan_tracking_updates_tp1_then_sl(monkeypatch):
    _memory_store(monkeypatch)
    signal = {
        "symbol": "ETHUSDT",
        "side": "LONG",
        "entry": 100,
        "sl": 95,
        "tp1": 105,
        "style": "day",
    }

    signal_analytics.record_scan([signal], {"ETHUSDT": 100}, scan_id="scan-a")
    signal_analytics.record_scan([], {"ETHUSDT": 106}, scan_id="scan-b")
    after_tp1 = signal_analytics.summary("all")
    assert after_tp1["total"] == 1
    assert after_tp1["tp1_hit"] == 1
    assert after_tp1["running"] == 1

    signal_analytics.record_scan([], {"ETHUSDT": 94}, scan_id="scan-c")
    after_sl = signal_analytics.summary("all")
    assert after_sl["sl_hit"] == 1
    assert after_sl["running"] == 0
    assert after_sl["recent"][0]["final_status"] == "SL_HIT"

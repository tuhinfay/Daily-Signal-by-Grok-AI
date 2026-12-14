import json
import unittest
from unittest.mock import patch

from scanner import signal_analytics


class TestSignalAnalytics(unittest.TestCase):
    def setUp(self):
        self.store = {}
        self.get_meta_patch = patch.object(
            signal_analytics.db, "get_meta",
            side_effect=lambda key, default="": self.store.get(key, default),
        )
        self.set_meta_patch = patch.object(
            signal_analytics.db, "set_meta",
            side_effect=lambda key, value: self.store.__setitem__(key, value),
        )
        self.get_meta_patch.start()
        self.set_meta_patch.start()
        self.addCleanup(self.get_meta_patch.stop)
        self.addCleanup(self.set_meta_patch.stop)

    def test_scan_tracking_records_and_deduplicates(self):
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
        self.assertEqual(first, {
            "enabled": True, "received": 1, "added": 1, "duplicates": 0, "rejected": 0
        })

        # Re-reading the same completed scan must not count it twice.
        second = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-1")
        self.assertEqual(second, first)

        # A later scan of the same setup is deduplicated within 90 minutes.
        third = signal_analytics.record_scan([signal], {"BTCUSDT": 100}, scan_id="scan-2")
        self.assertEqual(third["added"], 0)
        self.assertEqual(third["duplicates"], 1)
        saved = json.loads(self.store["experimental_signal_analytics_v1"])
        self.assertEqual(len(saved["records"]), 1)

    def test_scan_tracking_updates_tp1_then_sl(self):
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
        self.assertEqual(after_tp1["total"], 1)
        self.assertEqual(after_tp1["tp1_hit"], 1)
        self.assertEqual(after_tp1["running"], 1)

        signal_analytics.record_scan([], {"ETHUSDT": 94}, scan_id="scan-c")
        after_sl = signal_analytics.summary("all")
        self.assertEqual(after_sl["sl_hit"], 1)
        self.assertEqual(after_sl["running"], 0)
        self.assertEqual(after_sl["recent"][0]["final_status"], "SL_HIT")


if __name__ == "__main__":
    unittest.main()

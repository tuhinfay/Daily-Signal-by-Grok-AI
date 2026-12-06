import unittest

import api


class AutoDcaTriggerPlanTests(unittest.TestCase):
    def cfg(self, **overrides):
        value = {
            "dca_gap_pct": 1.5,
            "dca_max_orders": 4,
            "dca_reference_mode": "original",
            "dca_smart_catchup": True,
            "dca_range_min_pct": 0,
            "dca_range_max_pct": 0,
        }
        value.update(overrides)
        return value

    def position(self, **overrides):
        value = {
            "side": "LONG", "entry": 100.0, "original_entry": 100.0,
            "dca_count": 0, "dca_next_step": 1,
            "dca_history": [{"price": 100.0, "qty": 1.0}],
        }
        value.update(overrides)
        return value

    def test_average_reference_triggers_for_long_without_unbound_step(self):
        plan = api._auto_dca_trigger_plan(
            self.position(), 98.0, self.cfg(dca_reference_mode="average"))
        self.assertIsNotNone(plan)
        self.assertEqual(plan["ref_mode"], "average")
        self.assertEqual(plan["step"], 1)

    def test_last_reference_triggers_for_short(self):
        position = self.position(
            side="SHORT", entry=100.0, original_entry=100.0,
            dca_history=[{"price": 100.0, "qty": 1.0}, {"price": 101.0, "qty": 0.5}],
        )
        plan = api._auto_dca_trigger_plan(
            position, 103.0, self.cfg(dca_reference_mode="last"))
        self.assertIsNotNone(plan)
        self.assertEqual(plan["anchor"], 101.0)

    def test_original_reference_advances_step(self):
        position = self.position(dca_count=1, dca_next_step=2)
        plan = api._auto_dca_trigger_plan(position, 96.9, self.cfg())
        self.assertIsNotNone(plan)
        self.assertEqual(plan["step"], 2)

    def test_rearm_waits_for_recovery_then_allows_next_trigger(self):
        position = self.position(dca_wait_rearm=True)
        self.assertIsNone(api._auto_dca_trigger_plan(position, 99.0, self.cfg(dca_reference_mode="average")))
        self.assertFalse(position["dca_wait_rearm"])
        self.assertIsNotNone(api._auto_dca_trigger_plan(position, 98.0, self.cfg(dca_reference_mode="average")))

    def test_range_filter_blocks_out_of_range_add(self):
        plan = api._auto_dca_trigger_plan(
            self.position(), 95.0, self.cfg(dca_range_max_pct=3.0))
        self.assertIsNone(plan)

    def test_pending_exchange_dca_blocks_duplicate_trigger(self):
        self.assertIsNone(api._auto_dca_trigger_plan(
            self.position(auto_dca_pending=True), 98.0, self.cfg()))


if __name__ == "__main__":
    unittest.main()

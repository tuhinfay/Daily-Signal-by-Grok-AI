import unittest
from unittest.mock import patch

import api


class ExchangeDefaultsTests(unittest.TestCase):
    def test_only_bybit_and_binance_are_available(self):
        self.assertEqual(set(api.exchange_manager.EXCHANGES), {"bybit", "binance"})

    def test_first_run_migration_turns_every_exchange_off_and_removes_retired_venues(self):
        store = {
            "exchange_ui_state": '{"mode":"live","enabled":{"bitget":true,"bybit":true,"binance":true}}'
        }

        def get_meta(key, default=""):
            return store.get(key, default)

        def set_meta(key, value):
            store[key] = value

        with patch.object(api.db, "get_meta", side_effect=get_meta), \
             patch.object(api.db, "set_meta", side_effect=set_meta):
            state = api._get_exchange_ui_state()
            self.assertEqual(state["mode"], "live")
            self.assertEqual(state["enabled"], {"bybit": False, "binance": False})
            self.assertEqual(store["exchange_defaults_migrated_v2"], "1")
            saved = __import__("json").loads(store["exchange_ui_state"])
            self.assertEqual(saved["enabled"], {"bybit": False, "binance": False})

    def test_manual_exchange_toggle_is_preserved_after_one_time_migration(self):
        store = {
            "exchange_defaults_migrated_v2": "1",
            "exchange_ui_state": '{"mode":"demo","enabled":{"bybit":true,"binance":false,"bitget":true}}'
        }

        def get_meta(key, default=""):
            return store.get(key, default)

        with patch.object(api.db, "get_meta", side_effect=get_meta):
            state = api._get_exchange_ui_state()
        self.assertEqual(state["enabled"], {"bybit": True, "binance": False})


if __name__ == "__main__":
    unittest.main()

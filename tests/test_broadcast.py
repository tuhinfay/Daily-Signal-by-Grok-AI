import json
import unittest
from unittest.mock import patch

from scanner import broadcast


class BroadcastTests(unittest.TestCase):
    def setUp(self):
        self.state = {}
        def get_meta(key, default="{}"):
            return json.dumps(self.state) if self.state else default
        def set_meta(key, value):
            self.state.clear()
            self.state.update(json.loads(value))
        self.get_patch = patch.object(broadcast.db, "get_meta", side_effect=get_meta)
        self.set_patch = patch.object(broadcast.db, "set_meta", side_effect=set_meta)
        self.get_patch.start()
        self.set_patch.start()
        self.addCleanup(self.get_patch.stop)
        self.addCleanup(self.set_patch.stop)

    def test_broadcast_is_off_by_default(self):
        self.assertFalse(broadcast.get_settings()["enabled"])
        self.assertFalse(broadcast.token_valid("anything"))

    def test_token_only_works_when_enabled_and_rotation_revokes_old_token(self):
        token1 = broadcast.rotate_token()["token"]
        self.assertFalse(broadcast.token_valid(token1))
        broadcast.set_enabled(True)
        self.assertTrue(broadcast.token_valid(token1))
        token2 = broadcast.rotate_token()["token"]
        self.assertFalse(broadcast.token_valid(token1))
        self.assertTrue(broadcast.token_valid(token2))
        broadcast.set_enabled(False)
        self.assertFalse(broadcast.token_valid(token2))


if __name__ == "__main__":
    unittest.main()

import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from scanner import db


class DatabaseBatchPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.old_backend = db._backend
        self.old_path = db._sqlite_path
        self.old_pg = db._pg
        db._backend = "sqlite"
        db._pg = None
        db._sqlite_path = os.path.join(self.temp.name, "test.db")
        db.init_db(default_balance=250.0)

    def tearDown(self):
        db._backend = self.old_backend
        db._pg = self.old_pg
        db._sqlite_path = self.old_path
        self.temp.cleanup()

    def test_batch_saves_trades_and_account_in_one_transaction(self):
        trades = [
            {"id": "trade-1", "symbol": "BTCUSDT", "status": "RUNNING"},
            {"id": "trade-2", "symbol": "SOLUSDT", "status": "CLOSED"},
        ]
        account = {
            "balance": 260.0, "equity": 265.0,
            "realized_pnl": 10.0, "start_balance": 250.0,
        }
        db.save_trades_and_account(trades, account)
        self.assertEqual(set(db.load_trades()), {"trade-1", "trade-2"})
        self.assertEqual(db.load_account(), account)


    def test_concurrent_trade_writes_are_serialized_without_losing_rows(self):
        trades = [
            {"id": f"trade-{index}", "symbol": "BTCUSDT", "status": "RUNNING"}
            for index in range(40)
        ]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(db.save_trade, trades))
        saved = db.load_trades()
        self.assertEqual(set(saved), {trade["id"] for trade in trades})

    def test_save_all_trades_replaces_old_snapshot_using_batch_write(self):
        db.save_trade({"id": "old", "symbol": "OLDUSDT"})
        replacement = {
            "new-1": {"id": "new-1", "symbol": "BTCUSDT"},
            "new-2": {"id": "new-2", "symbol": "ETHUSDT"},
        }
        db.save_all_trades(replacement)
        self.assertEqual(set(db.load_trades()), {"new-1", "new-2"})


if __name__ == "__main__":
    unittest.main()

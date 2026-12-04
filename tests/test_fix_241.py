import sqlite3
import tempfile
import unittest
from pathlib import Path
from signaldesk import core

class Fix241Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'db.sqlite'
        self.db = core.connect(self.path)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_direct_payout_insert_and_update_rejected(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('INSERT INTO payouts VALUES (?,?,?,?)', ('EUR/USD', 1, 5, 'test'))
        self.db.execute('INSERT INTO payouts VALUES (?,?,?,?)', ('EUR/USD', 1, .92, 'test'))
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('UPDATE payouts SET rate=5')
        self.db.rollback()

    def test_direct_paper_payout_rejected(self):
        self.db.execute('INSERT INTO predictions(asset,created_ts,expiry_ts,entry_price,direction,model,source) VALUES (?,?,?,?,?,?,?)', ('X', 100, 160, 100, 'UP', 'test', 'csv'))
        pid = self.db.execute('SELECT id FROM predictions').fetchone()[0]
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('INSERT INTO paper_trades(prediction_id,stake,payout_rate,opened_ts,balance_before) VALUES (?,?,?,?,?)', (pid, 1, 5, 100, 1000))
        self.db.rollback()

    def test_settlement_rollback_when_balance_recalculation_fails(self):
        self.db.execute('INSERT INTO predictions(asset,created_ts,expiry_ts,entry_price,direction,model,source) VALUES (?,?,?,?,?,?,?)', ('X', 100, 160, 100, 'UP', 'test', 'csv'))
        pid = self.db.execute('SELECT id FROM predictions').fetchone()[0]
        core.open_paper(self.db, pid, 10, .92)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)', ('X', 160, 101, 'csv'))
        self.db.commit()
        self.db.execute('CREATE TRIGGER fail_balance BEFORE UPDATE OF balance_after ON paper_trades BEGIN SELECT RAISE(ABORT, "simulated crash"); END')
        self.db.commit()
        with self.assertRaises(sqlite3.IntegrityError):
            core.settle(self.db, 'X')
        self.assertEqual(self.db.execute('SELECT status FROM predictions WHERE id=?', (pid,)).fetchone()[0], 'PENDING')
        self.assertEqual(self.db.execute('SELECT status FROM paper_trades WHERE prediction_id=?', (pid,)).fetchone()[0], 'OPEN')
        self.db.execute('DROP TRIGGER fail_balance')
        self.db.commit()
        self.assertEqual(core.settle(self.db, 'X'), 1)
        self.assertAlmostEqual(core.trade_stats(self.db)['balance'], 1009.2)

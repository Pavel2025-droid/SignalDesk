import sqlite3
import tempfile
import unittest
from pathlib import Path
from signaldesk import core

class ReverseAudit242(unittest.TestCase):
    def test_parallel_stakes_do_not_overdraw(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'db.sqlite3'
            a=core.connect(path); b=core.connect(path)
            for i in (1,2):
                a.execute('INSERT INTO predictions(asset,created_ts,expiry_ts,entry_price,direction,model,source) VALUES (?,?,?,?,?,?,?)', ('X',i,i+60,100,'UP','M','csv'))
            a.commit()
            core.open_paper(a,1,700,.9)
            with self.assertRaises(ValueError): core.open_paper(b,2,400,.9)
            self.assertEqual(a.execute('SELECT COUNT(*) FROM paper_trades').fetchone()[0],1)
            a.close(); b.close()

    def test_settle_does_not_commit_outer_transaction(self):
        db=core.connect(':memory:')
        db.execute("INSERT INTO settings VALUES ('uncommitted_marker','x')")
        core.settle(db,'X')
        self.assertTrue(db.in_transaction)
        db.rollback()
        self.assertIsNone(db.execute("SELECT value FROM settings WHERE key='uncommitted_marker'").fetchone())
        db.close()

    def test_zero_payout_still_counts_win(self):
        db=core.connect(':memory:')
        db.execute("INSERT INTO predictions(asset,created_ts,expiry_ts,entry_price,direction,model,source) VALUES ('X',1,61,100,'UP','M','csv')")
        db.execute("INSERT INTO ticks(asset,ts,price,source) VALUES ('X',61,101,'csv')")
        db.commit()
        core.open_paper(db,1,10,0)
        core.settle(db,'X')
        self.assertEqual(core.trade_stats(db)['wins'],1)
        db.close()

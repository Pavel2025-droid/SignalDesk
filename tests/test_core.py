import tempfile
import unittest
from pathlib import Path
from signaldesk import core

class CoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=core.connect(Path(self.tmp.name)/'test.db')
    def tearDown(self):
        self.db.close();self.tmp.cleanup()
    def feed(self,asset='TEST',n=100):
        for i in range(n):
            self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',(asset,1000+i*5,100+i*0.01,'csv'))
        self.db.commit()
    def test_ev(self):
        self.assertAlmostEqual(core.breakeven(.92),1/1.92)
        self.assertAlmostEqual(core.expected_value(10,.6,.92),1.52)
    def test_progression(self):
        x=core.progression();self.assertEqual(x['all_losses'],-40)
        self.assertAlmostEqual(x['steps'][2]['pnl_if_win_now'],4.28)
    def test_no_future_leak(self):
        self.feed()
        before=core.predict(self.db,'TEST',asof=1200)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('TEST',5000,999999,'csv'));self.db.commit()
        after=core.predict(self.db,'TEST',asof=1200)
        self.assertEqual(before,after)
    def test_settle_and_fixed_payout(self):
        self.feed()
        p=core.predict(self.db,'TEST')
        self.assertEqual(p['status'],'CANDIDATE')
        pid=core.record_prediction(self.db,'TEST',p)
        core.open_paper(self.db,pid,3,.92)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('TEST',p['ts']+60,102,'csv'));self.db.commit()
        self.assertEqual(core.settle(self.db,'TEST'),1)
        self.assertAlmostEqual(core.trade_stats(self.db)['pnl'],2.76)
        core.add_payout(self.db,'TEST',p['ts']+100,.5)
        self.assertAlmostEqual(core.trade_stats(self.db)['pnl'],2.76)
    def test_no_late_settlement(self):
        self.feed()
        p=core.predict(self.db,'TEST');pid=core.record_prediction(self.db,'TEST',p)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('TEST',p['ts']+100,102,'csv'));self.db.commit()
        self.assertEqual(core.settle(self.db,'TEST'),0)
    def test_no_duplicate_paper(self):
        self.feed();pid=core.record_prediction(self.db,'TEST',core.predict(self.db,'TEST'))
        core.open_paper(self.db,pid,1,.92)
        with self.assertRaises(Exception):core.open_paper(self.db,pid,1,.92)

if __name__=='__main__':unittest.main()

class IntegrityTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=core.connect(Path(self.tmp.name)/'db.sqlite')
    def tearDown(self):
        self.db.close();self.tmp.cleanup()
    def test_csv_atomic_import(self):
        p=Path(self.tmp.name)/'bad.csv'
        p.write_text('asset,ts,price\nX,1,100\nX,2,INVALID\n',encoding='utf8')
        with self.assertRaises(ValueError):core.import_csv(self.db,p)
        self.assertEqual(self.db.execute('SELECT count(*) FROM ticks').fetchone()[0],0)
    def test_mixed_sources_rejected(self):
        for i in range(35):
            self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',1000+i*5,100+i*.1,'csv'))
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',1200,500,'kraken'))
        self.db.commit()
        self.assertEqual(core.predict(self.db,'X')['status'],'NO SIGNAL')
        self.assertEqual(core.predict(self.db,'X',source='csv')['status'],'CANDIDATE')
    def test_settlement_uses_prediction_source(self):
        for i in range(35):
            self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',1000+i*5,100+i*.1,'csv'))
        self.db.commit()
        candidate=core.predict(self.db,'X')
        pid=core.record_prediction(self.db,'X',candidate)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',candidate['ts']+60,999,'kraken'))
        self.db.commit()
        self.assertEqual(core.settle(self.db,'X'),0)
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',candidate['ts']+60,102,'csv'))
        self.db.commit()
        self.assertEqual(core.settle(self.db,'X'),1)
    def test_duplicate_prediction_rejected(self):
        for i in range(35):
            self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('X',1000+i*5,100+i*.1,'csv'))
        self.db.commit()
        candidate=core.predict(self.db,'X')
        core.record_prediction(self.db,'X',candidate)
        with self.assertRaises(core.sqlite3.IntegrityError):core.record_prediction(self.db,'X',candidate)

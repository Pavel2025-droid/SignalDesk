import sqlite3
import unittest

from signaldesk import candle2_observations as c
from signaldesk.delivery_limits import MultiPairLimiter


class Candle2(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript(
            "create table bars(asset,minute,o,h,l,c,first_ts,last_ts,n);"
            "create table quotes(asset,ts,price,received,kind);")
        self.t = 1800000000

    def history(self, n=50):
        self.db.executemany("insert into bars values ('X',?,100,101,100,100,?,?,4)",
            [(self.t-i*60,self.t-i*60+1,self.t-i*60+58) for i in range(1,2*n+1)])

    def ticks(self, values, start=16):
        self.db.execute("delete from quotes")
        self.db.executemany("insert into quotes values ('X',?,?,?,'stream')",
            [(self.t+start+i,p,self.t+start+i+.1) for i,p in enumerate(values)])

    def test_real_upward_breakout_before_close(self):
        self.history()
        self.ticks([100.9,101.1,101.3])
        x = c.detect(self.db,'X',self.t+20)
        self.assertEqual((x['direction'],x['baseline_n'],x['level']),('up',50,101))
        self.assertIn('92%',c.message('X',x,92,self.t+20))
        self.assertIsNone(c.detect(self.db,'X',self.t+24))
        self.assertIsNone(c.detect(self.db,'X',self.t+120))

    def test_spike_below_equal_slow_retrace_and_down(self):
        self.history()
        for values in ([96,98,100.9],[99,100,101],[100.9,101.01,101.05],
                       [100.9,101.6,100.8],[101.9,100.1,98],[101.2,101.4,101.6]):
            self.ticks(values)
            self.assertIsNone(c.detect(self.db,'X',self.t+20), values)

    def test_oldest_candle_and_missing_history(self):
        self.history(49)
        self.ticks([100.9,101.1,101.3])
        self.assertIsNone(c.detect(self.db,'X',self.t+20))
        for i in (99,100):
            m = self.t-i*60
            self.db.execute("insert into bars values ('X',?,100,102,100,100,?,?,4)",
                            (m,m+1,m+58))
        self.assertIsNone(c.detect(self.db,'X',self.t+20))
        self.ticks([101.9,102.1,102.3])
        self.assertEqual(c.detect(self.db,'X',self.t+20)['level'],102)
        self.db.execute("delete from bars where minute=?",(self.t-20*60,))
        self.assertIsNone(c.detect(self.db,'X',self.t+20))

    def test_reject_future_and_other_asset(self):
        self.history()
        self.ticks([100.9,101.1,101.3],18)
        self.assertIsNone(c.detect(self.db,'X',self.t+20))
        self.assertIsNone(c.detect(self.db,'Y',self.t+21))

    def test_reservation_independent_and_survives_reload(self):
        a,b = c.ObservationLimiter(self.db),MultiPairLimiter(self.db)
        self.assertTrue(a.reserve('X',self.t,self.t+20))
        self.assertEqual(b.reserve_pairs('normal',['X'],self.t+21),['X'])
        self.assertFalse(c.ObservationLimiter(self.db).reserve('X',self.t,self.t+70))
        self.assertFalse(a.reserve('Y',self.t,self.t+35))

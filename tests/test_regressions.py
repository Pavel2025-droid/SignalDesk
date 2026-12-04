import tempfile, unittest
from pathlib import Path
from signaldesk import core

class RegressionTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=core.connect(Path(self.tmp.name)/'db.sqlite')
    def tearDown(self):
        self.db.close();self.tmp.cleanup()
    def test_news_unknown_first_seen_cannot_block_historical(self):
        self.db.execute("INSERT INTO news_events(event_key,scheduled_ts,asset_pattern,impact,title,source) VALUES ('x',1100,'USD','HIGH','CPI','demo')")
        self.db.commit()
        self.assertFalse(core.news_risk(self.db,'EUR/USD',1000)['blocked'])
    def test_future_calendar_not_used(self):
        self.db.execute("INSERT INTO news_events(event_key,scheduled_ts,asset_pattern,impact,title,source,first_seen_ts) VALUES ('x',1100,'USD','HIGH','CPI','demo',1050)")
        self.db.commit()
        self.assertFalse(core.news_risk(self.db,'EUR/USD',1000)['blocked'])
        self.assertTrue(core.news_risk(self.db,'EUR/USD',1060)['blocked'])
    def test_mixed_source_chart_empty(self):
        self.db.executemany('INSERT INTO ticks VALUES (?,?,?,?)',[('A',1,100,'s1'),('A',2,200,'s2')]);self.db.commit()
        self.assertEqual(core.recent(self.db,'A'),[])
        self.assertEqual(core.recent(self.db,'A',source='s1'),[(1,100.)])
    def test_invalid_payout(self):
        for x in (1.1,float('nan'),float('inf')):
            with self.assertRaises(ValueError):core.add_payout(self.db,'A',1,x)
    def test_uncalibrated_probability_is_null(self):
        for i in range(35):self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('A',1000+i*5,100+i*.1,'csv'))
        self.db.commit()
        pid=core.record_prediction(self.db,'A',core.predict(self.db,'A'))
        self.assertIsNone(self.db.execute('SELECT probability FROM predictions WHERE id=?',(pid,)).fetchone()[0])

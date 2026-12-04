import tempfile
import unittest
from pathlib import Path
from signaldesk import core

class NewsTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.db=core.connect(Path(self.temp.name)/'t.db')
    def tearDown(self):
        self.db.close();self.temp.cleanup()
    def csv(self, rows):
        path=Path(self.temp.name)/'news.csv'
        path.write_text('event_key,scheduled_ts,published_ts,received_ts,asset_pattern,impact,title,source,first_seen_ts\n'+rows,encoding='utf8')
        return path
    def test_scheduled_blackout(self):
        core.import_news_csv(self.db,self.csv('a,1100,,,USD,HIGH,CPI,test,800\n'))
        self.assertTrue(core.news_risk(self.db,'EUR/USD',1000)['blocked'])
        self.assertFalse(core.news_risk(self.db,'EUR/USD',970)['blocked'])
        self.assertFalse(core.news_risk(self.db,'EUR/JPY',1000)['blocked'])
    def test_breaking_news_not_before_receipt(self):
        core.import_news_csv(self.db,self.csv('b,500,900,950,EUR,HIGH,Breaking,test\n'))
        self.assertFalse(core.news_risk(self.db,'EUR/USD',940)['blocked'])
        self.assertTrue(core.news_risk(self.db,'EUR/USD',950)['blocked'])
    def test_atomic_import(self):
        path=self.csv('a,1000,,,USD,HIGH,Good,test\nb,1000,900,850,USD,HIGH,Bad,test\n')
        with self.assertRaises(ValueError):core.import_news_csv(self.db,path)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM news_events').fetchone()[0],0)
    def test_duplicate_event(self):
        path=self.csv('a,1000,,,USD,HIGH,Good,test\n')
        self.assertEqual(core.import_news_csv(self.db,path),1)
        self.assertEqual(core.import_news_csv(self.db,path),0)
    def test_prediction_blocked_by_news(self):
        for i in range(35):
            self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('EUR/USD',1000+i*5,100+i*.1,'csv'))
        self.db.commit()
        self.assertEqual(core.predict(self.db,'EUR/USD')['status'],'CANDIDATE')
        core.import_news_csv(self.db,self.csv('a,1170,,,USD,HIGH,CPI,test,900\n'))
        self.assertEqual(core.predict(self.db,'EUR/USD')['status'],'NO SIGNAL')
    def test_low_impact_not_blocking(self):
        core.import_news_csv(self.db,self.csv('a,1000,,,USD,LOW,Small,test\n'))
        self.assertFalse(core.news_risk(self.db,'EUR/USD',1000)['blocked'])

if __name__=='__main__':unittest.main()

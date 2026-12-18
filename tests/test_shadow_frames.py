"""Minute-bar aggregation, honest availability and actual aligned horizon outcomes."""
import json
import sqlite3
import unittest
from contextlib import closing

import test_shadow_live as fixtures
from signaldesk import live_store, shadow_evaluation as ev, shadow_frames as frames


class Charts(unittest.TestCase):
    def test_intervals_count_price_extremes_gaps_and_float_times(self):
        with closing(sqlite3.connect(':memory:')) as db:
            s=live_store.LiveStore(db)
            a='EURUSD'
            s.add([dict(asset=a,kind='stream',ts=t,price=v) for t,v in
                   [(600,1.),(642.01,3.),(719.99,.5),(720,2.),(901,4.)]],902)
            rows,last=s.chart(a,interval=120)
            self.assertEqual([x.ts for x in rows],[600,720,840])
            self.assertEqual(last,(901,4.))
            self.assertEqual((rows[0].open,rows[0].high,rows[0].low,rows[0].close),(1,3,.5,.5))
            self.assertEqual([x.ts for x in s.chart(a,interval=300)[0]],[600,900])
            self.assertEqual(s.chart(a,minutes=1,interval=300)[0][0].observations,1)
            for interval in (None,True,60.0,150,0,-1):
                with self.assertRaises(ValueError):s.chart(a,interval=interval)


class CandleTests(unittest.TestCase):
    def setUp(self):
        self.f=f=fixtures.LiveShadowTests(methodName='runTest')
        f.setUp()
        self.addCleanup(f.doCleanups)
        for k in range(50,10,-1):
            t=fixtures.BASE-60*k
            price=1.1+k*.001
            for ts in (t+3,t+55):
                f.db.execute("insert into quotes values (?,?,?,'stream',?,?)",
                             (f.asset,ts,price,ts+.1,ts))
        f.db.commit()

    def capture(self):
        self.assertEqual(self.f.capture()['captured'],1)
        return json.loads(self.f.receipts()[0][0])

    def tick(self,horizon,v,lag=.05):
        f=self.f
        t=f.now+horizon
        f.db.execute("insert into quotes values (?,?,?,'stream',?,?)",(f.asset,t,v,t+lag,t))
        f.db.commit()

    def run_at(self,t):
        st=ev.run_cycle(self.f.folder,now=self.f.now+t)
        self.assertEqual(st['state'],'ready',st)
        return json.loads((self.f.folder/'shadow/metrics.json').read_text(encoding='utf-8'))['candles']

    def test_both_intervals_different_direction_no_current_candle(self):
        p=self.capture()
        self.assertEqual(p['direction'],'call')
        for k in ('120','300'):
            r=p['candles'][k]
            self.assertEqual(r['direction'],'put')
            self.assertEqual(len(r['closes']),10)
            self.assertEqual(r['closes'][0],1.009)
            self.assertLess(r['last_ts'],fixtures.BASE)
            self.assertLessEqual(r['last_received'],p['created'])
        self.assertEqual(p['due'],self.f.now+60)
        self.tick(60,1.)
        self.tick(120,1.02)
        self.tick(300,1.010)
        self.assertEqual(self.run_at(64)['windows']['120_60']['n'],0)
        first=self.run_at(70)['windows']
        self.assertEqual(first['120_60']['wins'],1)
        self.assertEqual(first['300_60']['baseline_wins'],0)
        self.assertEqual(first['120_120']['pending'],1)
        self.assertEqual(self.run_at(126)['windows']['120_120']['n'],0)
        self.assertEqual(self.run_at(127)['windows']['120_120']['losses'],1)
        for _ in range(2):
            end=self.run_at(308)['windows']
            self.assertEqual(end['300_300']['ties'],1)
            self.assertEqual(end['300_300']['n'],0)
            self.assertEqual(end['120_120']['n'],1)

    def test_each_timeframe_only_after_its_own_boundary(self):
        for minute,expected in [(1,()),(2,(120,)),(5,(300,)),(10,(120,300))]:
            self.assertEqual(frames.aligned(fixtures.BASE+minute*60+1),expected)
        self.assertEqual(frames.aligned(fixtures.BASE+5.01),())

    def test_missing_or_unavailable_constituent_minute(self):
        self.f.db.execute('UPDATE quotes SET received=? WHERE ts=?',(self.f.now+1,fixtures.BASE-60*42+55))
        self.f.db.commit()
        p=self.capture()
        self.assertEqual(p['candles']['300']['reason'],'INCOMPLETE_HISTORY')
        self.assertEqual(p['candles']['120']['direction'],'put')
        self.tick(60,1.)
        r=self.run_at(71)['windows']
        self.assertEqual(r['300_60']['unavailable'],1)
        self.assertEqual(r['120_60']['n'],1)

    def test_price_replay_disagreement_never_replaces_one_minute_outcome(self):
        self.capture()
        self.f.db.execute('UPDATE quotes SET price=5 WHERE ts=?',(fixtures.BASE-60*46+55,))
        self.f.db.commit()
        self.tick(60,1.)
        r=self.run_at(71)['windows']
        self.assertEqual(r['300_60']['rejected'],1)
        self.assertEqual(r['120_60']['wins'],1)

    def test_untimely_first_price_never_substituted(self):
        self.capture()
        self.tick(60,1.,-.01)
        self.tick(61,.99)
        self.tick(120,1.)
        self.tick(300,1.1,10)
        self.tick(301,1.)
        d=self.run_at(308)['windows']
        self.assertEqual(d['120_60']['rejected'],1)
        self.assertEqual(d['120_120']['wins'],1)
        self.assertEqual(d['300_300']['rejected'],1)
        self.assertEqual(d['300_300']['n'],0)

    def test_unaligned_and_gaps_are_not_turned_into_five_minute_predictions(self):
        self.assertFalse(frames.capture(self.f.db,self.f.asset,fixtures.BASE+61,lambda:None))
        self.f.db.execute('delete from quotes where ts<?',(fixtures.BASE-60*12,))
        result=frames.capture(self.f.db,self.f.asset,self.f.now,lambda:None)
        self.assertTrue(all(v['reason']=='INCOMPLETE_HISTORY' for v in result.values()))

"""Chronological frame cohorts with independent horizons."""
import copy
from pathlib import Path
import tempfile
import unittest

from signaldesk import candle_learning as cl


class TimeframeTrainingTests(unittest.TestCase):
    def cohort(self):
        # 50 complete formations, each with 16 assets.
        return [dict(created=1800000001.+(i//16)*300, y=i%2, x=[.1, (-1)**i,0.,.2,.3,1.],
                     asset='P'+str(i%16),digest=str(i)) for i in range(800)]

    def test_strict_cut_and_no_test_labels_in_fit(self):
        samples=self.cohort()
        a=cl.train(samples,300,300,lambda:None)
        self.assertEqual(a['state'],'trained')
        self.assertLess(a['last_train_due']+7,a['first_test'])
        self.assertEqual(a['training']+a['purged']+a['control'],len(samples))
        self.assertEqual(a['purged'],16)
        changed=copy.deepcopy(samples)
        for row in changed:
            if row['created']>=a['first_test']:
                row['y']=1-row['y']
        b=cl.train(changed,300,300,lambda:None)
        self.assertEqual(a['fit'],b['fit'])
        self.assertLess(a['brier'],b['brier'])
        self.assertNotEqual(a['run_id'],cl.train(samples,300,60,lambda:None)['run_id'])

    def test_sparse_moments_or_one_class_wait(self):
        rows=self.cohort()
        self.assertEqual(cl.train(rows[:120],300,60,lambda:None)['state'],'waiting')
        self.assertEqual(cl.train([dict(r,created=1800000001) for r in rows],300,60,lambda:None)['state'],'waiting')
        self.assertEqual(cl.train([dict(r,y=1) for r in rows],300,60,lambda:None)['state'],'waiting')

    def test_no_database_creation_in_empty_folder(self):
        with tempfile.TemporaryDirectory() as name:
            folder=Path(name)
            cl.refresh(folder)
            self.assertFalse(any(folder.iterdir()))

    def test_unexpected_pair_rejected(self):
        with self.assertRaises(ValueError):
            cl.train(self.cohort(),120,300,lambda:None)

    def test_sealed_data_verified_and_horizons_separate(self):
        import json
        import sqlite3
        from contextlib import closing
        from unittest.mock import patch
        from signaldesk import shadow_live, shadow_frames
        import test_shadow_frames
        fixture=test_shadow_frames.CandleTests(methodName='runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.capture()
        fixture.tick(60,1.)
        fixture.tick(120,1.02)
        fixture.tick(300,1.)
        fixture.run_at(308)
        folder=fixture.f.folder
        key=shadow_live.source_key(folder/'analysis.sqlite3')
        now=fixture.f.now+320
        with closing(sqlite3.connect(folder/'shadow/evaluation.sqlite3')) as db:
            for pair,correct in zip(shadow_frames.PAIRS,[1,0,1,1],strict=True):
                rows=cl.examples(db,*pair,now,key,lambda:None)
                self.assertEqual(len(rows),1)
                self.assertEqual(rows[0]['y'],correct)
            self.assertEqual(cl.examples(db,300,300,now-30,key,lambda:None),[])
            with self.assertRaises(ValueError):
                cl.examples(db,300,300,now,'wrong session',lambda:None)
        with patch.object(cl.time,'time',return_value=now):
            for _ in shadow_frames.PAIRS:
                cl.refresh(folder)
        r=json.loads((folder/'learning/candles.json').read_text(encoding='utf-8'))
        self.assertEqual(len(r['runs']),4)
        self.assertTrue(all(v['state']=='waiting' and v['n']==1 for v in r['runs'].values()))
        self.assertFalse(r['trading_enabled'])

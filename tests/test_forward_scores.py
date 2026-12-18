"""Frozen forecasts, local fits, exact match and old database compatibility."""
from contextlib import closing
import copy
import json
import sqlite3
import unittest

from signaldesk import learning_model as lm, shadow_evaluation as ev, shadow_live as live
import test_shadow_live as fixtures
from test_learning_model import samples


class PairedLiveTests(unittest.TestCase):
    def setUp(self):
        f = self.fixture = fixtures.LiveShadowTests(methodName='runTest')
        f.setUp()
        self.addCleanup(f.doCleanups)
        rows = samples(800)
        for i, row in enumerate(rows):
            row.update(source_key=f.key, asset=f.asset if i % 4 < 2 else 'EURUSD',
                       created=row['created']-200000, due=row['due']-200000)
        self.rows = rows
        self.base = f.artifact
        self.t = fixtures.BASE-50000
        f.artifact = lm.train(rows, self.t, compare=True)
        f.artifact['prospective_not_before'] = self.t+4000
        self.model = f.artifact
        self.folder = f.folder
        f.install_model()
        live._MODELS.clear()
        self.addCleanup(live._MODELS.clear)

    def sealed(self):
        f=self.fixture
        self.assertEqual(f.capture()['captured'],1)
        raw,digest,valid,at=f.receipts()[0]
        p=json.loads(raw)
        self.assertTrue(valid and at<p['due'])
        self.assertEqual(live.digest(p),digest)
        self.assertIn('forward',p)
        return p

    def settle(self,delta=-.001):
        f=self.fixture
        t=f.forecast['due']
        f.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                     (f.asset,t,f.forecast['entry']+delta,'stream',t+.2,t))
        f.db.commit()

    def cycle(self,offset=70):
        st=ev.run_cycle(self.folder,now=self.fixture.now+offset)
        self.assertEqual(st['state'],'ready',st)
        return json.loads((self.folder/'shadow/metrics.json').read_text(encoding='utf-8'))

    def test_seal_six_before_expiry_no_backfill_or_duplicate(self):
        p=self.sealed()
        scores=p['forward']['scores']
        self.assertEqual(set(scores),{'constant','logistic','regime','pair','market_fit','asset_fit'})
        self.assertTrue(all(0<=v<=1 for v in scores.values()))
        self.assertEqual(scores['logistic'],p['probability'])
        self.assertEqual(p['forward']['market'],'otc')
        self.assertEqual(self.cycle(5)['forward']['total'],0)
        self.settle()
        for _ in range(2):
            r=self.cycle()['forward']
            self.assertEqual((r['total'],r['losses'],r['n'],r['minutes']),(1,1,1,1))
            for name,v in scores.items():
                self.assertAlmostEqual(r['models'][name]['brier'],v**2)
                self.assertAlmostEqual(r['models'][name]['paired_logistic_brier'],scores['logistic']**2)
        with closing(sqlite3.connect(self.folder/'shadow/evaluation.sqlite3')) as db:
            self.assertEqual(db.execute('select count(*) from forward_scores').fetchone()[0],1)
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute('update forward_scores set logistic=.5')
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute('delete from forward_scores')

    def test_independent_markets_and_pairs_holdout_never_used_for_fit(self):
        changed=copy.deepcopy(self.rows)
        for row in changed:
            if row['asset']=='EURUSD' or row['created']>=self.model['model']['test_start_created']:
                row['y']=1-row['y']
        a=self.model['comparison_fit']['specialists']
        b=lm.train(changed,self.t,compare=True)['comparison_fit']['specialists']
        self.assertEqual(a['market']['otc'],b['market']['otc'])
        self.assertEqual(a['asset'][self.fixture.asset],b['asset'][self.fixture.asset])
        self.assertNotEqual(a['market']['regular'],b['market']['regular'])
        self.assertNotEqual(a['asset']['EURUSD'],b['asset']['EURUSD'])
        self.assertEqual(lm.train(self.rows,self.t)['model'],self.model['model'])

    def test_outcome_tie_is_excluded_and_missing_expert_not_imputed(self):
        self.model['comparison_fit']['specialists']['asset'].clear()
        self.fixture.install_model()
        p=self.sealed()
        self.assertIsNone(p['forward']['scores']['asset_fit'])
        self.settle(0)
        r=self.cycle()['forward']
        self.assertEqual((r['ties'],r['total'],r['n']),(1,1,0))
        for item in r['models'].values():
            self.assertIsNone(item['brier'])

    def test_mismatch_rejected_even_with_recomputed_hash(self):
        p=self.sealed()
        p['forward']['scores']['pair']=0.
        path=self.folder/'shadow/live.sqlite3'
        with closing(sqlite3.connect(path)) as db:
            db.execute('DROP TRIGGER receipt_no_update')
            db.execute('UPDATE receipts SET payload_json=?,receipt_sha256=?',(live.canonical(p),live.digest(p)))
            db.commit()
        self.settle()
        data=self.cycle()
        self.assertEqual(data['coverage']['reasons'],{'FORWARD_PROOF_MISMATCH':1})
        self.assertEqual(data['forward']['total'],0)

    def test_legacy_record_stays_single_model_after_additive_migration(self):
        f=self.fixture
        f.artifact=self.base
        f.install_model()
        self.assertEqual(f.capture()['captured'],1)
        self.assertNotIn('forward',json.loads(f.receipts()[0][0]))
        self.settle()
        r=self.cycle()
        self.assertEqual(r['windows']['1h']['n'],1)
        self.assertEqual(r['forward']['n'],0)
        path=self.folder/'shadow/evaluation.sqlite3'
        with closing(sqlite3.connect(path)) as db:
            db.execute('DROP TABLE forward_scores')
            db.commit()
        self.assertEqual(self.cycle()['forward']['total'],0)
        self.assertEqual(self.cycle()['windows']['1h']['n'],1)

    def test_receipt_without_local_models_still_seals_original_four(self):
        del self.model['comparison_fit']['specialists']
        self.fixture.install_model()
        p=self.sealed()
        self.assertIsNone(p['forward']['scores']['market_fit'])
        self.settle()
        r=self.cycle()['forward']
        self.assertEqual(r['models']['constant']['n'],1)
        self.assertEqual(r['models']['market_fit']['n'],0)
        self.assertIsNone(r['models']['market_fit']['paired_logistic_brier'])
        with closing(sqlite3.connect(self.folder/'shadow/evaluation.sqlite3')) as db:
            proof=json.loads(db.execute('select evidence_json from outcomes').fetchone()[0])
            self.assertIn('sma_miss',proof['observations'])

    def test_health_and_panel_show_matched_only_reject_stale(self):
        from signaldesk import health,signal_dashboard,signal_receipts
        self.sealed()
        self.settle()
        self.cycle()
        status=json.loads((self.folder/'shadow/evaluation_status.json').read_text(encoding='utf-8'))
        key=signal_receipts.source_key(self.folder/'analysis.sqlite3')
        snap={'services':{'evaluation':{'stale':False,'details':status}}}
        latest=health.build(snap,{},key,self.fixture.now+71)
        self.assertEqual(latest['learning']['forward']['n'],1)
        self.assertIn('Сравнение свечей',signal_dashboard.health_panel(latest))
        self.assertIn('Своя модель пары',signal_dashboard.health_panel(latest))
        self.assertIsNone(health.build(snap,{},'mismatch',self.fixture.now+71)['learning']['forward'])
        self.assertIsNone(health.build(snap,{},key,self.fixture.now+161)['learning']['forward'])
        status['candles']['windows']['300_300']['wins']=300
        self.assertIsNone(health.build(snap,{},key,self.fixture.now+71)['learning']['forward'])

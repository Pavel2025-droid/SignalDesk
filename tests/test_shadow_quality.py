"""Paired probabilities, post-registration barrier and model isolation."""
import copy
import unittest

from signaldesk import learning_model as lm, shadow_quality as q


class ComparisonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = [dict(id=i+1,source_key='s',asset=('AAA_otc','BBB','CCC_otc','DDD')[i%4],
                    created=1000+(i//4)*60, due=1060+(i//4)*60,
                    y=int((i*3)%7>2),payout=50+i%43,x=[.3,1.,2.,float(i%11),i%5*.2,1.])
                    for i in range(1000)]
        cls.now=cls.rows[-1]['due']+12
        cls.trained=lm.train(cls.rows,cls.now,compare=True)
        cls.report=cls.trained['comparison_holdout']

    def test_comparison_does_not_change_base_prediction_or_threshold(self):
        old=lm.train(self.rows,self.now)
        self.assertEqual(self.trained['model'],old['model'])
        self.assertEqual(self.trained['holdout'],old['holdout'])
        self.assertEqual(self.report['selection_threshold'],.65)
        self.assertFalse(self.report['eligible_for_live'] or self.report['trading_enabled'])
        self.assertFalse(self.trained['comparison_fit']['eligible_for_live'])

    def test_matching_labels_and_scores(self):
        r=self.report
        old=self.trained['holdout']
        self.assertEqual(old['n'],r['n'])
        for key,prefix in [('logistic',''),('constant','baseline_')]:
            for field in ('brier','log_loss'):
                self.assertAlmostEqual(r['models'][key][field],old[prefix+field],places=11)
        self.assertEqual(r['models']['logistic']['selected_n'],old['selected']['n'])
        for group in ('market','regime','asset'):
            self.assertEqual(sum(v['n'] for v in r[group].values()),r['n'])
        self.assertEqual(set(r['market']),{'regular','otc'})

    def test_holdout_labels_volatility_and_future_rows_never_train_groups(self):
        modified=copy.deepcopy(self.rows)
        for row in modified[-240:]:
            row['x'][3]=100000.
            row['y']=1-row['y']
        altered=lm.train(modified,self.now,compare=True)
        self.assertNotEqual(altered['model']['candidate_id'],self.trained['model']['candidate_id'])
        for field in ('counts','volatility','train_fingerprint'):
            self.assertEqual(self.trained['comparison_fit'][field],altered['comparison_fit'][field])

    def test_strictly_later_and_settled_only(self):
        t=dict(self.trained,prospective_not_before=self.now+10)
        rows=[dict(self.rows[i],created=self.now+dt,due=self.now+dt+60) for i,dt in enumerate((9,10,11,12))]
        report=q.replay(t,rows,self.now+76,lambda:None)
        self.assertEqual(report['n'],1)
        self.assertEqual(report['kind'],'later_verified_replay')
        self.assertEqual(report['wins'],rows[2]['y'])
        self.assertFalse(report['timely_delivery'])
        with self.assertRaises(ValueError):
            q.replay(t,[dict(rows[2],source_key='another')],self.now+80,lambda:None)

    def test_empty_post_registration_period_does_not_imply_zero_error(self):
        r=q.replay(dict(self.trained,prospective_not_before=self.now+10),[],self.now+20,lambda:None)
        self.assertEqual(r['n'],0)
        for v in r['models'].values():
            self.assertIsNone(v['brier'])
            self.assertIsNone(v['selected_unit_ev'])

    def test_mismatched_frozen_parameters_fail(self):
        t=dict(self.trained,prospective_not_before=self.now+10,
               comparison_fit=dict(self.trained['comparison_fit'],candidate_id='other'))
        with self.assertRaises(ValueError):
            q.replay(t,[],self.now+20,lambda:None)

    def test_unknown_asset_uses_regime_prior_and_data_order_is_irrelevant(self):
        t=self.trained
        row=dict(self.rows[0],asset='UNSEEN')
        scores=q._probabilities(t['model'],t['comparison_fit'],row)
        self.assertEqual(scores[2],scores[3])
        self.assertEqual(lm.train(list(reversed(self.rows)),self.now,compare=True)['comparison_holdout'],self.report)

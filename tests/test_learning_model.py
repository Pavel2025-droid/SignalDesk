"""Supervised shadow learning, causal split and economic counterexamples."""
import copy
import math
import random
import unittest
from unittest.mock import patch

from signaldesk import learning_model as lm


BASE = 1800000000.0


def samples(count=800, *, separable=True, step=180, assets=1):
    rng = random.Random(938)
    rows = []
    for index in range(count):
        y = index % 2 if separable else rng.randrange(2)
        feature = (1 if y else -1) * 2 if separable else rng.uniform(-2, 2)
        created = BASE + (index // assets) * step
        rows.append(dict(id=index + 1, asset='PAIR%d' % (index % assets), source_key='fixture-source',
                         created=created, due=created + 60,
                         x=[1.0, feature, 0.0, 1.0, .5, 1 if index % 3 else -1],
                         y=y, payout=92))
    return rows


def train(rows):
    return lm.train(rows, max(row['due'] for row in rows) + 10)


class LearningModelTests(unittest.TestCase):
    def test_temporal_exposure_does_not_count_correlated_assets_as_independent_minutes(self):
        result=train(samples(2400,assets=40,step=60))
        self.assertEqual(result['state'],'trained')
        exposure=result['holdout']['temporal_exposure']
        self.assertGreater(exposure['rows'],500)
        self.assertEqual(exposure['rows'],40*exposure['joint_minutes'])
        self.assertEqual(exposure['max_rows_per_minute'],40)
        self.assertLessEqual(exposure['joint_utc_hours'],2)
        self.assertEqual(exposure['joint_utc_days'],1)
        self.assertIsNone(exposure['effective_sample_size'])
        self.assertFalse(exposure['independence_assumed'])
        blocks=result['holdout']['chronological_utc_hour_blocks']
        self.assertEqual(sum(r['n'] for r in blocks),result['holdout']['n'])
        self.assertEqual(sum(r['joint_minutes'] for r in blocks),exposure['joint_minutes'])
        expected=sum(r['brier']*r['n'] for r in blocks)/exposure['rows']
        self.assertAlmostEqual(expected,result['holdout']['brier'])

    def test_hour_block_display_keeps_chronological_recent_blocks_without_tuning(self):
        result=train(samples(800,step=3600))
        report=result['holdout'];blocks=report['chronological_utc_hour_blocks']
        self.assertTrue(report['hour_blocks_truncated'])
        self.assertEqual(len(blocks),48)
        self.assertEqual([r['utc_hour_start'] for r in blocks],sorted(r['utc_hour_start'] for r in blocks))
        self.assertEqual(blocks[-1]['utc_hour_start'],int(report['temporal_exposure']['last_created']//3600)*3600)
        self.assertFalse(result['eligible_for_live'] or result['trading_enabled'])

    def test_separable_supervised_labels_are_learned_without_live_permission(self):
        result = train(samples())
        self.assertEqual(result['state'], 'trained')
        self.assertLess(result['holdout']['brier'], .06)
        self.assertLess(result['holdout']['log_loss'], result['holdout']['baseline_log_loss'])
        self.assertGreater(result['holdout']['selected']['unit_ev'], .8)
        self.assertFalse(result['eligible_for_live'])
        self.assertFalse(result['trading_enabled'])
        self.assertIn('PROSPECTIVE_FORWARD_REPLAY_REQUIRED', result['reason_codes'])

    def test_random_uninformative_labels_have_no_manufactured_advantage(self):
        rows = samples(2000, separable=False)
        # Direction must also be independent of the random labels.
        result = train(rows)
        self.assertGreater(result['holdout']['brier'], .23)
        self.assertLess(result['holdout']['brier'], .28)
        self.assertIsNone(result['holdout']['selected']['unit_ev'])
        self.assertFalse(result['eligible_for_live'])

    def test_holdout_values_and_labels_do_not_change_fitted_weights_or_scaling(self):
        rows = samples()
        first = train(rows)
        alternate = copy.deepcopy(rows)
        cut = first['model']['test_start_created']
        for row in alternate:
            if row['created'] >= cut:
                row['x'][1] = 1000000
                row['y'] = 1 - row['y']
        second = train(alternate)
        for field in ('means', 'scales', 'weights', 'intercept', 'train_win_rate', 'train_fingerprint'):
            self.assertEqual(first['model'][field], second['model'][field], field)
        self.assertNotEqual(first['model']['test_fingerprint'], second['model']['test_fingerprint'])

    def test_joint_timestamp_groups_and_overlapping_horizons_are_purged(self):
        result = train(samples(1000, assets=4, step=30))
        self.assertEqual(result['state'], 'trained')
        self.assertGreater(result['counts']['purged_horizon'], 0)
        self.assertLess(result['model']['training_max_due'] + 5, result['model']['test_start_created'])
        # Entire simultaneous groups, rather than a row fraction, form the split.
        self.assertEqual(result['counts']['test'] % 4, 0)
        self.assertEqual(result['counts']['train'] % 4, 0)

    def test_deterministic_artifact_round_trip_and_tamper_detection(self):
        import json
        rows = samples()
        first, second = train(rows), train(list(reversed(rows)))
        self.assertEqual(first, second)
        saved = json.loads(json.dumps(first['model']))
        p = lm.predict(saved, rows[-1]['x'])
        self.assertGreater(p, .65)
        saved['weights'][1] += .01
        with self.assertRaises(ValueError):
            lm.predict(saved, rows[-1]['x'])

    def test_variable_payout_ev_can_be_negative_despite_high_win_fraction(self):
        # Direct metrics demonstrate the fixed-stake payout arithmetic, not WR.
        rows = samples(800)
        result = train(rows)
        model = result['model']
        x = [1., 2., 0., 1., .5, 1]
        evaluation = []
        for index in range(100):
            row = dict(rows[index], x=x, y=int(index < 65), payout=50 if index < 65 else 100)
            evaluation.append(row)
        report = lm._metrics(model, evaluation, lambda: None)
        self.assertEqual(report['selected']['n'], 100)
        self.assertAlmostEqual(report['selected']['unit_ev'], -.025)
        self.assertFalse(result['eligible_for_live'])

    def test_only_winners_and_too_small_cohorts_wait(self):
        rows = samples()
        for row in rows:
            row['y'] = 1
        result = train(rows)
        self.assertEqual(result['state'], 'waiting')
        self.assertIn('INSUFFICIENT_BOTH_TRAINING_CLASSES', result['reason_codes'])
        short = train(samples(100))
        self.assertEqual(short['state'], 'waiting')
        self.assertIsNone(short['model'])

    def test_invalid_or_future_labels_and_identity_conflicts_are_rejected(self):
        source = samples(600)
        bad = [dict(y='TIE'), dict(y=None), dict(y=True), dict(payout=None),
               dict(payout=101), dict(created=float('nan')), dict(due=BASE + 99),
               dict(source_key='other-source'), dict(x=[1, 2, 3, 4, .5, float('inf')]),
               dict(x=[1, 2, 3, -1, .5, 1]), dict(x=[1, 2, 3, 1, 2, 1])]
        for fields in bad:
            rows = copy.deepcopy(source)
            rows[1].update(fields)
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                train(rows)
        duplicate = copy.deepcopy(source)
        duplicate[1]['id'] = duplicate[0]['id']
        with self.assertRaises(ValueError):
            train(duplicate)
        with self.assertRaises(ValueError):
            lm.train(source, source[-1]['due'])

    def test_cancelled_fit_does_not_return_a_partial_candidate(self):
        calls = [0]
        def check():
            calls[0] += 1
            if calls[0] > 820:
                raise TimeoutError('fixture-budget')
        with self.assertRaisesRegex(TimeoutError, 'fixture-budget'):
            lm.train(samples(), BASE + 200000, check=check)

    def test_pure_input_is_unchanged_and_missing_predict_metadata_fails(self):
        rows = samples()
        before = copy.deepcopy(rows)
        model = train(rows)['model']
        self.assertEqual(rows, before)
        with self.assertRaises(ValueError):
            lm.predict(dict(weights=[0] * 6), rows[0]['x'])
        for x in ([0] * 5, [0, 0, 0, 1, .5, True], [0, 0, 0, 1, .5, 0]):
            with self.subTest(x=x), self.assertRaises(ValueError):
                lm.predict(model, x)

    def test_zero_variance_features_remain_finite(self):
        rows = samples()
        for row in rows:
            row['x'] = [0, 0, 0, 1, .5, 1]
        result = train(rows)
        self.assertTrue(all(math.isfinite(v) for v in result['model']['weights']))
        self.assertTrue(math.isfinite(lm.predict(result['model'], rows[-1]['x'])))

    def test_window_limit_never_keeps_a_partial_simultaneous_asset_group(self):
        # A small cap exercises the exact same fixed-window selection without
        # paying for an otherwise unrelated long optimization run.
        with patch.dict(lm.FIXED_CONFIG, max_samples=500):
            result = train(samples(601, assets=3))
        self.assertEqual(result['counts']['window'], 499)
        self.assertEqual(result['counts']['outside_window'], 102)
        self.assertEqual(result['state'], 'waiting')

    def test_identical_timestamps_cannot_be_split_for_validation(self):
        rows = samples(600, assets=600)
        result = train(rows)
        self.assertEqual(result['state'], 'waiting')
        self.assertIn('INSUFFICIENT_JOINT_TIME_GROUPS', result['reason_codes'])


if __name__ == '__main__':
    unittest.main()

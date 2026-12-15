"""Financial admission and full delivery gates over synthetic data and fake HTTP."""
import json
import sqlite3
import unittest
from unittest.mock import Mock, patch

from signaldesk import decision_quality, signal_receipts, signal_selection as selection
from signaldesk import telegram_notify as tg
from tests import test_multi_pair_notifications as delivery_fixtures
from tests.test_signal_selection import SCHEMA


class CandidateAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA)
        self.now = 10000.

    def asset(self, asset='EURUSD', wins=80, n=100, payout=92):
        self.db.execute('INSERT INTO market_assets VALUES (?,?,1,1,1,1)', (asset, payout))
        for index in range(n):
            created = self.now - 60 - index
            self.db.execute('''INSERT INTO predictions(asset,model,created,due,status,outcome)
                VALUES (?,?,?,?,'CLOSED',?)''',
                (asset, selection.MODEL, created, created+60, 'WIN' if index < wins else 'LOSS'))

    def test_strong_history_is_admitted_with_explicit_adjusted_evidence(self):
        self.asset()
        changes = self.db.total_changes
        row, = selection.rank_candidates(self.db, self.now)
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(row['candidates_tested'], 1)
        self.assertEqual(row['admission_rule_version'], selection.ADMISSION_RULE_VERSION)
        self.assertTrue(row['admission_eligible'])
        self.assertTrue(row['clears_break_even_adj'])
        self.assertEqual(row['admission_reason_codes'], [])
        self.assertGreater(row['score_adj'], 0)
        self.assertAlmostEqual(row['score_adj'], row['wilson_lower_adj']*1.92-1)
        self.assertAlmostEqual(row['break_even_win_rate'], 1/1.92)
        self.assertNotIn('probability', row)

    def test_negative_candidates_are_rejected_instead_of_filling_three_slots(self):
        for asset in ('EURUSD', 'GBPUSD', 'USDJPY'):
            self.asset(asset, wins=50)
        diagnostics = []
        self.assertEqual(selection.rank_candidates(self.db, self.now, diagnostics=diagnostics), [])
        self.assertEqual(len(diagnostics), 3)
        for row in diagnostics:
            self.assertLess(row['score_adj'], 0)
            self.assertEqual(row['admission_reason_codes'], ['ADMISSION_NON_POSITIVE_ADJUSTED_EV'])
        state = sqlite3.connect(':memory:')
        self.addCleanup(state.close)
        policy = selection.SelectionPolicy(state)
        self.assertEqual(policy.refresh(self.db, 'synthetic-source', self.now), [])
        self.assertEqual(policy.snapshot(self.now)['slots'], {})

    def test_exact_zero_adjusted_expectation_is_not_admitted(self):
        self.asset()
        diagnostics = []
        with patch.object(selection, 'wilson_lower_adjusted', return_value=1/1.92):
            self.assertEqual(selection.rank_candidates(self.db, self.now, diagnostics=diagnostics), [])
        self.assertEqual(len(diagnostics), 1)
        self.assertAlmostEqual(diagnostics[0]['score_adj'], 0)
        self.assertFalse(diagnostics[0]['clears_break_even_adj'])
        self.assertEqual(diagnostics[0]['admission_reason_codes'], ['ADMISSION_NON_POSITIVE_ADJUSTED_EV'])

    def test_multiple_testing_family_is_counted_before_weak_candidates_are_removed(self):
        self.asset(wins=62)
        self.assertEqual(len(selection.rank_candidates(self.db, self.now)), 1)
        others = ['EUR'+code for code in sorted(selection.CURRENCIES) if code not in ('EUR', 'USD')][:39]
        for asset in others:
            self.asset(asset, wins=0)
        diagnostics = []
        self.assertEqual(selection.rank_candidates(self.db, self.now, diagnostics=diagnostics), [])
        self.assertEqual({row['candidates_tested'] for row in diagnostics}, {40})
        winner = next(row for row in diagnostics if row['asset']=='EURUSD')
        self.assertGreater(winner['score'], 0)
        self.assertLess(winner['score_adj'], 0)

    def test_unknown_or_invalid_bounds_and_payouts_fail_closed_without_nonfinite_output(self):
        for lower in (None, float('nan'), float('inf'), -0.1, 1.1, True, '0.9'):
            with self.subTest(lower=repr(lower)):
                evidence = selection.candidate_admission(lower, 92)
                self.assertFalse(evidence['admission_eligible'])
                self.assertIn('ADMISSION_ADJUSTED_BOUND_UNAVAILABLE', evidence['admission_reason_codes'])
                self.assertIsNone(evidence['score_adj'])
                json.dumps(evidence, allow_nan=False)
        for payout in (None, float('nan'), float('inf'), -1, 0, 101, True, 'unknown'):
            with self.subTest(payout=repr(payout)):
                evidence = selection.candidate_admission(.9, payout)
                self.assertFalse(evidence['admission_eligible'])
                self.assertIn('ADMISSION_PAYOUT_UNAVAILABLE', evidence['admission_reason_codes'])
                json.dumps(evidence, allow_nan=False)

    def test_unknown_market_payout_and_missing_history_do_not_create_candidates(self):
        self.asset(payout=None)
        self.assertEqual(selection.rank_candidates(self.db, self.now), [])
        self.db.execute('UPDATE market_assets SET payout=92')
        self.db.execute('DROP TABLE predictions')
        self.assertEqual(selection.rank_candidates(self.db, self.now), [])

    def test_positive_edge_does_not_override_stale_or_non_stream_market_data(self):
        self.asset()
        self.db.execute('CREATE TABLE quotes(asset,ts,received,kind)')
        for ts, received, kind in ((self.now-11, self.now, 'stream'),
                                   (self.now, self.now, 'history'),
                                   (self.now+1, self.now, 'stream'),
                                   (self.now, None, 'stream')):
            with self.subTest(ts=ts, received=received, kind=kind):
                self.db.execute('DELETE FROM quotes')
                self.db.execute('INSERT INTO quotes VALUES (?,?,?,?)', ('EURUSD', ts, received, kind))
                self.assertEqual(selection.rank_candidates(self.db, self.now), [])

    def test_zero_admission_diagnostics_are_visible_cached_and_do_not_rewrite_state(self):
        self.asset(wins=50)
        state = sqlite3.connect(':memory:')
        self.addCleanup(state.close)
        policy = selection.SelectionPolicy(state)
        policy.refresh(self.db, 'synthetic-source', self.now)
        first = policy.snapshot(self.now)['candidate_admission']
        self.assertEqual((first['candidates_tested'], first['admitted'], first['rejected']), (1, 0, 1))
        self.assertEqual(first['reason_counts'], {'ADMISSION_NON_POSITIVE_ADJUSTED_EV':1})
        self.assertEqual(first['as_of'], self.now)
        self.assertIn('not_forward_authorization', first['scope'])
        changes = state.total_changes
        policy.refresh(self.db, 'synthetic-source', self.now+.5)
        self.assertEqual(policy.snapshot(self.now+.5)['candidate_admission'], first)
        policy.refresh(self.db, 'synthetic-source', self.now+10)
        self.assertEqual(policy.snapshot(self.now+10)['candidate_admission']['as_of'], self.now+10)
        self.assertEqual(state.total_changes, changes)

    def test_missing_candidates_and_unevaluated_diagnostics_are_distinct(self):
        state = sqlite3.connect(':memory:')
        self.addCleanup(state.close)
        policy = selection.SelectionPolicy(state)
        before = policy.snapshot(self.now)['candidate_admission']
        self.assertIsNone(before['as_of'])
        self.assertEqual(before['reason_codes'], ['ADMISSION_NOT_EVALUATED'])
        policy.refresh(self.db, 'synthetic-source', self.now)
        missing = policy.snapshot(self.now)['candidate_admission']
        self.assertEqual(missing['as_of'], self.now)
        self.assertEqual((missing['candidates_tested'], missing['admitted']), (0, 0))
        self.assertEqual(missing['reason_codes'], ['ADMISSION_NO_RANKABLE_CANDIDATES'])


class FullDecisionGateAdmissionTests(unittest.TestCase):
    """Use production Notifier/DecisionGate; only observations and HTTP are fake."""
    def setUp(self):
        self.f = delivery_fixtures.MultiPairNotificationTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        with self.f.writer:
            self.f.writer.execute('ALTER TABLE predictions ADD COLUMN model_version TEXT')
            self.f.writer.execute('UPDATE predictions SET model_version=?', (signal_receipts.RULE_VERSION,))
        self.validation_problem = None
        self.quality_problem = None
        self.f.notifier = tg.Notifier(self.f.signal_client, 123, self.f.store,
            clock=lambda:self.f.now, sleeper=self.f.sleep, policy=self.f.policy,
            control_client=self.f.control_client, multi_pair=True, require_validation=True)
        self.gate = self.f.notifier.decision_gate
        # This suite isolates the existing financial gate; the independent
        # delivery pause dependency has its own integration regressions.
        from signaldesk.notification_guard import NotificationGuard
        self.f.notifier.notification_guard = NotificationGuard(self.f.store.folder.parent,
            manual_reader=lambda *a,**k:dict(paused=False),
            outcome_reader=lambda *a,**k:dict(eligible=True,reason_codes=[]))
        self.gate.validator = Mock(side_effect=self.validation)
        self.gate.assessor = Mock(side_effect=self.quality)

    def validation(self, db, asset, now, payout):
        lower = .8
        result = dict(eligible=True, reason_codes=[], model=selection.MODEL,
            model_version=signal_receipts.RULE_VERSION, asset=asset, payout=payout/100,
            n=100, wins=90, win_rate=.9, wilson_lower=lower,
            break_even=1/(1+payout/100), lower_expected_return=lower*(1+payout/100)-1)
        if asset=='GBPUSD':
            if self.validation_problem=='unregistered':
                result.update(eligible=False, reason_codes=['LEGACY_UNREGISTERED_MODEL'])
            elif self.validation_problem=='nonpositive':
                # Even an erroneous eligible=True cannot bypass provenance checks.
                result.update(wilson_lower=result['break_even'], lower_expected_return=0.)
            elif self.validation_problem=='unknown':
                result.update(wilson_lower=None, lower_expected_return=None)
        return result

    def quality(self, db, asset, direction, created, entry_ts, *, now):
        if asset=='GBPUSD' and self.quality_problem:
            return dict(eligible=False, reason_codes=[self.quality_problem])
        return dict(eligible=True, reason_codes=[],
            features=dict(version=decision_quality.VERSION, source='stream_only',
                          decision_as_of=created, freshness_as_of=now),
            scenario=dict(requested_direction=direction, expiry_ts=created+60,
                          valid_until=created+5, direction_changed=False))

    def start(self, finishing=False):
        f = self.f
        f.now = f.start()
        if finishing:
            f.drop('GBPUSD', payout=91)
            f.notifier.poll(f.path)
            slot = f.policy.active(f.now)['GBPUSD']
            self.assertEqual(slot['phase'], 'finishing')
            self.assertEqual(slot['completion_remaining'], 5)
        f.now = (int(f.now//60)+1)*60

    def signal(self):
        f = self.f
        f.signals(assets=('GBPUSD',))
        with f.writer:
            f.writer.execute('UPDATE predictions SET model_version=? WHERE model_version IS NULL',
                             (signal_receipts.RULE_VERSION,))
        self.gate.cache.clear()
        return f.writer.execute('SELECT MAX(id) FROM predictions').fetchone()[0]

    def assert_no_authorized_forecast(self, *, signal_id, reason=None, finishing=False):
        f = self.f
        self.assertEqual(f.notifier.poll(f.path), 0)
        f.signal_client.call.assert_not_called()
        self.assertEqual(f.store.db.execute('SELECT COUNT(*) FROM forecast_receipts').fetchone()[0], 0)
        if reason:
            rows = f.store.db.execute('SELECT eligible,reason_codes FROM signal_decisions WHERE prediction_id=?',
                                     (signal_id,)).fetchall()
            self.assertTrue(rows)
            self.assertTrue(all(not row[0] and reason in json.loads(row[1]) for row in rows))
        if finishing:
            slot = next(s for s in f.policy.snapshot(f.now)['finishing'].values() if s['asset']=='GBPUSD')
            self.assertEqual(slot['completion_issued'], 0)
            self.assertEqual(slot['completion_limit'], 5)

    def test_positive_ranking_never_replaces_registered_forward_validation(self):
        self.start()
        self.validation_problem = 'unregistered'
        signal_id = self.signal()
        self.assert_no_authorized_forecast(signal_id=signal_id, reason='LEGACY_UNREGISTERED_MODEL')
        self.assertTrue(self.gate.validator.called)

    def test_finishing_five_does_not_bypass_nonpositive_forward_ev(self):
        self.start(finishing=True)
        self.validation_problem = 'nonpositive'
        signal_id = self.signal()
        self.assert_no_authorized_forecast(signal_id=signal_id,
            reason='DECISION_PROVENANCE_INVALID', finishing=True)

    def test_finishing_five_does_not_bypass_unknown_validation_data(self):
        self.start(finishing=True)
        self.validation_problem = 'unknown'
        signal_id = self.signal()
        self.assert_no_authorized_forecast(signal_id=signal_id,
            reason='DECISION_PROVENANCE_INVALID', finishing=True)

    def test_finishing_five_still_requires_full_stream_quality(self):
        self.start(finishing=True)
        self.quality_problem = 'INCOMPLETE_STREAM_HISTORY'
        signal_id = self.signal()
        self.assert_no_authorized_forecast(signal_id=signal_id,
            reason='INCOMPLETE_STREAM_HISTORY', finishing=True)

    def test_finishing_five_still_requires_fresh_market(self):
        self.start(finishing=True)
        signal_id = self.signal()
        with self.f.writer:
            self.f.writer.execute('UPDATE quotes SET received=? WHERE asset=?',
                                  (self.f.now-11, 'GBPUSD'))
        self.assert_no_authorized_forecast(signal_id=signal_id, finishing=True)

    def test_five_finishing_signals_remain_possible_with_current_positive_forward_ev(self):
        self.start(finishing=True)
        f = self.f
        for index in range(5):
            if index:
                f.now = (int(f.now//60)+1)*60
            self.signal()
            self.assertEqual(f.notifier.poll(f.path), 1)
        self.assertEqual(f.signal_client.call.call_count, 5)
        self.assertNotIn('GBPUSD', f.policy.active(f.now))
        decisions = f.store.db.execute("SELECT decision_json FROM signal_decisions WHERE stage='before_request'").fetchall()
        self.assertEqual(len(decisions), 5)
        for (encoded,) in decisions:
            decision = json.loads(encoded)
            self.assertTrue(decision['eligible'])
            self.assertEqual(decision['validation']['payout'], .91)
            self.assertGreater(decision['validation']['lower_expected_return'], 0)
        self.assertEqual(f.store.db.execute('SELECT COUNT(*) FROM forecast_receipts').fetchone()[0], 5)


if __name__=='__main__':
    unittest.main()

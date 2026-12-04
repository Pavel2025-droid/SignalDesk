"""Real replay/quality controls over independent synthetic prices; no live data."""
import json
import unittest

from signaldesk import scorer_selftest as scorer
from signaldesk import model_validation as validation


class ScorerSelfTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report=scorer.run_selftests(samples=1024,seed=20261128)
        cls.controls={row['name']:row for row in cls.report['controls']}

    def test_future_oracle_has_100_percent_settlement_accuracy_with_ties_excluded(self):
        result=self.report['baselines']['oracle']
        self.assertEqual((result['count'],result['n'],result['wins'],result['losses'],result['ties']),
                         (1024,996,996,0,28))
        self.assertEqual(result['win_rate'],1)
        self.assertIs(result['uses_future'],True)
        self.assertIs(result['production_eligible'],False)
        self.assertEqual(result['label'],'settlement_only_not_strategy_validation')

    def test_seeded_random_is_reproducible_and_near_chance_on_the_same_timestamps(self):
        result=self.report['baselines']['seeded_random']
        self.assertEqual((result['n'],result['wins'],result['losses'],result['ties']),(996,467,529,28))
        self.assertGreater(result['win_rate'],.44);self.assertLess(result['win_rate'],.56)
        self.assertEqual(result['seed'],20261128)
        self.assertEqual(self.report['baselines']['oracle']['count'],result['count'])

    def test_actual_frozen_strategy_replay_agrees_with_independent_latent_sign_labels(self):
        control=self.controls['existing_replay_matches_independent_latent_sign_labels']
        self.assertEqual(control['verified'],996)
        self.assertEqual(control['exclusions'],{'TIE_EXCLUDED':28})
        self.assertEqual(control['status'],'PASS')

    def test_oracle_direction_is_not_accepted_as_a_frozen_strategy_formation(self):
        db,rows,now=scorer.synthetic_fixture(1,forced=(1,-1))
        try:
            diagnostic=scorer.settlement_baselines(rows)['oracle']
            self.assertEqual(diagnostic['win_rate'],1)
            db.execute("UPDATE predictions SET direction='put',outcome='WIN'")
            replay=validation.replay_predictions(db,now,window_seconds=7200)
            self.assertEqual(replay['records'],[])
            self.assertEqual(replay['excluded'],{'DIRECTION_REPLAY_MISMATCH':1})
        finally:db.close()

    def test_forming_bar_and_same_bar_extremes_do_not_change_actual_closed_atr_features(self):
        control=self.controls['forming_bar_and_future_ticks_cannot_change_closed_features']
        self.assertEqual(control['actual_component'],'decision_quality.assess_market')
        self.assertGreater(control['closed_atr_before'],0)
        self.assertEqual(control['closed_atr_before'],control['closed_atr_after'])
        self.assertEqual(control['status'],'PASS')
        self.assertEqual(self.controls['forming_price_cannot_reverse_frozen_sma_replay']['status'],'PASS')

    def test_same_bar_price_excursion_does_not_create_an_early_binary_exit(self):
        control=self.controls['intrabar_target_and_stop_excursions_do_not_settle_binary_trade']
        self.assertEqual(control['before_expiry'],('PENDING',None))
        self.assertEqual(control['after_expiry'],('CLOSED','LOSS'))
        self.assertEqual(control['actual_component'],'night.Research.evaluate')

    def test_future_entry_and_shortened_signal_bar_expiry_are_rejected_by_existing_replay(self):
        self.assertEqual(self.controls['future_entry_is_rejected']['exclusions'],{'ENTRY_TIMESTAMP_IN_FUTURE':1})
        self.assertEqual(self.controls['same_signal_bar_expiry_is_not_a_60s_trade']['exclusions'],{'INVALID_HORIZON':1})

    def test_late_history_cannot_supply_unavailable_information_at_formation(self):
        row=self.controls['late_historical_receipt_cannot_complete_formation']
        self.assertEqual(row['replay_exclusions'],{'INCOMPLETE_STREAM_HISTORY':1})
        self.assertIn('INCOMPLETE_M1',row['quality_reasons'])
        self.assertEqual(row['status'],'PASS')

    def test_settlement_remains_pending_through_grace_and_becomes_void_after_it(self):
        row=self.controls['unavailable_or_overdue_settlement_receipt_is_not_scored']
        self.assertEqual(row['early'],('PENDING',None))
        self.assertEqual(row['grace_boundary'],('PENDING',None))
        self.assertEqual(row['expired'],('VOID','MISSING_QUOTE'))
        self.assertEqual(row['replay_exclusions'],{'SETTLEMENT_NOT_KNOWN_STREAM':1})
        self.assertEqual(self.controls['late_first_settlement_is_not_skipped_to_cherry_pick_a_later_quote']['observed'],
                         ('VOID','MISSING_QUOTE'))

    def test_causal_replay_rejects_the_previously_known_clock_defect(self):
        row=self.controls['replay_rejects_reversed_settlement_clock']
        self.assertFalse(row['replay_accepted'])
        self.assertEqual(row['status'],'PASS')
        self.assertEqual(row['writer_status'],('VOID','MISSING_QUOTE'))
        self.assertEqual(self.report['known_issue_count'],0)
        self.assertTrue(self.report['all_controls_passed'])
        self.assertEqual(self.report['replay_rule_version'],validation.REPLAY_RULE_VERSION)
        self.assertEqual(self.report['failed_count'],0)

    def test_production_atr_entry_and_tp_sl_fill_scorers_are_not_falsely_marked_tested(self):
        self.assertEqual({row['status'] for row in self.report['not_applicable']},{'NOT_APPLICABLE'})
        self.assertEqual(len(self.report['not_applicable']),2)
        json.dumps(self.report,allow_nan=False)

    def test_settlement_scorer_does_not_treat_missing_prices_or_abstentions_as_losses(self):
        rows=[dict(entry=100,verified_exit=101),dict(entry=100,verified_exit=99),
              dict(entry=100,verified_exit=100),dict(entry=100,verified_exit=None),
              dict(entry=100,verified_exit=101)]
        result=scorer.score_binary(rows,['call','put','call','call',None])
        self.assertEqual(result['labels'],['WIN','WIN','TIE','INVALID','ABSTAIN'])
        self.assertEqual((result['n'],result['win_rate'],result['invalid'],result['abstentions']),(2,1,1,1))
        with self.assertRaises(ValueError):scorer.score_binary(rows,['call'])

    def test_previous_closed_bar_baseline_uses_actual_known_ticks_and_ignores_forming_prices(self):
        db,rows,now=scorer.synthetic_fixture(1,forced=(-1,1))
        try:
            created=rows[0]['created'];boundary=int(created//60)*60
            self.assertEqual(scorer.previous_closed_direction(db,'EURUSD',created),'put')
            db.execute("INSERT INTO quotes VALUES ('EURUSD',?,100000,'stream',?)",(boundary+1,boundary+1))
            self.assertEqual(scorer.previous_closed_direction(db,'EURUSD',created),'put')
            db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+1,boundary-1))
            self.assertIsNone(scorer.previous_closed_direction(db,'EURUSD',created))
        finally:db.close()


if __name__=='__main__':unittest.main()

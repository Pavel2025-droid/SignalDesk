import sqlite3
import unittest

from signaldesk import model_validation as mv


SCHEMA='''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
 entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT,model_version TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
'''


def add_prediction(db,index=0,outcome='WIN',version=None,asset='EURUSD',base=1800000000):
    created=base+index*720
    minute=int(created//60)*60
    for offset in range(1,11):
        stamp=minute-offset*60;price=1.11-offset*.01
        for ts in (stamp+1,stamp+59):
            db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?)',(asset,ts,price,'stream',ts+.1))
    db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?)',(asset,created,2.0,'stream',created))
    exit_price={'WIN':2.1,'LOSS':1.9,'TIE':2.0}[outcome]
    db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?)',(asset,created+61,exit_price,'stream',created+61.1))
    db.execute('INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version) VALUES (?,?,?,?,?,?,?,\'CLOSED\',?,?,?)',
        (asset,mv.MODEL,created,created+60,created,2.0,'call',exit_price,outcome,version))
    return created


class ModelValidationTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.executescript(SCHEMA)
        self.addCleanup(self.db.close)
        self.base=1800000000

    def validate(self,n=1,**kwargs):
        return mv.validate_model(self.db,'EURUSD',self.base+n*720+100,92,**kwargs)

    def test_legacy_temporal_split_is_posthoc_and_never_eligible(self):
        for i in range(100):add_prediction(self.db,i)
        result=self.validate(100)
        self.assertFalse(result['eligible'])
        self.assertEqual(result['n'],40)
        self.assertEqual(result['split_details']['chronological_research']['n'],60)
        self.assertEqual(result['split_details']['label'],'posthoc_diagnostic_not_genuine_oos')
        self.assertIn('LEGACY_UNREGISTERED_MODEL',result['reason_codes'])

    def test_explicit_registration_and_positive_forward_bound(self):
        with self.db:mv.register_protocol(self.db,self.base-1)
        for i in range(100):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        result=self.validate(100)
        self.assertTrue(result['eligible'])
        self.assertEqual((result['n'],result['wins']),(100,100))
        self.assertAlmostEqual(result['break_even'],1/1.92)
        self.assertGreater(result['lower_expected_return'],0)
        self.assertEqual(result['split_details']['label'],'registered_forward_validation')

    def test_small_forward_sample_is_not_eligible_despite_all_wins(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(20):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        result=self.validate(20)
        self.assertFalse(result['eligible'])
        self.assertIn('INSUFFICIENT_VERIFIED_FORWARD_RESULTS',result['reason_codes'])

    def test_negative_edge_is_rejected(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(100):add_prediction(self.db,i,outcome='WIN' if i%2 else 'LOSS',version=mv.MODEL_VERSION)
        result=self.validate(100)
        self.assertFalse(result['eligible'])
        self.assertIn('NO_POSITIVE_VALIDATED_EDGE',result['reason_codes'])

    def test_invalid_registered_results_cannot_be_selectively_dropped_to_create_edge(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(101):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        self.db.execute('UPDATE predictions SET outcome=\'LOSS\' WHERE id=101')
        result=self.validate(101)
        self.assertEqual(result['n'],100)
        self.assertGreater(result['lower_expected_return'],0)
        self.assertFalse(result['eligible'])
        self.assertIn('REPLAY_INTEGRITY_FAILURE',result['reason_codes'])

    def test_history_warmup_exclusion_does_not_poison_registered_valid_sample(self):
        mv.register_protocol(self.db,self.base-1)
        before=self.db.execute('SELECT * FROM model_protocols').fetchone()
        for i in range(101):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        created=self.base+100*720
        self.db.execute('UPDATE quotes SET kind=\'history\' WHERE ts>=? AND ts<?',(created-600,created))
        for outcome in ('WIN','LOSS'):
            with self.subTest(outcome=outcome):
                self.db.execute('UPDATE predictions SET outcome=? WHERE id=101',(outcome,))
                result=self.validate(101)
                self.assertTrue(result['eligible'])
                self.assertEqual((result['n'],result['wins']),(100,100))
                self.assertEqual(result['split_details']['registered_quality_exclusions'],{'INCOMPLETE_STREAM_HISTORY':1})
                self.assertEqual(result['split_details']['registered_integrity_failures'],{})
        self.assertEqual(before,self.db.execute('SELECT * FROM model_protocols').fetchone())
        self.assertEqual(before[3],mv.PARAMETERS_HASH)

    def test_missing_and_stale_entry_are_outcome_independent_quality_exclusions(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(102):add_prediction(self.db,i,outcome='LOSS' if i>=100 else 'WIN',version=mv.MODEL_VERSION)
        missing=self.base+100*720;stale=self.base+101*720
        self.db.execute('DELETE FROM quotes WHERE ts=?',(missing,))
        self.db.execute('UPDATE predictions SET entry_ts=? WHERE id=102',(stale-6,))
        result=self.validate(102)
        self.assertTrue(result['eligible'])
        self.assertEqual((result['n'],result['wins']),(100,100))
        self.assertEqual(result['split_details']['registered_quality_exclusions'],{'STALE_ENTRY':1,'ENTRY_NOT_KNOWN_STREAM':1})
        self.assertNotIn('REPLAY_INTEGRITY_FAILURE',result['reason_codes'])

    def test_quality_exclusions_cannot_fill_the_minimum_forward_count(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(100):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        self.db.execute('DELETE FROM quotes WHERE ts=?',(self.base+99*720,))
        result=self.validate(100)
        self.assertFalse(result['eligible'])
        self.assertEqual(result['n'],99)
        self.assertIn('INSUFFICIENT_VERIFIED_FORWARD_RESULTS',result['reason_codes'])
        self.assertNotIn('REPLAY_INTEGRITY_FAILURE',result['reason_codes'])

    def test_corrupted_entry_value_and_future_entry_are_still_integrity_failures(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(101):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        created=self.base+100*720
        self.db.execute('UPDATE predictions SET entry=2.01 WHERE id=101')
        result=self.validate(101)
        self.assertFalse(result['eligible'])
        self.assertEqual(result['split_details']['registered_integrity_failures'],{'STORED_ENTRY_MISMATCH':1})
        self.db.execute('UPDATE predictions SET entry=2.0,entry_ts=? WHERE id=101',(created+1,))
        result=self.validate(101)
        self.assertFalse(result['eligible'])
        self.assertEqual(result['split_details']['registered_integrity_failures'],{'ENTRY_TIMESTAMP_IN_FUTURE':1})

    def test_direction_and_exit_corruption_remain_blocking_after_quality_split(self):
        mv.register_protocol(self.db,self.base-1)
        for i in range(101):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        for field,value,reason in (('direction','put','DIRECTION_REPLAY_MISMATCH'),('exit',99,'STORED_EXIT_MISMATCH')):
            with self.subTest(field=field):
                self.db.execute('UPDATE predictions SET direction=\'call\',exit=2.1 WHERE id=101')
                self.db.execute('UPDATE predictions SET '+field+'=? WHERE id=101',(value,))
                result=self.validate(101)
                self.assertEqual(result['n'],100)
                self.assertFalse(result['eligible'])
                self.assertEqual(result['split_details']['registered_integrity_failures'],{reason:1})
                self.assertIn('REPLAY_INTEGRITY_FAILURE',result['reason_codes'])

    def test_causal_settlement_rejects_received_before_quote_timestamp_in_both_paths(self):
        created=add_prediction(self.db,version=mv.MODEL_VERSION)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+60.5,created+61))
        replay=mv.replay_predictions(self.db,created+100,include_evidence=True)
        self.assertEqual(replay['records'],[])
        self.assertEqual(replay['excluded'],{'SETTLEMENT_NOT_KNOWN_STREAM':1})
        evidence=replay['rejections'][0]['evidence']
        self.assertFalse(evidence['price_settlement_known_asof'])
        self.assertFalse(evidence['label_independent_verified'])
        self.assertEqual(evidence['label_verification_reason'],'SETTLEMENT_NOT_KNOWN_STREAM')
        self.assertEqual(evidence['replay_rule_version'],mv.REPLAY_RULE_VERSION)
        self.assertEqual(replay['replay_rule_version'],mv.REPLAY_RULE_VERSION)

    def test_late_first_exit_cannot_be_skipped_to_accept_a_later_timely_quote(self):
        created=add_prediction(self.db)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+68,created+61))
        self.db.execute("INSERT INTO quotes VALUES ('EURUSD',?,2.1,'stream',?)",(created+62,created+62.1))
        replay=mv.replay_predictions(self.db,created+100,include_evidence=True)
        self.assertEqual(replay['records'],[])
        self.assertEqual(replay['excluded'],{'SETTLEMENT_NOT_KNOWN_STREAM':1})
        self.assertEqual(replay['rejections'][0]['evidence']['price_settlement_ts'],created+61)
        self.assertFalse(replay['rejections'][0]['evidence']['label_independent_verified'])

    def test_valid_boundary_receipt_is_accepted_without_changing_strategy_parameters(self):
        created=add_prediction(self.db,version=mv.MODEL_VERSION)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+65,created+61))
        replay=mv.replay_predictions(self.db,created+65,include_evidence=True)
        self.assertEqual(len(replay['records']),1)
        self.assertTrue(replay['records'][0]['evidence']['label_independent_verified'])
        self.assertEqual(mv.MODEL_VERSION,'signaldesk_forward_v1')
        self.assertEqual(mv.MODEL_PARAMETERS['horizon'],60)
        self.assertEqual(mv.MODEL_PARAMETERS['settlement_window'],5)

    def test_pre_registration_labels_cannot_fill_forward_holdout(self):
        for i in range(100):add_prediction(self.db,i,version=mv.MODEL_VERSION)
        mv.register_protocol(self.db,self.base+80*720)
        result=self.validate(100)
        self.assertEqual(result['n'],20)
        self.assertFalse(result['eligible'])

    def test_future_protocol_or_wrong_parameter_hash_is_not_proof(self):
        add_prediction(self.db,version=mv.MODEL_VERSION)
        mv.register_protocol(self.db,self.base+10000)
        self.assertIn('INVALID_OR_FUTURE_PROTOCOL',self.validate()['reason_codes'])
        self.db.execute('UPDATE model_protocols SET registered_at=?,validation_start=?,parameters_hash=?',(self.base-1,self.base-1,'wrong'))
        self.assertIn('PROTOCOL_PARAMETERS_MISMATCH',self.validate()['reason_codes'])

    def test_registration_is_immutable_and_validation_is_read_only(self):
        mv.register_protocol(self.db,self.base-1)
        first=self.db.execute('SELECT * FROM model_protocols').fetchone()
        mv.register_protocol(self.db,self.base+10)
        self.assertEqual(first,self.db.execute('SELECT * FROM model_protocols').fetchone())
        with self.assertRaises(ValueError):mv.register_protocol(self.db,self.base+10,min_samples=101)
        add_prediction(self.db,version=mv.MODEL_VERSION)
        self.db.commit();changes=self.db.total_changes
        self.db.execute('PRAGMA query_only=ON')
        self.validate()
        self.assertEqual(self.db.total_changes,changes)

    def test_history_only_bars_and_quote_backfill_are_excluded(self):
        created=add_prediction(self.db)
        self.db.execute('UPDATE quotes SET kind=\'history\' WHERE ts<?',(created,))
        result=mv.replay_predictions(self.db,created+100)
        self.assertEqual(result['excluded'],{'INCOMPLETE_STREAM_HISTORY':1})
        self.db.execute('UPDATE quotes SET kind=\'stream\'')
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+1,created))
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'ENTRY_NOT_KNOWN_STREAM':1})

    def test_contiguous_stream_history_requires_first_and_last_observations(self):
        created=add_prediction(self.db)
        self.db.execute('DELETE FROM quotes WHERE ts=?',(created-600+1,))
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'INCOMPLETE_STREAM_HISTORY':1})

    def test_stored_outcome_and_direction_are_independently_checked(self):
        created=add_prediction(self.db)
        self.db.execute('UPDATE predictions SET outcome=\'LOSS\'')
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'STORED_OUTCOME_MISMATCH':1})
        self.db.execute('UPDATE predictions SET outcome=\'WIN\',direction=\'put\'')
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'DIRECTION_REPLAY_MISMATCH':1})

    def test_late_settlement_and_ties_are_not_wins_or_losses(self):
        created=add_prediction(self.db,outcome='TIE')
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'TIE_EXCLUDED':1})
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+66,created+61))
        self.assertEqual(mv.replay_predictions(self.db,created+100)['excluded'],{'SETTLEMENT_NOT_KNOWN_STREAM':1})

    def test_bounded_selection_is_explicit_and_future_outcomes_are_not_used(self):
        for i in range(3):add_prediction(self.db,i)
        result=mv.replay_predictions(self.db,self.base+2000,max_predictions=1)
        self.assertTrue(result['truncated'])
        self.assertEqual(result['examined'],1)
        self.assertEqual(result['total_in_window'],3)
        self.assertEqual(mv.replay_predictions(self.db,self.base+60)['records'],[])


if __name__=='__main__':unittest.main()

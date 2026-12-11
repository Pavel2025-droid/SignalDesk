"""Confirmed forecast authorization is distinct from an attempted notification."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock

from signaldesk.signal_receipts import (DecisionGate,MODEL,RULE_VERSION,ReceiptReader,
    ensure_schema,publish_receipts,source_key)
from signaldesk.telegram_notify import Signal


class SignalReceiptTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root/'source.sqlite3'
        self.writer = sqlite3.connect(self.path)
        self.addCleanup(self.writer.close)
        self.writer.execute('''CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset,model,model_version,
            created,due,entry_ts,entry,direction,status)''')
        self.writer.execute('INSERT INTO predictions VALUES (1,?,?,?,?,?,?,?,?,?)',
            ('EURUSD',MODEL,RULE_VERSION,1000.,1060.,999.,1.1,'call','PENDING'))
        self.writer.commit()
        self.state_path = self.root/'delivery.sqlite3'
        self.state = sqlite3.connect(self.state_path)
        self.addCleanup(self.state.close)
        self.state.execute('CREATE TABLE deliveries(batch PRIMARY KEY,source,ids,created,status,message_id,code)')
        ensure_schema(self.state)
        self.signal = Signal(1,'EURUSD',1000.,1060.,999.,1.1,'call')
        self.metrics = {'EURUSD':{'current_payout':92.}}
        self.assessor = Mock(return_value={'eligible':True,'reason_codes':[],
            'features':{'version':'decision_quality_v1','source':'stream_only','decision_as_of':1000.,'freshness_as_of':1001.},
            'scenario':{'requested_direction':'call','expiry_ts':1060.,'valid_until':1005.,'direction_changed':False}})
        self.validator = Mock(return_value={'eligible':True,'reason_codes':[],'n':100,'wins':70,
            'win_rate':.7,'wilson_lower':.6,'lower_expected_return':.152,'break_even':1/1.92,
            'model':MODEL,'model_version':RULE_VERSION,'asset':'EURUSD','payout':.92})
        self.gate = DecisionGate(self.state,assessor=self.assessor,validator=self.validator)

    def decision(self):
        with closing(sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True)) as db:
            return self.gate.evaluate(db,self.path,self.signal,1001.,92.)

    def delivery(self, *, status='SENT', ids=None, key=None):
        with self.state:
            self.state.execute('INSERT OR REPLACE INTO deliveries VALUES (?,?,?,?,?,?,NULL)',
                ('batch',key or source_key(self.path),json.dumps([1] if ids is None else ids),1001.,status,99))

    def publish(self, *, decision=None, sent_at=1002.):
        decision = self.decision() if decision is None else decision
        with closing(sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True)) as db:
            return publish_receipts(self.state,db,self.path,[self.signal],{1:decision},batch='batch',
                message_id=99,sent_at=sent_at,metrics=self.metrics)

    def test_positive_delivery_creates_one_idempotent_readonly_receipt(self):
        self.delivery()
        self.assertEqual(self.publish(),1)
        self.publish()
        self.assertEqual(self.state.execute('SELECT COUNT(*) FROM forecast_receipts').fetchone()[0],1)
        reader = ReceiptReader(self.state_path)
        before = self.state_path.read_bytes()
        rows = reader.candidates(self.path,1003.)
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['prediction_id'],1)
        self.assertEqual(rows[0]['direction'],'call')
        self.assertEqual(rows[0]['model_version'],RULE_VERSION)
        self.assertEqual(rows[0]['telegram_message_id'],99)
        self.assertEqual(self.state_path.read_bytes(),before)

    def test_unknown_rejected_or_wrong_source_never_authorizes_a_receipt(self):
        for status in ('UNKNOWN','REJECTED','SENDING'):
            with self.subTest(status=status):
                self.delivery(status=status)
                with self.assertRaises(ValueError):self.publish()
        self.delivery(key='another-source')
        with self.assertRaises(ValueError):self.publish()

    def test_filtered_out_id_or_late_positive_ack_is_not_published(self):
        self.delivery(ids=[])
        self.assertEqual(self.publish(),0)
        self.delivery()
        self.assertEqual(self.publish(sent_at=1005.01),0)
        self.assertEqual(ReceiptReader(self.state_path).candidates(self.path,1006.),[])

    def test_reader_rechecks_batch_status_ids_source_and_time(self):
        self.delivery();self.publish()
        reader = ReceiptReader(self.state_path)
        self.assertEqual(reader.candidates(self.path,1001.),[])
        self.assertEqual(reader.candidates(self.path,1005.01),[])
        self.assertEqual(reader.candidates(self.root/'another.sqlite3',1003.),[])
        self.delivery(status='UNKNOWN')
        self.assertEqual(reader.candidates(self.path,1003.),[])
        self.delivery(ids=[])
        self.assertEqual(reader.candidates(self.path,1003.),[])

    def test_missing_database_is_not_created(self):
        path = self.root/'missing.sqlite3'
        self.assertEqual(ReceiptReader(path).candidates(self.path,1003.),[])
        self.assertFalse(path.exists())

    def test_quality_rejection_is_logged_and_not_published(self):
        self.assessor.return_value = {'eligible':False,'reason_codes':['M1_GAP']}
        decision = self.decision()
        self.assertFalse(decision['eligible'])
        self.assertIn('M1_GAP',decision['reason_codes'])
        self.delivery()
        self.assertEqual(self.publish(decision=decision),0)
        self.assertEqual(self.state.execute('SELECT eligible FROM signal_decisions').fetchone()[0],0)

    def test_unvalidated_or_legacy_model_is_blocked(self):
        self.validator.return_value = {'eligible':False,'reason_codes':['INSUFFICIENT_FORWARD_SAMPLES']}
        decision = self.decision()
        self.assertFalse(decision['eligible'])
        self.assertIn('INSUFFICIENT_FORWARD_SAMPLES',decision['reason_codes'])
        self.validator.return_value = {'eligible':True}
        with self.writer:
            self.writer.execute('UPDATE predictions SET model_version=NULL')
        self.gate.cache.clear()
        decision = self.decision()
        self.assertFalse(decision['eligible'])
        self.assertIn('LEGACY_UNREGISTERED_MODEL',decision['reason_codes'])

    def test_validation_cache_invalidates_on_new_closed_results_and_payout(self):
        self.decision();self.decision()
        self.assertEqual(self.validator.call_count,1)
        with self.writer:
            self.writer.execute('INSERT INTO predictions VALUES (2,?,?,?,?,?,?,?,?,?)',
                ('EURUSD',MODEL,RULE_VERSION,900.,960.,899.,1.1,'call','CLOSED'))
        self.decision()
        self.assertEqual(self.validator.call_count,2)
        with closing(sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True)) as db:
            self.gate.validate_asset(db,'EURUSD',1001.,91.,source_key(self.path))
        self.assertEqual(self.validator.call_count,3)

    def test_wrong_direction_is_rejected_before_delivery(self):
        from dataclasses import replace
        self.signal = replace(self.signal,direction='put')
        result = self.decision()
        self.assertFalse(result['eligible'])
        self.assertIn('PREDICTION_BINDING_MISMATCH',result['reason_codes'])

    def test_old_checked_at_cannot_authorize_a_new_forecast(self):
        decision = self.decision()
        decision['checked_at'] = 400.
        decision['quality']['features']['freshness_as_of'] = 400.
        decision['validation']['evaluated_at'] = 400.
        self.delivery()
        self.assertEqual(self.publish(decision=decision),0)

    def test_clock_rollback_does_not_reuse_future_validation(self):
        self.decision()
        with closing(sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True)) as db:
            result = self.gate.validate_asset(db,'EURUSD',1000.5,92.,source_key(self.path))
        self.assertEqual(self.validator.call_count,2)
        self.assertEqual(result['evaluated_at'],1000.5)

    def test_invalid_assessment_shape_and_nonfinite_data_are_logged_as_rejected(self):
        for result in (None,[],{'eligible':False,'features':{'bad':float('nan')}}):
            with self.subTest(result=result):
                self.assessor.return_value=result
                self.gate.cache.clear()
                decision=self.decision()
                self.assertFalse(decision['eligible'])
                self.assertIn('DECISION_DATA_UNAVAILABLE',decision['reason_codes'])
                saved=self.state.execute('SELECT eligible,decision_json FROM signal_decisions').fetchone()
                self.assertEqual(saved[0],0)
                self.assertFalse(json.loads(saved[1])['eligible'])

    def test_invalid_telegram_ack_and_boolean_id_list_cannot_authorize(self):
        self.delivery()
        decision=self.decision()
        for message_id in (0,-1,True,'99',99.0):
            with self.subTest(message_id=message_id):
                with self.state:
                    self.state.execute('UPDATE deliveries SET message_id=?',(message_id,))
                with self.assertRaises(ValueError):
                    publish_receipts(self.state,self.writer,self.path,[self.signal],{1:decision},
                        batch='batch',message_id=message_id,sent_at=1002.,metrics=self.metrics)
        for ids in ('[true]','1','null','{"1":true}',None,'not-json'):
            with self.subTest(ids=ids):
                self.delivery()
                with self.state:self.state.execute('UPDATE deliveries SET ids=?',(ids,))
                with self.assertRaises(ValueError):self.publish(decision=decision)
        self.assertEqual(self.state.execute('SELECT COUNT(*) FROM forecast_receipts').fetchone()[0],0)

    def test_reader_rejects_malformed_or_boolean_batch_ids_without_exception(self):
        self.delivery();self.publish()
        reader=ReceiptReader(self.state_path)
        for ids in ('[true]','1','null','{"1":true}',None,'not-json'):
            with self.subTest(ids=ids):
                with self.state:self.state.execute('UPDATE deliveries SET ids=?',(ids,))
                self.assertEqual(reader.candidates(self.path,1003.),[])

    def test_inconsistent_validation_arithmetic_cannot_authorize(self):
        for field,value in (('break_even',0),('wilson_lower',1.2),('lower_expected_return',9)):
            with self.subTest(field=field):
                decision=self.decision()
                decision['validation'][field]=value
                self.delivery()
                self.assertEqual(self.publish(decision=decision),0)

    def test_changed_source_entry_price_cannot_publish_old_decision(self):
        decision=self.decision();self.delivery()
        with self.writer:self.writer.execute('UPDATE predictions SET entry=9.9 WHERE id=1')
        self.assertEqual(self.publish(decision=decision),0)


if __name__=='__main__':unittest.main()

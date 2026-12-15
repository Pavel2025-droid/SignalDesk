"""Notification pauses stay independent from financial approval and delivery."""
import json
from contextlib import closing
import os
from pathlib import Path
import tempfile
import sqlite3
import unittest

from signaldesk.notification_guard import NotificationGuard
from signaldesk.telegram_notify import DeliveryStore
from tests import test_selection_admission as admission


class NotificationGuardTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root/'analysis.sqlite3'

    def test_manual_pause_and_corrupt_control_fail_closed(self):
        guard = NotificationGuard(self.root,outcome_reader=lambda *a,**k:dict(eligible=True,reason_codes=[]))
        self.assertTrue(guard.evaluate(self.path,['EURUSD'],1000)['EURUSD']['eligible'])
        path = self.root/'telegram/control.json';path.parent.mkdir()
        path.write_text('{broken')
        self.assertFalse(guard.evaluate(self.path,['EURUSD'],1000)['EURUSD']['eligible'])
        for paused in (True,False):
            path.write_text(json.dumps(dict(version=1,notifications_paused=paused,changed_at=900,update_id=4)))
            self.assertEqual(guard.evaluate(self.path,['EURUSD'],1000)['EURUSD']['eligible'],not paused)

    def test_resume_cannot_clear_independent_auto_pause_and_scopes_stay_separate(self):
        def outcome(folder,now,asset,model_version):
            return dict(eligible=asset!='GBPUSD',reason_codes=['AUTO_PAUSED'] if asset=='GBPUSD' else [])
        guard=NotificationGuard(self.root,outcome_reader=outcome)
        result=guard.evaluate(self.path,['EURUSD','GBPUSD'],1000)
        self.assertTrue(result['EURUSD']['eligible']);self.assertFalse(result['GBPUSD']['eligible'])
        self.assertFalse(guard.evaluate(self.root/'another.sqlite3',['EURUSD'],1000)['EURUSD']['eligible'])

    def test_bad_clock_missing_metrics_and_invalid_provider_never_grant(self):
        guard=NotificationGuard(self.root)
        self.assertFalse(guard.evaluate(self.path,['EURUSD'],1000)['EURUSD']['eligible'])
        for now in (True,0,-1,float('nan'),float('inf'),10**1000):
            self.assertFalse(guard.evaluate(self.path,['EURUSD'],now)['EURUSD']['eligible'])
        guard=NotificationGuard(self.root,outcome_reader=lambda *a,**k:dict(eligible='yes',reason_codes=[]))
        self.assertFalse(guard.evaluate(self.path,['EURUSD'],1000)['EURUSD']['eligible'])

    def test_delivery_write_can_commit_while_auditor_keeps_read_snapshot(self):
        self.path.touch()
        store=DeliveryStore(self.root/'telegram',self.path)
        self.addCleanup(store.close)
        with closing(sqlite3.connect((self.root/'telegram/delivery.sqlite3').as_uri()+'?mode=ro',uri=True)) as reader:
            reader.execute('BEGIN')
            self.assertEqual(reader.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0],0)
            with store.db:
                store.db.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,?)',
                    ('test','source','[1]',1000,'SENDING',None,None))
            self.assertEqual(reader.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0],0)
            reader.rollback()
            self.assertEqual(reader.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0],1)

    def test_delivery_schema_never_writes_through_source_hardlink(self):
        self.path.write_bytes(b'protected source bytes')
        folder=self.root/'telegram';folder.mkdir()
        os.link(self.path,folder/'delivery.sqlite3')
        with self.assertRaises(ValueError):DeliveryStore(folder,self.path)
        self.assertEqual(self.path.read_bytes(),b'protected source bytes')


class NotificationDeliveryIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.case=admission.FullDecisionGateAdmissionTests();self.addCleanup(self.case.doCleanups);self.case.setUp()
        self.f=self.case.f
        self.outcome=lambda *a,**k:dict(eligible=True,reason_codes=[])
        self.f.notifier.notification_guard=NotificationGuard(self.f.root,
            outcome_reader=lambda *a,**k:self.outcome(*a,**k))

    def test_pause_before_candidate_does_not_consume_finishing_five(self):
        self.case.start(finishing=True);self.case.signal()
        self.outcome=lambda *a,**k:dict(eligible=False,reason_codes=['AUTO_PAUSED'])
        self.case.assert_no_authorized_forecast(signal_id=0,finishing=True)

    def test_pause_between_reservation_and_http_rejects_reservation_without_delivery(self):
        self.case.start(finishing=True);self.case.signal()
        calls=[]
        def outcome(*a,**k):
            calls.append(k['asset'])
            return dict(eligible=len(calls)==1,reason_codes=[] if len(calls)==1 else ['AUTO_PAUSED'])
        self.outcome=outcome
        self.case.assert_no_authorized_forecast(signal_id=0,finishing=True)
        self.assertGreaterEqual(len(calls),2)

    def test_independent_notification_permission_cannot_override_financial_gate(self):
        self.case.start();self.case.validation_problem='nonpositive'
        signal_id=self.case.signal()
        self.case.assert_no_authorized_forecast(signal_id=signal_id,reason='DECISION_PROVENANCE_INVALID')

    def test_late_positive_http_ack_is_counted_sent_with_latency_but_not_authorized_receipt(self):
        self.case.start();self.case.signal()
        def delayed(*a,**k):
            self.f.now+=8
            return {'message_id':777}
        self.f.signal_client.call.side_effect=delayed
        clock=iter((10.,10.25));self.f.notifier.http_monotonic=lambda:next(clock)
        self.assertEqual(self.f.notifier.poll(self.f.path),1)
        timing=self.f.store.db.execute("SELECT acknowledged_at-request_at,http_seconds,status FROM delivery_timings WHERE status='SENT'").fetchone()
        self.assertEqual(timing,(8.,.25,'SENT'))
        self.assertEqual(self.f.store.db.execute('SELECT COUNT(*) FROM forecast_receipts').fetchone()[0],0)

    def test_invalid_nonpositive_message_id_is_uncertain_not_sent(self):
        self.case.start();self.case.signal()
        self.f.signal_client.call.return_value={'message_id':0}
        self.assertEqual(self.f.notifier.poll(self.f.path),0)
        self.assertEqual(self.f.store.db.execute("SELECT COUNT(*) FROM deliveries WHERE status='SENT'").fetchone()[0],0)
        self.assertEqual(self.f.store.db.execute("SELECT COUNT(*) FROM delivery_timings WHERE status='UNKNOWN'").fetchone()[0],1)


if __name__=='__main__':unittest.main()

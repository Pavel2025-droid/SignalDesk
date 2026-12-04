"""Real quality, validation and receipt modules with synthetic quotes only."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock,patch

from signaldesk.night import Research,NightSession
from signaldesk.model_validation import register_protocol,MODEL,MODEL_VERSION,validate_model
from signaldesk.signal_receipts import DecisionGate,ReceiptReader,publish_receipts,source_key
from signaldesk.telegram_notify import Signal


class ConfirmedPipelineTests(unittest.TestCase):
    def test_registered_forward_evidence_can_authorize_one_matching_demo_intent(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);folder=root/'source';research=Research(folder);db=research.db
            base=6000.;now=base+100*60
            register_protocol(db,base-1)
            for minute in range(-31,101):
                for second in ((0,) if minute==100 else (0,10,50)):
                    ts=base+minute*60+second;price=100+(minute+31)*.01+second*.0001
                    db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',('EURUSD',ts,price,'stream',ts,ts))
                if minute>=0:
                    created=base+minute*60;entry=100+(minute+31)*.01
                    db.execute('''INSERT INTO predictions(id,asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                        (minute+1,'EURUSD',MODEL,created,created+60,created,entry,'call',
                         'PENDING' if minute==100 else 'CLOSED',None if minute==100 else entry+.01,
                         None if minute==100 else 'WIN',MODEL_VERSION))
            db.commit();path=folder/'analysis.sqlite3'
            validation=validate_model(db,'EURUSD',now,92)
            self.assertTrue(validation['eligible'],validation['reason_codes'])
            self.assertEqual(validation['n'],100)
            self.assertEqual(validation['payout'],.92)
            state_path=root/'delivery.sqlite3';state=sqlite3.connect(state_path)
            state.execute('CREATE TABLE deliveries(batch PRIMARY KEY,source,ids,created,status,message_id,code)')
            gate=DecisionGate(state)
            signal=Signal(101,'EURUSD',now,now+60,now,101.31,'call')
            decision=gate.evaluate(db,path,signal,now,92)
            self.assertTrue(decision['eligible'],decision['reason_codes'])
            state.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',
                ('confirmed',source_key(path),'[101]',now,'SENT',777));state.commit()
            count=publish_receipts(state,db,path,[signal],{101:decision},batch='confirmed',message_id=777,
                sent_at=now+.05,metrics={'EURUSD':{'current_payout':92.}})
            self.assertEqual(count,1)
            rows=ReceiptReader(state_path).candidates(path,now+.1)
            self.assertEqual(len(rows),1)
            state.close();db.close()
            with patch('signaldesk.night.time.time',return_value=now+.1):
                session=NightSession(root/'unused.har',folder,now+3600,allow_demo_orders=True,
                    max_trades=1,min_payout=92,receipt_path=state_path,require_receipts=True)
                try:
                    session.demo_verified=True;session.balance=1000.;session.opened={};session.socket=Mock()
                    session.catalog={'EURUSD':{'available':True,'time60':True,'payout':92.}}
                    session.latest={'EURUSD':{'ts':now,'price':101.31,'kind':'stream'}}
                    session.maybe_trade(now+.1)
                    self.assertEqual(session.socket.send.call_count,1)
                    order=session.research.db.execute('SELECT prediction_id,message_id,direction,status FROM demo_orders').fetchone()
                    self.assertEqual(order,(101,777,'call','INTENT'))
                    session.maybe_trade(now+.2)
                    self.assertEqual(session.socket.send.call_count,1)
                finally:
                    if session.receipts:session.receipts.close()
                    session.research.db.close()


if __name__=='__main__':unittest.main()

"""Pre-outcome capture: temporary sources, fixed clocks, no broker or Telegram."""
import copy
from contextlib import closing
import json
import math
from pathlib import Path
import queue
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import learning_data,learning_model,model_validation,shadow_live as sl
from signaldesk.night import Research
from test_learning_model import samples

BASE=1800000000.


class LiveShadowTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder=Path(temp.name)
        (self.folder/'shadow').mkdir()
        (self.folder/'shadow/config.json').write_text(json.dumps(dict(schema_version=1,enabled=True,mode='PAPER_ONLY')))
        self.research=Research(self.folder)
        self.addCleanup(self.research.db.close)
        self.db=self.research.db
        model_validation.register_protocol(self.db,BASE-1000000)
        self.asset='EURUSD_otc'
        self.now=BASE+1
        self.forecast=dict(id=1,asset=self.asset,created=self.now,due=self.now+60,
                           entry_ts=BASE+.5,entry=1.010,direction='call')
        self.db.execute('INSERT INTO predictions(id,asset,model,model_version,created,due,entry_ts,entry,direction,status,runtime_run_id) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
            (1,self.asset,model_validation.MODEL,model_validation.MODEL_VERSION,self.now,self.now+60,
             BASE+.5,1.010,'call','PENDING','fixture-runtime'))
        for offset in range(10,0,-1):
            minute=BASE-offset*60
            close=1+(10-offset)*.001
            self.db.executemany('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                [(self.asset,minute+1,close-.0002,'stream',minute+1.01,minute+1),
                 (self.asset,minute+55,close,'stream',minute+55.01,minute+55)])
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                        (self.asset,BASE+.5,1.010,'stream',BASE+.7,BASE+.5))
        self.db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',(self.asset,BASE-1000,92,1,1))
        self.db.commit()
        self.key=sl.source_key(self.folder/'analysis.sqlite3')
        rows=samples(800)
        for row in rows:
            row['created']-=200000
            row['due']-=200000
            row['source_key']=self.key
        self.artifact=learning_model.train(rows,BASE-50000)
        self.assertEqual(self.artifact['state'],'trained')
        self.artifact['prospective_not_before']=BASE-40000
        self.install_model()
        sl._MODELS.clear()

    def install_model(self):
        learning=self.folder/'learning'
        (learning/'models').mkdir(parents=True,exist_ok=True)
        model=self.artifact['model']
        path=learning/'models'/(model['candidate_id']+'.json')
        content=sl.canonical(self.artifact).encode()
        path.write_bytes(content)
        with closing(sqlite3.connect(learning/'learning.sqlite3')) as state:
            learning_data.ensure_schema(state)
            state.execute('CREATE TABLE IF NOT EXISTS learning_worker_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
            state.executemany('INSERT OR REPLACE INTO learning_worker_meta VALUES (?,?)',
                [('candidate_id',json.dumps(model['candidate_id'])),('artifact_sha256',json.dumps(sl.hashlib.sha256(content).hexdigest()))])
            stat=(self.folder/'analysis.sqlite3').stat()
            identity=json.dumps(dict(device=stat.st_dev,inode=stat.st_ino),sort_keys=True)
            state.execute('INSERT OR REPLACE INTO learning_sources VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                (self.key,str(self.folder/'analysis.sqlite3'),identity,'unused-by-capture',learning_data.DATA_VERSION,0,0,None,0,0,0,self.now))
            state.commit()

    def capture(self,**kwargs):
        # Semantic fixtures control both clocks. Slow VM scheduling is tested
        # separately through explicit advancing monotonic clocks below.
        kwargs.setdefault('monotonic',lambda:0.)
        return sl.capture_batch(self.db,self.folder,[self.forecast],self.now,wall_clock=lambda:self.now+.1,**kwargs)

    def receipts(self):
        with closing(sqlite3.connect(self.folder/'shadow/live.sqlite3')) as db:
            return db.execute('SELECT r.payload_json,r.receipt_sha256,c.valid,c.committed_at FROM receipts r JOIN receipt_commits c ON c.receipt_id=r.id').fetchall()

    def test_receipt_is_persisted_before_outcome_and_baselines_are_captured(self):
        before=self.db.total_changes
        result=self.capture()
        self.assertEqual(result['captured'],1,result)
        self.assertEqual(self.db.total_changes,before)
        text,checksum,valid,committed=self.receipts()[0]
        payload=json.loads(text)
        self.assertEqual(checksum,sl.digest(payload))
        self.assertEqual(valid,1)
        self.assertLess(committed,payload['due'])
        self.assertLessEqual(committed,payload['created']+5)
        self.assertEqual(payload['prior_direction'],'call')
        self.assertIn(payload['random_direction'],('call','put'))
        self.assertEqual(payload['sma_direction'],'call')
        self.assertLess(payload['feature_max_ts'],BASE)
        self.assertLessEqual(payload['feature_max_received'],payload['created'])
        self.assertEqual(payload['feature_names'],list(learning_model.FEATURE_NAMES))
        self.assertEqual(payload['feature_sha256'],sl.digest(dict(x=payload['x'],feature_names=payload['feature_names'],features_proof=payload['features_proof'])))
        self.assertEqual(payload['source_key'],self.key)

    def test_existing_receipts_and_seals_cannot_be_modified_or_duplicated(self):
        self.assertEqual(self.capture()['captured'],1)
        duplicate=self.capture()
        self.assertEqual(duplicate['captured'],0)
        self.assertEqual(duplicate['duplicates'],1)
        with closing(sqlite3.connect(self.folder/'shadow/live.sqlite3')) as db:
            for query in ('UPDATE receipts SET created=0','DELETE FROM receipts','UPDATE receipt_commits SET valid=0','DELETE FROM receipt_commits'):
                with self.subTest(query=query),self.assertRaises(sqlite3.IntegrityError):db.execute(query)

    def test_late_capture_cannot_be_backdated_into_a_live_forecast(self):
        result=sl.capture_batch(self.db,self.folder,[self.forecast],self.now,
            wall_clock=lambda:self.now+6,monotonic=lambda:0.)
        self.assertEqual(result['captured'],0)
        self.assertEqual(result['skipped'],{'LATE_OR_FUTURE_CAPTURE':1})
        self.assertEqual(self.receipts(),[])

    def test_forecast_whose_outcome_is_already_known_is_rejected(self):
        self.db.execute("UPDATE predictions SET status='CLOSED',outcome='WIN',exit=1.02")
        self.db.commit()
        result=self.capture()
        self.assertEqual(result['captured'],0)
        self.assertEqual(result['skipped'],{'SOURCE_ALREADY_HAS_OUTCOME':1})

    def test_model_registration_barrier_and_tamper_are_enforced(self):
        self.artifact['prospective_not_before']=self.now+1
        self.install_model()
        self.assertEqual(self.capture()['skipped'],{'MODEL_NOT_YET_REGISTERED':1})
        sl._MODELS.clear()
        path=next((self.folder/'learning/models').glob('*.json'))
        path.write_text('{}')
        result=self.capture()
        self.assertEqual(result['captured'],0)
        self.assertEqual(result['state'],'unavailable')

    def test_history_only_or_future_received_features_cannot_enter_receipt(self):
        for changed in ("kind='history'","received=?"):
            with self.subTest(changed=changed):
                self.db.execute("UPDATE quotes SET kind='stream',received=ts+.01 WHERE ts<?",(BASE,))
                if '?' in changed:self.db.execute('UPDATE quotes SET '+changed+' WHERE ts<?',(self.now+100,BASE))
                else:self.db.execute('UPDATE quotes SET '+changed+' WHERE ts<?',(BASE,))
                self.db.commit()
                result=self.capture()
                self.assertEqual(result['captured'],0)
                self.assertEqual(result['skipped'],{'INCOMPLETE_CAUSAL_STREAM_HISTORY':1})

    def test_first_expiry_price_is_not_read_at_capture_time(self):
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',(self.asset,self.now+60,999.,'stream',self.now+60,self.now+60))
        self.db.commit()
        self.assertEqual(self.capture()['captured'],1)
        payload=json.loads(self.receipts()[0][0])
        self.assertNotIn('outcome',payload)
        self.assertNotIn('exit',payload)
        self.assertLess(payload['feature_max_ts'],self.now)

    def test_unknown_payout_and_conflicting_future_source_descriptor_are_not_silently_used(self):
        self.db.execute('DELETE FROM asset_payout_events')
        self.db.commit()
        self.assertEqual(self.capture()['skipped'],{'PAYOUT_UNKNOWN':1})
        forecast=copy.deepcopy(self.forecast);forecast['entry']=9.
        result=sl.capture_batch(self.db,self.folder,[forecast],self.now,
            wall_clock=lambda:self.now+.1,monotonic=lambda:0.)
        self.assertEqual(result['skipped'],{'SOURCE_FORECAST_MISMATCH':1})

    def test_below_payout_policy_still_records_calibration_but_is_not_selected(self):
        self.db.execute('UPDATE asset_payout_events SET payout=80')
        self.db.commit()
        self.assertEqual(self.capture()['captured'],1)
        payload=json.loads(self.receipts()[0][0])
        self.assertEqual(payload['payout'],80.)
        self.assertFalse(payload['selected'])

    def test_busy_paper_ledger_cannot_block_or_mutate_source_forecasts(self):
        self.capture()
        with closing(sqlite3.connect(self.folder/'shadow/live.sqlite3',timeout=0)) as writer:
            writer.execute('BEGIN IMMEDIATE')
            result=self.capture()
            self.assertEqual(result['state'],'unavailable')
        self.assertEqual(self.db.execute('SELECT status FROM predictions WHERE id=1').fetchone()[0],'PENDING')

    def test_budget_expiry_and_uncommitted_source_fail_closed(self):
        calls=[0.]
        def clock():
            calls[0]+=.11
            return calls[0]
        result=self.capture(monotonic=clock)
        self.assertEqual(result['captured'],0)
        self.assertIn('CAPTURE_BUDGET_EXCEEDED',result['skipped'])
        self.db.execute("INSERT INTO events VALUES (1,'pending')")
        result=self.capture()
        self.assertEqual(result['captured'],0)
        self.assertIn('SOURCE_NOT_COMMITTED',result['skipped'])
        self.db.rollback()

    def test_controlled_fixture_clock_preserves_explicit_deadline_rejection(self):
        ticks=[0.]
        def advancing_clock():
            ticks[0]+=.11
            return ticks[0]
        # No host-speed deadline can affect the semantic fixture, but an
        # explicitly injected budget clock must still reach the production
        # cancellation path. The default 0.2-second budget is unchanged.
        with patch.object(sl.time,'monotonic',side_effect=AssertionError('Host clock used by semantic fixture')):
            timed_out=self.capture(monotonic=advancing_clock)
            self.assertEqual(timed_out['captured'],0,timed_out)
            self.assertIn('CAPTURE_BUDGET_EXCEEDED',timed_out['skipped'])
            self.assertEqual(timed_out['work_budget_seconds'],.2)
            captured=self.capture()
        self.assertEqual(captured['captured'],1,captured)
        self.assertEqual(captured['work_budget_seconds'],.2)
        self.assertEqual(captured['elapsed_seconds'],0)
        payload,checksum,valid,committed=self.receipts()[0]
        payload=json.loads(payload)
        self.assertEqual(checksum,sl.digest(payload))
        self.assertEqual(valid,1)
        self.assertLess(committed,payload['due'])
        self.assertLessEqual(committed,payload['created']+5)

    def test_invalid_budget_and_numerics_are_rejected(self):
        for value in (0,-1,2.01,True,float('nan')):
            with self.subTest(value=value),self.assertRaises(ValueError):self.capture(budget_seconds=value)
        invalid=dict(self.forecast,entry=math.nan)
        result=sl.capture_batch(self.db,self.folder,[invalid],self.now,
            wall_clock=lambda:self.now+.1,monotonic=lambda:0.)
        self.assertEqual(result['skipped'],{'INVALID_FORECAST':1})

    def test_explicit_opt_in_is_required_and_invalid_configuration_fails_closed(self):
        path=self.folder/'shadow/config.json'
        for config in (dict(schema_version=1,enabled=False,mode='PAPER_ONLY'),
                       dict(schema_version=True,enabled=True,mode='PAPER_ONLY'),
                       dict(schema_version=1,enabled=True,mode='LIVE')):
            path.write_text(json.dumps(config))
            result=self.capture()
            self.assertEqual(result['captured'],0)
            self.assertIn(result['state'],('disabled','unavailable'))
        path.unlink()
        self.assertEqual(self.capture()['skipped'],{'VALIDATION_DISABLED':1})

    def test_arbitrary_iterables_and_oversized_batches_cannot_hide_work(self):
        with self.assertRaises(ValueError):
            sl.capture_batch(self.db,self.folder,iter([self.forecast]),self.now,monotonic=lambda:0.)
        batch=[dict(self.forecast) for _ in range(sl.MAX_FORECASTS+3)]
        result=sl.capture_batch(self.db,self.folder,batch,self.now,
            wall_clock=lambda:self.now+.1,monotonic=lambda:0.)
        self.assertEqual(result['requested'],len(batch))
        self.assertEqual(result['skipped']['FORECAST_BATCH_LIMIT'],3)

    def test_commit_observed_after_window_is_retained_but_not_qualified(self):
        clocks=iter([self.now+.1,self.now+.1,self.now+.1,self.now+6])
        result=sl.capture_batch(self.db,self.folder,[self.forecast],self.now,
            wall_clock=lambda:next(clocks,self.now+6),monotonic=lambda:0.)
        self.assertEqual(result['captured'],0)
        self.assertEqual(result['skipped'],{'COMMIT_AFTER_CAPTURE_WINDOW':1})
        self.assertEqual(self.receipts()[0][2],0)

    def test_collector_hook_only_enqueues_after_forecast_commit_and_survives_telemetry_error(self):
        self.research.model_version=model_validation.MODEL_VERSION
        self.research.last_signal_minute=None
        with patch.object(self.research,'signal',return_value={'direction':'call'}),patch.object(sl,'enqueue_capture') as enqueue:
            def assert_committed(folder,forecasts,now):
                self.assertFalse(self.db.in_transaction)
                self.assertEqual(forecasts[0]['id'],2)
                raise OSError('optional telemetry unavailable')
            enqueue.side_effect=assert_committed
            self.research.predict({self.asset:{'ts':BASE+60.5,'price':1.011}},BASE+61)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM predictions').fetchone()[0],2)

    def test_queue_is_bounded_and_full_handoff_does_not_wait(self):
        fake=queue.Queue(maxsize=1);fake.put(('occupied',[],0))
        thread=unittest.mock.Mock();thread.is_alive.return_value=True
        with patch.object(sl,'_QUEUE',fake),patch.object(sl,'_THREAD',thread):
            self.assertFalse(sl.enqueue_capture(self.folder,[self.forecast],self.now))

    def test_hash_sampling_changes_each_minute_without_outcome_or_input_order_priority(self):
        # A temporary filesystem path salts self.key unpredictably. Hash order
        # is probabilistic across salts, so this finite coverage fixture needs
        # a stable source identity; production sampling is unchanged.
        key='5'*64
        forecasts=[dict(self.forecast,id=i+1,asset='PAIR%03d' % i) for i in range(120)]
        expected=[r['id'] for r in sl._fair_order(forecasts,key,self.now)]
        altered=[dict(r,outcome='WIN' if r['id']%2 else 'LOSS',entry=9000) for r in reversed(forecasts)]
        self.assertEqual(expected,[r['id'] for r in sl._fair_order(altered,key,self.now)])
        self.assertNotEqual(expected,[r['id'] for r in sl._fair_order(forecasts,key,self.now+60)])
        observed=set()
        for minute in range(120):
            observed.update(r['id'] for r in sl._fair_order(forecasts,key,self.now+minute*60)[:10])
        self.assertEqual(observed,set(range(1,121)))

    def test_explicit_background_budget_gives_more_opportunity_without_relaxing_timeliness(self):
        # Model a fixed amount of feature work. Time is not proportional to
        # the number of deadline probes made by a particular implementation.
        real=sl._formation
        def formation(*args):
            ticks[0]+=.4
            return real(*args)
        ticks=[0.]
        with patch.object(sl,'_formation',side_effect=formation):
            result=self.capture(monotonic=lambda:ticks[0])
            self.assertEqual(result['captured'],0)
            self.assertIn('CAPTURE_BUDGET_EXCEEDED',result['skipped'])
            ticks[0]=0.
            sl._MODELS.clear()
            result=self.capture(monotonic=lambda:ticks[0],budget_seconds=1.5)
        self.assertEqual(result['captured'],1,result)
        self.assertEqual(result['work_budget_seconds'],1.5)
        late=sl.capture_batch(self.db,self.folder,[self.forecast],self.now,
                              wall_clock=lambda:self.now+6,budget_seconds=1.5,monotonic=lambda:0.)
        self.assertEqual(late['captured'],0)
        self.assertEqual(late['skipped'],{'LATE_OR_FUTURE_CAPTURE':1})

    def test_dense_history_seeks_keep_causal_edges_without_scanning_every_tick(self):
        for offset in range(10,0,-1):
            minute=BASE-offset*60
            close=1+(10-offset)*.001
            self.db.executemany('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                [(self.asset,minute+2+i*.1,close-.0001,'stream',minute+2+i*.1,minute+2+i*.1)
                 for i in range(400)])
            # Invalid, historical and future-received edges must be skipped
            # with the same causal filter as the previous full-window read.
            self.db.executemany('INSERT INTO quotes VALUES (?,?,?,?,?,?)',[
                (self.asset,minute+.1,float('inf'),'stream',minute+.1,minute+.1),
                (self.asset,minute+58,99.,'stream',minute+64,minute+58),
                (self.asset,minute+59,99.,'history',minute+59,minute+59),
                (self.asset,minute+59.5,99.,'stream',self.now+1,minute+59.5)])
        self.db.commit()
        steps=[0]
        def count():
            steps[0]+=1
            return 0
        self.db.set_progress_handler(count,1)
        try:
            # Reference the complete former window, independently of the
            # replacement query layout. Compare identical supporting edges.
            raw=self.db.execute("SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream' "
                                'AND ts>=? AND ts<? ORDER BY ts LIMIT 20001',
                                (self.asset,BASE-600,BASE)).fetchall()
            old_steps=steps[0]
            valid=[q for q in raw if all(sl._number(v) for v in q) and q[1]>0
                   and q[0]<=q[2]<=self.now and q[2]-q[0]<=5]
            expected=[]
            for i in range(1,11):
                bucket=[q for q in valid if BASE-i*60<=q[0]<BASE-(i-1)*60]
                expected.append((bucket[0],bucket[-1]))
            steps[0]=0
            x,proof,previous,received,edges=sl._formation(self.db,self.forecast,lambda:None)
            self.assertEqual(edges,expected)
            self.assertEqual(proof['formation_closes_10'],[1+(9-i)*.001 for i in range(10)])
            self.assertLess(steps[0],old_steps//4)
        finally:
            self.db.set_progress_handler(None,0)
        self.assertEqual(self.capture()['captured'],1)

    def test_daemon_uses_extended_budget_while_the_producer_only_enqueues(self):
        fake=unittest.mock.Mock()
        fake.get.side_effect=[(self.folder,[self.forecast],self.now),StopIteration]
        with patch.object(sl,'_QUEUE',fake),patch.object(sl,'capture_batch') as capture:
            with self.assertRaises(StopIteration):sl._consume()
        capture.assert_called_once_with(None,self.folder,[self.forecast],self.now,budget_seconds=1.5)
        fake.task_done.assert_called_once_with()

    def assert_partial_after_one_durable_receipt(self,*,sql_interruption):
        second=dict(self.forecast,id=2,created=self.now+.01,due=self.now+60.01)
        self.db.execute('INSERT INTO predictions(id,asset,model,model_version,created,due,entry_ts,entry,direction,status,runtime_run_id) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
            (2,self.asset,model_validation.MODEL,model_validation.MODEL_VERSION,second['created'],second['due'],
             second['entry_ts'],second['entry'],second['direction'],'PENDING','fixture-runtime'))
        self.db.commit()
        real=sl._payload
        calls=[0];clock=[0.]
        def payload(*args,**kwargs):
            calls[0]+=1
            if calls[0]==2:
                clock[0]=1.
                if sql_interruption:raise sqlite3.OperationalError('interrupted')
                args[-1]()  # The same deadline callback used by formation stages.
            return real(*args,**kwargs)
        with patch.object(sl,'_fair_order',side_effect=lambda items,key,now:items),patch.object(sl,'_payload',side_effect=payload):
            result=sl.capture_batch(self.db,self.folder,[self.forecast,second],self.now,
                wall_clock=lambda:self.now+.1,monotonic=lambda:clock[0])
        self.assertEqual(result['state'],'partial',result)
        self.assertEqual((result['requested'],result['captured'],result['duplicates']),(2,1,0))
        self.assertEqual(result['skipped'],{'CAPTURE_BUDGET_EXCEEDED':1})
        rows=self.receipts()
        self.assertEqual(len(rows),1)
        text,checksum,valid,committed=rows[0]
        payload=json.loads(text)
        self.assertEqual(checksum,sl.digest(payload))
        self.assertEqual(valid,1)
        self.assertLess(committed,payload['due'])
        self.assertLessEqual(committed,payload['created']+5)

    def test_deadline_after_a_completed_receipt_is_partial_not_module_failure(self):
        self.assert_partial_after_one_durable_receipt(sql_interruption=False)

    def test_sql_deadline_after_a_completed_receipt_is_partial_not_module_failure(self):
        self.assert_partial_after_one_durable_receipt(sql_interruption=True)


if __name__=='__main__':unittest.main()

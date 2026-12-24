"""Sealed pre-outcome evaluation and matched diagnostics, no external services."""
from contextlib import closing
import json
import math
import sqlite3
import unittest
from unittest.mock import patch

from signaldesk import learning_model,shadow_live as live,shadow_evaluation as evaluation
import test_shadow_live as fixtures


class ShadowEvaluationTests(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.LiveShadowTests(methodName='runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.folder=self.fixture.folder
        self.db=self.fixture.db
        self.created=self.fixture.now
        # A preregistered constant .8 model makes the selection policy explicit.
        model=self.fixture.artifact['model']
        model.update(means=[0.]*6,scales=[1.]*6,weights=[0.]*6,intercept=math.log(4),train_win_rate=.5)
        body={name:model[name] for name in learning_model.MODEL_FIELDS}
        digest=learning_model._digest(body)
        model.update(model_hash=digest,candidate_id=learning_model.ALGORITHM_VERSION+'_'+digest[:20])
        self.fixture.install_model()
        live._MODELS.clear()
        result=self.fixture.capture()
        self.assertEqual(result['captured'],1,result)

    def cycle(self,now=None,**kwargs):
        stamp=self.created+70 if now is None else now
        if 'budget_seconds' in kwargs:
            return evaluation.run_cycle(self.folder,now=stamp,**kwargs)
        # Semantic fixtures check labels and reports, independently of host load.
        # Explicit budget tests retain their real or advancing monotonic clock.
        with patch.object(evaluation.time,'monotonic',return_value=1000.):
            return evaluation.run_cycle(self.folder,now=stamp,**kwargs)

    def expiry(self,delta=.001,received_delay=.1,ts_offset=0):
        due=self.fixture.forecast['due']
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
            (self.fixture.asset,due+ts_offset,self.fixture.forecast['entry']+delta,
             'stream',due+ts_offset+received_delay,due+ts_offset))
        self.db.commit()

    def record(self):
        with closing(sqlite3.connect(self.folder/'shadow/evaluation.sqlite3')) as db:
            return db.execute('SELECT status,reason,outcome_json FROM evaluation_records').fetchone()

    def metrics(self):
        return json.loads((self.folder/'shadow/metrics.json').read_text(encoding='utf-8'))

    def replace_untrusted_receipt(self,mutator=lambda p:p,*,hash_correct=True,valid=1,committed=None,seal=True):
        path=self.folder/'shadow/live.sqlite3'
        with closing(sqlite3.connect(path)) as db:
            original=db.execute('SELECT payload_json FROM receipts').fetchone()[0]
        p=json.loads(original)
        mutator(p)
        path.unlink()
        with closing(sqlite3.connect(path)) as db:
            db.executescript(live.SCHEMA)
            checksum=live.digest(p) if hash_correct else '0'*64
            db.execute('INSERT INTO receipts VALUES (?,?,?,?,?,?,?,?,?)',
                (1,p['source_key'],p['prediction_id'],p['model_id'],p['created'],p['due'],p['recorded_at'],live.canonical(p),checksum))
            if seal:
                db.execute('INSERT INTO receipt_commits VALUES (?,?,?,?)',
                    (1,p['recorded_at'] if committed is None else committed,valid,'fixture'))
            db.commit()
        return p

    def test_complete_live_path_is_resolved_and_source_unchanged(self):
        self.expiry()
        before=list(self.db.iterdump())
        result=self.cycle()
        self.assertEqual(result['state'],'ready',result)
        self.assertEqual(result['coverage']['status_counts'],{'RESOLVED':1})
        self.assertEqual(list(self.db.iterdump()),before)
        metrics=self.metrics()['windows']['1h']
        self.assertEqual((metrics['n'],metrics['selected_n'],metrics['sma_wins']),(1,1,1))
        self.assertAlmostEqual(metrics['same_model_selected_receipts']['sma_unit_ev'],.92)
        self.assertAlmostEqual(metrics['same_model_selected_receipts']['previous_candle_unit_ev'],.92)
        self.assertAlmostEqual(metrics['brier'],.04)
        self.assertAlmostEqual(metrics['log_loss'],-math.log(.8))
        self.assertFalse(metrics['eligible_for_live'])
        self.assertTrue((self.folder/'shadow/report.md').is_file())

    def test_settlement_window_closes_before_any_favourable_resolution(self):
        self.expiry()
        first=self.cycle(self.created+61)
        self.assertEqual(first['cycle_states'],{'PENDING':1})
        self.assertEqual(self.record()[:2],('PENDING','WAITING_FOR_SETTLEMENT_WINDOW'))
        second=self.cycle(self.created+70)
        self.assertEqual(second['cycle_states'],{'RESOLVED':1})
        self.assertEqual(self.metrics()['windows']['1h']['n'],1)

    def test_missing_settlement_is_explicit_and_never_inferred_loss(self):
        result=self.cycle()
        self.assertEqual(result['state'],'ready')
        self.assertEqual(self.record()[:2],('REJECTED','SETTLEMENT_MISSING'))
        self.assertEqual(self.metrics()['windows']['1h']['n'],0)
        self.assertEqual(result['coverage']['resolved_fraction'],0)

    def test_bad_first_tick_is_not_replaced_by_later_favourable_tick(self):
        self.expiry(delta=-2)
        self.expiry(delta=.01,ts_offset=1)
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','INVALID_FIRST_SETTLEMENT'))
        self.assertEqual(self.metrics()['windows']['1h']['n'],0)

    def test_first_tick_with_late_receipt_is_not_skipped(self):
        self.expiry(received_delay=6)
        self.expiry(delta=.01,ts_offset=1)
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','INVALID_FIRST_SETTLEMENT'))

    def test_tie_is_zero_return_and_excluded_from_probability_calibration(self):
        self.expiry(delta=0)
        self.cycle()
        summary=self.metrics()['windows']['1h']
        self.assertEqual((summary['n'],summary['ties'],summary['decisive_n']),(1,1,0))
        self.assertEqual(summary['same_all_receipts']['sma_unit_ev'],0)
        self.assertIsNone(summary['brier'])
        self.assertEqual(summary['calibration']['n'],0)

    def test_post_outcome_timestamp_is_rejected_even_with_matching_hash(self):
        self.expiry()
        self.replace_untrusted_receipt(lambda p:p.update(recorded_at=p['due']+1),committed=self.created+61)
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','NOT_RECORDED_BEFORE_OUTCOME'))

    def test_receipt_without_timely_second_phase_commit_is_not_live_evidence(self):
        self.expiry()
        self.replace_untrusted_receipt(valid=0,committed=self.created+6)
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','RECEIPT_COMMIT_NOT_TIMELY'))

    def test_unsealed_receipt_waits_briefly_then_is_rejected(self):
        self.replace_untrusted_receipt(seal=False)
        self.cycle(self.created+1)
        self.assertEqual(self.record()[:2],('PENDING','PENDING_RECEIPT_SEAL'))
        self.cycle(self.created+70)
        self.assertEqual(self.record()[:2],('REJECTED','RECEIPT_NOT_SEALED'))

    def test_payload_and_feature_hashes_prevent_corruption(self):
        self.expiry()
        self.replace_untrusted_receipt(hash_correct=False)
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','RECEIPT_HASH_MISMATCH'))

    def test_features_received_after_formation_cannot_enter_evaluation(self):
        self.expiry()
        self.replace_untrusted_receipt(lambda p:p.update(feature_max_received=p['created']+1))
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','MODEL_OR_FEATURE_NOT_AVAILABLE_AT_FORMATION'))

    def test_model_artifact_and_probability_recompute_are_required(self):
        self.expiry()
        self.replace_untrusted_receipt(lambda p:p.update(probability=.9))
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','MODEL_PROBABILITY_OR_REGISTRATION_MISMATCH'))

    def test_source_entry_or_endpoint_mutation_is_not_accepted(self):
        self.expiry()
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(self.created+1,self.fixture.forecast['entry_ts']))
        self.db.commit()
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','SOURCE_FORMATION_MISMATCH'))

    def test_payout_cannot_disagree_with_the_independent_source_history(self):
        self.expiry()
        self.db.execute('UPDATE asset_payout_events SET payout=80')
        self.db.commit()
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','SOURCE_PAYOUT_UNVERIFIABLE'))

    def test_regime_label_is_derived_from_causal_features(self):
        self.expiry()
        self.replace_untrusted_receipt(lambda p:p.update(regime='RANGE'))
        self.cycle()
        self.assertEqual(self.record()[:2],('REJECTED','REGIME_FEATURE_MISMATCH'))

    def test_restarts_do_not_duplicate_or_rewrite_outcomes(self):
        self.expiry()
        self.cycle()
        first=self.metrics()['windows']['1h']
        second=self.cycle(self.created+75)
        self.assertEqual(second['processed'],0)
        self.assertEqual(self.metrics()['windows']['1h'],first)
        with closing(sqlite3.connect(self.folder/'shadow/evaluation.sqlite3')) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM outcomes').fetchone()[0],1)
            for query in ('UPDATE outcomes SET y=0','DELETE FROM outcomes'):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(query)

    def test_budget_and_stop_preserve_previous_complete_metrics(self):
        self.expiry();self.cycle()
        path=self.folder/'shadow/metrics.json';before=path.read_bytes()
        result=self.cycle(self.created+75,budget_seconds=1e-12)
        self.assertEqual(result['state'],'unavailable')
        self.assertEqual(result['reason'],'SHADOW_EVALUATION_BUDGET_EXCEEDED')
        self.assertEqual(path.read_bytes(),before)
        (self.folder/'shadow/evaluation.stop.request').write_text('stop')
        result=self.cycle(self.created+80)
        self.assertEqual(result['state'],'stopped')
        self.assertEqual(path.read_bytes(),before)

    def test_nonprofit_canonical_receipt_below92_is_scored_but_not_selected(self):
        # The producer permits calibration observations below payout policy.
        with closing(sqlite3.connect(self.folder/'shadow/live.sqlite3')) as db:
            p=json.loads(db.execute('SELECT payload_json FROM receipts').fetchone()[0])
        self.replace_untrusted_receipt(lambda p:p.update(payout=80.,selected=False))
        self.db.execute('UPDATE asset_payout_events SET payout=80')
        self.db.commit()
        self.expiry()
        result=self.cycle()
        self.assertEqual(result['state'],'ready',result)
        row=self.metrics()['windows']['1h']
        self.assertEqual(row['selected_n'],0)
        self.assertAlmostEqual(row['same_all_receipts']['sma_unit_ev'],.8)
        self.assertEqual(row['calibration']['n'],1)
        self.assertEqual(p['payout'],92)

    def test_explicit_budget_still_cancels_a_delayed_source_open_without_metrics(self):
        self.expiry()
        clock=[10.]
        readonly=evaluation._readonly
        def delayed_open(*args,**kwargs):
            clock[0]+=16.
            return readonly(*args,**kwargs)
        with patch.object(evaluation.time,'monotonic',side_effect=lambda:clock[0]), \
                patch.object(evaluation,'_readonly',side_effect=delayed_open):
            result=self.cycle(budget_seconds=15)
        self.assertEqual(result['state'],'unavailable',result)
        self.assertEqual(result['reason'],'SHADOW_EVALUATION_BUDGET_EXCEEDED')
        self.assertFalse((self.folder/'shadow/metrics.json').exists())


class DiagnosticMetricsTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        evaluation._schema(self.db)
        self.now=1800000000.

    def insert(self,index,*,y=1,payout=92,created=None,model='model1',asset='EURUSD_otc',selected=True,probability=.8,prior=None,random=None,tie=False):
        created=self.now-100 if created is None else created
        sma=0 if tie else payout/100 if y else -1.
        prior=sma if prior is None else prior;random=sma if random is None else random
        self.db.execute('INSERT INTO evaluation_records VALUES (?,?,?,?,?,?,?,?,?,?)',
            (index,'fixture','{}',created,model,asset,'RESOLVED','OK','{}',self.now))
        self.db.execute('INSERT INTO outcomes VALUES ('+','.join('?' for _ in range(22))+')',
            (index,model,'source',index,asset,created,created+60,created+.1,payout,probability,int(selected),
             None if tie else y,int(tie),sma,prior,random,1,int(asset.endswith('_otc')),'TREND',
             int(created//3600)%24,int(created//86400),'{}'))

    def test_variable_payout_ev_not_win_rate_determines_result(self):
        for i in range(100):self.insert(i+1,y=int(i<65),payout=50 if i<65 else 100)
        result=evaluation.build_metrics(self.db,self.now)['windows']['1h']
        self.assertEqual((result['n'],result['sma_wins']),(100,65))
        self.assertAlmostEqual(result['same_all_receipts']['sma_unit_ev'],-.025)
        self.assertAlmostEqual(result['same_model_selected_receipts']['sma_unit_ev'],-.025)

    def test_baselines_compare_the_exact_model_selected_receipts(self):
        self.insert(1,selected=True,y=0,prior=.92,random=.92)
        self.insert(2,selected=False,y=1,prior=-1.,random=-1.)
        result=evaluation.build_metrics(self.db,self.now)['windows']['1h']
        cohort=result['same_model_selected_receipts']
        self.assertEqual(cohort['n'],1)
        self.assertEqual(cohort['sma_unit_ev'],-1)
        self.assertAlmostEqual(cohort['previous_candle_unit_ev'],.92)
        self.assertAlmostEqual(cohort['paired_sma_minus_random'],-1.92)
        self.assertEqual(result['selection_coverage'],.5)

    def test_calibration_bins_and_logloss_use_all_decisive_receipts(self):
        self.insert(1,y=1,probability=.8,selected=False)
        self.insert(2,y=0,probability=.8,selected=False)
        self.insert(3,tie=True,probability=.8,selected=True)
        result=evaluation.build_metrics(self.db,self.now)['windows']['1h']
        calibration=result['calibration']
        self.assertEqual(calibration['n'],2)
        self.assertEqual(len(calibration['bins']),1)
        self.assertAlmostEqual(calibration['bins'][0]['observed_win_rate'],.5)
        self.assertAlmostEqual(calibration['ece'],.3)
        self.assertAlmostEqual(result['brier'],.34)
        self.assertAlmostEqual(result['log_loss'],-(math.log(.8)+math.log(.2))/2)

    def test_windows_utc_blocks_and_strata_do_not_hide_losses(self):
        self.insert(1,y=0,asset='EURUSD')
        self.insert(2,y=1,payout=80,asset='USDJPY_otc',created=self.now-7200)
        self.insert(3,y=0,created=self.now-90000,model='model2')
        result=evaluation.build_metrics(self.db,self.now)
        self.assertEqual(result['windows']['1h']['n'],1)
        self.assertEqual(result['windows']['6h']['n'],2)
        self.assertEqual(result['windows']['24h']['n'],2)
        self.assertEqual(result['windows']['7d']['n'],3)
        self.assertEqual(result['strata']['otc']['groups_total'],2)
        self.assertEqual(result['strata']['asset']['groups_total'],3)
        self.assertEqual(len(result['models']),2)
        self.assertTrue(result['strata_are_descriptive_not_model_selection'])

    def test_model_provenance_neither_scans_nor_uses_out_of_window_receipts(self):
        self.insert(1,created=self.now-604801,model='same')
        self.insert(2,created=self.now-604800,model='same')
        self.insert(3,created=self.now,model='same')
        statements=[]
        self.db.set_trace_callback(statements.append)
        result=evaluation.build_metrics(self.db,self.now)
        self.assertEqual(result['models'][0]['provenance']['receipt_id'],2)
        self.assertEqual(result['models'][0]['summary']['n'],2)
        lookups=[q.lower() for q in statements if 'receipt_hash,payload_json' in q.lower()]
        self.assertEqual(len(lookups),1)
        self.assertIn('where receipt_id=',lookups[0])

    def test_group_and_model_display_caps_preserve_full_totals(self):
        for i in range(105):self.insert(i+1,model='model'+str(i),asset='ASSET'+str(i))
        result=evaluation.build_metrics(self.db,self.now)
        self.assertEqual(result['windows']['7d']['n'],105)
        self.assertEqual(result['total_models_7d'],105)
        self.assertTrue(result['models_truncated'])
        self.assertEqual(len(result['models']),evaluation.MAX_MODELS)
        self.assertEqual(result['strata']['asset']['groups_total'],105)
        self.assertTrue(result['strata']['asset']['truncated'])
        self.assertEqual(len(result['strata']['asset']['groups']),evaluation.MAX_GROUPS)



    def test_compact_week_calculates_same_metrics_and_leaves_no_snapshot(self):
        for i in range(510):
            self.insert(i+1,created=self.now-[100,100,4600,55000,604800,604801,-1][i%7],
                        asset='PAIR'+str(i%40)+('_otc' if i%2 else ''),model='m'+str(i%49),
                        y=i%2,payout=72+i%21,tie=i%11==0,selected=i%3==0,probability=(i%21)/20)
        self.db.execute("INSERT INTO evaluation_records VALUES (888,'f','{}',0,'m','A','REJECTED','GAP','{}',0)")
        before=self.db.total_changes
        expected=evaluation.build_metrics(self.db,self.now)
        queries=[]
        self.db.set_trace_callback(queries.append)
        actual=evaluation.build_metrics(self.db,self.now,compact=True)
        def rounded(value):
            if isinstance(value,dict):return {k:rounded(v) for k,v in value.items()}
            if isinstance(value,list):return [rounded(x) for x in value]
            return round(value,10) if type(value) is float else value
        self.assertEqual(rounded(actual),rounded(expected))
        self.assertEqual(self.db.total_changes,before)
        self.assertEqual(sum('FROM main.outcomes' in q for q in queries),1)
        self.assertFalse(self.db.execute("SELECT 1 FROM sqlite_temp_master WHERE name='sd_week'").fetchall())

    def test_only_the_workers_temporary_cache_is_adjusted(self):
        size=self.db.execute('PRAGMA main.cache_size').fetchone()
        evaluation._configure_metrics_cache(self.db)
        self.assertEqual(self.db.execute('PRAGMA temp.cache_size').fetchone(),(-24576,))
        self.assertEqual(self.db.execute('PRAGMA main.cache_size').fetchone(),size)

    def test_coverage_index_avoids_payload_reads_without_changing_metrics(self):
        self.insert(1)
        self.db.execute("INSERT INTO evaluation_records VALUES (888,'f',?,0,'m','A','REJECTED','GAP','{}',0)",
                        ('x'*200000,))
        self.db.execute("INSERT INTO evaluation_records VALUES (889,'f',?,0,'m','A','PENDING','WAIT','{}',0)",
                        ('x'*200000,))
        expected=evaluation.build_metrics(self.db,self.now)
        evaluation._metrics_indexes(self.db,lambda:None)
        plan=self.db.execute("EXPLAIN QUERY PLAN SELECT reason,COUNT(*) FROM evaluation_records "
            "WHERE status<'RESOLVED' OR status>'RESOLVED' GROUP BY reason").fetchall()
        self.assertTrue(any('COVERING INDEX evaluation_reason_counts' in row[3] for row in plan),plan)
        self.assertEqual(evaluation.build_metrics(self.db,self.now),expected)

    def test_interrupted_coverage_index_is_atomic_and_retryable(self):
        for i in range(250):self.insert(i+1)
        self.db.commit()
        calls=[0]
        def cancel_sql():
            calls[0]+=1
            return int(calls[0]>4)
        self.db.set_progress_handler(cancel_sql,100)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                evaluation._metrics_indexes(self.db,lambda:None)
        finally:
            self.db.set_progress_handler(None,0)
        self.assertFalse(self.db.execute("SELECT 1 FROM sqlite_master WHERE name='evaluation_reason_counts'").fetchone())
        evaluation._metrics_indexes(self.db,lambda:None)
        self.assertEqual(evaluation.build_metrics(self.db,self.now)['coverage']['total'],250)

    def test_cancellation_releases_compact_snapshot(self):
        self.insert(1)
        def stop():
            if self.db.execute("SELECT 1 FROM sqlite_temp_master WHERE name='sd_week'").fetchone():
                raise TimeoutError
        with self.assertRaises(TimeoutError):
            evaluation.build_metrics(self.db,self.now,stop,compact=True)
        self.assertEqual(evaluation.build_metrics(self.db,self.now,compact=True)['windows']['7d']['n'],1)


class StopBudgetTests(unittest.TestCase):
    def test_sql_deadline_is_not_throttled(self):
        from unittest.mock import Mock,patch
        flag=Mock()
        flag.exists.return_value=False
        with patch.object(evaluation.time,'monotonic',return_value=15.) as clock:
            budget=evaluation._Budget(flag,.01)
            for _ in range(1000):
                self.assertFalse(budget.cancelled())
            self.assertEqual(flag.exists.call_count,1)
            clock.return_value=15.011
            self.assertTrue(budget.cancelled())
            self.assertEqual(budget.reason,'SHADOW_EVALUATION_BUDGET_EXCEEDED')

    def test_stop_request_rechecked_during_sql_and_latched(self):
        from unittest.mock import Mock,patch
        flag=Mock()
        flag.exists.return_value=False
        with patch.object(evaluation.time,'monotonic',return_value=12.) as clock:
            budget=evaluation._Budget(flag,15)
            self.assertFalse(budget.cancelled())
            flag.exists.return_value=True
            clock.return_value=12.051
            self.assertTrue(budget.cancelled())
            flag.exists.return_value=False
            with self.assertRaises(evaluation._Cancelled):budget.check()
            self.assertEqual(budget.reason,'SHADOW_EVALUATION_STOP_REQUESTED')

    def test_explicit_stop_check_before_write_is_immediate(self):
        from unittest.mock import Mock,patch
        flag=Mock()
        flag.exists.return_value=False
        with patch.object(evaluation.time,'monotonic',return_value=58.):
            budget=evaluation._Budget(flag,15)
            self.assertFalse(budget.cancelled())
            flag.exists.return_value=True
            with self.assertRaises(evaluation._Cancelled):budget.check()
            self.assertEqual(budget.reason,'SHADOW_EVALUATION_STOP_REQUESTED')


if __name__=='__main__':unittest.main()

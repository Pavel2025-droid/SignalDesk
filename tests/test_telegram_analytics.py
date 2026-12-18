"""Delivered message cohorts must not be confused with hypothetical predictions."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import telegram_analytics as ta
from signaldesk.signal_receipts import MODEL,RULE_VERSION,ensure_schema,source_key


class TelegramAnalyticsTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.folder=self.root/'analysis';self.folder.mkdir()
        self.path=self.folder/'analysis.sqlite3'
        self.source=sqlite3.connect(self.path);self.addCleanup(self.source.close)
        self.source.executescript('''
          CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset,model,model_version,created,due,entry_ts,entry,direction,status);
          CREATE TABLE quotes(asset,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
        ''')
        ledger_folder=self.root/'telegram';ledger_folder.mkdir();self.ledger_path=ledger_folder/'delivery.sqlite3'
        self.ledger=sqlite3.connect(self.ledger_path);self.addCleanup(self.ledger.close)
        self.ledger.execute('CREATE TABLE deliveries(batch PRIMARY KEY,source,ids,created,status,message_id,code)')
        self.ledger.execute('CREATE TABLE delivery_timings(batch PRIMARY KEY,request_at,acknowledged_at,http_seconds,status)')
        ensure_schema(self.ledger);self.key=source_key(self.path)

    def decision(self,created,asset='EURUSD',direction='call',payout=92):
        return dict(eligible=True,rule_version=RULE_VERSION,checked_at=created+1,
            quality=dict(eligible=True,features=dict(version='decision_quality_v1',source='stream_only',decision_as_of=created,freshness_as_of=created+1),scenario=dict(requested_direction=direction,expiry_ts=created+60,valid_until=created+5,direction_changed=False)),
            validation=dict(eligible=True,evaluated_at=created,model=MODEL,model_version=RULE_VERSION,asset=asset,payout=payout/100,n=100,wilson_lower=.8,break_even=1/(1+payout/100),lower_expected_return=(1+payout/100)*.8-1))

    def forecast(self,pid=1,created=1000.,asset='EURUSD',delta=1.,direction='call',status='SENT',receipt=True,ack_delay=2.,payout=92.,source=None,batch=None,settlement_received=None,timing=True):
        batch=batch or 'batch'+str(pid);message=pid+100
        with self.source:
            self.source.execute('INSERT INTO predictions VALUES (?,?,?,?,?,?,?,?,?,?)',(pid,asset,MODEL,RULE_VERSION,created,created+60,created-1,10.,direction,'CLOSED'))
            self.source.execute('INSERT OR IGNORE INTO quotes VALUES (?,?,?,?,?)',(asset,created-1,10.,'stream',created-1))
            self.source.execute('INSERT OR IGNORE INTO quotes VALUES (?,?,?,?,?)',(asset,created+60,10.+delta,'stream',created+60 if settlement_received is None else settlement_received))
        with self.ledger:
            self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',(batch,source or self.key,json.dumps([pid]),created+1,status,message))
            if timing:self.ledger.execute('INSERT INTO delivery_timings VALUES (?,?,?,?,?)',(batch,created+1,created+ack_delay,ack_delay-1,status))
            if receipt:
                self.ledger.execute('INSERT INTO forecast_receipts VALUES ('+','.join('?' for _ in range(14))+')',(source or self.key,pid,asset,direction,MODEL,RULE_VERSION,created,created+60,created-1,payout,batch,message,created+ack_delay,json.dumps(self.decision(created,asset,direction,payout))))
        return batch

    def cycle(self,now=1100.,**kwargs):
        return ta.run_cycle(self.folder,root=self.root,now=now,**kwargs)

    def metrics(self):
        return json.loads((self.folder/'telegram_analytics/metrics.json').read_text(encoding='utf-8-sig'))

    def test_sent_receipt_is_independently_settled_and_sources_unchanged(self):
        self.forecast();source_bytes=self.path.read_bytes();ledger_bytes=self.ledger_path.read_bytes()
        result=self.cycle();self.assertEqual(result['state'],'ready')
        row=self.metrics()['windows']['24h'];self.assertEqual((row['n'],row['wins'],row['losses']),(1,1,0));self.assertAlmostEqual(row['unit_ev'],.92)
        self.assertEqual(self.path.read_bytes(),source_bytes);self.assertEqual(self.ledger_path.read_bytes(),ledger_bytes)
        self.assertFalse(self.metrics()['account_profit'])
        self.assertTrue(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_empty_ready_bootstrap_is_not_profitable_and_not_permanent_block(self):
        result=self.cycle();self.assertEqual(result['state'],'ready')
        row=self.metrics()['windows']['24h'];self.assertEqual(row['n'],0);self.assertIsNone(row['unit_ev']);self.assertIsNone(row['win_rate']);self.assertIsNone(row['profit_factor'])
        self.assertTrue(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_unknown_attempt_is_not_a_delivered_forecast_and_pauses_its_scope(self):
        self.forecast(status='UNKNOWN',receipt=False)
        self.assertEqual(self.cycle()['state'],'ready')
        m=self.metrics();self.assertEqual(m['coverage']['total'],0);self.assertEqual(m['delivery_attempts']['UNKNOWN'],1)
        self.assertIsNone(m['windows']['7d']['unit_ev'])
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        self.assertTrue(ta.read_guard(self.folder,1101,'GBPUSD',RULE_VERSION)['eligible'])

    def test_sent_without_receipt_stays_in_coverage_as_rejected(self):
        self.forecast(receipt=False)
        result=self.cycle();self.assertEqual(result['state'],'ready')
        m=self.metrics();self.assertEqual(m['coverage']['total'],1);self.assertEqual(m['coverage']['status_counts'],{'REJECTED':1})
        self.assertEqual(m['coverage']['reason_counts']['RECEIPT_METADATA_MISSING'],1)
        self.assertIsNone(m['windows']['24h']['unit_ev']);self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_late_ack_without_receipt_is_visible_and_in_latency_not_winrate(self):
        self.forecast(receipt=False,ack_delay=8)
        self.cycle();m=self.metrics()
        self.assertEqual(m['coverage']['reason_counts'],{'LATE_ACKNOWLEDGMENT':1})
        self.assertEqual(m['windows']['24h']['latency']['max'],8);self.assertEqual(m['windows']['24h']['n'],0)

    def test_pending_expiry_is_not_loss_and_no_final_verdict_until_grace(self):
        self.forecast();self.cycle(now=1066)
        m=self.metrics();self.assertEqual(m['windows']['24h']['pending'],1);self.assertEqual(m['windows']['24h']['losses'],0)
        self.cycle(now=1067);self.assertEqual(self.metrics()['windows']['24h']['wins'],1)

    def test_bad_first_tick_is_not_replaced_by_later_profitable_tick(self):
        self.forecast(delta=-1,settlement_received=1068)
        with self.source:self.source.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',1061,12.,'stream',1061))
        self.cycle();m=self.metrics();self.assertEqual(m['windows']['24h']['n'],0)
        self.assertEqual(m['coverage']['reason_counts'],{'INVALID_FIRST_SETTLEMENT':1})

    def test_missing_settlement_remains_data_quality_not_loss(self):
        self.forecast()
        with self.source:self.source.execute('DELETE FROM quotes WHERE ts>=1060')
        self.cycle();m=self.metrics();self.assertEqual(m['coverage']['reason_counts'],{'SETTLEMENT_MISSING':1});self.assertEqual(m['windows']['24h']['losses'],0)

    def test_entry_received_after_formation_is_rejected(self):
        self.forecast()
        with self.source:self.source.execute('UPDATE quotes SET received=1001 WHERE ts=999')
        self.cycle();self.assertEqual(self.metrics()['coverage']['reason_counts'],{'ENTRY_NOT_KNOWN_AT_FORMATION':1})

    def test_unrelated_source_and_informational_message_are_not_forecasts(self):
        self.forecast(source='other-source')
        with self.ledger:self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',('urgent',self.key,'[]',1001,'SENT',777))
        self.cycle();m=self.metrics();self.assertEqual(m['coverage']['total'],0);self.assertEqual(m['delivery_attempts'],{'SENT':1})
        self.assertEqual(m['sent_without_prediction_24h'],1)
        self.cycle(now=90000.)
        self.assertEqual(self.metrics()['sent_without_prediction_24h'],0)

    def test_durable_observations_service_and_unclassified_messages_do_not_invent_forecasts(self):
        self.forecast(created=1000.)
        from signaldesk.delivery_limits import MultiPairLimiter
        limiter=MultiPairLimiter(self.ledger)
        self.assertTrue(limiter.reserve_urgent('urgent:real','EURUSD',900,1001.1))
        with self.ledger:
            self.ledger.execute('CREATE TABLE notice_dispatch(id PRIMARY KEY,status,claimed,sent_at,retry_at,message_id,code)')
            for batch,status in [('urgent:real','SENT'),('urgent:prefix_only','SENT'),('service-looking','SENT'),('urgent:unknown','UNKNOWN')]:
                self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',(batch,self.key,'[]',1001.,status,777))
            for key,at,status,message in [('notice',1002.,'SENT',99),('future',1200.,'SENT',100),('ambiguous',1002.,'UNKNOWN',None)]:
                self.ledger.execute('INSERT INTO notice_dispatch VALUES (?,?,?,?,?,?,NULL)',(key,status,at,at,None,message))
        self.cycle();metrics=self.metrics();categories=metrics['message_categories_24h']
        self.assertEqual((categories['acknowledged'],categories['forecast'],categories['emergency_observation'],categories['unknown']),(4,1,1,2))
        self.assertEqual(metrics['coverage']['total'],1)
        self.assertEqual(metrics['windows']['24h']['n'],1)
        self.assertEqual(metrics['service_dispatch_24h']['acknowledged'],1)
        self.assertIn('all_sources',metrics['service_dispatch_24h']['scope'])
        report=(self.folder/'telegram_analytics/report.md').read_text(encoding='utf-8')
        self.assertIn('наблюдения о скачке — 1',report)
        self.assertIn('неустановленный тип — 2',report)

    def test_category_migration_is_bounded_and_preserves_audited_outcomes(self):
        self.forecast();self.cycle();before=self.metrics()['windows']['24h']
        audit_path=self.folder/'telegram_analytics/audit.sqlite3'
        with closing(sqlite3.connect(audit_path)) as db,db:
            db.execute('DELETE FROM attempt_categories')
            for i in range(3):
                db.execute('INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?,?)',(10+i,'legacy'+str(i),1001.,'SENT',900+i,'[]','legacy',None,None,None))
        self.cycle(batch_size=1)
        with closing(sqlite3.connect(audit_path)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM attempt_categories').fetchone()[0],1)
        metrics=self.metrics()
        self.assertEqual(metrics['message_categories_24h']['unknown'],3)
        self.assertEqual(metrics['windows']['24h'],before)

    def test_batch_resume_and_repeat_are_exactly_once(self):
        for pid in range(1,4):self.forecast(pid,created=1000.+pid*120)
        self.assertEqual(self.cycle(now=1600,batch_size=1)['state'],'partial')
        self.assertEqual(self.cycle(now=1600,batch_size=1)['state'],'partial')
        self.assertEqual(self.cycle(now=1600,batch_size=1)['state'],'ready')
        self.cycle(now=1601,batch_size=1);m=self.metrics();self.assertEqual(m['coverage']['total'],3);self.assertEqual(m['windows']['7d']['n'],3)

    def test_sending_to_sent_transition_reloads_existing_rowid(self):
        self.forecast(status='SENDING',receipt=False);self.cycle(now=1004)
        with self.ledger:
            self.ledger.execute("UPDATE deliveries SET status='SENT' WHERE batch='batch1'")
            self.ledger.execute('INSERT INTO forecast_receipts VALUES ('+','.join('?' for _ in range(14))+')',(self.key,1,'EURUSD','call',MODEL,RULE_VERSION,1000.,1060.,999.,92.,'batch1',101,1002.,json.dumps(self.decision(1000))))
        self.cycle();self.assertEqual(self.metrics()['windows']['24h']['wins'],1)

    def test_duplicate_delivery_visible_without_double_counted_return(self):
        self.forecast()
        with self.ledger:
            self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',('duplicate',self.key,'[1]',1002,'SENT',500))
            self.ledger.execute('INSERT INTO delivery_timings VALUES (?,?,?,?,?)',('duplicate',1002.,1003.,1.,'SENT'))
        self.cycle();m=self.metrics();self.assertEqual(m['coverage']['total'],2);self.assertEqual(m['coverage']['duplicate_deliveries'],1)
        self.assertEqual(m['windows']['24h']['n'],1);self.assertAlmostEqual(m['windows']['24h']['unit_ev'],.92)
        self.assertEqual(m['windows']['24h']['latency']['n'],2)

    def test_fifty_percent_at_92_is_negative_and_latch_survives_more_wins(self):
        for pid in range(1,31):self.forecast(pid,created=1000.+pid*120,delta=1 if pid%2 else -1)
        self.cycle(now=5000);m=self.metrics();r=m['windows']['24h']
        self.assertEqual(r['wins'],15);self.assertEqual(r['losses'],15);self.assertAlmostEqual(r['unit_ev'],-.04)
        self.assertAlmostEqual(r['profit_factor'],.92);self.assertFalse(ta.read_guard(self.folder,5001,'EURUSD',RULE_VERSION)['eligible'])
        for pid in range(31,35):self.forecast(pid,created=1000.+pid*120)
        self.cycle(now=5300);self.assertFalse(ta.read_guard(self.folder,5301,'EURUSD',RULE_VERSION)['eligible'])
        reset=ta.reset_pause(self.folder,'EURUSD',RULE_VERSION,now=5302)
        self.assertTrue(reset['decision_gate_still_required'])
        self.assertFalse(ta.read_guard(self.folder,5303,'EURUSD',RULE_VERSION)['eligible'])
        self.cycle(now=5304);self.assertTrue(ta.read_guard(self.folder,5305,'EURUSD',RULE_VERSION)['eligible'])

    def test_simultaneous_expiries_are_grouped_without_artificial_intrabar_drawdown(self):
        self.forecast(1,asset='EURUSD',delta=1);self.forecast(2,asset='GBPUSD',delta=-1)
        self.cycle();row=self.metrics()['windows']['24h']
        self.assertAlmostEqual(row['max_drawdown'],.08);self.assertEqual(len(row['equity_curve']),1)
        self.assertAlmostEqual(row['equity_curve'][0]['cumulative_units'],-.08)

    def test_curve_cap_preserves_full_maximum_drawdown(self):
        values=[(float(i),-1. if i%2 else .92) for i in range(1000)]
        curve,drawdown=ta._curve(values)
        self.assertLessEqual(len(curve),300);self.assertGreater(drawdown,40)
        self.assertAlmostEqual(curve[-1]['cumulative_units'],-40.)

    def test_ties_have_zero_return_but_no_directional_winrate(self):
        self.forecast(delta=0);self.cycle();r=self.metrics()['windows']['24h']
        self.assertEqual(r['ties'],1);self.assertEqual(r['unit_ev'],0);self.assertIsNone(r['win_rate'])

    def test_stale_partial_source_or_model_mismatch_guard_fails_closed(self):
        self.cycle();self.assertFalse(ta.read_guard(self.folder,1200,'EURUSD',RULE_VERSION)['eligible'])
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD','other-version')['eligible'])
        p=self.folder/'telegram_analytics/status.json';d=json.loads(p.read_text());d['state']='partial';p.write_text(json.dumps(d))
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        d['state']='ready';d['source_key']='other';p.write_text(json.dumps(d))
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_stop_and_budget_never_publish_false_complete(self):
        self.forecast();out=self.folder/'telegram_analytics';out.mkdir();(out/ta.STOP).touch()
        result=self.cycle();self.assertEqual(result['state'],'partial');self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        (out/ta.STOP).unlink()
        with patch.object(ta._Budget,'check',side_effect=ta._Cancelled('TEST_BUDGET')):
            result=self.cycle()
        self.assertEqual(result['state'],'partial')

    def test_missing_ledger_does_not_create_it_or_allow_bootstrap(self):
        self.ledger.close();self.ledger_path.unlink()
        result=self.cycle();self.assertEqual(result['state'],'waiting');self.assertFalse(self.ledger_path.exists())
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_owned_outcome_cannot_be_updated_or_deleted(self):
        self.forecast();self.cycle()
        with closing(sqlite3.connect(self.folder/'telegram_analytics/audit.sqlite3')) as db:
            for sql in ('UPDATE outcomes SET unit_return=9','DELETE FROM outcomes'):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)


    def test_clock_rollback_keeps_highwater_and_blocks_old_future_metrics(self):
        self.forecast();self.cycle(now=1100)
        status=self.cycle(now=1090)
        self.assertEqual(status['state'],'unavailable')
        self.assertEqual(status['error_code'],'TELEGRAM_ANALYTICS_CLOCK_ROLLBACK')
        self.assertFalse(ta.read_guard(self.folder,1091,'EURUSD',RULE_VERSION)['eligible'])
        self.assertEqual(self.cycle(now=1101)['state'],'ready')

    def test_cross_generation_json_is_never_an_eligible_snapshot(self):
        self.cycle();p=self.folder/'telegram_analytics/metrics.json'
        d=json.loads(p.read_text());d['as_of']=1099;p.write_text(json.dumps(d))
        guard=ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)
        self.assertFalse(guard['eligible']);self.assertEqual(guard['reason_codes'],['DELIVERED_ANALYTICS_GENERATION_MISMATCH'])

    def test_sub_five_second_clock_rollback_never_grants_from_future_snapshot(self):
        self.cycle(now=1100)
        guard=ta.read_guard(self.folder,1099,'EURUSD',RULE_VERSION)
        self.assertFalse(guard['eligible']);self.assertEqual(guard['reason_codes'],['DELIVERED_ANALYTICS_STALE'])

    def test_rolling_counts_use_last_delivered_population_not_last_easy_results(self):
        for pid in range(1,26):self.forecast(pid,created=1000.+pid*120,delta=-1 if pid<=5 else 1)
        self.cycle(now=5000);m=self.metrics()
        self.assertEqual(m['windows']['20']['total'],20);self.assertEqual(m['windows']['20']['wins'],20)
        self.assertEqual(m['windows']['100']['total'],25);self.assertEqual(m['windows']['100']['losses'],5)

    def test_twenty_four_hour_window_does_not_relabel_weekly_history_as_today(self):
        now=10*86400.
        self.forecast(1,created=now-2*86400.)
        self.forecast(2,created=now-120,asset='GBPUSD',delta=-1)
        self.cycle(now=now);m=self.metrics()
        self.assertEqual(m['windows']['24h']['n'],1);self.assertEqual(m['windows']['24h']['losses'],1)
        self.assertEqual(m['windows']['7d']['n'],2)
        self.assertTrue(all(0<=g['utc_hour']<24 for g in m['pair_hours']))

    def test_foreign_backlog_advances_bounded_cursor_without_reading_foreign_ids(self):
        with self.ledger:
            for i in range(4):self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',('foreign'+str(i),'other','malformed',1001,'SENT',123))
        self.forecast()
        self.assertEqual(self.cycle(batch_size=2)['state'],'partial')
        self.assertEqual(self.cycle(batch_size=2)['state'],'partial')
        self.assertEqual(self.cycle(batch_size=2)['state'],'ready')
        self.assertEqual(self.metrics()['windows']['24h']['wins'],1)

    def test_receipt_mutation_after_pending_snapshot_is_not_silently_recomputed(self):
        self.forecast();self.cycle(now=1004)
        with self.ledger:self.ledger.execute('UPDATE forecast_receipts SET payout=99')
        self.assertEqual(self.cycle()['state'],'unavailable')
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_stricter_confirmed_ack_prevents_hiding_late_delivery(self):
        self.forecast()
        with self.ledger:self.ledger.execute('UPDATE delivery_timings SET acknowledged_at=1008,http_seconds=7')
        self.cycle();m=self.metrics()
        self.assertEqual(m['coverage']['reason_counts'],{'LATE_ACKNOWLEDGMENT':1})
        self.assertEqual(m['windows']['24h']['latency']['max'],8)

    def test_corrupted_guard_types_fail_closed_instead_of_truthy_approval(self):
        self.forecast();self.cycle();p=self.folder/'telegram_analytics/metrics.json'
        d=json.loads(p.read_text());d['guards'][0]['paused']='false';p.write_text(json.dumps(d))
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_mature_ingestion_backlog_does_not_permanently_latch_before_processing(self):
        for pid in range(1,4):self.forecast(pid,created=1000.+pid*120)
        with patch.object(ta,'_resolve',return_value=None):
            self.assertEqual(self.cycle(now=1600)['state'],'partial')
        self.assertEqual(self.cycle(now=1601)['state'],'ready')
        self.assertTrue(ta.read_guard(self.folder,1602,'EURUSD',RULE_VERSION)['eligible'])

    def test_duplicate_late_receipt_cannot_borrow_original_ack_latency(self):
        self.forecast(timing=False)
        with self.ledger:self.ledger.execute('INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)',('duplicate',self.key,'[1]',1002,'SENT',500))
        self.cycle();latency=self.metrics()['windows']['24h']['latency']
        self.assertEqual(latency['n'],1);self.assertEqual(latency['unknown'],1)



    def test_metrics_limit_does_not_publish_a_truncated_profitable_window(self):
        for pid in range(1,4):self.forecast(pid,created=1000.+pid*120)
        with patch.object(ta,'MAX_METRIC_ROWS',2):self.assertEqual(self.cycle(now=1600)['state'],'unavailable')
        self.assertFalse(ta.read_guard(self.folder,1601,'EURUSD',RULE_VERSION)['eligible'])
        self.assertEqual(self.cycle(now=1602)['state'],'ready')

    def test_replaced_same_path_source_is_rejected_before_next_worker_cycle(self):
        self.forecast();self.cycle();content=self.path.read_bytes();self.source.close()
        self.path.rename(self.folder/'old_source.sqlite3');self.path.write_bytes(content)
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        self.assertEqual(self.cycle(now=1102)['state'],'unavailable')

    def test_recent_signals_exposes_observed_message_identity_not_paper_rows(self):
        self.forecast();self.cycle();row=self.metrics()['recent_signals'][0]
        self.assertEqual(row['telegram_message_id'],101);self.assertEqual(row['prediction_id'],1)
        self.assertEqual(row['status'],'RESOLVED');self.assertEqual(row['outcome']['outcome'],'WIN')
        self.assertEqual(row['direction'],'call');self.assertAlmostEqual(row['ack_latency'],2)

    def test_ledger_snapshot_precedes_source_and_does_not_invent_missing_forecast(self):
        # A writer can commit a prediction+delivery between the two independent
        # database snapshots.  Pinning source first loses that source row while
        # seeing its newer delivery.  WAL permits this real interleaving.
        self.source.execute('PRAGMA journal_mode=WAL')
        self.ledger.execute('PRAGMA journal_mode=WAL')
        self.forecast()
        original=ta._bind;inserted=[]
        def bind(*args,**kwargs):
            key=original(*args,**kwargs)
            if not inserted:
                inserted.append(self.forecast(2,created=1120.,asset='GBPUSD'))
            return key
        with patch.object(ta,'_bind',side_effect=bind):
            first=self.cycle(now=1300)
        self.assertEqual(first['state'],'ready')
        self.assertEqual(self.metrics()['coverage']['total'],1)
        self.assertEqual(self.cycle(now=1301)['state'],'ready')
        metrics=self.metrics()
        self.assertEqual(metrics['coverage']['status_counts'],{'RESOLVED':2})
        self.assertEqual(metrics['windows']['24h']['wins'],2)
        self.assertTrue(ta.read_guard(self.folder,1302,'GBPUSD',RULE_VERSION)['eligible'])

    def test_changed_delivery_proof_is_rejected_without_erasing_observed_sent(self):
        self.forecast();self.cycle(now=1004)
        with self.ledger:self.ledger.execute("UPDATE deliveries SET status='UNKNOWN' WHERE batch='batch1'")
        self.cycle()
        metrics=self.metrics()
        self.assertEqual(metrics['coverage']['total'],1)
        self.assertEqual(metrics['coverage']['reason_counts'],{'DELIVERY_PROOF_CHANGED':1})
        self.assertEqual(metrics['windows']['24h']['n'],0)
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])

    def test_later_confirmed_ack_is_consistent_in_window_and_outcome_evidence(self):
        self.forecast()
        with self.ledger:self.ledger.execute('UPDATE delivery_timings SET acknowledged_at=1004,http_seconds=3')
        self.cycle();metrics=self.metrics()
        self.assertEqual(metrics['windows']['24h']['latency']['max'],4)
        self.assertEqual(metrics['recent_signals'][0]['ack_latency'],4)
        self.assertEqual(metrics['recent_signals'][0]['outcome']['ack_latency'],4)

    def test_corrupt_coverage_and_huge_numeric_metadata_fail_closed_without_crash(self):
        self.forecast();self.cycle()
        path=self.folder/'telegram_analytics/metrics.json';original=json.loads(path.read_text())
        for coverage in ([],None,dict(total=1,mature_pending=[]),dict(total=True,mature_pending=0)):
            malformed=dict(original,coverage=coverage);path.write_text(json.dumps(malformed))
            self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        malformed=dict(original,as_of=10**1000);path.write_text(json.dumps(malformed))
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        malformed=dict(original,guards=[]);path.write_text(json.dumps(malformed))
        self.assertFalse(ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)['eligible'])
        malformed=dict(original);malformed['guards']=[dict(original['guards'][0],n=30,unit_ev=-.1,max_drawdown=1,paused=False)]
        path.write_text(json.dumps(malformed))
        guard=ta.read_guard(self.folder,1101,'EURUSD',RULE_VERSION)
        self.assertFalse(guard['eligible']);self.assertEqual(guard['reason_codes'],['DELIVERED_ANALYTICS_GUARD_INCONSISTENT'])

    def test_own_database_hardlink_cannot_initialize_schema_in_source(self):
        self.forecast();before=self.path.read_bytes()
        out=self.folder/'telegram_analytics';out.mkdir()
        (out/'audit.sqlite3').hardlink_to(self.path)
        self.assertEqual(self.cycle()['state'],'unavailable')
        self.assertEqual(self.path.read_bytes(),before)
        self.assertIsNone(self.source.execute("SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone())

    def test_directory_link_cannot_overwrite_collectors_status_even_on_error(self):
        status=self.folder/'status.json';status.write_text('collector-owned')
        out=self.folder/'telegram_analytics'
        try:out.symlink_to(self.folder,target_is_directory=True)
        except OSError:self.skipTest('Directory symlinks are unavailable on this volume')
        self.assertEqual(self.cycle()['error_code'],'TELEGRAM_ANALYTICS_OUTPUT_LINK')
        self.assertEqual(status.read_text(),'collector-owned')

    def test_stuck_sending_rows_cannot_starve_later_transport_completion(self):
        for pid in range(1,4):self.forecast(pid,created=1000.+pid*120,status='SENDING',receipt=False)
        for tick in range(3):self.cycle(now=1600.+tick,batch_size=1)
        with self.ledger:
            self.ledger.execute("UPDATE deliveries SET status='SENT' WHERE batch='batch3'")
            self.ledger.execute('INSERT INTO forecast_receipts VALUES ('+','.join('?' for _ in range(14))+')',
                (self.key,3,'EURUSD','call',MODEL,RULE_VERSION,1360.,1420.,1359.,92.,'batch3',103,1362.,json.dumps(self.decision(1360))))
        # IDs 1 and 2 intentionally remain SENDING forever.  A bounded rotating
        # revisit finds row 3 without waiting for either earlier request.
        for tick in range(3):self.cycle(now=1603.+tick,batch_size=1)
        self.assertEqual(self.metrics()['coverage']['status_counts'],{'RESOLVED':1})
        self.assertEqual(self.metrics()['delivery_attempts'],{'SENDING':2,'SENT':1})


if __name__=='__main__':unittest.main()

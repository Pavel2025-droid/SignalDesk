"""Prospective registration, causal formation and common-cohort lab regressions."""
from contextlib import closing
import json
import itertools
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import strategy_lab as lab
from signaldesk.instance import InstanceLock


class StrategyLabTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        self.source = self.folder/'analysis.sqlite3'
        self.created = 6000.2
        with closing(sqlite3.connect(self.source)) as db, db:
            db.executescript('''
                CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
                CREATE TABLE market_assets(asset TEXT PRIMARY KEY,payout REAL,available INTEGER,time60 INTEGER,updated REAL,connection_epoch REAL);
                CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
            ''')
            db.execute('INSERT INTO market_assets VALUES (?,?,?,?,?,?)', ('EURUSD',92,1,1,5900,0))
            db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)', ('EURUSD',5900,92,1,1))
        self.seed()

    def seed(self, asset='EURUSD', flat=False):
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('DELETE FROM quotes WHERE asset=?', (asset,))
            for i, minute in enumerate(range(4740,6000,60)):
                for offset in (0,10,20,30,40,50,59):
                    price = 100.0 if flat else 100+i*.1+offset*.001
                    db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)', (asset,minute+offset,price,'stream',minute+offset))
            db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)', (asset,6000,100 if flat else 102.2,'stream',6000))

    def cycle(self, now=6000.1, created=6000.2, **kwargs):
        return lab.run_cycle(self.folder, now=now, clock=lambda:created, **kwargs)

    def state(self):
        db = sqlite3.connect(self.folder/'strategy_lab/lab.sqlite3')
        self.addCleanup(db.close)
        return db

    def add_exit(self, price=103, ts=6060.3, received=None):
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)', ('EURUSD',ts,price,'stream',ts if received is None else received))

    def settle(self):
        return self.cycle(now=6067.3,created=6067.3)

    def test_registered_before_receipt_and_source_is_read_only(self):
        before = self.source.read_bytes()
        status = self.cycle()
        self.assertEqual(status['state'],'ready')
        self.assertFalse(status['trading_enabled'])
        self.assertEqual(status['captured_this_cycle'],1)
        self.assertEqual(status['last_capture_window']['available_assets'],1)
        self.assertEqual(status['last_capture_window']['remaining_assets'],0)
        db=self.state()
        payload=json.loads(db.execute('SELECT payload_json FROM opportunities').fetchone()[0])
        self.assertLess(payload['registered_at'],payload['created'])
        self.assertEqual(set(payload['directions']),set(lab.ALL_RULES))
        self.assertEqual(db.execute('SELECT valid FROM receipt_commits').fetchone()[0],1)
        self.assertEqual(self.source.read_bytes(),before)
        self.assertEqual(db.execute('PRAGMA integrity_check').fetchone()[0],'ok')

    def test_managed_hardlinks_are_rejected_before_source_can_be_written(self):
        state=self.folder/'strategy_lab';state.mkdir()
        before=self.source.read_bytes()
        for name in ('lab.sqlite3','lab.sqlite3-wal','cycle.lock','status.json'):
            with self.subTest(name=name):
                target=state/name
                try:target.hardlink_to(self.source)
                except (OSError,NotImplementedError) as error:self.skipTest('Hardlinks unavailable: '+type(error).__name__)
                try:
                    with self.assertRaisesRegex(lab.LabError,'UNSAFE_STRATEGY_OUTPUT_ALIAS'):self.cycle()
                    self.assertEqual(self.source.read_bytes(),before)
                    self.assertEqual(sorted(p.name for p in state.iterdir()),[name])
                finally:target.unlink()

    def test_directory_alias_cannot_overwrite_collector_status(self):
        state=self.folder/'strategy_lab'
        sentinel=self.folder/'status.json';sentinel.write_text('collector-owned-status',encoding='utf-8')
        before=self.source.read_bytes()
        try:state.symlink_to(self.folder,target_is_directory=True)
        except (OSError,NotImplementedError):
            powershell=shutil.which('powershell.exe') if os.name=='nt' else None
            if powershell is None:self.skipTest('Directory aliases unavailable')
            quoted=lambda p:"'"+str(p).replace("'","''")+"'"
            result=subprocess.run([powershell,'-NoProfile','-NonInteractive','-Command',
                'New-Item -ItemType Junction -Path '+quoted(state)+' -Target '+quoted(self.folder)+' | Out-Null'],
                capture_output=True,timeout=15,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            if result.returncode or not state.exists():self.skipTest('Windows junctions unavailable')
        self.addCleanup(lambda:state.unlink() if state.is_symlink() else state.rmdir())
        with self.assertRaisesRegex(lab.LabError,'UNSAFE_STRATEGY_OUTPUT_ALIAS'):self.cycle()
        self.assertEqual(sentinel.read_text(encoding='utf-8'),'collector-owned-status')
        self.assertEqual(self.source.read_bytes(),before)

    def test_all_rules_share_one_opportunity_price_due_and_payout(self):
        self.cycle();self.add_exit();self.settle()
        db=self.state()
        rows=db.execute('SELECT strategy,created,due,payout,direction,outcome,unit_return FROM strategy_returns').fetchall()
        self.assertEqual(len(rows),7)
        self.assertEqual(len({r[1:4] for r in rows}),1)
        outcomes={r[0]:r[-2:] for r in rows}
        self.assertEqual(outcomes['sma3_10'],('WIN',.92))
        self.assertEqual(outcomes['rsi14'],('LOSS',-1))
        metrics=lab.build_metrics(db,6067.3)
        self.assertEqual(metrics['strategy_count'],5)
        self.assertEqual(len(metrics['strategies']),5)
        self.assertEqual(len(metrics['benchmarks']),2)
        self.assertEqual({r['n_opportunities'] for r in metrics['windows']['7d'].values()},{1})
        self.assertFalse(metrics['eligible_for_live'])
        curve=metrics['strategies']['sma3_10']['equity_curve']
        self.assertEqual(curve,[dict(due=self.created+60,cumulative_units=.92,drawdown_units=0)])

    def test_restart_never_recaptures_or_duplicates_result(self):
        self.cycle();self.cycle(now=6000.3,created=6000.4)
        self.add_exit();self.settle();self.settle()
        db=self.state()
        self.assertEqual(db.execute('SELECT COUNT(*) FROM opportunities').fetchone()[0],1)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM outcomes').fetchone()[0],1)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM strategy_returns').fetchone()[0],7)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],1)

    def test_current_unclosed_candle_cannot_change_indicators(self):
        with closing(sqlite3.connect(self.source)) as db:
            first=lab.formation(db,'EURUSD',self.created)
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',6000.1,1e9,'stream',6000.1))
        with closing(sqlite3.connect(self.source)) as db:
            second=lab.formation(db,'EURUSD',self.created)
        self.assertEqual(first['bars'],second['bars'])
        self.assertNotEqual(first['entry'],second['entry'])
        self.assertEqual(lab.strategy_directions(first['bars'],'s','EURUSD',100),
                         lab.strategy_directions(second['bars'],'s','EURUSD',100))

    def test_ticks_not_yet_received_do_not_enter_past_features(self):
        with closing(sqlite3.connect(self.source)) as db:first=lab.formation(db,'EURUSD',self.created)
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',5998,1e9,'stream',6001))
        with closing(sqlite3.connect(self.source)) as db:second=lab.formation(db,'EURUSD',self.created)
        self.assertEqual(first,second)

    def test_donchian_excludes_breakout_bar_from_its_prior_range(self):
        bars=[dict(open=1,high=2,low=.5,close=1) for _ in range(20)]
        bars.append(dict(open=1,high=10,low=.8,close=3))
        self.assertEqual(lab.strategy_directions(bars,'s','EURUSD',100)['donchian20'],'call')
        bars[-1]=dict(open=1,high=2,low=.1,close=.3)
        self.assertEqual(lab.strategy_directions(bars,'s','EURUSD',100)['donchian20'],'put')

    def test_history_only_minute_and_gaps_are_excluded(self):
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute("UPDATE quotes SET kind='history' WHERE ts>=4740 AND ts<4800")
        status=self.cycle()
        self.assertEqual(status['captured_this_cycle'],0)
        self.assertEqual(self.state().execute('SELECT reason FROM attempts').fetchone()[0], 'INCOMPLETE_CLOSED_FORMATION_BARS')

    def test_internal_stream_gap_is_not_a_complete_bar(self):
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute('DELETE FROM quotes WHERE ts IN (4770,4780)')
        self.cycle()
        self.assertEqual(self.state().execute('SELECT reason FROM attempts').fetchone()[0],'FORMATION_STREAM_GAP')

    def test_invalid_first_exit_is_not_replaced_by_later_favorable_tick(self):
        self.cycle();self.add_exit(None,6060.21);self.add_exit(103,6060.3)
        self.settle();db=self.state()
        self.assertEqual(db.execute('SELECT status,reason FROM evaluations').fetchone(),('REJECTED','INVALID_FIRST_SETTLEMENT'))
        self.assertEqual(db.execute('SELECT COUNT(*) FROM outcomes').fetchone()[0],0)

    def test_late_received_first_exit_is_not_replaced(self):
        self.cycle();self.add_exit(103,6060.21,6066);self.add_exit(104,6060.3)
        self.settle()
        self.assertEqual(self.state().execute('SELECT reason FROM evaluations').fetchone()[0],'INVALID_FIRST_SETTLEMENT')

    def test_not_due_is_pending_and_missing_exit_is_not_a_loss(self):
        self.cycle()
        self.cycle(now=6062,created=6062)
        self.assertEqual(self.state().execute('SELECT status FROM evaluations').fetchone()[0],'PENDING')
        self.settle();db=self.state()
        self.assertEqual(db.execute('SELECT status,reason FROM evaluations').fetchone(),('REJECTED','SETTLEMENT_MISSING'))
        self.assertEqual(db.execute('SELECT COUNT(*) FROM strategy_returns').fetchone()[0],0)

    def test_late_commit_seal_cannot_be_used_as_prospective_evidence(self):
        state=self.folder/'strategy_lab';state.mkdir()
        with closing(sqlite3.connect(state/'lab.sqlite3')) as own, own, closing(sqlite3.connect(self.source)) as source:
            lab._schema(own);identity,registered=lab._register(own,self.source,5999)
            clock=iter((6000.2,6006.2))
            lab.capture_one(source,own,'EURUSD',self.created,registered,identity,lambda:next(clock))
        self.add_exit();self.settle()
        self.assertEqual(self.state().execute('SELECT reason FROM evaluations').fetchone()[0],'RECEIPT_COMMIT_NOT_TIMELY')

    def test_unsealed_crash_receipt_is_not_counted(self):
        self.cycle();db=self.state()
        db.execute('DROP TRIGGER receipt_commits_no_delete')
        db.execute('DELETE FROM receipt_commits');db.commit()
        self.add_exit();self.settle()
        self.assertEqual(db.execute('SELECT status,reason FROM evaluations').fetchone(),('REJECTED','RECEIPT_COMMIT_NOT_TIMELY'))

    def test_rule_direction_tampering_is_rejected_even_with_rehashed_payload(self):
        self.cycle();db=self.state()
        p=json.loads(db.execute('SELECT payload_json FROM opportunities').fetchone()[0])
        p['directions']['sma3_10']='put'
        db.execute('DROP TRIGGER opportunities_no_update')
        db.execute('UPDATE opportunities SET payload_json=?,payload_sha256=?',(lab._json(p),lab._hash(p)));db.commit()
        self.add_exit();self.settle()
        self.assertEqual(db.execute('SELECT reason FROM evaluations').fetchone()[0],'STRATEGY_OR_FEATURE_TAMPERED')

    def test_source_features_changed_after_capture_are_rejected(self):
        self.cycle()
        with closing(sqlite3.connect(self.source)) as source, source:source.execute('UPDATE quotes SET price=200 WHERE ts=5999')
        self.add_exit();self.settle()
        self.assertEqual(self.state().execute('SELECT reason FROM evaluations').fetchone()[0],'SOURCE_FORMATION_CHANGED')

    def test_buffered_tick_inserted_after_capture_cannot_replace_the_sealed_entry(self):
        self.cycle()
        own=self.state()
        p=json.loads(own.execute('SELECT payload_json FROM opportunities').fetchone()[0])
        self.assertEqual(p['formation_snapshot_version'],'sqlite_rowid_highwater_v1')
        # A collector knows received before the lab forms its signal, but only
        # flushes that buffered frame to SQLite after the lab's read snapshot.
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',6000.1,104,'stream',6000.15))
            self.assertEqual(lab.formation(source,'EURUSD',p['created'])['entry'],104)
        self.add_exit(103);self.settle()
        self.assertEqual(own.execute('SELECT status FROM evaluations').fetchone()[0],'RESOLVED')
        self.assertEqual(own.execute("SELECT outcome FROM strategy_returns WHERE strategy='sma3_10'").fetchone()[0],'WIN')
        evidence=json.loads(own.execute('SELECT evidence_json FROM outcomes').fetchone()[0])
        self.assertEqual(evidence['entry'],p['entry'])
        self.assertEqual(evidence['entry'],102.2)

    def test_late_buffered_closed_bar_tick_does_not_change_known_formation(self):
        self.cycle()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',5998.5,1e9,'stream',5998.7))
        self.add_exit();self.settle()
        self.assertEqual(self.state().execute('SELECT status FROM evaluations').fetchone()[0],'RESOLVED')

    def test_watermark_does_not_hide_mutation_of_the_snapshot_anchor(self):
        self.cycle()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('UPDATE quotes SET price=999 WHERE ts=6000')
        self.add_exit();self.settle();own=self.state()
        self.assertEqual(own.execute('SELECT reason FROM evaluations').fetchone()[0],'SOURCE_QUOTE_SNAPSHOT_ANCHOR_CHANGED')
        self.assertEqual(own.execute('SELECT COUNT(*) FROM outcomes').fetchone()[0],0)

    def test_missing_snapshot_anchor_is_rejected(self):
        self.cycle()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('DELETE FROM quotes WHERE ts=6000')
        self.add_exit();self.settle()
        self.assertEqual(self.state().execute('SELECT reason FROM evaluations').fetchone()[0],'SOURCE_QUOTE_SNAPSHOT_ANCHOR_CHANGED')

    def test_existing_bar_mutation_has_immutable_diagnostics_and_is_not_relabelled(self):
        self.cycle()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('UPDATE quotes SET price=200 WHERE ts=5999')
        self.add_exit();self.settle();own=self.state()
        code,raw=own.execute('SELECT code,details_json FROM formation_diagnostics').fetchone()
        self.assertEqual(code,'CLOSED_BAR_EVIDENCE_CHANGED')
        self.assertEqual(json.loads(raw)['changed_bar_minutes'],[5940])
        with self.assertRaises(sqlite3.IntegrityError):
            own.execute("UPDATE formation_diagnostics SET code='ignored'")
        own.rollback()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('UPDATE quotes SET price=? WHERE ts=5999',(102.059,))
        self.settle()
        self.assertEqual(own.execute('SELECT status FROM evaluations').fetchone()[0],'REJECTED')
        self.assertEqual(own.execute('SELECT COUNT(*) FROM strategy_returns').fetchone()[0],0)
        metrics=lab.build_metrics(own,6070)
        self.assertEqual(metrics['formation_rejection_diagnostics'],{'CLOSED_BAR_EVIDENCE_CHANGED':1})

    def test_legacy_received_time_receipt_keeps_strict_replay_without_relabelling(self):
        self.cycle();own=self.state()
        p=json.loads(own.execute('SELECT payload_json FROM opportunities').fetchone()[0])
        p.pop('quote_snapshot');p.pop('formation_snapshot_version')
        own.execute('DROP TRIGGER opportunities_no_update')
        own.execute('UPDATE opportunities SET payload_json=?,payload_sha256=?',(lab._json(p),lab._hash(p)));own.commit()
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',6000.1,104,'stream',6000.15))
        self.add_exit();self.settle()
        self.assertEqual(own.execute('SELECT reason FROM evaluations').fetchone()[0],'SOURCE_FORMATION_CHANGED')
        self.assertEqual({r[0] for r in own.execute('SELECT code FROM formation_diagnostics')},
                         {'ENTRY_PRICE_CHANGED','ENTRY_TIMESTAMP_CHANGED','ENTRY_RECEIPT_TIME_CHANGED'})

    def test_source_file_replacement_halts_instead_of_joining_another_source(self):
        self.cycle()
        replacement=self.folder/'replacement.sqlite3'
        with closing(sqlite3.connect(self.source)) as source, closing(sqlite3.connect(replacement)) as dest:source.backup(dest)
        self.source.unlink();replacement.rename(self.source)
        status=self.cycle(now=6000.3,created=6000.4)
        self.assertEqual(status['state'],'unavailable')
        self.assertIn('STRATEGY_SOURCE_IDENTITY_CHANGED',status['reason_codes'])

    def test_no_retroactive_capture_after_first_five_seconds(self):
        status=self.cycle(now=6010,created=6010)
        self.assertEqual(status['capture_window'],'waiting_for_next_minute')
        self.assertEqual(self.state().execute('SELECT COUNT(*) FROM opportunities').fetchone()[0],0)

    def test_resource_limit_is_an_explicit_skip_not_a_success(self):
        with patch.object(lab,'MAX_QUOTES',5):status=self.cycle()
        self.assertEqual(status['captured_this_cycle'],0)
        self.assertEqual(self.state().execute('SELECT reason FROM attempts').fetchone()[0],'FORMATION_QUOTE_RESOURCE_LIMIT')

    def test_fair_rotation_and_remaining_assets_survive_time_cutoff(self):
        self.seed('GBPUSD')
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('INSERT INTO market_assets VALUES (?,?,?,?,?,?)',('GBPUSD',92,1,1,5900,0))
            source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('GBPUSD',5900,92,1,1))
        values=itertools.chain([6000.2,6000.2,6000.2,6000.2],itertools.repeat(6006))
        status=lab.run_cycle(self.folder,now=6000.1,clock=lambda:next(values))
        window=status['last_capture_window']
        self.assertEqual(window['available_assets'],2)
        self.assertEqual(window['attempted_assets'],1)
        self.assertEqual(window['remaining_assets'],1)
        self.assertEqual(window['reason'],'CAPTURE_WINDOW_CLOSED')
        self.assertEqual(lab._meta(self.state(),'rotation'),1)

    def test_durable_clock_rewind_after_settlement_cannot_capture_another_asset(self):
        self.cycle();self.add_exit();self.settle()
        self.seed('GBPUSD')
        with closing(sqlite3.connect(self.source)) as source, source:
            source.execute('INSERT INTO market_assets VALUES (?,?,?,?,?,?)',('GBPUSD',92,1,1,5900,0))
            source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('GBPUSD',5900,92,1,1))
            source.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('GBPUSD',6061,103,'stream',6061))
        status=self.cycle(now=6000.4,created=6000.4)
        self.assertEqual(status['state'],'unavailable')
        self.assertIn('STRATEGY_CLOCK_REWOUND',status['reason_codes'])
        db=self.state()
        self.assertGreaterEqual(lab._meta(db,'clock_highwater'),6067.3)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM opportunities WHERE asset='GBPUSD'").fetchone()[0],0)

    def test_advancing_realistic_clock_settles_without_false_highwater_rollback(self):
        self.cycle();self.add_exit()
        values=itertools.count(6067.31,.001)
        status=lab.run_cycle(self.folder,now=6067.3,clock=lambda:next(values))
        self.assertEqual(status['state'],'ready',status)
        self.assertEqual(status['settled_this_cycle'],{'RESOLVED':1})
        self.assertEqual(self.state().execute('SELECT COUNT(*) FROM strategy_returns').fetchone()[0],7)
        metrics=json.loads((self.folder/'strategy_lab/metrics.json').read_text(encoding='utf-8-sig'))
        self.assertGreater(metrics['as_of'],6067.3)
        self.assertLessEqual(metrics['as_of'],status['evaluated_at'])
        self.assertEqual(metrics['source_key'],lab.source_key(self.source))
        self.assertEqual(metrics['source_identity'],dict(path=str(self.source.resolve()),
            device=self.source.stat().st_dev,inode=self.source.stat().st_ino))
        self.assertEqual(metrics['source_identity'],status['source_identity'])

    def test_rollback_while_publishing_cannot_leave_ready_status(self):
        clock=[6000.2];write=lab._atomic_write
        def publish(path,content):
            write(path,content)
            if Path(path).name=='report.md':clock[0]=6000.15
        with patch.object(lab,'_atomic_write',publish):
            status=lab.run_cycle(self.folder,now=6000.1,clock=lambda:clock[0])
        self.assertEqual(status['state'],'unavailable')
        self.assertIn('STRATEGY_CLOCK_REWOUND',status['reason_codes'])
        self.assertEqual(lab._meta(self.state(),'clock_highwater'),6000.2)

    def test_first_start_cannot_capture_before_future_already_in_source(self):
        self.add_exit()
        status=self.cycle()
        self.assertEqual(status['captured_this_cycle'],0)
        self.assertEqual(self.state().execute('SELECT reason FROM attempts').fetchone()[0],'SOURCE_CLOCK_AHEAD_OF_FORMATION')

    def test_clock_rewind_during_receipt_cannot_commit_a_valid_seal(self):
        state=self.folder/'strategy_lab';state.mkdir()
        with closing(sqlite3.connect(state/'lab.sqlite3')) as own, own, closing(sqlite3.connect(self.source)) as source:
            lab._schema(own);identity,registered=lab._register(own,self.source,5999)
            clock=iter((6000.3,6000.25))
            with self.assertRaisesRegex(lab.LabError,'CLOCK_REWOUND'):
                lab.capture_one(source,own,'EURUSD',self.created,registered,identity,lambda:next(clock))
            self.assertEqual(lab._meta(own,'clock_highwater'),6000.3)
            self.assertEqual(own.execute('SELECT COUNT(*) FROM receipt_commits WHERE valid=1').fetchone()[0],0)
        self.add_exit();self.settle()
        self.assertEqual(self.state().execute('SELECT reason FROM evaluations').fetchone()[0],'RECEIPT_COMMIT_NOT_TIMELY')

    def test_cancelled_source_read_preserves_clock_highwater_and_capture_accounting(self):
        original=lab.Budget.check
        calls=0
        def cancelled(budget):
            nonlocal calls
            calls+=1
            if calls>=3:
                budget.reason='STRATEGY_LAB_BUDGET_EXCEEDED'
                raise lab.Cancelled(budget.reason)
            return original(budget)
        with patch.object(lab.Budget,'check',cancelled):status=self.cycle()
        self.assertEqual(status['state'],'partial')
        self.assertEqual(status['last_capture_window']['remaining_assets'],1)
        self.assertEqual(status['last_capture_window']['reason'],'STRATEGY_LAB_BUDGET_EXCEEDED')
        self.assertGreaterEqual(lab._meta(self.state(),'clock_highwater'),6000.2)
        next_status=self.cycle(now=6000.15,created=6000.15)
        self.assertIn('STRATEGY_CLOCK_REWOUND',next_status['reason_codes'])

    def test_empty_and_abstention_are_distinct_from_zero_profit_trades(self):
        self.seed(flat=True)
        self.cycle();self.add_exit(100);self.settle()
        metrics=lab.build_metrics(self.state(),6067.3)
        for name,row in metrics['strategies'].items():
            self.assertEqual(row['n_opportunities'],1,name)
            self.assertEqual(row['n_trades'],0,name)
            self.assertEqual(row['abstentions'],1,name)
            self.assertIsNone(row['unit_ev'],name)
            self.assertEqual(row['opportunity_unit_ev'],0,name)
        random=metrics['benchmarks']['random_direction']
        self.assertEqual(random['n_trades'],1)
        self.assertEqual(random['ties'],1)
        self.assertEqual(random['unit_ev'],0)

    def test_protocol_and_evidence_are_append_only(self):
        self.cycle();db=self.state()
        for table in ('registrations','opportunities','receipt_commits','attempts'):
            with self.subTest(table=table),self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+table)
            db.rollback()
        with self.assertRaises(lab.LabError):lab._register(db,self.source,5900)

    def test_immutable_outcome_and_common_return_rows(self):
        self.cycle();self.add_exit();self.settle();db=self.state()
        for table in ('outcomes','strategy_returns'):
            with self.subTest(table=table),self.assertRaises(sqlite3.DatabaseError):db.execute('DELETE FROM '+table)
            db.rollback()

    def test_cohort_mismatch_is_detected(self):
        self.cycle();self.add_exit();self.settle();db=self.state()
        db.execute('DROP TRIGGER strategy_returns_no_delete')
        db.execute("DELETE FROM strategy_returns WHERE strategy='rsi14'");db.commit()
        with self.assertRaisesRegex(lab.LabError,'COHORT.*MISMATCH'):lab.build_metrics(db,6067.3)

    def test_stop_and_cycle_lock_do_not_start_capture(self):
        state=self.folder/'strategy_lab';state.mkdir()
        (state/lab.STOP).touch()
        result=self.cycle()
        self.assertEqual(result['state'],'stopped')
        self.assertFalse((state/'lab.sqlite3').exists())
        (state/lab.STOP).unlink()
        lock=InstanceLock(state/'cycle.lock');self.assertTrue(lock.acquire())
        try:self.assertEqual(self.cycle()['state'],'busy')
        finally:lock.close()

    def test_invalid_numeric_configuration_is_rejected(self):
        for kwargs in (dict(now=float('nan')),dict(budget_seconds=0),dict(batch_size=True),dict(batch_size=513)):
            with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):
                lab.run_cycle(self.folder,**kwargs)


class StrategyMetricsTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.addCleanup(self.db.close);lab._schema(self.db)

    def insert(self,opportunity,due,returns):
        for name,value in returns.items():
            outcome='WIN' if value>0 else 'LOSS' if value<0 else 'TIE'
            self.db.execute('INSERT INTO strategy_returns VALUES (?,?,?,?,?,?,?,?,?)',
                (opportunity,name,'EURUSD',due-60,due,92,'call',outcome,value))
        self.db.commit()

    def test_92_percent_payout_at_half_wins_has_negative_expectation(self):
        for i,value in enumerate((.92,-1,.92,-1)):
            self.insert(i,6000+i,{name:value for name in lab.ALL_RULES})
        metrics=lab.build_metrics(self.db,6100)
        for row in metrics['strategies'].values():
            self.assertAlmostEqual(row['unit_ev'],-.04)
            self.assertAlmostEqual(row['profit_factor'],.92)

    def test_drawdown_uses_simultaneous_due_group_and_full_curve_before_sampling(self):
        self.insert(1,6000,{'sma3_10':.92});self.insert(2,6000,{'sma3_10':-1})
        summary=lab._summary(self.db,'sma3_10',0,7000,lambda:None)
        self.assertAlmostEqual(summary['max_drawdown_units_by_due'],.08)
        self.assertEqual(len(summary['equity_curve']),1)
        self.db.execute('DROP TRIGGER strategy_returns_no_delete');self.db.execute('DELETE FROM strategy_returns');self.db.commit()
        for i in range(1001):self.insert(i,6000+i,{'sma3_10':-1 if i==500 else .92})
        row=lab._summary(self.db,'sma3_10',0,8000,lambda:None)
        self.assertEqual(row['curve_full_points'],1001)
        self.assertLessEqual(len(row['equity_curve']),300)
        self.assertAlmostEqual(row['max_drawdown_units_by_due'],1)
        self.assertAlmostEqual(row['equity_curve'][-1]['cumulative_units'],919)

    def test_many_assets_in_one_minute_are_one_time_group_not_independent_trials(self):
        self.insert(1,6060,{name:.92 for name in lab.ALL_RULES})
        self.insert(2,6061,{name:-1 for name in lab.ALL_RULES})
        self.insert(3,6120,{name:.92 for name in lab.ALL_RULES})
        metrics=lab.build_metrics(self.db,6200)
        row=metrics['strategies']['sma3_10']
        self.assertEqual(row['n_opportunities'],3)
        self.assertEqual((row['formation_minutes'],row['formation_hours'],row['formation_days']),(2,1,1))
        self.assertFalse(metrics['independence_claim'])
        report=lab.render_report({'state':'ready'},metrics)
        self.assertIn('2 минутных групп',report)
        self.assertIn('не оценка числа независимых',report)

    def test_equal_counts_with_different_keys_or_bindings_are_not_same_cohort(self):
        for name in lab.ALL_RULES:
            self.insert(2 if name=='rsi14' else 1,6060,{name:.92})
        with self.assertRaisesRegex(lab.LabError,'COHORT_KEY_OR_BINDING_MISMATCH'):
            lab.build_metrics(self.db,6070)
        self.db.execute('DROP TRIGGER strategy_returns_no_delete');self.db.execute('DELETE FROM strategy_returns');self.db.commit()
        for name in lab.ALL_RULES:
            self.insert(1,6061 if name=='rsi14' else 6060,{name:.92})
        with self.assertRaisesRegex(lab.LabError,'COHORT_KEY_OR_BINDING_MISMATCH'):
            lab.build_metrics(self.db,6070)

    def test_oracle_and_random_controls_run_real_capture_seal_and_settlement_engine(self):
        # Rule definitions are untouched. A deterministic upward stream means
        # the frozen SMA is always right; future ticks are generated after seal.
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        path=Path(temporary.name)/'analysis.sqlite3'
        with closing(sqlite3.connect(path)) as writer, closing(sqlite3.connect(path)) as source:
            writer.executescript('''
                CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
                CREATE TABLE market_assets(asset TEXT PRIMARY KEY,payout REAL,available INTEGER,time60 INTEGER,updated REAL,connection_epoch REAL);
                CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
            ''')
            writer.execute('INSERT INTO market_assets VALUES (?,?,?,?,?,?)',('EURUSD',92,1,1,5900,0))
            writer.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('EURUSD',5900,92,1,1))
            price=lambda ts:100+(ts-4740)*.001
            for minute in range(4740,6000,60):
                writer.executemany('INSERT INTO quotes VALUES (?,?,?,?,?)',
                    [('EURUSD',minute+o,price(minute+o),'stream',minute+o) for o in (0,10,20,30,40,50,59)])
            writer.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',6000,price(6000),'stream',6000));writer.commit()
            lab._schema(self.db)
            fixed=lab._source_info(path);fixed['source_key']='synthetic_fixed_source_for_engine_controls'
            # Stable fixture identity only; no rule, direction or outcome is mocked.
            with patch.object(lab,'_source_info',return_value=fixed):identity,registered=lab._register(self.db,path,5999)
            ids=[];count=512
            for i in range(count):
                minute=6000+i*60;created=minute+.2
                receipt=lab.capture_one(source,self.db,'EURUSD',created,registered,identity,clock=lambda:created)
                self.assertIsNotNone(receipt)
                payload=json.loads(self.db.execute('SELECT payload_json FROM opportunities WHERE id=?',(receipt,)).fetchone()[0])
                self.assertEqual(payload['directions']['sma3_10'],'call')
                self.assertEqual(self.db.execute('SELECT valid FROM receipt_commits WHERE opportunity_id=?',(receipt,)).fetchone()[0],1)
                # Only now create the future bar and expiry tick.
                writer.executemany('INSERT INTO quotes VALUES (?,?,?,?,?)',
                    [('EURUSD',minute+o,price(minute+o),'stream',minute+o) for o in (10,20,30,40,50,59)])
                writer.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',minute+60,price(minute+60),'stream',minute+60))
                writer.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',minute+60.3,price(minute+60.3),'stream',minute+60.3));writer.commit()
                ids.append(receipt)
                if i>=2:self.assertEqual(lab.settle_one(source,self.db,ids[i-2],identity,registered,created),'RESOLVED')
            end=created+67.1
            for receipt in ids[-2:]:self.assertEqual(lab.settle_one(source,self.db,receipt,identity,registered,end),'RESOLVED')
            metrics=lab.build_metrics(self.db,end)
        sma=metrics['strategies']['sma3_10'];baseline=metrics['benchmarks']['random_direction']
        self.assertEqual(sma['n_trades'],count)
        self.assertEqual(sma['wins'],count)
        self.assertEqual(sma['losses'],0)
        self.assertTrue(.45<=baseline['wins']/count<=.55,baseline)
        self.assertEqual(baseline['wins']+baseline['losses'],count)
        self.assertEqual(sma['n_opportunities'],baseline['n_opportunities'])


if __name__=='__main__':unittest.main()

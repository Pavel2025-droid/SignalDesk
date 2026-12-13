"""Verified weekly cohorts and economic counterexamples; no external connections."""
import contextlib
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import weekly_report as wr, model_validation as mv
from test_sensitivity import SCHEMA, BASE, RISING, add_signal

DAY=86400
START=1800000000//DAY*DAY


def observations(days=28,per_day=100,win_fraction=1,win_payout=92,loss_payout=92):
    result=[]
    for day in range(days):
        for index in range(per_day):
            won=index<int(per_day*win_fraction)
            rate=win_payout if won else loss_payout
            result.append(dict(asset='EURUSD',created=START+day*DAY+100+index,
                verified_outcome='WIN' if won else 'LOSS',payout_percent=rate,
                unit_return=rate/100 if won else -1))
    return result


def total(**changes):
    return dict(dict(n=2500,unit_ev=.92,day_blocks=28,clears_adj=True,ev_lower_adj=.2),**changes)


def week(positive=True,complete=True,n=100):
    return dict(complete=complete,n=n,unit_ev=.92 if positive else -.1,positive=positive)


def make_db(path=':memory:'):
    db=sqlite3.connect(path)
    db.executescript(SCHEMA+'''
        CREATE TABLE model_protocols(model TEXT,version TEXT,registered_at REAL,parameters_hash TEXT,validation_start REAL,min_samples INTEGER);
        CREATE TABLE demo_orders(status TEXT,amount REAL,created REAL,profit REAL,closed REAL);''')
    db.execute('INSERT INTO model_protocols VALUES (?,?,?,?,?,?)',(mv.MODEL,mv.MODEL_VERSION,BASE-1000,mv.PARAMETERS_HASH,BASE-1000,100))
    db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('EURUSD',BASE-10000,92,1,1))
    return db


def signal(db,index=0):
    return add_signal(db,index,RISING,'call',extra=((3,1),(5,1),(10,1),(63,1.05),(65,1.05),(70,1.05)))


class EconomicsTests(unittest.TestCase):
    def test_variable_payout_negative_return_cannot_pass_positive_rate_gap(self):
        rows=observations(win_fraction=.65,win_payout=50,loss_payout=100)
        sample=wr.sample(rows,START,START+28*DAY,1)
        self.assertAlmostEqual(sample['unit_ev'],-.025)
        self.assertGreater(sample['win_rate'],sample['mean_required_win_rate'])
        self.assertFalse(sample['clears_adj'])
        self.assertEqual(wr.verdict(sample,wr.weeks(rows,START,START+28*DAY,1),START,START+28*DAY),'REJECT')

    def test_zero_return_and_missing_evidence_are_not_positive(self):
        sample=wr.sample(observations(win_fraction=.5,win_payout=100),START,START+28*DAY,1)
        self.assertEqual(wr.verdict(sample,[],START,START+28*DAY),'REJECT')
        self.assertEqual(wr.verdict(dict(with_known_payout=10000,clears_adj=True),[],START,START+28*DAY),'WITHHELD')
        self.assertEqual(wr.verdict(total(),[week()],START,START+28*DAY,reasons=['PAYOUT_UNKNOWN']),'WITHHELD')

    def test_cross_asset_replication_does_not_inflate_independent_days(self):
        rows=observations(per_day=1)
        many=[dict(row,asset='PAIR'+str(i)) for row in rows for i in range(20)]
        a,b=(wr.sample(items,START,START+28*DAY,1) for items in (rows,many))
        self.assertEqual(b['day_blocks'],28)
        self.assertAlmostEqual(a['ev_lower_adj'],b['ev_lower_adj'])

    def test_multiple_tests_and_concentrated_days_widen_bound(self):
        rows=observations()
        one=wr.sample(rows,START,START+28*DAY,1)
        self.assertLess(wr.sample(rows,START,START+28*DAY,20)['ev_lower_adj'],one['ev_lower_adj'])
        concentrated=wr.sample(rows+observations(days=1,per_day=3000),START,START+28*DAY,1)
        self.assertGreater(concentrated['day_weight_squares'],one['day_weight_squares'])
        self.assertLess(concentrated['ev_lower_adj'],one['ev_lower_adj'])

    def test_term_sample_blocks_and_positive_bound_are_required(self):
        for value,now in ((total(n=2499),START+28*DAY),(total(day_blocks=27),START+28*DAY),(total(),START+28*DAY-1)):
            self.assertEqual(wr.verdict(value,[week()],START,now),'COLLECTING')
        self.assertEqual(wr.verdict(total(ev_lower_adj=0),[week()],START,START+28*DAY),'INCONCLUSIVE')
        self.assertEqual(wr.verdict(total(),[],None,START+28*DAY),'NO_START')

    def test_empty_week_and_exact_two_thirds_rule(self):
        self.assertEqual(wr.verdict(total(),[week(n=0)],START,START+28*DAY),'WITHHELD')
        weeks=[week(),week(),week(False),week(False,False)]
        self.assertEqual(wr.verdict(total(),weeks,START,START+28*DAY),'NOT_REJECTED')
        self.assertEqual(wr.verdict(total(),weeks+[week(False)],START,START+28*DAY),'INCONCLUSIVE')

    def test_week_boundary_counts_once_and_asset_groups_are_separate(self):
        row=observations(per_day=1)[0]
        rows=[dict(row,created=START+7*DAY-1),dict(row,created=START+7*DAY,asset='GBPUSD',unit_return=-1,verified_outcome='LOSS')]
        self.assertEqual([r['n'] for r in wr.weeks(rows,START,START+15*DAY,1)],[1,1,0])
        groups={r['asset']:r for r in wr.assets(rows,START,START+15*DAY,1)}
        self.assertGreater(groups['EURUSD']['unit_ev'],0)
        self.assertLess(groups['GBPUSD']['unit_ev'],0)

    def test_invalid_bounded_returns_are_rejected(self):
        for value in (float('nan'),float('inf'),2,-2,True):
            with self.subTest(value=value),self.assertRaises(ValueError):
                wr.sample([dict(observations(per_day=1)[0],unit_return=value)],START,START+DAY,1)


class RegisteredCohortTests(unittest.TestCase):
    def setUp(self):
        self.db=make_db()
        self.addCleanup(self.db.close)

    def build(self,now=BASE+100,**settings):
        options=dict(offline_snapshot=True)
        options.update(settings)
        return wr.build(self.db,now,BASE-1000,**options)

    def test_default_call_does_not_scan_unacknowledged_live_database(self):
        with patch.object(wr,'replay_predictions',side_effect=AssertionError('must not scan')):
            report=wr.build(self.db,BASE+100,BASE-1000)
        self.assertEqual(report['verdict'],'WITHHELD')
        self.assertEqual(report['reasons'],['OFFLINE_SNAPSHOT_REQUIRED'])

    def test_real_causal_replay_registered_signal_stays_collecting(self):
        signal(self.db)
        report=self.build()
        self.assertEqual(report['verdict'],'COLLECTING',report['reasons'])
        self.assertEqual(report['total']['n'],1)
        self.assertTrue(report['coverage']['complete'])
        self.assertTrue(report['sensitivity']['baseline_integrity_ok'])
        self.assertFalse(report['real_trading_authorized'])

    def test_missing_hash_future_or_negative_registration_withholds(self):
        signal(self.db)
        for sql,expected in (("UPDATE model_protocols SET parameters_hash='wrong'",'PROTOCOL_PARAMETERS_MISMATCH'),
                             ('UPDATE model_protocols SET registered_at=-1,validation_start=-1','INVALID_OR_FUTURE_PROTOCOL'),
                             ('UPDATE model_protocols SET registered_at=1800002000,validation_start=1800002000','INVALID_OR_FUTURE_PROTOCOL'),
                             ('DELETE FROM model_protocols','PROTOCOL_NOT_REGISTERED')):
            self.db.execute('UPDATE model_protocols SET parameters_hash=?,registered_at=?,validation_start=?',
                (mv.PARAMETERS_HASH,BASE-1000,BASE-1000))
            self.db.execute(sql)
            result=self.build()
            self.assertEqual(result['verdict'],'WITHHELD')
            self.assertIn(expected,result['reasons'])

    def test_raw_closed_without_stream_evidence_or_model_version_is_withheld(self):
        signal(self.db)
        self.db.execute('DELETE FROM quotes')
        result=self.build()
        self.assertEqual(result['verdict'],'WITHHELD')
        self.assertFalse(result['coverage']['complete'])
        self.assertEqual(result['total']['n'],0)

    def test_unregistered_version_is_not_part_of_registered_cohort(self):
        signal(self.db)
        self.db.execute('UPDATE predictions SET model_version=NULL')
        result=self.build()
        self.assertEqual(result['verdict'],'WITHHELD')
        self.assertEqual(result['total']['n'],0)

    def test_unknown_or_unavailable_payout_prevents_positive_inference(self):
        signal(self.db)
        for field,value in (('payout',0),('available',0)):
            self.db.execute('UPDATE asset_payout_events SET payout=92,available=1')
            self.db.execute('UPDATE asset_payout_events SET '+field+'=?',(value,))
            result=self.build()
            self.assertEqual(result['verdict'],'WITHHELD')
            self.assertFalse(result['coverage']['complete'])

    def test_truncation_does_not_validate_selected_latest_winner(self):
        signal(self.db)
        signal(self.db,1)
        result=self.build(BASE+1900,max_predictions=1)
        self.assertEqual(result['verdict'],'WITHHELD')
        self.assertIn('PREDICTION_LIMIT_TRUNCATED',result['reasons'])

    def test_later_start_does_not_remove_registered_losses(self):
        signal(self.db)
        result=wr.build(self.db,BASE+100,BASE,offline_snapshot=True)
        self.assertEqual(result['verdict'],'WITHHELD')
        self.assertIn('REQUESTED_START_TRUNCATES_REGISTERED_COHORT',result['reasons'])
        self.assertEqual(result['start'],BASE-1000)

    def test_missing_or_different_sensitivity_support_is_not_ignored(self):
        signal(self.db)
        for fake in (dict(state='unavailable'),dict(state='ready',evaluated_at=BASE+100)):
            with patch.object(wr,'_sensitivity',return_value=fake):result=self.build()
            self.assertEqual(result['verdict'],'WITHHELD')
            self.assertTrue(any(r.startswith('SENSITIVITY_') for r in result['reasons']))

    def test_sql_budget_and_invalid_parameters_fail_closed(self):
        signal(self.db)
        for _ in range(1000):
            self.db.execute('INSERT INTO predictions(asset,model,created,due,status,outcome,model_version) VALUES (?,?,?,?,?,?,?)',
                ('EURUSD',mv.MODEL,BASE,BASE+60,'CLOSED','WIN',mv.MODEL_VERSION))
        result=self.build(max_vm_steps=1)
        self.assertEqual(result['verdict'],'WITHHELD')
        self.assertIn('SOURCE_READ_UNAVAILABLE_OR_BUDGET_EXCEEDED',result['reasons'])
        for settings in (dict(tests=0),dict(tests=True),dict(window_days=0),dict(offline_snapshot='yes'),dict(max_predictions=0),dict(query_seconds=float('nan')),dict(utc_offset=20)):
            with self.subTest(settings=settings),self.assertRaises(ValueError):self.build(**settings)

    def test_future_receipt_is_not_an_observed_outcome(self):
        signal(self.db)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(BASE+101,BASE+61))
        self.assertEqual(self.build()['verdict'],'WITHHELD')

    def test_causally_verified_tie_is_zero_return(self):
        signal(self.db)
        self.db.execute('UPDATE quotes SET price=1 WHERE ts>=?',(BASE+60,))
        self.db.execute("UPDATE predictions SET exit=1,outcome='TIE'")
        result=self.build()
        self.assertEqual((result['total']['n'],result['total']['ties'],result['total']['unit_ev']),(1,1,0))
        self.assertNotEqual(result['verdict'],'NOT_REJECTED')

    def test_long_verified_positive_cohort_can_pass_without_trade_permission(self):
        for index in range(2500):signal(self.db,index)
        result=self.build(BASE+2499*1800+100,query_seconds=30,max_vm_steps=50000000)
        self.assertEqual(result['verdict'],'NOT_REJECTED',result['reasons'])
        self.assertEqual(result['total']['n'],2500)
        self.assertGreater(result['total']['ev_lower_adj'],0)
        self.assertFalse(result['real_trading_authorized'])


class CliAndSnapshotTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder=Path(temp.name)
        db=make_db(self.folder/'analysis.sqlite3')
        signal(db)
        db.commit()
        db.close()

    def run_main(self,*args):
        out,err=io.StringIO(),io.StringIO()
        with contextlib.redirect_stdout(out),contextlib.redirect_stderr(err):code=wr.main([str(a) for a in args])
        return code,out.getvalue(),err.getvalue()

    def test_json_markdown_and_snapshot_file_agree(self):
        args=('--database',self.folder/'analysis.sqlite3','--offline-snapshot','--start-date','2020-01-01','--now',BASE+100)
        code,out,_=self.run_main(*args,'--json')
        data=json.loads(out)
        self.assertEqual((code,data['verdict'],data['executed_trade_profit']),(0,'COLLECTING',False))
        code,text,_=self.run_main(*args,'--out','weekly.md')
        self.assertEqual(code,0)
        self.assertEqual((self.folder/'weekly.md').read_text(encoding='utf-8'),text)
        for phrase in ('Недельный отчёт','Сбор продолжается','Накопленная выборка','Чувствительность','Бюджет потерь','Не проверялось автоматически'):
            self.assertIn(phrase,text)

    def test_readonly_and_unacknowledged_snapshot(self):
        path=self.folder/'analysis.sqlite3'
        before=path.read_bytes()
        code,out,_=self.run_main('--folder',self.folder,'--start-date','2020-01-01','--now',BASE+100,'--json')
        self.assertEqual((code,json.loads(out)['verdict']),(0,'WITHHELD'))
        self.run_main('--folder',self.folder,'--offline-snapshot','--start-date','2020-01-01','--now',BASE+100)
        self.assertEqual(path.read_bytes(),before)

    def test_bad_output_path_and_invalid_cli_cannot_overwrite_database(self):
        for bad in ('report.md','../x.md','sub/x.md','analysis.sqlite3','weekly.json'):
            code,_,err=self.run_main('--folder',self.folder,'--out',bad)
            self.assertEqual(code,2)
            self.assertIn('--out',err)
        for extra in (('--start-date','yesterday'),('--tests',0),('--window-days',-1)):
            code,out,_=self.run_main('--folder',self.folder,*extra)
            self.assertEqual(code,2)
            self.assertEqual(json.loads(out)['error_code'],'WEEKLY_REPORT_UNAVAILABLE')

    def test_database_with_markdown_extension_cannot_be_replaced_by_output(self):
        path=self.folder/'snapshot.md'
        (self.folder/'analysis.sqlite3').rename(path)
        before=path.read_bytes()
        code,_,err=self.run_main('--database',path,'--out',path.name)
        self.assertEqual(code,2)
        self.assertIn('--out',err)
        self.assertEqual(path.read_bytes(),before)

    def test_database_hardlink_cannot_be_used_as_output(self):
        path=self.folder/'analysis.sqlite3'
        alias=self.folder/'alias.md'
        alias.hardlink_to(path)
        before=path.read_bytes()
        code,_,err=self.run_main('--database',path,'--out',alias.name)
        self.assertEqual(code,2)
        self.assertIn('--out',err)
        self.assertTrue(alias.samefile(path))
        self.assertEqual(path.read_bytes(),before)

    def test_local_midnight_and_missing_database(self):
        self.assertEqual(wr.parse_start('2026-01-01',3),wr.parse_start('2026-01-01',0)-10800)
        with self.assertRaises(ValueError):wr.parse_start('yesterday',0)
        code,_,err=self.run_main('--database',self.folder/'missing.sqlite3')
        self.assertEqual(code,2)
        self.assertIn('not found',err)


if __name__=='__main__':unittest.main()

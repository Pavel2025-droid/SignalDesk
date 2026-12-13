"""Order-only snapshots from temporary ledgers; no broker, quotes or GUI."""
import csv
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import trade_report as trades


class TradeReportTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)

    def source(self,name,rows,*,staking=None):
        folder=self.root/name;folder.mkdir()
        path=folder/'analysis.sqlite3'
        db=sqlite3.connect(path)
        try:
            db.executescript('''CREATE TABLE demo_orders(request_id INTEGER,broker_id TEXT,asset TEXT,
                direction TEXT,amount REAL,created REAL,horizon INTEGER,status TEXT,entry REAL,exit REAL,
                profit REAL,closed REAL,payout REAL);
                CREATE TABLE quotes(private_data TEXT);INSERT INTO quotes VALUES ('NEVER_READ_QUOTES');
                CREATE TABLE settings(private_data TEXT);INSERT INTO settings VALUES ('NEVER_READ_SETTINGS');''')
            columns=('request_id','broker_id','asset','direction','amount','created','horizon','status','entry','exit','profit','closed','payout')
            for overrides in rows:
                row=dict(request_id=1,broker_id='deal-1',asset='EURUSD',direction='call',amount=1,created=100,
                         horizon=60,status='CLOSED',entry=1,exit=1.1,profit=.92,closed=200,payout=92)
                row.update(overrides)
                db.execute('INSERT INTO demo_orders VALUES ('+','.join('?' for _ in columns)+')',[row[key] for key in columns])
            if staking is not None:
                db.execute('CREATE TABLE staking_orders(request_id INTEGER,run_id INTEGER,step INTEGER)')
                db.executemany('INSERT INTO staking_orders VALUES (?,?,?)',staking)
                db.execute('CREATE TABLE staking_state(run_id INTEGER,base_stake INTEGER)')
                db.execute('INSERT INTO staking_state VALUES (1,10)')
            db.commit()
        finally:db.close()
        return path

    def test_reads_only_order_metadata_without_migrating_or_reading_quotes_settings_or_current_profile(self):
        path=self.source('source',[{}],staking=[(1,1,0),(999,1,2)])
        original=path.read_bytes();mtime=path.stat().st_mtime_ns
        connect=sqlite3.connect;reads=[]
        def guarded(*args,**kwargs):
            db=connect(*args,**kwargs)
            def authorize(action,table,column,database,origin):
                if action==sqlite3.SQLITE_READ:
                    reads.append(table)
                    if table in ('quotes','settings','staking_state'):return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            db.set_authorizer(authorize);return db
        with patch('signaldesk.trade_report.sqlite3.connect',side_effect=guarded):
            report=trades.build_trade_report([path],as_of=1000)
        self.assertEqual(path.read_bytes(),original);self.assertEqual(path.stat().st_mtime_ns,mtime)
        self.assertNotIn('quotes',reads);self.assertNotIn('settings',reads);self.assertNotIn('staking_state',reads)
        self.assertEqual(report['orders'][0]['profile'],'PROGRESSIVE_REGISTERED')
        self.assertEqual(report['sources'][0]['staking_orphan_rows'],1)
        self.assertEqual(report['summary']['cash']['net_virtual'],.92)

    def test_closed_copy_precedes_open_and_exact_fallback_bridges_missing_broker_id(self):
        first=self.source('a',[dict(status='OPEN',profit=None,closed=None,broker_id=None)])
        second=self.source('b',[{}])
        report=trades.build_trade_report([first,second],as_of=1000)
        self.assertEqual(report['accounting']['included_occurrences'],2)
        self.assertEqual(report['accounting']['unique_orders'],1)
        self.assertEqual(report['accounting']['duplicate_occurrences'],1)
        self.assertEqual(report['orders'][0]['status'],'CLOSED')
        self.assertEqual(report['summary']['cash']['net_virtual'],.92)

    def test_profit_or_core_attribute_conflicts_are_excluded_from_all_closed_cash(self):
        for field,value in (('profit',1.23),('asset','GBPUSD'),('amount',3),('direction','put')):
            with self.subTest(field=field):
                a=self.source('a_'+field,[{}]);b=self.source('b_'+field,[{field:value}])
                report=trades.build_trade_report([a,b],as_of=1000)
                self.assertEqual(report['orders'][0]['status'],'CLOSED_CONFLICT')
                self.assertIsNone(report['orders'][0]['profit'])
                self.assertEqual(report['summary']['closed_finite_profit'],0)
                self.assertEqual(report['summary']['cash']['net_virtual'],0)
                self.assertEqual(report['accounting']['conflict_keys'],1)

    def test_all_statuses_and_ties_are_preserved_and_win_rate_excludes_ties(self):
        rows=[{},dict(request_id=2,broker_id='b',created=101,profit=-1,exit=.9),
              dict(request_id=3,broker_id='c',created=102,profit=0,exit=1),
              dict(request_id=4,broker_id=None,created=103,status='UNKNOWN',profit=None,closed=None),
              dict(request_id=5,broker_id='e',created=104,status='REJECTED',profit=None,closed=None)]
        report=trades.build_trade_report([self.source('states',rows)],as_of=1000);summary=report['summary']
        self.assertEqual((summary['wins'],summary['losses'],summary['ties'],summary['directional_n']),(1,1,1,2))
        self.assertEqual(summary['win_rate'],.5)
        self.assertEqual(summary['status_counts'],{'CLOSED':3,'REJECTED':1,'UNKNOWN':1})
        self.assertAlmostEqual(summary['cash']['net_virtual'],-.08)
        self.assertLess(summary['wilson95_descriptive']['lower'],.5)
        self.assertGreater(summary['wilson95_descriptive']['upper'],.5)
        self.assertEqual(summary['closed_finite_profit'],3)
        self.assertEqual(summary['date_range']['first_created_ts'],100)
        self.assertEqual(summary['date_range']['latest_created_ts'],104)
        self.assertEqual(summary['date_range']['latest_closed_ts'],200)
        self.assertEqual(summary['latest_closed_at_utc'],'1970-01-01T00:03:20+00:00')
        self.assertEqual(summary['latest_closed_at_msk'],'1970-01-01T03:03:20+03:00')
        rendered=trades.render_trade_report(report)
        self.assertIn('а не прибыль за день формирования отчёта',rendered)
        self.assertIn('Последнее сохранённое закрытие МСК: 1970-01-01T03:03:20+03:00',rendered)
        self.assertIn('PF по записанному profit',rendered)
        self.assertIn('PF единичной ставки',rendered)
        self.assertIn('| Среднее R |',rendered)

    def test_future_creation_and_future_closing_do_not_leak_into_cutoff_cash(self):
        path=self.source('future',[dict(created=1001),dict(request_id=2,broker_id='b',created=100,closed=1001)])
        report=trades.build_trade_report([path],as_of=1000)
        self.assertEqual(report['accounting']['future_rows_excluded'],1)
        self.assertEqual(report['summary']['closed_finite_profit'],0)
        self.assertEqual(report['orders'][0]['status'],'CLOSED_AFTER_ASOF')
        self.assertIsNone(report['orders'][0]['profit'])
        self.assertEqual(report['occurrences'][0]['raw']['profit'],.92)

    def test_cash_uses_recorded_profit_with_unknown_stake_and_payout_discrepancy_is_only_a_flag(self):
        path=self.source('quality',[dict(profit=.89,payout=81),
            dict(request_id=2,broker_id='b',amount=None,profit=2,created=101)])
        report=trades.build_trade_report([path],as_of=1000)
        self.assertAlmostEqual(report['summary']['cash']['net_virtual'],2.89)
        self.assertEqual(report['summary']['missing_stake_for_R'],1)
        self.assertEqual(report['summary']['stake_normalized']['closed_usable'],1)
        self.assertEqual(report['summary']['ledger_quality_flag_counts']['recorded_win_profit_disagrees_with_recorded_payout'],1)
        self.assertEqual(report['orders'][0]['profit'],.89)

    def test_financial_report_separates_unknown_risk_and_unrecorded_model_from_realized_cash(self):
        path=self.source('financial',[{},dict(request_id=2,broker_id='b',created=101,
            status='UNKNOWN',amount=10,profit=None,closed=None)])
        report=trades.build_trade_report([path],as_of=1000)
        finance=report['summary']['financial_assessment']
        self.assertAlmostEqual(report['summary']['cash']['net_virtual'],.92)
        self.assertAlmostEqual(finance['unresolved']['closed_cash_after_full_stake_loss_scenario'],-9.08)
        self.assertIsNone(finance['account_currency'])
        self.assertEqual(report['by_rule_version']['UNKNOWN']['unique_orders'],2)
        self.assertEqual(report['by_runtime_run_id']['UNKNOWN']['unique_orders'],2)
        self.assertEqual(report['by_payout']['92.0']['unique_orders'],2)
        rendered=trades.render_trade_report(report)
        self.assertIn('Это не записанный убыток',rendered)
        self.assertIn('не предполагается',rendered)

    def test_overflowed_unit_return_does_not_destroy_other_cash_or_report(self):
        path=self.source('overflow',[dict(amount=1e-308,profit=1e308)])
        report=trades.build_trade_report([path],as_of=1000)
        self.assertEqual(report['summary']['cash']['net_virtual'],1e308)
        self.assertEqual(report['summary']['financial_assessment']['unit_returns']['excluded'],1)
        self.assertEqual(report['summary']['stake_normalized']['closed_usable'],0)
        json.dumps(trades.safe(report),allow_nan=False)

    def test_source_error_unsupported_schema_and_missing_status_are_reported(self):
        unsupported=self.root/'signaldesk.sqlite3'
        db=sqlite3.connect(unsupported);db.execute('CREATE TABLE paper_trades(x)');db.close()
        valid=self.source('missing_status',[dict(status=None)])
        missing=self.root/'missing.sqlite3'
        report=trades.build_trade_report([unsupported,missing,valid],as_of=1000)
        self.assertEqual(report['accounting']['source_errors'],1)
        self.assertEqual(report['accounting']['unsupported_sources'],1)
        self.assertEqual(report['accounting']['missing_status_occurrences'],1)
        self.assertEqual(report['summary']['status_counts'],{'MISSING_STATUS':1})
        self.assertFalse(missing.exists())

    def test_shared_outputs_are_portable_and_keep_immutable_origin_snapshots(self):
        report=trades.build_trade_report([self.source('one',[{}])],as_of=1000)
        output=self.root/'reports';files=trades.write_trade_report(report,output)
        for filename in ('trade_statistics.json','trade_statistics.md','trade_statistics.csv','trade_statistics.sqlite3','orders.json'):
            self.assertTrue((output/filename).is_file())
        saved=json.loads((output/'trade_statistics.json').read_text(encoding='utf-8'))
        for relative in saved['artifacts'].values():
            self.assertFalse(Path(relative).is_absolute());self.assertTrue((output/relative).exists())
        snapshot=Path(files['snapshot_folder'])
        self.assertEqual({path.name for path in snapshot.iterdir()},{'origin_occurrences.json','snapshot_report.json'})
        original=(snapshot/'origin_occurrences.json').read_bytes()
        with self.assertRaises(FileExistsError):trades.write_trade_report(report,output)
        later=trades.build_trade_report([self.root/'one'/'analysis.sqlite3'],as_of=1001)
        trades.write_trade_report(later,output)
        self.assertEqual((snapshot/'origin_occurrences.json').read_bytes(),original)
        db=sqlite3.connect((output/'trade_statistics.sqlite3').as_uri()+'?mode=ro',uri=True)
        try:self.assertEqual(db.execute('SELECT COUNT(*) FROM orders').fetchone()[0],1)
        finally:db.close()
        with (output/'trade_statistics.csv').open(encoding='utf-8-sig',newline='') as stream:
            self.assertEqual(len(list(csv.DictReader(stream))),1)

    def test_discovery_ignores_quotes_backups_and_explicit_sources_override_default_root(self):
        path=self.source('found',[{}]);(self.root/'unrelated.sqlite3').touch()
        main=self.root/'signaldesk.sqlite3';main.touch()
        found=trades.discover_sources(self.root)
        self.assertEqual(set(found),{path.resolve(),main.resolve()})
        self.assertEqual(trades.discover_sources(self.root,explicit_sources=[path]),[path.resolve()])


if __name__=='__main__':unittest.main()

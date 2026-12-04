import hashlib
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
import zipfile

from signaldesk import project_audit as audit
from tests.test_model_validation import SCHEMA,add_prediction


class ProjectAuditTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.path=self.root/'live'/'analysis.sqlite3'
        self.path.parent.mkdir();self.db=sqlite3.connect(self.path)
        self.db.executescript(SCHEMA+'''
          CREATE TABLE demo_orders(request_id INTEGER,asset TEXT,direction TEXT,amount REAL,created REAL,
          horizon INTEGER,status TEXT,broker_id TEXT,profit REAL,closed REAL,payout REAL);
          CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
        ''')
        self.base=1800000000
        add_prediction(self.db,0)
        add_prediction(self.db,1,outcome='LOSS')
        self.db.execute('INSERT INTO demo_orders VALUES (1,\'EURUSD\',\'call\',1,?,60,\'CLOSED\',\'broker1\',0.92,?,92)',(self.base,self.base+61))
        self.db.execute('INSERT INTO asset_payout_events VALUES (\'EURUSD\',?,70,1,1)',(self.base,))
        self.db.commit();self.addCleanup(self.db.close)

    def run_audit(self,paths=None,**kwargs):
        return audit.audit_paths(paths or [self.path],now=self.base+2000,**kwargs)

    def test_audit_is_readonly_and_prediction_profit_is_not_invented(self):
        before=hashlib.sha256(self.path.read_bytes()).digest()
        report=self.run_audit()
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).digest(),before)
        self.assertEqual(report['verified_unique']['n'],2)
        self.assertEqual(report['verified_unique']['wins'],1)
        self.assertIsNone(report['verified_unique']['prediction_profit'])
        self.assertEqual(report['recorded_closed_order_profit'],0.92)
        self.assertEqual(report['datasets'][0]['orders']['min_recorded_order_payout'],92)
        self.assertEqual(report['datasets'][0]['observed_payout_range'],(70.0,70.0))
        self.assertIn('no_persisted_cash_risk_limits',report['datasets'][0]['risk_limit_evidence'])

    def test_failed_formation_replay_is_not_a_missing_saved_label(self):
        self.db.execute("UPDATE quotes SET kind='history' WHERE ts<?",(self.base,))
        self.db.commit()
        report=self.run_audit()
        self.assertEqual(report['unique_saved_closed_win_loss'],2)
        self.assertLess(report['verified_unique']['n'],2)
        self.assertIn('may already have stored outcomes',report['label_scope_note'])
        states={(row['status'],row['outcome']):row['count'] for row in report['unique_saved_prediction_states']}
        self.assertEqual(states,{('CLOSED','WIN'):1,('CLOSED','LOSS'):1})
        self.assertIn('нельзя автоматически считать',audit.render_report(report))

    def test_new_execution_guard_journal_is_recognized(self):
        self.db.execute('CREATE TABLE execution_guard_state(id INTEGER PRIMARY KEY,payload TEXT)')
        self.db.execute("INSERT INTO execution_guard_state VALUES (1,'{}')")
        self.db.commit()
        report=self.run_audit()
        self.assertTrue(report['datasets'][0]['risk_journal_present'])

    def test_duplicate_database_and_archive_are_deduplicated_by_natural_keys(self):
        copied=self.root/'backup'/'analysis.sqlite3';copied.parent.mkdir();shutil.copy2(self.path,copied)
        archive=self.root/'backup.zip'
        with zipfile.ZipFile(archive,'w') as z:z.write(self.path,'data/analysis.sqlite3')
        report=self.run_audit([self.path,copied,archive])
        self.assertEqual(len(report['datasets']),3)
        self.assertEqual(report['unique_prediction_count'],2)
        self.assertEqual(report['prediction_duplicate_rows'],4)
        self.assertEqual(report['verified_unique']['n'],2)
        self.assertEqual(report['unique_order_count'],1)
        self.assertEqual(report['recorded_closed_order_profit'],0.92)
        self.assertEqual(report['order_duplicate_rows'],2)

    def test_copied_prediction_label_conflict_is_reported_not_double_counted(self):
        copied=self.root/'copy.sqlite3';shutil.copy2(self.path,copied)
        with closing(sqlite3.connect(copied)) as db,db:db.execute('UPDATE predictions SET outcome=\'LOSS\' WHERE id=1')
        report=self.run_audit([self.path,copied])
        self.assertEqual(report['prediction_copy_conflicts'],1)
        self.assertEqual(report['verified_unique']['n'],2)
        self.assertEqual(report['datasets'][1]['prediction_replay']['excluded']['STORED_OUTCOME_MISMATCH'],1)

    def test_unknown_and_tie_results_are_separate_from_directional_statistics(self):
        add_prediction(self.db,2,outcome='TIE')
        self.db.execute('UPDATE demo_orders SET status=\'UNKNOWN\',profit=NULL')
        self.db.commit()
        report=self.run_audit()
        self.assertEqual(report['verified_unique']['n'],2)
        self.assertEqual(report['datasets'][0]['prediction_replay']['excluded']['TIE_EXCLUDED'],1)
        self.assertEqual(report['recorded_order_states'],{'UNKNOWN':1})
        self.assertEqual(report['recorded_closed_order_profit'],0)

    def test_revised_order_copy_prefers_closed_but_profit_conflicts_are_excluded(self):
        copied=self.root/'copy.sqlite3';shutil.copy2(self.path,copied)
        with closing(sqlite3.connect(copied)) as db,db:db.execute('UPDATE demo_orders SET status=\'OPEN\',profit=NULL')
        report=self.run_audit([copied,self.path])
        self.assertEqual(report['recorded_closed_order_profit'],0.92)
        with closing(sqlite3.connect(copied)) as db,db:db.execute('UPDATE demo_orders SET status=\'CLOSED\',profit=99')
        report=self.run_audit([copied,self.path])
        self.assertEqual(report['recorded_closed_order_profit'],0)
        self.assertEqual(report['recorded_order_states'],{'CLOSED_CONFLICT':1})

    def test_stream_gaps_and_history_rows_are_not_treated_as_continuous_live_data(self):
        self.db.execute('INSERT INTO quotes VALUES (\'OTHER\',?,1,\'history\',?)',(self.base,self.base))
        for ts in (self.base,self.base+180):
            self.db.execute('INSERT INTO quotes VALUES (\'GAPPY\',?,1,\'stream\',?)',(ts,ts))
        self.db.commit()
        report=self.run_audit()
        self.assertEqual(report['datasets'][0]['quotes']['history'],1)
        self.assertEqual(report['datasets'][0]['stream_gaps']['GAPPY']['missing_minutes'],2)
        self.assertNotIn('OTHER',report['datasets'][0]['stream_gaps'])

    def test_truncation_and_missing_or_non_sqlite_sources_are_explicit(self):
        bad=self.root/'invalid.sqlite3';bad.write_text('not a sqlite database')
        report=self.run_audit([self.path,bad,self.root/'missing.sqlite3'],max_predictions_per_dataset=1)
        self.assertTrue(report['truncated'])
        self.assertEqual(report['unique_prediction_count'],1)
        self.assertEqual(len(report['skipped']),2)

    def test_report_contains_day_asset_session_strata_and_writes_only_artifacts(self):
        report=self.run_audit()
        self.assertEqual(report['by_asset']['EURUSD']['n'],2)
        self.assertEqual(len(report['by_day_msk']),1)
        self.assertIn(str(self.path),report['by_session'])
        output=audit.write_report(report,self.root/'report')
        self.assertTrue(output.is_file())
        self.assertTrue(output.with_name('audit.json').is_file())
        text=output.read_text(encoding='utf-8')
        self.assertIn('историческая выплата',text)
        self.assertIn('потоковыми ценами',text)

    def test_archive_without_ledger_is_explicitly_skipped(self):
        archive=self.root/'source.zip'
        with zipfile.ZipFile(archive,'w') as z:z.writestr('README.md','source only')
        report=self.run_audit([archive])
        self.assertEqual(report['datasets'],[])
        self.assertEqual(report['skipped'][0]['reason'],'NO_ANALYSIS_DATABASE_IN_ARCHIVE')


if __name__=='__main__':unittest.main()

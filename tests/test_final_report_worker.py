"""Read-only temporary SQLite and process fakes; no live processes/network."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock,patch

from signaldesk import final_report_worker as worker
from signaldesk.instance import InstanceLock


class FinalReportWorkerTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.folder=Path(temporary.name);self.path=self.folder/'analysis.sqlite3'
        db=sqlite3.connect(self.path)
        try:db.execute('CREATE TABLE proof(value INTEGER)');db.commit()
        finally:db.close()
        self.request=dict(request_key='completed-runtime',collector_pid=123,requested_at=100,
            status=dict(runtime_id='completed-runtime',state='finished',max_orders=0,quotes_enabled=True,
                        pid=123,mode='DEMO ONLY',at_utc='2026-12-12T00:00:00+00:00'))
        (self.folder/worker.REQUEST).write_text(json.dumps(self.request))
        (self.folder/'status.json').write_text('{"state":"collecting","runtime_id":"new-runtime"}')
        (self.folder/'report.md').write_text('previous good report')

    def test_readonly_snapshot_uses_completed_status_and_never_touches_current_status(self):
        before=self.path.read_bytes();status_before=(self.folder/'status.json').read_bytes()
        def build(db,*,status,now):
            self.assertEqual(status['runtime_id'],'completed-runtime')
            self.assertTrue(db.in_transaction)
            self.assertGreater(now,0)
            self.assertEqual(db.execute('PRAGMA query_only').fetchone()[0],1)
            with self.assertRaises(sqlite3.OperationalError):db.execute('INSERT INTO proof VALUES (1)')
            return 'complete new report'
        # The report does not contend for or change the collector's instance lock.
        lock=InstanceLock(self.folder/'night.lock');self.assertTrue(lock.acquire())
        try:self.assertEqual(worker.run_report(self.folder,builder=build),0)
        finally:lock.close()
        self.assertEqual(self.path.read_bytes(),before)
        self.assertEqual((self.folder/'status.json').read_bytes(),status_before)
        text=(self.folder/'report.md').read_text()
        self.assertTrue(text.endswith('complete new report'))
        self.assertIn('Это не снимок БД на момент завершения сегмента',text)
        status=json.loads((self.folder/worker.STATUS).read_text())
        self.assertEqual(status['state'],'completed')
        self.assertGreater(status['report_asof'],0)
        self.assertEqual(status['segment_finished_at'],'2026-12-12T00:00:00+00:00')

    def test_build_failure_preserves_previous_report_and_sanitizes_error(self):
        builder=Mock(side_effect=RuntimeError('PRIVATE_URL_OR_TOKEN'))
        self.assertEqual(worker.run_report(self.folder,builder=builder),1)
        self.assertEqual((self.folder/'report.md').read_text(),'previous good report')
        status=(self.folder/worker.STATUS).read_text()
        self.assertEqual(json.loads(status)['state'],'failed')
        self.assertNotIn('PRIVATE',status)

    def test_stop_before_start_never_opens_database_or_builds(self):
        (self.folder/worker.STOP).write_text('stop')
        with patch.object(worker,'open_readonly') as opener:
            self.assertEqual(worker.run_report(self.folder),0)
        opener.assert_not_called()
        self.assertEqual(json.loads((self.folder/worker.STATUS).read_text())['state'],'stopped')
        self.assertEqual((self.folder/'report.md').read_text(),'previous good report')

    def test_sql_budget_interrupts_query_and_preserves_previous_report(self):
        def build(db,*,status,now):
            db.execute('WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n) SELECT sum(x) FROM n').fetchone()
            return 'never complete'
        with patch.object(worker.os,'_exit',side_effect=AssertionError('SQL should cancel cooperatively')):
            self.assertEqual(worker.run_report(self.folder,budget_seconds=.02,builder=build),1)
        self.assertEqual(json.loads((self.folder/worker.STATUS).read_text())['state'],'timed_out')
        self.assertEqual((self.folder/'report.md').read_text(),'previous good report')

    def test_python_only_hang_has_hard_watchdog_in_report_process(self):
        db=Mock();exit_process=Mock()
        budget=worker._Budget(db,self.folder,'completed-runtime',100,1,clock=lambda:0,force_exit=exit_process)
        budget.clock=lambda:10
        budget.done=Mock();budget.done.wait.return_value=False
        budget._watch()  # Exercise the callback without a real thread or exit.
        db.interrupt.assert_called_once();exit_process.assert_called_once_with(124)
        self.assertEqual(json.loads((self.folder/worker.STATUS).read_text())['state'],'timed_out')
        self.assertEqual((self.folder/'report.md').read_text(),'previous good report')

    def test_second_report_worker_cannot_duplicate_build(self):
        lock=InstanceLock(self.folder/'final_report.lock');self.assertTrue(lock.acquire())
        try:
            with patch.object(worker,'open_readonly') as opener:self.assertEqual(worker.run_report(self.folder),3)
        finally:lock.close()
        opener.assert_not_called()

    def test_non_quote_request_is_rejected_without_database_access(self):
        self.request['status']['max_orders']=1
        (self.folder/worker.REQUEST).write_text(json.dumps(self.request))
        with patch.object(worker,'open_readonly') as opener,self.assertRaises(ValueError):
            worker.run_report(self.folder)
        opener.assert_not_called()

    def test_invalid_request_metadata_is_rejected_before_reading_source(self):
        mutations=[dict(requested_at=float('nan')),dict(requested_at=True),dict(collector_pid=False),
                   dict(status=dict(self.request['status'],max_orders=False)),
                   dict(status=dict(self.request['status'],runtime_id='another-runtime')),
                   dict(status=dict(self.request['status'],at_utc='not-a-date')),
                   dict(status=dict(self.request['status'],quotes_enabled=1)),
                   dict(status=dict(self.request['status'],external_source='unopened.sqlite3'))]
        with patch.object(worker,'open_readonly') as opener:
            for changes in mutations:
                (self.folder/worker.REQUEST).write_text(json.dumps(dict(self.request,**changes)))
                with self.subTest(changes=changes),self.assertRaises(ValueError):worker.run_report(self.folder)
        opener.assert_not_called()

    def test_stop_during_python_stage_cannot_replace_previous_report(self):
        def build(db,*,status,now):
            (self.folder/worker.STOP).write_text('stop')
            return 'incomplete stale report'
        self.assertEqual(worker.run_report(self.folder,builder=build),0)
        self.assertEqual(json.loads((self.folder/worker.STATUS).read_text())['state'],'stopped')
        self.assertEqual((self.folder/'report.md').read_text(),'previous good report')

    def test_budget_cannot_be_unbounded_or_exceed_fifteen_minutes(self):
        for value in (0,-1,901,True,float('nan'),float('inf')):
            with self.subTest(value=value),self.assertRaises(ValueError):
                worker.run_report(self.folder,budget_seconds=value)


if __name__=='__main__':unittest.main()

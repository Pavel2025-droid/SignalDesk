"""Small offline tests of the read-only segment report."""
import sqlite3
import unittest
from unittest.mock import Mock, patch
from signaldesk import final_report_worker as worker, night_report as report


class ReportResourceTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE quotes(asset TEXT,ts REAL,received REAL,kind TEXT)')

    def test_single_pass_identical_across_edge_cases_and_old_files(self):
        data=[('A_otc',9,0,'history'),('A_otc',10,10,'stream'),('A_otc',11,21,'stream'),
              ('B',12,22.1,'stream'),('B',13,None,'stream'),('B',14,13,'stream'),
              ('C_OTC',None,19,'stream'),('D',21,22,'history'),('B',0,1,'other'),
              (None,1,1,'stream'),('A_otc',90,110,'stream')]
        self.db.executemany('INSERT INTO quotes VALUES (?,?,?,?)',data)
        self.db.commit()
        self.db.execute('PRAGMA query_only=ON')
        for received in (True,False):
            fields={'asset','ts','kind'} | ({'received'} if received else set())
            with patch.object(report.sqlite3,'sqlite_version_info',(3,29,0)):
                original=report._coverage(self.db,fields)
            queries=[]
            self.db.set_trace_callback(queries.append)
            current=report._coverage(self.db,fields)
            self.db.set_trace_callback(None)
            self.assertEqual(current,original)
            self.assertEqual([r['count'] for r in current],[2,8,3,2,3] if received else [2,8,0,0,8])
            self.assertEqual(len(queries),1 if sqlite3.sqlite_version_info>=(3,30,0) else 5)

    def test_empty_preserves_null_ranges_and_zero_counts(self):
        self.assertEqual(report._coverage(self.db,{'kind'}),[])
        rows=report._coverage(self.db,{'asset','ts','kind','received'})
        self.assertEqual(len(rows),5)
        for row in rows:
            self.assertEqual((row['count'],row['source_first'],row['assets']),(0,None,0))

    def test_sql_callback_keeps_deadline_without_repeated_disk_probes(self):
        t=[0]
        guard=worker._Budget(self.db,'.','test',1,5,clock=lambda:t[0])
        with patch.object(worker.Path,'exists',return_value=False) as exists:
            self.assertTrue(all(not guard.sql_cancelled() for _ in range(5000)))
            exists.assert_not_called()
            t[0]=6
            self.assertTrue(guard.sql_cancelled())
            self.assertEqual(guard.reason,'timed_out')

    def test_sql_callback_observes_watcher_stop(self):
        guard=worker._Budget(self.db,'.','test',1,5)
        guard.reason='stopped'
        self.assertTrue(guard.sql_cancelled())

    def test_only_dedicated_report_requests_background_mode(self):
        kernel=Mock()
        kernel.GetCurrentProcess.return_value=12
        kernel.SetPriorityClass.return_value=1
        self.assertTrue(worker._background_report(kernel))
        kernel.SetPriorityClass.assert_called_once_with(12,0x00100000)
        kernel.SetPriorityClass.side_effect=OSError('not supported')
        self.assertFalse(worker._background_report(kernel))

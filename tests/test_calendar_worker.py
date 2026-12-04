"""Offline worker integration; calendar HTTP and orders are never called."""
from contextlib import closing, redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from signaldesk import calendar_worker
from signaldesk.news_calendar import CalendarStore
from signaldesk.night import Research
from signaldesk.night_report import build_report, open_readonly


class CalendarWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.folder = self.root/'calendar'
        self.folder.mkdir()
        self.source = self.root/'analysis'
        research = Research(self.source)
        research.db.close()
        self.path = self.source/'analysis.sqlite3'
        self.now = time.time()
        date = datetime.fromtimestamp(self.now+600,timezone.utc).isoformat()
        rows = [dict(title='CPI',country='USD',impact='High',date=date,forecast='2%',previous='1%')]
        (self.folder/'initial_download.json').write_text(json.dumps(rows),encoding='utf-8')
        (self.folder/'initial_download_meta.json').write_text(json.dumps({'received':self.now}),encoding='utf-8')

    def run_once(self):
        with patch('signaldesk.news_calendar.CalendarSync.sync', return_value={'requested':False}) as sync:
            with redirect_stdout(io.StringIO()):
                rc = calendar_worker.main(['--source',str(self.path),'--folder',str(self.folder),
                    '--deadline',str(time.time()+3600),'--once','--seed-initial'])
            self.assertEqual(rc,0)
            sync.assert_called_once()

    def test_report_is_source_bound_and_does_not_change_trading_database(self):
        before = hashlib.sha256(self.path.read_bytes()).digest()
        self.run_once()
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).digest(),before)
        for folder in (self.folder,self.source):
            report = json.loads((folder/'news_analytics.json').read_text(encoding='utf-8'))
            self.assertEqual(report['source_path'],str(self.path.resolve()))
            self.assertEqual(report['events'][0]['actual'],None)
            self.assertIn('CPI',(folder/'news_analytics.md').read_text(encoding='utf-8'))
        self.assertEqual(json.loads((self.folder/'status.json').read_text())['state'],'collecting')

    def test_repeated_seed_does_not_erase_newer_backoff_or_metadata(self):
        self.run_once()
        with closing(CalendarStore(self.folder/'calendar.sqlite3')) as store:
            with store.db:
                store._set('next_fetch_at',self.now+6*3600)
                store._set('etag','new-cache-version')
        self.run_once()
        with closing(CalendarStore(self.folder/'calendar.sqlite3')) as store:
            self.assertEqual(store._get('next_fetch_at'),self.now+6*3600)
            self.assertEqual(store._get('etag'),'new-cache-version')
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM calendar_observations').fetchone()[0],1)

    def test_night_report_appends_only_matching_nonfuture_calendar_snapshot(self):
        self.run_once()
        with closing(open_readonly(self.path)) as db:
            text = build_report(db,now=time.time())
            self.assertIn('Новостная аналитика SignalDesk',text)
            self.assertIn('CPI',text)
        cache = self.source/'news_analytics.json'
        report = json.loads(cache.read_text(encoding='utf-8'))
        report['source_path'] = str(self.root/'another.sqlite3')
        cache.write_text(json.dumps(report),encoding='utf-8')
        with closing(open_readonly(self.path)) as db:
            self.assertNotIn('Новостная аналитика SignalDesk',build_report(db,now=time.time()))
        report['source_path'] = str(self.path.resolve())
        report['generated_ts'] = time.time()+60
        cache.write_text(json.dumps(report),encoding='utf-8')
        with closing(open_readonly(self.path)) as db:
            self.assertNotIn('Новостная аналитика SignalDesk',build_report(db,now=time.time()))

    def test_expired_deadline_does_not_start_sync(self):
        with patch('signaldesk.news_calendar.CalendarSync.sync') as sync:
            with redirect_stdout(io.StringIO()), patch('sys.stderr',new=io.StringIO()):
                with self.assertRaises(SystemExit):
                    calendar_worker.main(['--folder',str(self.folder),'--deadline',str(time.time()-1)])
            sync.assert_not_called()


if __name__=='__main__':
    unittest.main()

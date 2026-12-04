"""Startup provenance over temporary files and synthetic forecasts only."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk.runtime_provenance import capture_runtime,loaded_code_hash
from signaldesk.night import NightSession,Research,SCHEMA
from signaldesk.model_validation import REPLAY_RULE_VERSION


class RuntimeProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.source=self.root/'strategy.py'
        self.source.write_text('def signal():\n    return 1\n',encoding='utf-8')
        namespace={'__name__':'synthetic_loaded_strategy'}
        exec(compile(self.source.read_text(),str(self.source),'exec'),namespace)
        self.loaded=namespace['signal']

    def capture(self,**kwargs):
        return capture_runtime(self.root,{'signal':self.loaded},source_files=[self.source],now=1000,**kwargs)

    def test_loaded_behavior_is_distinct_from_a_file_edited_after_import(self):
        before=self.capture()
        self.source.write_text('def signal():\n    return 999\n',encoding='utf-8')
        after=self.capture()
        key=str(self.source.resolve())
        self.assertNotEqual(before['startup_disk_sources'][key]['sha256'],after['startup_disk_sources'][key]['sha256'])
        self.assertEqual(before['loaded_functions']['signal']['sha256'],after['loaded_functions']['signal']['sha256'])
        self.assertEqual(self.loaded(),1)
        self.assertIn('edited after import',after['interpretation'])
        self.assertFalse(after['historical_backfill'])

    def test_each_run_snapshot_is_separate_and_an_existing_id_cannot_be_overwritten(self):
        first=self.capture()
        file=self.root/('runtime_'+first['runtime_id']+'.json')
        original=file.read_bytes();mtime=file.stat().st_mtime_ns
        second=self.capture()
        self.assertNotEqual(first['runtime_id'],second['runtime_id'])
        fixed_id=type('Identity',(),{'hex':first['runtime_id']})()
        with patch('signaldesk.runtime_provenance.uuid.uuid4',return_value=fixed_id):
            with self.assertRaises(FileExistsError):self.capture()
        self.assertEqual(file.read_bytes(),original)
        self.assertEqual(file.stat().st_mtime_ns,mtime)

    def test_loaded_code_hash_changes_with_behavior_and_preserves_python_metadata(self):
        alternate={'__name__':'synthetic_loaded_strategy'}
        exec(compile('def signal():\n    return 2\n',str(self.source),'exec'),alternate)
        self.assertNotEqual(loaded_code_hash(self.loaded)['sha256'],loaded_code_hash(alternate['signal'])['sha256'])
        record=self.capture(context={'replay_rule_version':REPLAY_RULE_VERSION})
        self.assertIn('python_version',record)
        self.assertEqual(record['startup_utc'],'1970-01-01T00:16:40+00:00')
        self.assertEqual(record['loaded_context']['replay_rule_version'],REPLAY_RULE_VERSION)
        self.assertEqual(record['loaded_functions']['signal']['filename'],str(self.source))
        self.assertEqual(record['startup_disk_sources'][str(self.source.resolve())]['sha256'],
                         hashlib.sha256(self.source.read_bytes()).hexdigest())

    def test_missing_source_is_explicit_and_never_reported_as_a_complete_build(self):
        record=capture_runtime(self.root,{'signal':self.loaded},source_files=[self.root/'missing.py'],now=1000)
        self.assertFalse(record['source_capture_complete'])
        self.assertIsNone(next(iter(record['startup_disk_sources'].values()))['sha256'])
        empty=capture_runtime(self.root,{'signal':self.loaded},source_files=[],now=1000)
        self.assertFalse(empty['source_capture_complete'])
        with self.assertRaises(ValueError):loaded_code_hash(object())

    def test_new_forecasts_reference_startup_snapshot_while_legacy_rows_remain_null(self):
        folder=self.root/'research';folder.mkdir()
        with sqlite3.connect(folder/'analysis.sqlite3') as legacy:
            legacy.executescript(SCHEMA)
            legacy.execute('''INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,status,outcome)
                VALUES ('EURUSD','sma3_10_frozen',1140,1200,1140,1.1,'call','CLOSED','WIN')''')
            legacy.execute('''INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,profit,closed)
                VALUES (1,'EURUSD','call',1,1140,60,'CLOSED',0.92,1200)''')
        legacy.close()
        with patch('signaldesk.night.time.time',return_value=1260):
            session=NightSession('unused',folder,3000,require_receipts=True)
        self.addCleanup(session.research.db.close)
        ticks=[dict(asset='EURUSD',ts=t,raw_ts=t+7200,price=1+t/10000,kind='stream')
               for t in range(600,1261,60)]
        session.research.add(ticks,1260)
        session.research.predict({'EURUSD':{'ts':1260,'price':1.126}},1260)
        rows=session.research.db.execute('SELECT created,runtime_run_id FROM predictions ORDER BY created').fetchall()
        self.assertEqual(rows,[(1140,None),(1260,session.runtime_id)])
        self.assertIsNone(session.research.db.execute('SELECT runtime_run_id FROM demo_orders WHERE request_id=1').fetchone()[0])
        snapshot=folder/('runtime_'+session.runtime_id+'.json')
        original=snapshot.read_bytes()
        session.checkpoint()
        status=json.loads((folder/'status.json').read_text())
        self.assertEqual(status['runtime_id'],session.runtime_id)
        self.assertEqual(status['replay_rule_version'],REPLAY_RULE_VERSION)
        self.assertEqual(snapshot.read_bytes(),original)
        runtime=json.loads(original)
        self.assertEqual(runtime['loaded_functions']['Research_evaluate']['sha256'],loaded_code_hash(Research.evaluate)['sha256'])


if __name__=='__main__':unittest.main()
